using System.Diagnostics.CodeAnalysis;

namespace Fetchling.Core.Internals;

internal sealed class QueryCache : IDisposable
{
    private readonly ConcurrentDictionary<QueryKey, ICacheEntry> _entries = new();
    private readonly ConcurrentDictionary<QueryKey, IDisposable> _pendingRemovals = new();
    private readonly ConcurrentDictionary<QueryKey, IDisposable> _stateSubscriptions = new();
    private readonly ConcurrentDictionary<QueryKey, IDisposable> _unsubscribedSubscriptions = new();
    private readonly ConcurrentDictionary<QueryKey, IDisposable> _subscribedSubscriptions = new();
    private readonly IScheduler _scheduler;
    private readonly QueryInstrumentation _instrumentation;
    private readonly Lock _evictionLock = new();

    // Shares the lock, so what is published while it is held reaches the inspector's subscribers after its release.
    private readonly StateStream<IReadOnlyList<IQueryCacheEntry>> _entriesStream;
    private bool _disposed;

    public QueryCache(IScheduler scheduler, QueryInstrumentation instrumentation)
    {
        _scheduler = scheduler;
        _instrumentation = instrumentation;
        _entriesStream = new([], _evictionLock);
        Hydration = new(scheduler);
    }

    public IObservable<IReadOnlyList<IQueryCacheEntry>> Entries => _entriesStream.AsObservable();

    public bool IsDisposed => _disposed;

    /// <summary>Hydrated data waiting for its entry; <see cref="GetOrCreate{TEntry}"/> hands it over.</summary>
    public HydrationStore Hydration { get; }

    private void PublishEntries()
    {
        using (_entriesStream.Enter())
        {
            // An entry may still be delivering its last state on another thread while the cache is disposed.
            if (!_disposed)
            {
                _entriesStream.Publish([.. _entries.Values]);
            }
        }
    }

    public TEntry GetOrCreate<TEntry>(QueryKey key, TEntry entry)
        where TEntry : class, ICacheEntry
    {
        TEntry result;
        var changed = false;
        bool added;

        using (_entriesStream.Enter())
        {
            // Cancelling and looking up/adding the entry must happen atomically under the same lock
            // acquisition — otherwise a concurrent Remove(key) could schedule an eviction in the gap
            // between the two, after this call has already attached a new observer to the entry.
            if (_pendingRemovals.TryRemove(key, out var pending))
            {
                pending.Dispose();
                changed = true;
            }

            var existing = _entries.GetOrAdd(key, entry);

            if (existing is not TEntry typed)
            {
                throw new InvalidOperationException(
                    $"QueryKey '{key}' is already in use by a query with a different shape "
                        + $"({existing.GetType().Name}). Use a distinct QueryKey per query type."
                );
            }

            result = typed;

            added = ReferenceEquals(result, entry);

            if (added)
            {
                _stateSubscriptions[key] = entry.StateChanged.Subscribe(_ => PublishEntries());
                _unsubscribedSubscriptions[key] = entry.Unsubscribed.Subscribe(_ => Remove(key));
                _subscribedSubscriptions[key] = entry.Subscribed.Subscribe(_ => CancelPendingRemoval(key));
                changed = true;
            }

            // Eviction is otherwise only scheduled when an entry's last subscriber leaves, so an entry
            // nobody ever subscribes to (a prefetch, or args set on an observer that is never rendered)
            // would stay cached for good. Start its countdown here; the first subscriber cancels it.
            if (result.ObserverCount == 0)
            {
                Remove(key);
            }
        }

        // Loggers and metric listeners are user code too, so they are called outside the lock.
        if (added)
        {
            _instrumentation.RecordCacheMiss(key, result.Name);
        }
        else
        {
            _instrumentation.RecordCacheHit(key, result.Name);
        }

        if (changed)
        {
            PublishEntries();
        }

        ClaimHydration(result);

        return result;
    }

    /// <summary>
    /// Hands <paramref name="entry"/> the hydrated data waiting for its key, if any. Whoever adds data to
    /// <see cref="Hydration"/> calls this for entries that exist already, so neither order can miss the other.
    /// </summary>
    public void ClaimHydration(ICacheEntry entry)
    {
        if (Hydration.Take(entry.Key) is { } hydration)
        {
            entry.Hydrate(hydration);
        }
    }

    /// <summary>
    /// Cancels a pending eviction for <paramref name="key"/>, if any — e.g. because a new observer
    /// attached (via <see cref="GetOrCreate{TEntry}"/>) or a new <c>State</c> subscriber joined
    /// a query that was already counting down to eviction.
    /// </summary>
    private void CancelPendingRemoval(QueryKey key)
    {
        bool cancelled;

        lock (_evictionLock)
        {
            cancelled = _pendingRemovals.TryRemove(key, out var pending);
            if (cancelled)
            {
                pending!.Dispose();
            }
        }

        if (cancelled)
        {
            PublishEntries();
        }
    }

    public void Remove(QueryKey key)
    {
        lock (_evictionLock)
        {
            if (!_entries.TryGetValue(key, out var query))
            {
                return;
            }

            IDisposable subscription;

            try
            {
                subscription = Observable
                    .Timer(query.CacheTime, _scheduler)
                    .Subscribe(_ =>
                    {
                        ICacheEntry? toDispose = null;

                        lock (_evictionLock)
                        {
                            if (
                                _pendingRemovals.TryRemove(key, out IDisposable? _)
                                && _entries.TryRemove(key, out var removed)
                            )
                            {
                                toDispose = removed;
                                if (_stateSubscriptions.TryRemove(key, out var stateSub))
                                {
                                    stateSub.Dispose();
                                }
                                if (_unsubscribedSubscriptions.TryRemove(key, out var unsubscribedSub))
                                {
                                    unsubscribedSub.Dispose();
                                }
                                if (_subscribedSubscriptions.TryRemove(key, out var subscribedSub))
                                {
                                    subscribedSub.Dispose();
                                }
                            }
                        }

                        if (toDispose is not null)
                        {
                            _instrumentation.RecordCacheEviction(key, toDispose.Name);
                            toDispose.Dispose();
                        }

                        PublishEntries();
                    });
            }
            catch (ArgumentOutOfRangeException)
            {
                // CacheTime exceeds what the scheduler's underlying timer can represent (e.g. DefaultScheduler's
                // ~49-day System.Threading.Timer limit) — treat it as "never evict" instead of crashing.
                return;
            }

            if (_pendingRemovals.TryGetValue(key, out var existing))
            {
                existing.Dispose();
            }

            _pendingRemovals[key] = subscription;
        }
    }

    public bool TryGet(QueryKey key, [NotNullWhen(true)] out ICacheEntry? entry) =>
        _entries.TryGetValue(key, out entry);

    /// <summary>The entries whose key matches <paramref name="predicate"/>, taken from a snapshot of the keys.</summary>
    public IEnumerable<ICacheEntry> Match(Func<QueryKey, bool> predicate)
    {
        foreach (var key in _entries.Keys.ToList())
        {
            if (predicate(key) && _entries.TryGetValue(key, out var entry))
            {
                yield return entry;
            }
        }
    }

    public void Invalidate(QueryKey key)
    {
        if (_entries.TryGetValue(key, out var query))
        {
            query.Invalidate();
        }
    }

    public void Invalidate(Func<QueryKey, bool> predicate)
    {
        foreach (var entry in Match(predicate))
        {
            entry.Invalidate();
        }
    }

    public void InvalidateStale(Func<QueryKey, bool> predicate)
    {
        foreach (var entry in Match(predicate))
        {
            entry.InvalidateIfStale();
        }
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        Hydration.Dispose();

        foreach (var subscription in _pendingRemovals.Values)
        {
            subscription.Dispose();
        }

        _pendingRemovals.Clear();

        foreach (var subscription in _stateSubscriptions.Values)
        {
            subscription.Dispose();
        }

        _stateSubscriptions.Clear();

        foreach (var subscription in _unsubscribedSubscriptions.Values)
        {
            subscription.Dispose();
        }

        _unsubscribedSubscriptions.Clear();

        foreach (var subscription in _subscribedSubscriptions.Values)
        {
            subscription.Dispose();
        }

        _subscribedSubscriptions.Clear();

        foreach (var query in _entries.Values)
        {
            _instrumentation.RecordCacheDisposed(query.Key, query.Name);
            query.Dispose();
        }

        _entries.Clear();
        _entriesStream.Dispose();
    }
}
