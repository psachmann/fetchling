namespace Fetchling.Core.Internals;

using System.Reactive.Threading.Tasks;
using System.Text.Json;

internal sealed class Query<TArgs, TData> : ICacheEntry, IWritableEntry<TData>
    where TData : class
{
    private static readonly IObservable<bool> AlwaysEnabled = Observable.Return(true);

    // How often a cache write retries its updater outside the lock before running it under the lock.
    private const int MaxOptimisticWrites = 10;

    /// <summary>
    /// One fetch, from the moment it is claimed (see <see cref="StartFetch"/>). A prefetch additionally carries the
    /// caller's token and the completion its returned task waits on.
    /// </summary>
    private sealed class Fetch
    {
        public required FetchTrigger Trigger { get; init; }

        public required CancellationToken PrefetchToken { get; init; }

        public required TaskCompletionSource? Completion { get; init; }

        /// <summary>Cancelled by <see cref="Cancel"/> and everything else that stops the entry's current fetch.</summary>
        public required CancellationToken EntryToken { get; init; }

        /// <summary>The data to carry forward while fetching and on failure.</summary>
        public required TData? LastData { get; init; }

        public required bool ShowChunks { get; init; }
    }

    private readonly QueryKey _key;
    private readonly TArgs _args;
    private readonly EffectiveQueryOptions<TArgs, TData> _options;
    private readonly IScheduler _scheduler;
    private readonly QueryInstrumentation _instrumentation;
    private readonly string _name;
    private CancellationTokenSource _cancellationTokenSource = new();
    private readonly StateStream<QueryState<TData>> _state;
    private readonly Subject<Fetch> _fetches = new();
    private readonly Subject<Unit> _unsubscribed = new();
    private readonly Subject<Unit> _subscribed = new();
    private readonly CompositeDisposable _subscriptions = [];
    private readonly Lock _syncRoot = new();
    private DateTimeOffset? _lastSuccessAt;

    // When the current data was hydrated; null once a fetch has started or the data was written since.
    private DateTimeOffset? _hydratedAt;
    private int _subscriberCount;

    // Subscribers whose observer is enabled. Only these make an invalidation fetch; a disabled observer
    // still counts in _subscriberCount, so it keeps the entry out of eviction without driving fetches.
    private int _enabledSubscriberCount;

    // Identity of the fetch that currently owns _state, or null when none is in flight. A fetch
    // publishes only while it is this one, so a superseded fetch whose fetcher ignores its token can
    // neither overwrite the newer fetch's state nor stamp freshness. Guarded by _syncRoot.
    private Fetch? _activeFetch;

    // Data is known to be out of date and no fetch for it has started yet: either nobody enabled is
    // subscribed (the next one to join fetches), or the invalidation arrived while a fetch was in
    // flight (see Invalidate).
    private bool _isStale;
    private bool _disposed;

    // The countdown that stops a running stream nobody observes (StreamedQueryOptions.CancelWhenUnobservedAfter),
    // and the fetch it stopped, which reopens for a subscriber once it has wound down. Guarded by _syncRoot.
    private IDisposable? _unobservedTimer;
    private Fetch? _cancelledUnobserved;

    public Query(
        QueryKey key,
        TArgs args,
        EffectiveQueryOptions<TArgs, TData> options,
        IScheduler scheduler,
        QueryInstrumentation instrumentation
    )
    {
        _key = key;
        _args = args;
        _options = options;
        _scheduler = scheduler;
        _instrumentation = instrumentation;
        _name = options.Name ?? (key.Parts.Count > 0 ? key.Parts[0].ToString() ?? "unknown" : "unknown");

        _state = options.InitialData is { } initial
            ? new(QueryState<TData>.CreateSuccess(initial), _syncRoot)
            : new(QueryState<TData>.CreateIdle(), _syncRoot);

        _subscriptions.Add(
            _fetches.Select(fetch => Observable.FromAsync(ct => RunFetchAsync(fetch, ct))).Switch().Subscribe()
        );

        if (options.RefetchInterval is { } interval)
        {
            _subscriptions.Add(
                Observable
                    .Interval(interval, _scheduler)
                    .Subscribe(_ =>
                        Invalidate(
                            FetchTrigger.Interval,
                            staleIfInFlight: options.Stream is not null,
                            respectStaleTime: true
                        )
                    )
            );
        }
    }

    public QueryKey Key => _key;

    public TimeSpan CacheTime => _options.CacheTime;

    /// <summary>The low-cardinality name used to tag metrics for this query. See <see cref="QueryOptions{TArgs,TData}.Name"/>.</summary>
    public string Name => _name;

    public QueryState<TData> CurrentState => _state.Value;

    public QueryStatus Status => _state.Value.Status;

    public object? CurrentData => _state.Value.CurrentData;

    public object? LastData => _state.Value.LastData;

    public Exception? Error => _state.Value.Error;

    public DateTimeOffset? LastUpdatedAt
    {
        get
        {
            lock (_syncRoot)
            {
                return _lastSuccessAt;
            }
        }
    }

    public int ObserverCount => _subscriberCount;

    internal bool IsDisposed => _disposed;

    public bool IsStale
    {
        get
        {
            lock (_syncRoot)
            {
                return _isStale || _lastSuccessAt is not { } last || _scheduler.Now - last >= _options.StaleTime;
            }
        }
    }

    public IObservable<Unit> StateChanged => _state.Select(_ => Unit.Default);

    /// <summary>Fires when the last active <see cref="State"/> subscriber disposes.</summary>
    public IObservable<Unit> Unsubscribed => _unsubscribed;

    /// <summary>Fires when the first <see cref="State"/> subscriber attaches after having none.</summary>
    public IObservable<Unit> Subscribed => _subscribed;

    public IObservable<QueryState<TData>> State => Observe(AlwaysEnabled);

    /// <summary>
    /// The state stream for one observer. The subscription always retains the entry, but it only drives
    /// fetching — on joining a stale entry and on invalidation — while <paramref name="isEnabled"/> is
    /// <c>true</c>.
    /// </summary>
    internal IObservable<QueryState<TData>> Observe(IObservable<bool> isEnabled) =>
        Observable.Create<QueryState<TData>>(observer =>
        {
            var subscription = _state.Subscribe(observer);
            var becameActive = false;

            lock (_syncRoot)
            {
                _subscriberCount++;
                becameActive = _subscriberCount == 1;

                if (becameActive)
                {
                    StopUnobservedCountdown();
                }
            }

            if (becameActive)
            {
                _subscribed.OnNext(Unit.Default);
            }

            var countedAsEnabled = false;
            var enabledSubscription = isEnabled
                .DistinctUntilChanged()
                .Subscribe(enabled =>
                {
                    using (_state.Enter())
                    {
                        if (enabled == countedAsEnabled || _disposed)
                        {
                            return;
                        }

                        countedAsEnabled = enabled;

                        if (!enabled)
                        {
                            _enabledSubscriberCount--;
                            return;
                        }

                        _enabledSubscriberCount++;

                        if (_enabledSubscriberCount == 1 && _isStale && _activeFetch is null)
                        {
                            StartFetch(FetchTrigger.Stale);
                        }
                    }
                });

            return () =>
            {
                enabledSubscription.Dispose();
                subscription.Dispose();

                var becameIdle = false;
                var cancelNow = false;

                lock (_syncRoot)
                {
                    if (countedAsEnabled)
                    {
                        countedAsEnabled = false;
                        _enabledSubscriberCount--;
                    }

                    _subscriberCount--;
                    becameIdle = _subscriberCount == 0 && !_disposed;

                    if (becameIdle)
                    {
                        cancelNow = StartUnobservedCountdown();
                    }
                }

                if (cancelNow)
                {
                    CancelUnobserved();
                }

                if (becameIdle)
                {
                    _unsubscribed.OnNext(Unit.Default);
                }
            };
        });

    /// <summary>
    /// Starts the countdown that stops a running stream nobody observes, if the query asks for one. Returns
    /// <c>true</c> when the stream should be stopped right away instead. Called under <see cref="_syncRoot"/>.
    /// </summary>
    private bool StartUnobservedCountdown()
    {
        if (_options.Stream?.CancelWhenUnobservedAfter is not { } after || _activeFetch is null)
        {
            return false;
        }

        if (after == TimeSpan.Zero)
        {
            return true;
        }

        StopUnobservedCountdown();

        try
        {
            _unobservedTimer = _scheduler.Schedule(after, CancelUnobserved);
        }
        catch (ArgumentOutOfRangeException)
        {
            // Longer than the scheduler's timer can represent: eviction stops the stream first anyway.
        }

        return false;
    }

    /// <summary>Called under <see cref="_syncRoot"/>.</summary>
    private void StopUnobservedCountdown()
    {
        _unobservedTimer?.Dispose();
        _unobservedTimer = null;
    }

    /// <summary>
    /// Stops the running stream because nobody observes it, like <see cref="Cancel"/>, but marks the entry
    /// stale so the next subscriber reopens it. A no-op if a subscriber has joined in the meantime.
    /// </summary>
    private void CancelUnobserved()
    {
        CancellationTokenSource previous;

        lock (_syncRoot)
        {
            _unobservedTimer = null;

            if (_disposed || _subscriberCount > 0 || _activeFetch is null)
            {
                return;
            }

            _isStale = true;
            _cancelledUnobserved = _activeFetch;
            previous = _cancellationTokenSource;
            _cancellationTokenSource = new CancellationTokenSource();
        }

        previous.Cancel();
        previous.Dispose();
    }

    /// <summary>
    /// Claims the entry for a new fetch and publishes <c>Fetching</c>. The fetcher is user code, so the fetch itself
    /// only starts once the lock is released; whatever happens in between treats it as in flight already. Called
    /// inside a <c>_state.Enter()</c> scope, on an entry that is not disposed.
    /// </summary>
    private void StartFetch(
        FetchTrigger trigger,
        CancellationToken prefetchToken = default,
        TaskCompletionSource? completion = null
    )
    {
        var stream = _options.Stream;
        var current = _state.Value;

        // A refetch that interrupts a stream must carry forward the last *completed* data, not the
        // partial value the interrupted stream had folded so far.
        var lastData =
            stream is not null && (current.IsStreaming || current.IsFetching) ? current.LastData : current.CurrentData;

        // The first fetch of a stream, and every refetch in Reset mode, shows chunks as they arrive and
        // drops the previous data; Replace keeps showing the previous data until the new stream completes.
        var showChunks = stream is not null && (stream.RefetchMode == StreamRefetchMode.Reset || lastData is null);

        var fetch = new Fetch
        {
            Trigger = trigger,
            PrefetchToken = prefetchToken,
            Completion = completion,
            EntryToken = _cancellationTokenSource.Token,
            LastData = lastData,
            ShowChunks = showChunks,
        };

        _activeFetch = fetch;
        _hydratedAt = null;
        _isStale = false;
        _state.Publish(QueryState<TData>.CreateFetching(showChunks ? null : lastData));

        _state.Defer(() =>
        {
            _fetches.OnNext(fetch);

            // An entry disposed in the meantime never runs the fetch, but its prefetch must not wait forever.
            if (_disposed)
            {
                fetch.Completion?.TrySetResult();
            }
        });
    }

    public void Refetch()
    {
        using (_state.Enter())
        {
            if (!_disposed)
            {
                StartFetch(FetchTrigger.Manual);
            }
        }
    }

    public void SetData(TData data)
    {
        // Published under the lock, like every fetch state, so a write from another thread (a push
        // handler) can neither interleave with a fetch's OnNext nor hit a subject disposed by eviction.
        using (_state.Enter())
        {
            if (_disposed)
            {
                return;
            }

            _lastSuccessAt = _scheduler.Now;
            _hydratedAt = null;
            _isStale = false;
            _state.Publish(QueryState<TData>.CreateSuccess(data, _state.Value.CurrentData));
        }
    }

    public bool TryWrite(Func<TData?, TData?> write)
    {
        // The updater is user code, so it runs on a snapshot outside the lock, and again if the entry changed
        // meanwhile. The last try holds the lock throughout: it cannot lose to other writers, and an updater
        // that writes this very entry cannot make it retry forever.
        for (var attempt = 1; attempt < MaxOptimisticWrites; attempt++)
        {
            if (TryWriteOnce(write, force: false) is { } written)
            {
                return written;
            }
        }

        using (_state.Enter())
        {
            return TryWriteOnce(write, force: true) ?? false;
        }
    }

    /// <summary>One try of <see cref="TryWrite"/>. Returns <c>null</c> when the entry changed meanwhile.</summary>
    private bool? TryWriteOnce(Func<TData?, TData?> write, bool force)
    {
        QueryState<TData> current;

        lock (_syncRoot)
        {
            if (!CanWrite())
            {
                return false;
            }

            current = _state.Value;
        }

        var previous = current.CurrentData ?? current.LastData;

        if (write(previous) is not { } data)
        {
            return false;
        }

        CancellationTokenSource? superseded = null;

        using (_state.Enter())
        {
            if (!CanWrite())
            {
                return false;
            }

            // States are immutable and every change publishes a new one, so the same instance means no change.
            if (!force && !ReferenceEquals(_state.Value, current))
            {
                return null;
            }

            // The written data is newer than whatever a fetch in flight will return, so the write takes
            // ownership: the fetch can no longer publish or stamp freshness, and its token is cancelled.
            if (_activeFetch is not null)
            {
                _activeFetch = null;
                superseded = _cancellationTokenSource;
                _cancellationTokenSource = new CancellationTokenSource();
            }

            _lastSuccessAt = _scheduler.Now;
            _hydratedAt = null;
            _isStale = false;
            _state.Publish(QueryState<TData>.CreateSuccess(data, previous));
        }

        if (superseded is not null)
        {
            superseded.Cancel();
            superseded.Dispose();
        }

        return true;

        // A running stream would overwrite the write with its next chunk, so it is not written at all.
        bool CanWrite() => !_disposed && (_options.Stream is null || _activeFetch is null);
    }

    internal Task PrefetchAsync(CancellationToken ct = default)
    {
        if (IsFreshOnAttach())
        {
            return Task.CompletedTask;
        }

        TaskCompletionSource completion;

        using (_state.Enter())
        {
            if (_disposed)
            {
                return Task.CompletedTask;
            }

            // A fetch is already on its way: wait for it instead of starting a second one.
            if (_activeFetch is not null)
            {
                return WhenSettledAsync(ct);
            }

            completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StartFetch(FetchTrigger.Prefetch, ct, completion);
        }

        return completion.Task;
    }

    private async Task WhenSettledAsync(CancellationToken ct)
    {
        try
        {
            await _state
                .FirstOrDefaultAsync(state => state is { IsFetching: false, IsStreaming: false })
                .ToTask(ct)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The caller stopped waiting. The fetch belongs to whoever started it and carries on.
        }
        catch (ObjectDisposedException)
        {
            // The entry was evicted while waiting.
        }
    }

    /// <summary>Marks the data out of date, regardless of <c>StaleTime</c>.</summary>
    public void Invalidate() => Invalidate(FetchTrigger.Invalidate, staleIfInFlight: true, respectStaleTime: false);

    /// <summary>Like <see cref="Invalidate()"/>, but a no-op while the data is within its <c>StaleTime</c>.</summary>
    public void InvalidateIfStale() =>
        Invalidate(FetchTrigger.Invalidate, staleIfInFlight: true, respectStaleTime: true);

    /// <summary>
    /// The invalidation an observer issues when it attaches to this entry. Unlike <see cref="Invalidate()"/>
    /// it respects <c>StaleTime</c> and simply joins a fetch that is already in flight.
    /// </summary>
    internal void InvalidateOnAttach()
    {
        if (!IsFreshOnAttach())
        {
            Invalidate(FetchTrigger.Invalidate, staleIfInFlight: false, respectStaleTime: true);
        }
    }

    private void Invalidate(FetchTrigger trigger, bool staleIfInFlight, bool respectStaleTime)
    {
        if (respectStaleTime && IsFresh())
        {
            return;
        }

        using (_state.Enter())
        {
            if (_disposed)
            {
                return;
            }

            // A fetch in flight is never restarted by an invalidation (focus, reconnect, interval tick,
            // a mutation's InvalidateKeys): restarting on each one means a fetch slower than the
            // invalidation rate never completes, and for a stream it throws away everything received so
            // far. The entry is marked stale instead. A regular fetch is then followed by one more once
            // it settles, because it may predate whatever caused the invalidation; a stream is not
            // re-opened, as that may be expensive. Refetch() still restarts either.
            if (_activeFetch is not null)
            {
                _isStale |= staleIfInFlight;
            }
            else if (_enabledSubscriberCount > 0)
            {
                StartFetch(trigger);
            }
            else
            {
                _isStale = true;
            }
        }
    }

    // Within StaleTime and not invalidated since: an invalidation marks data stale however recent it is.
    private bool IsFresh()
    {
        lock (_syncRoot)
        {
            return !_isStale && _lastSuccessAt is { } last && _scheduler.Now - last < _options.StaleTime;
        }
    }

    // What an observer or prefetch starting on this entry goes by: freshly hydrated data isn't fetched again, even
    // with a StaleTime of zero. Everything else that refetches goes by IsFresh alone.
    private bool IsFreshOnAttach()
    {
        lock (_syncRoot)
        {
            return IsFresh()
                || (!_isStale && _hydratedAt is { } at && _scheduler.Now - at < _options.HydrationStaleTime);
        }
    }

    public void Hydrate(HydrationData hydration)
    {
        if (_options.Stream is not null)
        {
            _instrumentation.RecordHydrationDropped(_key, "a streamed query can't be hydrated");
            return;
        }

        TData data;
        TData? previous;

        try
        {
            if (Read(hydration) is not { } read)
            {
                _instrumentation.RecordHydrationDropped(_key, "it doesn't match this query's type or options");
                return;
            }

            var current = _state.Value;
            previous = current.CurrentData ?? current.LastData;
            data = previous is not null && _options.DataComparer.Equals(read, previous) ? previous : read;
        }
        catch (Exception ex)
        {
            _instrumentation.RecordHydrationDropped(_key, "it can't be read as this query's data", ex);
            return;
        }

        using (_state.Enter())
        {
            var now = _scheduler.Now;

            // The other clock may be ahead; data can't be newer than the moment it arrived.
            var updatedAt = hydration.UpdatedAt < now ? hydration.UpdatedAt : now;

            if (_disposed || _activeFetch is not null || _lastSuccessAt >= updatedAt)
            {
                return;
            }

            _lastSuccessAt = updatedAt;
            _hydratedAt = now;
            _isStale = false;
            _state.Publish(QueryState<TData>.CreateSuccess(data, previous));
        }

        _instrumentation.RecordHydrated(_key);
    }

    private TData? Read(HydrationData hydration) =>
        hydration switch
        {
            HydratedValue<TData> value => value.Data,
            SerializedHydration { IsInfinite: false } serialized when _options.Persist is { } typeInfo =>
                serialized.Data.Deserialize(typeInfo),
            _ => null,
        };

    public DehydratedEntry? Dehydrate()
    {
        if (_options.Persist is not { } typeInfo)
        {
            return null;
        }

        TData? data;
        DateTimeOffset? updatedAt;

        lock (_syncRoot)
        {
            if (_disposed)
            {
                return null;
            }

            data = _state.Value.IsSuccess ? _state.Value.CurrentData : null;
            updatedAt = _lastSuccessAt;
        }

        // Without a timestamp the data is InitialData, which the other side has in its own options.
        return data is not null && updatedAt is { } at
            ? new(IsInfinite: false, JsonSerializer.SerializeToUtf8Bytes(data, typeInfo), at)
            : null;
    }

    public void Cancel()
    {
        CancellationTokenSource previous;

        lock (_syncRoot)
        {
            if (_disposed)
            {
                return;
            }

            previous = _cancellationTokenSource;
            _cancellationTokenSource = new CancellationTokenSource();
        }

        previous.Cancel();
        previous.Dispose();
    }

    public void Dispose()
    {
        CancellationTokenSource cts;

        lock (_syncRoot)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            cts = _cancellationTokenSource;
            StopUnobservedCountdown();
        }

        _subscriptions.Dispose();
        cts.Cancel();

        // Not disposed: a fetch claimed just before may still be handed over, which completion ignores.
        _fetches.OnCompleted();
        _unsubscribed.OnCompleted();
        _unsubscribed.Dispose();
        _subscribed.OnCompleted();
        _subscribed.Dispose();
        cts.Dispose();
        _state.Dispose();
    }

    private async Task RunFetchAsync(Fetch fetch, CancellationToken cancellationToken)
    {
        try
        {
            await FetchAsync(fetch, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            fetch.Completion?.TrySetResult();
        }
    }

    /// <param name="fetch">The claimed fetch to run.</param>
    /// <param name="cancellationToken">Cancelled by <c>Switch()</c> when a newer fetch supersedes this one.</param>
    private async Task FetchAsync(Fetch fetch, CancellationToken cancellationToken)
    {
        lock (_syncRoot)
        {
            // Superseded by a newer fetch or a cache write, or evicted, between being claimed and starting.
            if (_disposed || !ReferenceEquals(_activeFetch, fetch))
            {
                return;
            }
        }

        var trigger = fetch.Trigger;
        var prefetchToken = fetch.PrefetchToken;
        var lastData = fetch.LastData;
        var showChunks = fetch.ShowChunks;
        var stream = _options.Stream;

        using var activity = QueryTelemetry.ActivitySource.StartActivity(QueryTelemetryTags.ActivityQueryFetch);
        activity?.SetTag(QueryTelemetryTags.TagQueryKey, _key.ToString());
        activity?.SetTag(QueryTelemetryTags.TagQueryName, _name);
        activity?.SetTag(QueryTelemetryTags.TagTrigger, trigger.ToTagValue());

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            fetch.EntryToken,
            prefetchToken
        );
        var linkedToken = cts.Token;
        TData? shownChunk = null;
        var chunks = 0;
        var stopwatch = Stopwatch.StartNew();
        var attempts = 0;
        var refetch = false;

        _instrumentation.RecordFetchStart(_key, _name);

        // Publishes a state of the fetch in progress, unless a newer fetch has taken over.
        bool Publish(QueryState<TData> state)
        {
            using (_state.Enter())
            {
                if (_disposed || !ReferenceEquals(_activeFetch, fetch))
                {
                    return false;
                }

                _state.Publish(state);
                return true;
            }
        }

        // Ends this fetch and publishes its terminal state — atomically, so an invalidation can never
        // slip a new fetch in between the two — unless a newer fetch has taken over, in which case
        // nothing is published. The fetch is ended before the state goes out, so a subscriber that
        // invalidates in response to it is not treated as invalidating a fetch still in flight.
        bool Settle(QueryState<TData> state, bool succeeded = false, bool refetchIfStale = true)
        {
            using (_state.Enter())
            {
                if (!ReferenceEquals(_activeFetch, fetch))
                {
                    return false;
                }

                _activeFetch = null;

                if (_disposed)
                {
                    return false;
                }

                if (succeeded)
                {
                    _lastSuccessAt = _scheduler.Now;
                }

                refetch = refetchIfStale && _isStale && _enabledSubscriberCount > 0;
                _state.Publish(state);
                return true;
            }
        }

        // One attempt of a streamed fetch: folds the whole stream, publishing each folded value if it is shown.
        async Task<TData> StreamAttemptAsync(StreamedFetch<TArgs, TData> streamedFetch, CancellationToken ct)
        {
            chunks = 0;

            // A retry starts the stream over, so drop what the failed attempt showed.
            if (shownChunk is not null)
            {
                shownChunk = null;
                Publish(QueryState<TData>.CreateFetching());
            }

            return await streamedFetch
                .FetchAsync(
                    _args,
                    folded =>
                    {
                        // Stops a superseded or cancelled stream from folding on even if its producer
                        // ignores the token.
                        linkedToken.ThrowIfCancellationRequested();
                        chunks++;

                        if (showChunks && Publish(QueryState<TData>.CreateStreaming(folded)))
                        {
                            shownChunk = folded;
                        }
                    },
                    ct
                )
                .ConfigureAwait(false);
        }

        try
        {
            // Cancelled between being claimed and starting: do not call the fetcher at all.
            linkedToken.ThrowIfCancellationRequested();

            var data = await _options
                .RetryHandler.ExecuteAsync(
                    ct =>
                    {
                        if (Interlocked.Increment(ref attempts) > 1)
                        {
                            activity?.AddEvent(new ActivityEvent("retry"));
                        }

                        return stream is null ? _options.Fetcher(_args, ct) : StreamAttemptAsync(stream, ct);
                    },
                    linkedToken
                )
                .ConfigureAwait(false);

            // A fetcher that ignores its token returns normally after being cancelled or superseded.
            // Its result is discarded like any other cancelled fetch's.
            linkedToken.ThrowIfCancellationRequested();

            var emitData = lastData is not null && _options.DataComparer.Equals(data, lastData) ? lastData : data;

            // A stream's staleness is left for the next subscriber: it is not re-opened on its own.
            if (
                !Settle(
                    QueryState<TData>.CreateSuccess(emitData, lastData),
                    succeeded: true,
                    refetchIfStale: stream is null
                )
            )
            {
                throw new OperationCanceledException(linkedToken);
            }

            stopwatch.Stop();
            SetStreamTags();

            activity?.SetTag(QueryTelemetryTags.TagAttempts, attempts);
            activity?.SetStatus(ActivityStatusCode.Ok);
            _instrumentation.RecordFetchSuccess(_key, _name, stopwatch.Elapsed, attempts, trigger);
        }
        catch (Exception) when (linkedToken.IsCancellationRequested)
        {
            // Only an explicit cancel should surface as Idle. When the outer cancellationToken fired
            // instead, this fetch was superseded by Switch() for a newer one, which is already driving
            // _state — Settle publishes nothing then.
            var prefetchCancelled = prefetchToken.IsCancellationRequested && !fetch.EntryToken.IsCancellationRequested;
            bool stoppedUnobserved;

            lock (_syncRoot)
            {
                // A cancelled prefetch leaves subscribers that joined it without data; fetch for them.
                _isStale |= prefetchCancelled && ReferenceEquals(_activeFetch, fetch);

                // A stream stopped for having no observers reopens for one that subscribed while it wound down.
                stoppedUnobserved = ReferenceEquals(_cancelledUnobserved, fetch);
                if (stoppedUnobserved)
                {
                    _cancelledUnobserved = null;
                }
            }

            Settle(
                QueryState<TData>.CreateIdle(shownChunk ?? lastData),
                refetchIfStale: prefetchCancelled || stoppedUnobserved
            );

            stopwatch.Stop();
            SetStreamTags();

            activity?.SetTag(QueryTelemetryTags.TagAttempts, attempts);
            activity?.SetStatus(ActivityStatusCode.Error, "cancelled");
            _instrumentation.RecordFetchCancelled(_key, _name, stopwatch.Elapsed, trigger);
        }
        catch (Exception error)
        {
            error.SetTraceId(activity);
            Settle(QueryState<TData>.CreateFailure(error, shownChunk ?? lastData), refetchIfStale: stream is null);

            stopwatch.Stop();
            SetStreamTags();

            activity?.SetTag(QueryTelemetryTags.TagAttempts, attempts);
            activity?.SetTag(QueryTelemetryTags.TagErrorType, error.GetType().Name);
            activity?.SetStatus(ActivityStatusCode.Error, error.Message);
            _instrumentation.RecordFetchFailure(_key, _name, stopwatch.Elapsed, error, attempts, trigger);
        }

        if (refetch)
        {
            using (_state.Enter())
            {
                if (!_disposed && _isStale && _activeFetch is null)
                {
                    StartFetch(FetchTrigger.Invalidate);
                }
            }
        }

        void SetStreamTags()
        {
            if (stream is not null)
            {
                activity?.SetTag(QueryTelemetryTags.TagChunks, chunks);
            }
        }
    }
}
