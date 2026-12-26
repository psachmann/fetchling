using System.Buffers;
using System.Text.Json;

namespace Fetchling.Core.Internals;

internal sealed class InfiniteQuery<TArgs, TData, TPageParam> : ICacheEntry
    where TData : class
{
    private enum FetchDirection
    {
        RefetchAll,
        FetchNext,
        FetchPrevious,
    }

    // How often a page fetch resolves its param outside the lock before doing so under the lock.
    private const int MaxOptimisticResolves = 10;

    /// <summary>
    /// One run, from the moment it is claimed (see <see cref="StartFetch"/>), with the pages it builds on.
    /// </summary>
    private sealed class Fetch
    {
        public required FetchDirection Direction { get; init; }

        public required FetchTrigger Trigger { get; init; }

        /// <summary>The page to fetch for a next/previous run, resolved when the run was requested.</summary>
        public required TPageParam PageParam { get; init; }

        /// <summary>Cancelled by <see cref="Cancel"/>.</summary>
        public required CancellationToken EntryToken { get; init; }

        public required List<TData> Pages { get; init; }

        public required List<TPageParam> PageParams { get; init; }

        public required bool HasNext { get; init; }

        public required bool HasPrevious { get; init; }
    }

    private static readonly IObservable<bool> AlwaysEnabled = Observable.Return(true);

    /// <summary>
    /// Accumulates fetcher invocations across every page fetched by one <see cref="ExecuteAsync"/> run.
    /// A refetch-all issues one fetch per loaded page, so raw attempt counts cannot be summed — only
    /// attempts beyond each page's first are <see cref="Retries"/>; <see cref="Attempts"/> counts every
    /// invocation so exit paths can tell whether the fetcher ever ran.
    /// </summary>
    private sealed class AttemptCounter
    {
        public int Attempts;
        public int Retries;
    }

    private readonly QueryKey _key;
    private readonly TArgs _args;
    private readonly EffectiveInfiniteQueryOptions<TArgs, TData, TPageParam> _options;
    private readonly IScheduler _scheduler;
    private readonly QueryInstrumentation _instrumentation;
    private readonly string _name;
    private CancellationTokenSource _cancellationTokenSource = new();
    private readonly StateStream<InfiniteQueryState<TData, TPageParam>> _state;
    private readonly Subject<Fetch> _fetches = new();
    private readonly Subject<Unit> _unsubscribed = new();
    private readonly Subject<Unit> _subscribed = new();
    private readonly CompositeDisposable _subscriptions = [];
    private readonly Lock _syncRoot = new();
    private readonly List<TData> _pages = [];
    private readonly List<TPageParam> _pageParams = [];

    // Counts commits to _pages, so a page param resolved outside the lock can tell whether it still applies.
    private int _pagesVersion;
    private DateTimeOffset? _lastSuccessAt;

    // When the current data was hydrated; null once a fetch has started or the data was written since.
    private DateTimeOffset? _hydratedAt;
    private int _subscriberCount;

    // Subscribers whose observer is enabled. Only these make an invalidation fetch; a disabled observer
    // still counts in _subscriberCount, so it keeps the entry out of eviction without driving fetches.
    private int _enabledSubscriberCount;

    // Identity of the run that currently owns _state and _pages, or null when none is in flight. A run
    // commits and publishes only while it is this one, so a superseded run whose fetcher ignores its
    // token can neither overwrite the newer run's state nor append to pages it no longer matches.
    // Guarded by _syncRoot.
    private Fetch? _activeFetch;

    // Data is known to be out of date and no refetch for it has started yet: either nobody enabled is
    // subscribed (the next one to join fetches), or the invalidation arrived while a run was in flight
    // (it is followed by a refetch once it settles).
    private bool _isStale;
    private bool _disposed;

    public InfiniteQuery(
        QueryKey key,
        TArgs args,
        EffectiveInfiniteQueryOptions<TArgs, TData, TPageParam> options,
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

        if (options.InitialData is { } initialData)
        {
            _pages.Add(initialData);
            _pageParams.Add(options.InitialPageParam);
            var (hasNext, hasPrev) = ComputeHasMorePages(_pages, _pageParams);
            _state = new(
                InfiniteQueryState<TData, TPageParam>.CreateSuccess([.. _pages], [.. _pageParams], hasNext, hasPrev),
                _syncRoot
            );
        }
        else
        {
            _state = new(InfiniteQueryState<TData, TPageParam>.CreateIdle(), _syncRoot);
        }

        _subscriptions.Add(
            _fetches.Select(fetch => Observable.FromAsync(ct => ExecuteAsync(fetch, ct))).Switch().Subscribe()
        );

        if (options.RefetchInterval is { } interval)
        {
            _subscriptions.Add(
                Observable
                    .Interval(interval, _scheduler)
                    .Subscribe(_ => Invalidate(FetchTrigger.Interval, staleIfInFlight: false, respectStaleTime: true))
            );
        }
    }

    public QueryKey Key => _key;

    public TimeSpan CacheTime => _options.CacheTime;

    /// <summary>The low-cardinality name used to tag metrics for this query. See <see cref="InfiniteQueryOptions{TArgs,TData,TPageParam}.Name"/>.</summary>
    public string Name => _name;

    public InfiniteQueryState<TData, TPageParam> CurrentState => _state.Value;

    public QueryStatus Status => _state.Value.Status;

    public object? CurrentData
    {
        get
        {
            lock (_syncRoot)
            {
                // Snapshot — a live view over _pages would race with fetches mutating the list.
                return _pages.Count > 0 ? _pages.ToArray() : null;
            }
        }
    }

    public object? LastData => null;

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

    public IObservable<InfiniteQueryState<TData, TPageParam>> State => Observe(AlwaysEnabled);

    /// <summary>
    /// The state stream for one observer. The subscription always retains the entry, but it only drives
    /// fetching — on joining a stale entry and on invalidation — while <paramref name="isEnabled"/> is
    /// <c>true</c>.
    /// </summary>
    internal IObservable<InfiniteQueryState<TData, TPageParam>> Observe(IObservable<bool> isEnabled) =>
        Observable.Create<InfiniteQueryState<TData, TPageParam>>(observer =>
        {
            var subscription = _state.Subscribe(observer);
            var becameActive = false;

            lock (_syncRoot)
            {
                _subscriberCount++;
                becameActive = _subscriberCount == 1;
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
                            StartFetch(FetchDirection.RefetchAll, FetchTrigger.Stale);
                        }
                    }
                });

            return () =>
            {
                enabledSubscription.Dispose();
                subscription.Dispose();

                var becameIdle = false;

                lock (_syncRoot)
                {
                    if (countedAsEnabled)
                    {
                        countedAsEnabled = false;
                        _enabledSubscriberCount--;
                    }

                    _subscriberCount--;
                    becameIdle = _subscriberCount == 0 && !_disposed;
                }

                if (becameIdle)
                {
                    _unsubscribed.OnNext(Unit.Default);
                }
            };
        });

    public void FetchNextPage() =>
        FetchPage(FetchDirection.FetchNext, (pages, pageParams) =>
            _options.GetNextPageParam(
                new InfinitePageInfo<TData, TPageParam>(pages[^1], pages, pageParams[^1], pageParams)
            )
        );

    public void FetchPreviousPage()
    {
        if (_options.GetPreviousPageParam is { } getPreviousPageParam)
        {
            FetchPage(FetchDirection.FetchPrevious, (pages, pageParams) =>
                getPreviousPageParam(
                    new InfinitePageInfo<TData, TPageParam>(pages[0], pages, pageParams[0], pageParams)
                )
            );
        }
    }

    // The page to fetch is resolved here, before the run is claimed: a call that turns out to be a no-op
    // (nothing loaded yet, or no further page) must not cancel the run in flight, and a throwing page-param
    // delegate surfaces to the caller instead of faulting the fetch pipeline. The delegate is user code, so it
    // runs on a snapshot outside the lock, and again if the pages changed meanwhile. The last try holds the
    // lock throughout, so it always ends.
    private void FetchPage(FetchDirection direction, Func<List<TData>, List<TPageParam>, PageParam<TPageParam>> resolve)
    {
        for (var attempt = 1; attempt < MaxOptimisticResolves; attempt++)
        {
            if (TryFetchPage(direction, resolve, force: false))
            {
                return;
            }
        }

        using (_state.Enter())
        {
            TryFetchPage(direction, resolve, force: true);
        }
    }

    /// <summary>One try of <see cref="FetchPage"/>. Returns <c>false</c> when the pages changed meanwhile.</summary>
    private bool TryFetchPage(
        FetchDirection direction,
        Func<List<TData>, List<TPageParam>, PageParam<TPageParam>> resolve,
        bool force
    )
    {
        List<TData> pages;
        List<TPageParam> pageParams;
        int version;

        lock (_syncRoot)
        {
            if (_disposed || _pages.Count == 0)
            {
                return true;
            }

            pages = [.. _pages];
            pageParams = [.. _pageParams];
            version = _pagesVersion;
        }

        var param = resolve(pages, pageParams);

        using (_state.Enter())
        {
            if (!force && version != _pagesVersion)
            {
                return false;
            }

            if (!_disposed && param.HasValue)
            {
                StartFetch(direction, FetchTrigger.Manual, param.Value);
            }

            return true;
        }
    }

    /// <summary>
    /// Claims the entry for a new run and publishes its fetching state. The fetcher is user code, so the run itself
    /// only starts once the lock is released; whatever happens in between treats it as in flight already. Called
    /// inside a <c>_state.Enter()</c> scope, on an entry that is not disposed.
    /// </summary>
    private void StartFetch(FetchDirection direction, FetchTrigger trigger, TPageParam pageParam = default!)
    {
        var fetch = new Fetch
        {
            Direction = direction,
            Trigger = trigger,
            PageParam = pageParam,
            EntryToken = _cancellationTokenSource.Token,
            Pages = [.. _pages],
            PageParams = [.. _pageParams],
            HasNext = _state.Value.HasNextPage,
            HasPrevious = _state.Value.HasPreviousPage,
        };

        _activeFetch = fetch;
        _hydratedAt = null;

        // Only a full refetch brings the loaded pages up to date; a page fetch leaves them stale.
        if (direction == FetchDirection.RefetchAll)
        {
            _isStale = false;
        }

        _state.Publish(
            direction switch
            {
                FetchDirection.FetchNext => InfiniteQueryState<TData, TPageParam>.CreateFetchingNext(
                    fetch.Pages,
                    fetch.PageParams,
                    fetch.HasNext,
                    fetch.HasPrevious
                ),
                FetchDirection.FetchPrevious => InfiniteQueryState<TData, TPageParam>.CreateFetchingPrevious(
                    fetch.Pages,
                    fetch.PageParams,
                    fetch.HasNext,
                    fetch.HasPrevious
                ),
                _ => InfiniteQueryState<TData, TPageParam>.CreateFetching(
                    fetch.Pages,
                    fetch.PageParams,
                    fetch.HasNext,
                    fetch.HasPrevious
                ),
            }
        );

        _state.Defer(() => _fetches.OnNext(fetch));
    }

    public void Refetch()
    {
        using (_state.Enter())
        {
            if (!_disposed)
            {
                StartFetch(FetchDirection.RefetchAll, FetchTrigger.Manual);
            }
        }
    }

    /// <summary>Marks the pages out of date, regardless of <c>StaleTime</c>.</summary>
    public void Invalidate() => Invalidate(FetchTrigger.Invalidate, staleIfInFlight: true, respectStaleTime: false);

    /// <summary>Like <see cref="Invalidate()"/>, but a no-op while the pages are within their <c>StaleTime</c>.</summary>
    public void InvalidateIfStale() =>
        Invalidate(FetchTrigger.Invalidate, staleIfInFlight: true, respectStaleTime: true);

    /// <summary>
    /// The invalidation an observer issues when it attaches to this entry. Unlike <see cref="Invalidate()"/>
    /// it respects <c>StaleTime</c> and simply joins a run that is already in flight.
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

            // A run in flight is never restarted by an invalidation (focus, reconnect, interval tick, a
            // mutation's InvalidateKeys): restarting on each one means a fetch slower than the
            // invalidation rate never completes, and it would drop a page fetch half way. The entry is
            // marked stale instead and refetched once the run settles, since that run may predate
            // whatever caused the invalidation. Refetch() still restarts it.
            if (_activeFetch is not null)
            {
                _isStale |= staleIfInFlight;
            }
            else if (_enabledSubscriberCount > 0)
            {
                StartFetch(FetchDirection.RefetchAll, trigger);
            }
            else
            {
                _isStale = true;
            }
        }
    }

    private bool IsFresh()
    {
        lock (_syncRoot)
        {
            // Within StaleTime and not invalidated since: an invalidation marks pages stale however recent.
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
        List<TData> pages;
        List<TPageParam> pageParams;
        bool hasNext;
        bool hasPrevious;

        try
        {
            if (Read(hydration) is not (var hydratedPages, var hydratedParams))
            {
                _instrumentation.RecordHydrationDropped(_key, "it doesn't match this query's type or options");
                return;
            }

            pages = hydratedPages;
            pageParams = hydratedParams;
            KeepEqualPages(pages);
            (hasNext, hasPrevious) = ComputeHasMorePages(pages, pageParams);
        }
        catch (Exception ex)
        {
            _instrumentation.RecordHydrationDropped(_key, "it can't be read as this query's pages", ex);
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

            CommitPages(pages, pageParams);
            _lastSuccessAt = updatedAt;
            _hydratedAt = now;
            _isStale = false;
            _state.Publish(
                InfiniteQueryState<TData, TPageParam>.CreateSuccess(pages, pageParams, hasNext, hasPrevious)
            );
        }

        _instrumentation.RecordHydrated(_key);
    }

    /// <summary>Keeps the loaded instance of every page that is equal, as a refetch does.</summary>
    private void KeepEqualPages(List<TData> pages)
    {
        TData[] loaded;

        lock (_syncRoot)
        {
            loaded = [.. _pages];
        }

        for (var i = 0; i < pages.Count && i < loaded.Length; i++)
        {
            if (_options.DataComparer.Equals(pages[i], loaded[i]))
            {
                pages[i] = loaded[i];
            }
        }
    }

    private (List<TData> Pages, List<TPageParam> PageParams)? Read(HydrationData hydration)
    {
        switch (hydration)
        {
            case HydratedPages<TData, TPageParam> hydrated:
                return ([.. hydrated.Pages], [.. hydrated.PageParams]);

            case SerializedHydration { IsInfinite: true } serialized
                when _options is { Persist: { } pageInfo, PersistPageParam: { } paramInfo }:
                var pages = new List<TData>();
                var pageParams = new List<TPageParam>();

                foreach (var page in serialized.Data.GetProperty("pages").EnumerateArray())
                {
                    pages.Add(page.Deserialize(pageInfo) ?? throw new JsonException("A page is null."));
                }

                foreach (var pageParam in serialized.Data.GetProperty("pageParams").EnumerateArray())
                {
                    // Null is a valid page param, e.g. the cursor of the first page.
                    pageParams.Add(pageParam.Deserialize(paramInfo)!);
                }

                return pages.Count > 0 && pages.Count == pageParams.Count
                    ? (pages, pageParams)
                    : throw new JsonException("Pages and page params don't match.");

            default:
                return null;
        }
    }

    public DehydratedEntry? Dehydrate()
    {
        if (_options is not { Persist: { } pageInfo, PersistPageParam: { } paramInfo })
        {
            return null;
        }

        TData[] pages;
        TPageParam[] pageParams;
        DateTimeOffset updatedAt;

        lock (_syncRoot)
        {
            // Without a timestamp the page is InitialData, which the other side has in its own options.
            if (_disposed || !_state.Value.IsSuccess || _pages.Count == 0 || _lastSuccessAt is not { } at)
            {
                return null;
            }

            pages = [.. _pages];
            pageParams = [.. _pageParams];
            updatedAt = at;
        }

        var buffer = new ArrayBufferWriter<byte>();

        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteStartArray("pages");

            foreach (var page in pages)
            {
                JsonSerializer.Serialize(writer, page, pageInfo);
            }

            writer.WriteEndArray();
            writer.WriteStartArray("pageParams");

            foreach (var pageParam in pageParams)
            {
                JsonSerializer.Serialize(writer, pageParam, paramInfo);
            }

            writer.WriteEndArray();
            writer.WriteEndObject();
        }

        return new(IsInfinite: true, buffer.WrittenSpan.ToArray(), updatedAt);
    }

    /// <summary>Replaces the loaded pages. Called under <see cref="_syncRoot"/>.</summary>
    private void CommitPages(List<TData> pages, List<TPageParam> pageParams)
    {
        _pages.Clear();
        _pages.AddRange(pages);
        _pageParams.Clear();
        _pageParams.AddRange(pageParams);
        _pagesVersion++;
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
        }

        _subscriptions.Dispose();
        cts.Cancel();

        // Not disposed: a run claimed just before may still be handed over, which completion ignores.
        _fetches.OnCompleted();
        _unsubscribed.OnCompleted();
        _unsubscribed.Dispose();
        _subscribed.OnCompleted();
        _subscribed.Dispose();
        cts.Dispose();
        _state.Dispose();
    }

    private async Task ExecuteAsync(Fetch fetch, CancellationToken cancellationToken)
    {
        lock (_syncRoot)
        {
            // Superseded by a newer run, or evicted, between being claimed and starting.
            if (_disposed || !ReferenceEquals(_activeFetch, fetch))
            {
                return;
            }
        }

        var snapshotPages = fetch.Pages;
        var snapshotParams = fetch.PageParams;
        var snapshotHasNext = fetch.HasNext;
        var snapshotHasPrev = fetch.HasPrevious;

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, fetch.EntryToken);
        var linkedToken = cts.Token;

        var refetchParams =
            fetch.Direction != FetchDirection.RefetchAll ? null
            : snapshotParams.Count > 0 ? snapshotParams
            : [_options.InitialPageParam];

        using var activity = QueryTelemetry.ActivitySource.StartActivity(QueryTelemetryTags.ActivityQueryFetch);
        activity?.SetTag(QueryTelemetryTags.TagQueryKey, _key.ToString());
        activity?.SetTag(QueryTelemetryTags.TagQueryName, _name);
        activity?.SetTag(QueryTelemetryTags.TagTrigger, fetch.Trigger.ToTagValue());
        activity?.SetTag(QueryTelemetryTags.TagDirection, ToTagValue(fetch.Direction));

        var stopwatch = Stopwatch.StartNew();
        var counter = new AttemptCounter();

        _instrumentation.RecordFetchStart(_key, _name);

        try
        {
            // Cancelled between being claimed and starting: do not call the fetcher at all.
            linkedToken.ThrowIfCancellationRequested();

            var didFetch = fetch.Direction switch
            {
                FetchDirection.RefetchAll => await ExecuteRefetchAllAsync(
                        fetch,
                        refetchParams!,
                        activity,
                        counter,
                        linkedToken
                    )
                    .ConfigureAwait(false),
                FetchDirection.FetchNext => await ExecuteFetchNextAsync(fetch, activity, counter, linkedToken)
                    .ConfigureAwait(false),
                FetchDirection.FetchPrevious => await ExecuteFetchPreviousAsync(fetch, activity, counter, linkedToken)
                    .ConfigureAwait(false),
                _ => false,
            };

            stopwatch.Stop();

            if (!didFetch)
            {
                // The entry was disposed or the run superseded — balance RecordFetchStart without
                // reporting a successful fetch that never took effect.
                activity?.SetTag(QueryTelemetryTags.TagAttempts, counter.Attempts == 0 ? 0 : counter.Retries + 1);
                activity?.SetStatus(ActivityStatusCode.Error, "cancelled");
                _instrumentation.RecordFetchCancelled(_key, _name, stopwatch.Elapsed, fetch.Trigger);
                return;
            }

            var attempts = counter.Retries + 1;
            activity?.SetTag(QueryTelemetryTags.TagAttempts, attempts);
            activity?.SetTag(QueryTelemetryTags.TagPages, refetchParams?.Count ?? 1);
            activity?.SetStatus(ActivityStatusCode.Ok);
            _instrumentation.RecordFetchSuccess(_key, _name, stopwatch.Elapsed, attempts, fetch.Trigger);
        }
        catch (Exception) when (linkedToken.IsCancellationRequested)
        {
            stopwatch.Stop();

            activity?.SetTag(QueryTelemetryTags.TagAttempts, counter.Attempts == 0 ? 0 : counter.Retries + 1);
            activity?.SetStatus(ActivityStatusCode.Error, "cancelled");
            _instrumentation.RecordFetchCancelled(_key, _name, stopwatch.Elapsed, fetch.Trigger);

            // Only an explicit Cancel() rolls the state back. A run superseded by Switch() for a newer
            // command no longer owns the entry, so Settle publishes nothing for it — the newer run is
            // already driving _state.
            Settle(
                fetch,
                snapshotPages.Count > 0
                    ? InfiniteQueryState<TData, TPageParam>.CreateSuccess(
                        snapshotPages,
                        snapshotParams,
                        snapshotHasNext,
                        snapshotHasPrev
                    )
                    : InfiniteQueryState<TData, TPageParam>.CreateIdle()
            );
            return;
        }
        catch (Exception error)
        {
            stopwatch.Stop();
            error.SetTraceId(activity);

            var attempts = counter.Retries + 1;
            activity?.SetTag(QueryTelemetryTags.TagAttempts, attempts);
            activity?.SetTag(QueryTelemetryTags.TagErrorType, error.GetType().Name);
            activity?.SetStatus(ActivityStatusCode.Error, error.Message);
            _instrumentation.RecordFetchFailure(_key, _name, stopwatch.Elapsed, error, attempts, fetch.Trigger);

            Settle(
                fetch,
                InfiniteQueryState<TData, TPageParam>.CreateFailure(
                    error,
                    snapshotPages,
                    snapshotParams,
                    snapshotHasNext,
                    snapshotHasPrev
                )
            );
        }

        // An invalidation that arrived while this run was in flight was held back; honour it now.
        using (_state.Enter())
        {
            if (!_disposed && _isStale && _activeFetch is null && _enabledSubscriberCount > 0)
            {
                StartFetch(FetchDirection.RefetchAll, FetchTrigger.Invalidate);
            }
        }
    }

    /// <summary>
    /// Ends a run and publishes its terminal state — atomically, so an invalidation can never slip a new
    /// run in between the two — unless a newer run has taken over, in which case nothing is committed or
    /// published. Passing <paramref name="pages"/> commits them as the loaded pages and stamps freshness.
    /// </summary>
    private bool Settle(
        Fetch fetch,
        InfiniteQueryState<TData, TPageParam> state,
        List<TData>? pages = null,
        List<TPageParam>? pageParams = null
    )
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

            if (pages is not null && pageParams is not null)
            {
                CommitPages(pages, pageParams);
                _lastSuccessAt = _scheduler.Now;
            }

            _state.Publish(state);
            return true;
        }
    }

    private static string ToTagValue(FetchDirection direction) =>
        direction switch
        {
            FetchDirection.RefetchAll => "refetch_all",
            FetchDirection.FetchNext => "next",
            FetchDirection.FetchPrevious => "previous",
            _ => "unknown",
        };

    /// <summary>
    /// Runs one page fetch through the retry handler, recording a retry event on <paramref name="activity"/>
    /// and bumping <paramref name="counter"/> for every attempt beyond the first.
    /// </summary>
    private Task<TData> FetchPageAsync(
        TPageParam pageParam,
        Activity? activity,
        AttemptCounter counter,
        CancellationToken ct
    )
    {
        var pageAttempts = 0;

        return _options.RetryHandler.ExecuteAsync(
            token =>
            {
                Interlocked.Increment(ref counter.Attempts);

                if (Interlocked.Increment(ref pageAttempts) > 1)
                {
                    Interlocked.Increment(ref counter.Retries);
                    activity?.AddEvent(new ActivityEvent("retry"));
                }

                return _options.Fetcher(_args, pageParam, token);
            },
            ct
        );
    }

    private async Task<bool> ExecuteRefetchAllAsync(
        Fetch fetch,
        List<TPageParam> paramsToFetch,
        Activity? activity,
        AttemptCounter counter,
        CancellationToken ct
    )
    {
        var snapshotPages = fetch.Pages;
        var newPages = new List<TData>(paramsToFetch.Count);
        var newParams = new List<TPageParam>(paramsToFetch.Count);

        foreach (var param in paramsToFetch)
        {
            ct.ThrowIfCancellationRequested();
            var page = await FetchPageAsync(param, activity, counter, ct).ConfigureAwait(false);

            // Keep the previous instance when the re-fetched page is structurally identical, so
            // consumers relying on reference equality don't observe a change that isn't one.
            if (
                newPages.Count < snapshotPages.Count
                && _options.DataComparer.Equals(page, snapshotPages[newPages.Count])
            )
            {
                page = snapshotPages[newPages.Count];
            }

            newPages.Add(page);
            newParams.Add(param);
        }

        // A fetcher that ignores its token returns normally after being cancelled or superseded.
        ct.ThrowIfCancellationRequested();

        var (hasNext, hasPrev) = ComputeHasMorePages(newPages, newParams);

        return Settle(
            fetch,
            InfiniteQueryState<TData, TPageParam>.CreateSuccess(newPages, newParams, hasNext, hasPrev),
            newPages,
            newParams
        );
    }

    private async Task<bool> ExecuteFetchNextAsync(
        Fetch fetch,
        Activity? activity,
        AttemptCounter counter,
        CancellationToken ct
    )
    {
        var page = await FetchPageAsync(fetch.PageParam, activity, counter, ct).ConfigureAwait(false);

        // A fetcher that ignores its token returns normally after being cancelled or superseded.
        ct.ThrowIfCancellationRequested();

        // The run owns the entry from its snapshot until it settles, so the snapshot is still what is
        // loaded. Building the result from it leaves _pages untouched should anything below throw.
        List<TData> newPages = [.. fetch.Pages, page];
        List<TPageParam> newParams = [.. fetch.PageParams, fetch.PageParam];

        if (_options.MaxPages is { } maxPages && newPages.Count > maxPages)
        {
            var removeCount = newPages.Count - maxPages;
            newPages.RemoveRange(0, removeCount);
            newParams.RemoveRange(0, removeCount);
        }

        var (hasNext, hasPrev) = ComputeHasMorePages(newPages, newParams);

        return Settle(
            fetch,
            InfiniteQueryState<TData, TPageParam>.CreateSuccess(newPages, newParams, hasNext, hasPrev),
            newPages,
            newParams
        );
    }

    private async Task<bool> ExecuteFetchPreviousAsync(
        Fetch fetch,
        Activity? activity,
        AttemptCounter counter,
        CancellationToken ct
    )
    {
        var page = await FetchPageAsync(fetch.PageParam, activity, counter, ct).ConfigureAwait(false);

        // A fetcher that ignores its token returns normally after being cancelled or superseded.
        ct.ThrowIfCancellationRequested();

        List<TData> newPages = [page, .. fetch.Pages];
        List<TPageParam> newParams = [fetch.PageParam, .. fetch.PageParams];

        if (_options.MaxPages is { } maxPages && newPages.Count > maxPages)
        {
            var removeCount = newPages.Count - maxPages;
            newPages.RemoveRange(maxPages, removeCount);
            newParams.RemoveRange(maxPages, removeCount);
        }

        var (hasNext, hasPrev) = ComputeHasMorePages(newPages, newParams);

        return Settle(
            fetch,
            InfiniteQueryState<TData, TPageParam>.CreateSuccess(newPages, newParams, hasNext, hasPrev),
            newPages,
            newParams
        );
    }

    private (bool hasNext, bool hasPrev) ComputeHasMorePages(List<TData> pages, List<TPageParam> pageParams)
    {
        if (pages.Count == 0)
        {
            return (false, false);
        }

        var lastInfo = new InfinitePageInfo<TData, TPageParam>(pages[^1], pages, pageParams[^1], pageParams);
        var hasNext = _options.GetNextPageParam(lastInfo).HasValue;

        var hasPrev = false;
        if (_options.GetPreviousPageParam is { } getPrev)
        {
            var firstInfo = new InfinitePageInfo<TData, TPageParam>(pages[0], pages, pageParams[0], pageParams);
            hasPrev = getPrev(firstInfo).HasValue;
        }

        return (hasNext, hasPrev);
    }
}
