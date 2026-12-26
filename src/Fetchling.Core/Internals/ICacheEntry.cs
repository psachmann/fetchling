namespace Fetchling.Core.Internals;

/// <summary>
/// A query that can be stored in the <see cref="QueryCache"/>. Extends the public inspection surface with
/// disposal and the signals the cache uses to publish snapshots and drive eviction. Implemented by the
/// cached entries themselves (<see cref="Query{TArgs,TData}"/>, <see cref="InfiniteQuery{TArgs,TData,TPageParam}"/>) —
/// not by the observers handed back to callers.
/// </summary>
internal interface ICacheEntry : IQueryCacheEntry, IDisposable
{
    /// <summary>Fires on every state transition; the cache re-publishes its snapshot in response.</summary>
    public IObservable<Unit> StateChanged { get; }

    /// <summary>Fires when the last active <c>State</c> subscriber disposes.</summary>
    public IObservable<Unit> Unsubscribed { get; }

    /// <summary>Fires when the first <c>State</c> subscriber attaches after having none.</summary>
    public IObservable<Unit> Subscribed { get; }

    /// <summary>
    /// Invalidates the entry only if its data is older than its <c>StaleTime</c> (or it was already
    /// invalidated) — what <see cref="IQueryClient.InvalidateStale"/> does for each matching entry.
    /// </summary>
    public void InvalidateIfStale();

    /// <summary>
    /// Takes over data fetched elsewhere, unless the entry is fetching or already holds data as recent. Data that
    /// doesn't fit the entry is dropped with a logged warning, never thrown: hydration only saves a fetch, so it
    /// must not break a query that works without it.
    /// </summary>
    public void Hydrate(HydrationData hydration);

    /// <summary>
    /// Serializes the entry's data, or returns <c>null</c> when it didn't opt in or has no successfully fetched
    /// data. Throws what the serializer throws.
    /// </summary>
    public DehydratedEntry? Dehydrate();
}
