using System.Runtime.CompilerServices;

namespace Fetchling.Core.Internals;

/// <summary>
/// A view of another query whose states are projected through a selector. Holds no cache entry and no
/// subscription of its own. See <see cref="QueryExtensions.Map{TArgs, TData, TResult}"/>.
/// </summary>
internal sealed class MappedQuery<TArgs, TData, TResult>(IQuery<TArgs, TData> source, Func<TData, TResult?> selector)
    : IQuery<TArgs, TResult>
    where TData : class
    where TResult : class
{
    // Maps each source state once, so a replayed state keeps its identity: UiStateBinding dedups by reference.
    private readonly ConditionalWeakTable<QueryState<TData>, QueryState<TResult>> _mappedStates = [];

    // An AsyncSubject also ends subscriptions made after disposal.
    private readonly AsyncSubject<Unit> _disposed = new();

    public QueryKey Key => source.Key;

    public TimeSpan CacheTime => source.CacheTime;

    public QueryState<TResult> CurrentState => MapState(source.CurrentState);

    public IObservable<QueryState<TResult>> State =>
        source.State.Select(MapState).DistinctUntilChanged().TakeUntil(_disposed);

    // Distinct before dropping nulls, so an item that disappears and comes back unchanged is emitted again.
    public IObservable<TResult> Success =>
        State
            .Where(state => state.IsSuccess && !state.IsStreaming)
            .Select(state => state.CurrentData)
            .DistinctUntilChanged()
            .Where(data => data is not null)
            .Select(data => data!);

    public IObservable<Exception> Failure => State.Where(state => state.IsFailure).Select(state => state.Error!);

    public IObservable<QueryState<TResult>> Settled =>
        State.Where(state => (state.IsSuccess && !state.IsStreaming) || state.IsFailure);

    public IObservable<TNext> Select<TNext>(Func<TResult, TNext> selector, IEqualityComparer<TNext>? comparer = null) =>
        Success.Select(selector).DistinctUntilChanged(comparer ?? EqualityComparer<TNext>.Default);

    public void SetArgs(TArgs args) => source.SetArgs(args);

    public void SetData(TResult data) =>
        throw new NotSupportedException(
            "A query created with Map is a read-only view. Call SetData on the query it was derived from."
        );

    public void SetEnabled(bool enabled) => source.SetEnabled(enabled);

    public void Refetch() => source.Refetch();

    public void Cancel() => source.Cancel();

    public void Invalidate() => source.Invalidate();

    public void Detach() => source.Detach();

    public Task PrefetchAsync(TArgs args, CancellationToken cancellationToken = default) =>
        source.PrefetchAsync(args, cancellationToken);

    public void Dispose()
    {
        _disposed.OnNext(Unit.Default);
        _disposed.OnCompleted();
    }

    private QueryState<TResult> MapState(QueryState<TData> state) =>
        _mappedStates.GetValue(state, key => key.Map(selector));
}
