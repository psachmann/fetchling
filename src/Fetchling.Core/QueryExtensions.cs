namespace Fetchling.Core;

/// <summary>
/// Extension methods for <see cref="IQuery{TArgs, TData}"/>.
/// </summary>
public static class QueryExtensions
{
    /// <summary>
    /// Returns a view of <paramref name="query"/> whose data is the result of <paramref name="selector"/>, for example
    /// a single item out of a list. The view shares the cache entry and fetches of <paramref name="query"/>, and
    /// carries its loading and failure states, so it can be used wherever a query is expected.
    /// <para>
    /// When the selector returns <c>null</c>, the state is a success with <see cref="QueryState{TData}.IsEmpty"/> set.
    /// <see cref="IQuery{TArgs, TData}.Success"/> skips such results; observe
    /// <see cref="IQuery{TArgs, TData}.State"/> or <see cref="IQuery{TArgs, TData}.Settled"/> to see them.
    /// When the selector throws, the state is a failure carrying that exception.
    /// </para>
    /// <para>
    /// All control members, such as <see cref="IQuery{TArgs, TData}.SetArgs"/>,
    /// <see cref="IQuery{TArgs, TData}.SetEnabled"/> and <see cref="IQuery.Refetch"/>, act on
    /// <paramref name="query"/> itself. The exceptions are <see cref="IQuery{TArgs, TData}.SetData"/>, which throws
    /// <see cref="NotSupportedException"/>, and <see cref="IDisposable.Dispose"/>, which ends only the streams of the view.
    /// </para>
    /// </summary>
    /// <typeparam name="TArgs">The type of the parameters passed to the fetcher.</typeparam>
    /// <typeparam name="TData">The type of the data returned by <paramref name="query"/>.</typeparam>
    /// <typeparam name="TResult">The type produced by the selector. Constrained to reference types.</typeparam>
    /// <param name="query">The query to derive from. The caller remains responsible for disposing it.</param>
    /// <param name="selector">
    /// A pure transform from the query's data to the derived data, or <c>null</c> when there is none.
    /// </param>
    public static IQuery<TArgs, TResult> Map<TArgs, TData, TResult>(
        this IQuery<TArgs, TData> query,
        Func<TData, TResult?> selector
    )
        where TData : class
        where TResult : class
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(selector);

        return new MappedQuery<TArgs, TData, TResult>(query, selector);
    }
}
