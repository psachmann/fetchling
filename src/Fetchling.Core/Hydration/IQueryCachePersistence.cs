namespace Fetchling.Core.Hydration;

/// <summary>
/// Moves the cached data of a query client to another one as a serialized payload, for example from a server
/// prerender to the browser. Obtain one with <see cref="QueryClientPersistenceExtensions.TryGetPersistence"/>.
/// To hand over data you already hold as objects, use <see cref="IQueryClient.Hydrate"/> instead.
/// </summary>
public interface IQueryCachePersistence
{
    /// <summary>
    /// Serializes every query that opted in through <see cref="QueryOptions{TArgs,TData}.Persist"/> (or its
    /// infinite counterpart) and currently holds successfully fetched data.
    /// </summary>
    /// <remarks>
    /// A query is left out, with a logged warning, when its data can't be serialized or its key contains a part
    /// other than a string, number, <see cref="bool"/>, <see cref="char"/>, <see cref="Guid"/>, enum or
    /// date/time value.
    /// </remarks>
    /// <returns>An opaque payload for <see cref="Hydrate"/>, or <c>null</c> when there is nothing to persist.</returns>
    public byte[]? Dehydrate();

    /// <summary>
    /// Restores a payload created by <see cref="Dehydrate"/>. Each query picks up its data when it is first used
    /// and must set <see cref="QueryOptions{TArgs,TData}.Persist"/> too. Otherwise behaves like
    /// <see cref="IQueryClient.Hydrate"/>. A payload that can't be read is ignored with a logged warning.
    /// </summary>
    public void Hydrate(ReadOnlyMemory<byte> payload);
}
