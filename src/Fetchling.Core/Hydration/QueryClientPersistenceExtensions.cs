using System.Diagnostics.CodeAnalysis;
using Fetchling.Core.Hydration;

namespace Fetchling.Core;

/// <summary>Extension methods for persisting the cache of an <see cref="IQueryClient"/>.</summary>
public static class QueryClientPersistenceExtensions
{
    /// <summary>
    /// Gets the cache persistence of <paramref name="client"/>. Clients created by
    /// <see cref="QueryClientFactory"/> or <c>AddFetchling()</c> always support it; a custom
    /// <see cref="IQueryClient"/> implementation (or a mock) supports it only if it also implements
    /// <see cref="IQueryCachePersistence"/>.
    /// </summary>
    /// <param name="client">The client whose cache to persist or restore.</param>
    /// <param name="persistence">When this method returns <c>true</c>, the client's cache persistence.</param>
    /// <returns><c>true</c> when <paramref name="client"/> supports persistence; otherwise <c>false</c>.</returns>
    public static bool TryGetPersistence(
        this IQueryClient client,
        [NotNullWhen(true)] out IQueryCachePersistence? persistence
    )
    {
        ArgumentNullException.ThrowIfNull(client);

        persistence = client as IQueryCachePersistence;
        return persistence is not null;
    }
}
