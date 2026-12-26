using System.Text.Json;

namespace Fetchling.Core.Internals;

/// <summary>Data handed to the client for a key, waiting for the query that can take it.</summary>
/// <param name="UpdatedAt">When the data was fetched, on the clock of whoever fetched it.</param>
internal abstract record HydrationData(DateTimeOffset UpdatedAt);

internal sealed record HydratedValue<TData>(TData Data, DateTimeOffset UpdatedAt) : HydrationData(UpdatedAt)
    where TData : class;

internal sealed record HydratedPages<TData, TPageParam>(
    IReadOnlyList<TData> Pages,
    IReadOnlyList<TPageParam> PageParams,
    DateTimeOffset UpdatedAt
) : HydrationData(UpdatedAt)
    where TData : class;

/// <summary>
/// Data from a payload. It stays JSON until a query claims it, because only the query's options know its type.
/// </summary>
internal sealed record SerializedHydration(bool IsInfinite, JsonElement Data, DateTimeOffset UpdatedAt)
    : HydrationData(UpdatedAt);

/// <summary>One cache entry serialized for a payload.</summary>
internal sealed record DehydratedEntry(bool IsInfinite, byte[] Data, DateTimeOffset UpdatedAt);
