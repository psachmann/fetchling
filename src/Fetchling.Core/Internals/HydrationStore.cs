namespace Fetchling.Core.Internals;

/// <summary>
/// Holds hydrated data until a query for its key is created. Data nobody claims is dropped after its lifetime, so
/// it doesn't pile up in a client that lives as long as the app.
/// </summary>
internal sealed class HydrationStore(IScheduler scheduler) : IDisposable
{
    private readonly record struct Pending(HydrationData Data, DateTimeOffset ExpiresAt);

    // Data from a payload is held by encoded key, as the original key can't be restored from it.
    private readonly Dictionary<QueryKey, Pending> _byKey = [];
    private readonly Dictionary<string, Pending> _byEncodedKey = [];
    private readonly Lock _lock = new();
    private IDisposable? _sweep;
    private bool _disposed;

    public int Count
    {
        get
        {
            lock (_lock)
            {
                return _byKey.Count + _byEncodedKey.Count;
            }
        }
    }

    public void Add(QueryKey key, HydrationData data, TimeSpan lifetime) => Add(_byKey, key, data, lifetime);

    public void Add(string encodedKey, HydrationData data, TimeSpan lifetime) =>
        Add(_byEncodedKey, encodedKey, data, lifetime);

    /// <summary>Removes and returns the newest data for <paramref name="key"/>, or <c>null</c> if there is none.</summary>
    public HydrationData? Take(QueryKey key)
    {
        lock (_lock)
        {
            _byKey.Remove(key, out var typed);

            if (
                _byEncodedKey.Count == 0
                || !QueryKeyEncoder.TryEncode(key, out var encoded)
                || !_byEncodedKey.Remove(encoded, out var serialized)
            )
            {
                return typed.Data;
            }

            return typed.Data is { } data && data.UpdatedAt >= serialized.Data.UpdatedAt ? data : serialized.Data;
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _disposed = true;
            _sweep?.Dispose();
            _byKey.Clear();
            _byEncodedKey.Clear();
        }
    }

    private void Add<TKey>(Dictionary<TKey, Pending> entries, TKey key, HydrationData data, TimeSpan lifetime)
        where TKey : notnull
    {
        lock (_lock)
        {
            if (_disposed || (entries.TryGetValue(key, out var existing) && existing.Data.UpdatedAt > data.UpdatedAt))
            {
                return;
            }

            var now = scheduler.Now;
            entries[key] = new(
                data,
                lifetime < DateTimeOffset.MaxValue - now ? now + lifetime : DateTimeOffset.MaxValue
            );

            if (_sweep is null)
            {
                ScheduleSweep(lifetime);
            }
        }
    }

    private void Sweep()
    {
        lock (_lock)
        {
            _sweep = null;

            if (_disposed)
            {
                return;
            }

            var now = scheduler.Now;
            var next = DateTimeOffset.MaxValue;
            RemoveExpired(_byKey);
            RemoveExpired(_byEncodedKey);

            if (_byKey.Count + _byEncodedKey.Count > 0)
            {
                ScheduleSweep(next - now);
            }

            void RemoveExpired<TKey>(Dictionary<TKey, Pending> entries)
                where TKey : notnull
            {
                foreach (var (key, pending) in entries)
                {
                    if (pending.ExpiresAt <= now)
                    {
                        entries.Remove(key);
                    }
                    else if (pending.ExpiresAt < next)
                    {
                        next = pending.ExpiresAt;
                    }
                }
            }
        }
    }

    /// <summary>Called under the lock.</summary>
    private void ScheduleSweep(TimeSpan delay)
    {
        try
        {
            _sweep = scheduler.Schedule(delay, Sweep);
        }
        catch (ArgumentOutOfRangeException)
        {
            // Longer than the scheduler's timer can represent: treated as "never", like the CacheTime of an entry.
        }
    }
}
