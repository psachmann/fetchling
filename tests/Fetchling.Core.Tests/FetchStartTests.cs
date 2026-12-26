using TUnit.Assertions.Enums;

namespace Fetchling.Core.Tests;

/// <summary>
/// A fetch is claimed, and <c>Fetching</c> published, under the lock; the fetcher starts after its release. A
/// subscriber reacting to <c>Fetching</c> therefore acts exactly between the two.
/// </summary>
public class FetchStartTests
{
    private static readonly QueryKey _key = QueryKey.From("start", 1);

    private readonly List<string> _log = [];
    private readonly TaskCompletionSource<string> _response = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private QueryClient _client = default!;
    private int _fetches;

    [Before(Test)]
    public void Setup()
    {
        _client = new(new(), new TestScheduler(), new QueryInstrumentation(NullLogger.Instance));
    }

    [After(Test)]
    public void Teardown()
    {
        _client.Dispose();
    }

    [Test]
    public async Task Fetching_IsDeliveredBeforeTheFetcherRuns()
    {
        var query = CreateQuery();
        using var sub = query.State.Subscribe(s => _log.Add($"{s.Status}"));

        query.SetArgs(1);

        await Assert.That(_log).IsEquivalentTo(["Idle", "Fetching", "fetcher"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task InfiniteFetching_IsDeliveredBeforeTheFetcherRuns()
    {
        var query = CreateInfiniteQuery();
        using var sub = query.State.Subscribe(s => _log.Add($"{s.Status}"));

        query.SetArgs(1);

        await Assert.That(_log).IsEquivalentTo(["Idle", "Fetching", "fetcher"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Cancel_BeforeTheFetcherStarts_NeverCallsIt()
    {
        var query = CreateQuery();
        using var sub = OnFirstFetching(query, query.Cancel);

        query.SetArgs(1);

        await Assert.That(_fetches).IsEqualTo(0);
        await Assert.That(query.CurrentState.IsIdle).IsTrue();
    }

    [Test]
    public async Task InfiniteCancel_BeforeTheFetcherStarts_NeverCallsIt()
    {
        var query = CreateInfiniteQuery();
        using var sub = query.State.Where(s => s.IsFetching).Take(1).Subscribe(_ => query.Cancel());

        query.SetArgs(1);

        await Assert.That(_fetches).IsEqualTo(0);
        await Assert.That(query.CurrentState.IsIdle).IsTrue();
    }

    [Test]
    public async Task CacheWrite_BeforeTheFetcherStarts_SupersedesTheFetch()
    {
        var query = CreateQuery();
        using var sub = OnFirstFetching(query, () => _client.SetData(_key, "written"));

        query.SetArgs(1);

        await Assert.That(_fetches).IsEqualTo(0);
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo("written");
    }

    [Test]
    public async Task Refetch_BeforeTheFetcherStarts_RunsOnlyTheNewerFetch()
    {
        var query = CreateQuery();
        using var sub = OnFirstFetching(query, query.Refetch);

        query.SetArgs(1);
        _response.SetResult("data");
        var state = await query.State.FirstAsync(s => s.IsSuccess);

        await Assert.That(_fetches).IsEqualTo(1);
        await Assert.That(state.CurrentData).IsEqualTo("data");
    }

    [Test]
    public async Task Dispose_BeforeTheFetcherStarts_StillCompletesThePrefetch()
    {
        var query = CreateQuery();
        // Disabled, so that the prefetch and not this subscription starts the fetch.
        query.SetEnabled(false);
        query.SetArgs(1);
        using var sub = OnFirstFetching(query, _client.Dispose);

        await query.PrefetchAsync(1);

        await Assert.That(_fetches).IsEqualTo(0);
    }

    [Test]
    public async Task UnobservedStream_StoppedBeforeItOpens_OpensForTheNextSubscriber()
    {
        var query = _client.CreateStreamedQuery(
            new StreamedQueryOptions<int, string, string>
            {
                KeyFactory = id => QueryKey.From("start", id),
                Fetcher = (_, ct) => Stream(ct),
                InitialValue = "",
                Reducer = (text, chunk) => text + chunk,
                CancelWhenUnobservedAfter = TimeSpan.Zero,
            }
        );
        // Unsubscribes as soon as the refetch is claimed, leaving the stream unobserved before it opens again.
        using var first = query.State.Where(s => s.IsFetching).Skip(1).Take(1).Subscribe();
        query.SetArgs(1);
        var opened = _fetches;
        query.Refetch();
        var openedUnobserved = _fetches - opened;

        using var second = query.State.Subscribe();

        await Assert.That(opened).IsEqualTo(1);
        await Assert.That(openedUnobserved).IsEqualTo(0);
        await Assert.That(_fetches).IsEqualTo(2);
    }

    [Test]
    public async Task ConcurrentRefetches_AlwaysEndWithTheLastClaimedFetch()
    {
        var query = CreateQuery(_ => Task.FromResult("data"));
        query.SetArgs(1);
        using var sub = query.State.Subscribe();

        for (var round = 0; round < 200; round++)
        {
            await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(query.Refetch)));
            // Idle or Fetching for good would mean an older fetch cancelled the newest one.
            var settled = await query.State.FirstAsync(s => !s.IsFetching);
            await Assert.That(settled.IsSuccess).IsTrue();
        }
    }

    [Test]
    public async Task ConcurrentUpdaters_LoseNoWrite()
    {
        const int writers = 4;
        const int perWriter = 500;
        var query = CreateQuery();
        query.SetArgs(1);
        query.SetData("0");

        await Task.WhenAll(
            Enumerable
                .Range(0, writers)
                .Select(_ =>
                    Task.Run(() =>
                    {
                        for (var i = 0; i < perWriter; i++)
                        {
                            _client.SetData<string>(_key, data => $"{int.Parse(data) + 1}");
                        }
                    })
                )
        );

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo($"{writers * perWriter}");
    }

    [Test]
    public async Task Updater_ThatWritesTheSameEntry_StillTerminates()
    {
        var query = CreateQuery();
        query.SetArgs(1);
        query.SetData("a");

        var written = _client.SetData<string>(_key, data =>
        {
            query.SetData(data + "x");
            return "final";
        });

        await Assert.That(written).IsTrue();
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo("final");
    }

    [Test]
    public async Task Fetcher_StartedByAnotherThread_RunsInItsCallersContext()
    {
        var context = new AsyncLocal<string>();
        var seen = new List<string>();
        var isFirst = true;
        IQuery<int, string> query = default!;
        query = CreateQuery(_ =>
        {
            seen.Add(context.Value ?? "none");
            if (isFirst)
            {
                isFirst = false;
                // Refetches while this thread is still starting the first fetch, so this thread starts that one too.
                var thread = new Thread(() =>
                {
                    context.Value = "second";
                    query.Refetch();
                });
                thread.Start();
                thread.Join(TimeSpan.FromSeconds(1));
            }

            return _response.Task;
        });
        context.Value = "first";
        query.SetArgs(1);

        query.Refetch();

        await Assert.That(seen).IsEquivalentTo(["first", "second"], CollectionOrdering.Matching);
    }

    private static IDisposable OnFirstFetching(IQuery<int, string> query, Action action) =>
        query.State.Where(s => s.IsFetching).Take(1).Subscribe(_ => action());

    private async IAsyncEnumerable<string> Stream(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct
    )
    {
        _fetches++;
        yield return "a";
        await Task.Delay(Timeout.Infinite, ct);
    }

    private IQuery<int, string> CreateQuery(Func<CancellationToken, Task<string>>? fetcher = null) =>
        _client.CreateQuery(
            new QueryOptions<int, string>
            {
                KeyFactory = id => QueryKey.From("start", id),
                Fetcher = (_, ct) =>
                {
                    Interlocked.Increment(ref _fetches);
                    lock (_log)
                    {
                        _log.Add("fetcher");
                    }
                    return fetcher?.Invoke(ct) ?? _response.Task;
                },
            }
        );

    private IInfiniteQuery<int, string, int> CreateInfiniteQuery() =>
        _client.CreateInfiniteQuery(
            new InfiniteQueryOptions<int, string, int>
            {
                KeyFactory = id => QueryKey.From("start", id),
                Fetcher = (_, _, _) =>
                {
                    _fetches++;
                    _log.Add("fetcher");
                    return _response.Task;
                },
                InitialPageParam = 0,
                GetNextPageParam = info => info.PageParam + 1,
            }
        );
}
