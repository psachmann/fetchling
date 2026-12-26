using System.Collections.Concurrent;

namespace Fetchling.Core.Tests;

/// <summary>
/// Subscribers, fetchers and other user delegates must be called while no internal lock is held: one that waits for another thread, directly or
/// through an Rx operator's own lock, would otherwise deadlock as soon as that thread uses the same query.
/// Each test makes that deterministic by having the subscriber wait for the other thread.
/// </summary>
public class SubscriberLockingTests
{
    private static readonly TimeSpan _limit = TimeSpan.FromSeconds(1);

    private readonly TaskCompletionSource<string> _response = new();
    private QueryClient _client = default!;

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
    [Arguments("subscribe")]
    [Arguments("refetch")]
    [Arguments("set-data")]
    [Arguments("invalidate")]
    public async Task Query_WhilePublishing_CanBeUsedFromAnotherThread(string operation)
    {
        var query = CreateQuery();
        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = query
            .State.Where(s => s.IsSuccess)
            .Take(1)
            .Subscribe(_ => completed.TrySetResult(CompletesOnAnotherThread(() => Use(query, operation))));

        query.SetArgs(1);
        CompleteResponse();

        await Assert.That(await completed.Task).IsTrue();
    }

    [Test]
    [Arguments("subscribe")]
    [Arguments("refetch")]
    [Arguments("set-data")]
    [Arguments("invalidate")]
    public async Task Query_WhileReplayingToNewSubscriber_CanBeUsedFromAnotherThread(string operation)
    {
        var query = CreateQuery();
        query.SetArgs(1);
        query.SetData("cached");
        var completed = false;

        using var sub = query
            .State.Take(1)
            .Subscribe(_ => completed = CompletesOnAnotherThread(() => Use(query, operation)));

        await Assert.That(completed).IsTrue();
    }

    [Test]
    public async Task InfiniteQuery_WhilePublishing_CanBeUsedFromAnotherThread()
    {
        var query = CreateInfiniteQuery();
        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = query
            .State.Where(s => s.IsSuccess)
            .Take(1)
            .Subscribe(_ => completed.TrySetResult(CompletesOnAnotherThread(() => query.State.Subscribe().Dispose())));

        query.SetArgs(1);
        CompleteResponse();

        await Assert.That(await completed.Task).IsTrue();
    }

    [Test]
    public async Task InfiniteQuery_WhileReplayingToNewSubscriber_CanBeUsedFromAnotherThread()
    {
        var query = CreateInfiniteQuery();
        query.SetArgs(1);
        var completed = false;

        using var sub = query
            .State.Take(1)
            .Subscribe(_ => completed = CompletesOnAnotherThread(() => query.State.Subscribe().Dispose()));

        await Assert.That(completed).IsTrue();
    }

    [Test]
    public async Task Mutation_WhilePublishing_CanBeUsedFromAnotherThread()
    {
        var mutation = CreateMutation();
        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = mutation.Success.Take(1).Subscribe(_ => completed.TrySetResult(ExecuteElsewhere(mutation)));

        mutation.Execute(1);
        CompleteResponse();

        await Assert.That(await completed.Task).IsTrue();
    }

    [Test]
    public async Task Mutation_WhileReplayingToNewSubscriber_CanBeUsedFromAnotherThread()
    {
        var mutation = CreateMutation();
        var completed = false;

        using var sub = mutation.State.Take(1).Subscribe(_ => completed = ExecuteElsewhere(mutation));

        await Assert.That(completed).IsTrue();
    }

    [Test]
    [Arguments("subscribe")]
    [Arguments("refetch")]
    [Arguments("set-data")]
    [Arguments("invalidate")]
    public async Task Query_InSynchronousPartOfFetcher_CanBeUsedFromAnotherThread(string operation)
    {
        var results = new ConcurrentQueue<bool>();
        IQuery<int, string> query = default!;
        query = _client.CreateQuery(
            new QueryOptions<int, string>
            {
                KeyFactory = id => QueryKey.From("q", id),
                Fetcher = (_, _) =>
                {
                    if (results.IsEmpty)
                    {
                        results.Enqueue(CompletesOnAnotherThread(() => Use(query, operation)));
                    }

                    return _response.Task;
                },
            }
        );
        query.SetArgs(1);

        query.Refetch();

        await Assert.That(results.First()).IsTrue();
    }

    [Test]
    public async Task InfiniteQuery_InSynchronousPartOfFetcher_CanBeUsedFromAnotherThread()
    {
        var completed = new List<bool>();
        IInfiniteQuery<int, string, int> query = default!;
        query = _client.CreateInfiniteQuery(
            new InfiniteQueryOptions<int, string, int>
            {
                KeyFactory = id => QueryKey.From("i", id),
                Fetcher = (_, _, _) =>
                {
                    completed.Add(CompletesOnAnotherThread(() => query.State.Subscribe().Dispose()));
                    return _response.Task;
                },
                InitialPageParam = 0,
                GetNextPageParam = info => info.PageParam + 1,
            }
        );
        query.SetArgs(1);

        query.Refetch();

        await Assert.That(completed[0]).IsTrue();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task InfiniteQuery_InPageParamDelegate_CanBeUsedFromAnotherThread(bool next)
    {
        var completed = new List<bool>();
        var armed = false;
        IInfiniteQuery<int, string, int> query = default!;
        PageParam<int> GetParam(InfinitePageInfo<string, int> info)
        {
            if (armed)
            {
                completed.Add(CompletesOnAnotherThread(() => query.State.Subscribe().Dispose()));
            }

            return info.PageParam + 1;
        }
        query = _client.CreateInfiniteQuery(
            new InfiniteQueryOptions<int, string, int>
            {
                KeyFactory = id => QueryKey.From("i", id),
                Fetcher = (_, _, _) => _response.Task,
                InitialPageParam = 0,
                InitialData = "first",
                GetNextPageParam = GetParam,
                GetPreviousPageParam = GetParam,
            }
        );
        query.SetArgs(1);
        armed = true;

        if (next)
        {
            query.FetchNextPage();
        }
        else
        {
            query.FetchPreviousPage();
        }

        await Assert.That(completed[0]).IsTrue();
    }

    [Test]
    public async Task SetDataUpdater_CanUseTheQueryFromAnotherThread()
    {
        var query = CreateQuery();
        query.SetArgs(1);
        query.SetData("old");
        var completed = false;

        _client.SetData<string>(QueryKey.From("q", 1), data =>
        {
            completed = CompletesOnAnotherThread(() => query.State.Subscribe().Dispose());
            return data + "+";
        });

        await Assert.That(completed).IsTrue();
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo("old+");
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CacheEntriesSubscriber_CanUseTheCacheFromAnotherThread(bool onReplay)
    {
        _client.TryGetInspector(out var inspector);
        var other = CreateQuery();
        var query = CreateQuery();
        var completed = new List<bool>();
        var armed = onReplay;

        using var sub = inspector!.Entries.Subscribe(_ =>
        {
            if (armed && completed.Count == 0)
            {
                completed.Add(CompletesOnAnotherThread(() => other.SetArgs(2)));
            }
        });
        armed = true;
        query.SetArgs(1);

        await Assert.That(completed).IsEquivalentTo([true]);
    }

    private static bool ExecuteElsewhere(IMutation<int, string> mutation) =>
        CompletesOnAnotherThread(() => mutation.Execute(2));

    private IQuery<int, string> CreateQuery() =>
        _client.CreateQuery(
            new QueryOptions<int, string>
            {
                KeyFactory = id => QueryKey.From("q", id),
                Fetcher = (_, _) => _response.Task,
            }
        );

    private IInfiniteQuery<int, string, int> CreateInfiniteQuery() =>
        _client.CreateInfiniteQuery(
            new InfiniteQueryOptions<int, string, int>
            {
                KeyFactory = id => QueryKey.From("i", id),
                Fetcher = (_, _, _) => _response.Task,
                InitialPageParam = 0,
                GetNextPageParam = info => info.PageParam + 1,
            }
        );

    private IMutation<int, string> CreateMutation() =>
        _client.CreateMutation(new MutationOptions<int, string> { Mutator = (_, _) => _response.Task });

    // On its own thread, so a deadlock blocks that thread instead of the test, whose assertion then fails.
    private void CompleteResponse() => StartThread(() => _response.SetResult("data"));

    private static void Use(IQuery<int, string> query, string operation)
    {
        switch (operation)
        {
            case "subscribe":
                query.State.Subscribe().Dispose();
                break;
            case "refetch":
                query.Refetch();
                break;
            case "set-data":
                query.SetData("other");
                break;
            case "invalidate":
                query.Invalidate();
                break;
        }
    }

    private static bool CompletesOnAnotherThread(Action action) => StartThread(action).Join(_limit);

    private static Thread StartThread(Action action)
    {
        var thread = new Thread(() => action()) { IsBackground = true };
        thread.Start();
        return thread;
    }
}
