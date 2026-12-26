namespace Fetchling.Core.Tests;

/// <summary>
/// Subscribers must be called while no internal lock is held: one that waits for another thread, directly or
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
