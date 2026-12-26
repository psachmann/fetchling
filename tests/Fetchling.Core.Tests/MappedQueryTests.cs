using System.Reactive.Threading.Tasks;

namespace Fetchling.Core.Tests;

public class MappedQueryTests
{
    private sealed record Item(int Id, string Name);

    private static readonly QueryInstrumentation _instrumentation = new(NullLogger.Instance);

    private readonly TestScheduler _scheduler = new();
    private readonly List<TaskCompletionSource<List<Item>>> _fetches = [];
    private QueryClient _client = default!;
    private IQuery<int, List<Item>> _source = default!;

    [Before(Test)]
    public void Setup()
    {
        _client = new(new(), _scheduler, _instrumentation);
        _source = _client.CreateQuery(
            new QueryOptions<int, List<Item>>
            {
                KeyFactory = id => QueryKey.From("items", id),
                Fetcher = (_, _) =>
                {
                    var fetch = new TaskCompletionSource<List<Item>>();
                    _fetches.Add(fetch);
                    return fetch.Task;
                },
            }
        );
    }

    [After(Test)]
    public void Teardown()
    {
        _source.Dispose();
        _client.Dispose();
    }

    private IQuery<int, Item> ItemById(int id) => _source.Map(items => items.FirstOrDefault(item => item.Id == id));

    private static List<Item> Items(params int[] ids) => [.. ids.Select(id => new Item(id, $"item {id}"))];

    private static Task<QueryState<TData>> WaitFor<TData>(
        IQuery<int, TData> query,
        Func<QueryState<TData>, bool> predicate
    )
        where TData : class => query.State.Where(predicate).FirstAsync().ToTask();

    [Test]
    public async Task ItemInList_IsSuccessWithItem()
    {
        using var sut = ItemById(2);
        using var active = sut.State.Subscribe();

        sut.SetArgs(0);
        await Assert.That(sut.CurrentState.IsFetching).IsTrue();
        await Assert.That(sut.CurrentState.IsEmpty).IsFalse();

        _fetches[0].SetResult(Items(1, 2));
        var state = await WaitFor(sut, s => s.IsSuccess);

        await Assert.That(state.CurrentData).IsEqualTo(new Item(2, "item 2"));
        await Assert.That(state.IsEmpty).IsFalse();
        await Assert.That(sut.Key).IsEqualTo(_source.Key);
    }

    [Test]
    public async Task ItemNotInList_IsEmptySuccess_AndStaysEmptyWhileRefetching()
    {
        using var sut = ItemById(9);
        using var active = sut.State.Subscribe();

        sut.SetArgs(0);
        _fetches[0].SetResult(Items(1));
        var state = await WaitFor(sut, s => s.IsSuccess);

        await Assert.That(state.HasData).IsFalse();
        await Assert.That(state.IsEmpty).IsTrue();
        await Assert.That(_source.CurrentState.IsEmpty).IsFalse();

        sut.Refetch();

        await Assert.That(sut.CurrentState.IsFetching).IsTrue();
        await Assert.That(sut.CurrentState.IsEmpty).IsTrue();

        _fetches[1].SetResult(Items(1, 9));
        state = await WaitFor(sut, s => s.IsSuccess);

        await Assert.That(state.CurrentData?.Id).IsEqualTo(9);
        await Assert.That(state.IsEmpty).IsFalse();
    }

    [Test]
    public async Task ItemRemovedByRefetch_BecomesEmpty()
    {
        using var sut = ItemById(1);
        using var active = sut.State.Subscribe();

        sut.SetArgs(0);
        _fetches[0].SetResult(Items(1));
        await WaitFor(sut, s => s.IsSuccess);

        sut.Refetch();
        await Assert.That(sut.CurrentState.LastData?.Id).IsEqualTo(1);
        await Assert.That(sut.CurrentState.IsEmpty).IsFalse();

        _fetches[1].SetResult(Items(2));
        var state = await WaitFor(sut, s => s.IsSuccess);

        await Assert.That(state.IsEmpty).IsTrue();
    }

    [Test]
    public async Task FailedFetch_PassesErrorThrough()
    {
        var error = new InvalidOperationException("boom");
        using var sut = ItemById(1);
        using var active = sut.State.Subscribe();

        sut.SetArgs(0);
        _fetches[0].SetException(error);
        var state = await WaitFor(sut, s => s.IsFailure);

        await Assert.That(state.Error).IsSameReferenceAs(error);
        await Assert.That(await sut.Failure.FirstAsync()).IsSameReferenceAs(error);
    }

    [Test]
    public async Task ThrowingSelector_IsFailure_AndRecoversWithNextResult()
    {
        using var sut = _source.Map(items => items.Single());
        using var active = sut.State.Subscribe();

        sut.SetArgs(0);
        _source.SetData(Items(1, 2));

        await Assert.That(sut.CurrentState.IsFailure).IsTrue();
        await Assert.That(sut.CurrentState.Error).IsTypeOf<InvalidOperationException>();
        await Assert.That(_source.CurrentState.IsSuccess).IsTrue();

        var recovered = WaitFor(sut, s => s.IsSuccess);
        _source.SetData(Items(3));
        var state = await recovered;

        await Assert.That(state.CurrentData?.Id).IsEqualTo(3);
        await Assert.That(state.LastData).IsNull();
        await Assert.That(state.IsEmpty).IsFalse();
    }

    [Test]
    public async Task ViewsOfOneQuery_ShareOneFetch()
    {
        using var first = ItemById(1);
        using var second = ItemById(2);
        using var firstActive = first.State.Subscribe();
        using var secondActive = second.State.Subscribe();

        _source.SetArgs(0);
        _fetches[0].SetResult(Items(1, 2));

        await Assert.That((await WaitFor(first, s => s.IsSuccess)).CurrentData?.Id).IsEqualTo(1);
        await Assert.That((await WaitFor(second, s => s.IsSuccess)).CurrentData?.Id).IsEqualTo(2);
        await Assert.That(_fetches.Count).IsEqualTo(1);
    }

    [Test]
    public async Task UnrelatedListChange_DoesNotReEmit()
    {
        using var sut = ItemById(1);
        sut.SetArgs(0);
        _source.SetData(Items(1));
        _source.SetData(Items(1, 2));
        var states = new List<QueryState<Item>>();
        using var active = sut.State.Subscribe(states.Add);

        _source.SetData(Items(1, 2, 3));

        await Assert.That(states.Count).IsEqualTo(1);
    }

    [Test]
    public async Task Success_SkipsNull_AndEmitsAgainWhenItemReturns()
    {
        using var sut = ItemById(1);
        var items = new List<Item>();
        var settledEmpty = 0;
        using var success = sut.Success.Subscribe(items.Add);
        using var settled = sut.Settled.Where(s => s.IsEmpty).Subscribe(_ => settledEmpty++);

        sut.SetArgs(0);
        _source.SetData(Items(1));
        _source.SetData(Items(2));
        _source.SetData(Items(1));

        await Assert.That(items.Select(item => item.Id).ToArray()).IsEquivalentTo([1, 1]);
        await Assert.That(settledEmpty).IsEqualTo(1);
    }

    [Test]
    public async Task Map_CanBeChained()
    {
        using var found = ItemById(1).Map(item => item.Name);
        using var missing = ItemById(9).Map(item => item.Name);

        _source.SetArgs(0);
        _source.SetData(Items(1));

        await Assert.That(found.CurrentState.CurrentData).IsEqualTo("item 1");
        await Assert.That(missing.CurrentState.IsSuccess).IsTrue();
        await Assert.That(missing.CurrentState.IsEmpty).IsTrue();
    }

    [Test]
    public async Task StreamingState_IsNotEmptyUntilTheStreamCompletes()
    {
        static Item? Find(List<Item> items) => items.FirstOrDefault(item => item.Id == 9);

        var streaming = QueryState<List<Item>>.CreateStreaming(Items(1)).Map(Find);
        var completed = QueryState<List<Item>>.CreateSuccess(Items(1)).Map(Find);
        var restarted = QueryState<List<Item>>.CreateStreaming(Items(1), Items(1, 2)).Map(Find);

        await Assert.That(streaming.IsStreaming).IsTrue();
        await Assert.That(streaming.IsEmpty).IsFalse();
        await Assert.That(completed.IsEmpty).IsTrue();
        await Assert.That(restarted.IsEmpty).IsTrue();
    }

    [Test]
    public async Task ReplayedState_KeepsItsIdentity()
    {
        using var sut = ItemById(1);
        sut.SetArgs(0);
        _source.SetData(Items(1));

        var replayed = await sut.State.FirstAsync();

        await Assert.That(replayed).IsSameReferenceAs(sut.CurrentState);
    }

    [Test]
    public async Task SetData_Throws()
    {
        using var sut = ItemById(1);

        await Assert.That(() => sut.SetData(new Item(1, "new"))).Throws<NotSupportedException>();
    }

    [Test]
    public async Task Dispose_EndsOnlyTheView()
    {
        var sut = ItemById(1);
        var completed = 0;
        var sourceCompleted = false;
        using var active = sut.State.Subscribe(_ => { }, () => completed++);
        using var sourceActive = _source.State.Subscribe(_ => { }, () => sourceCompleted = true);
        _source.SetArgs(0);

        sut.Dispose();
        sut.Dispose();
        using var late = sut.State.Subscribe(_ => { }, () => completed++);
        _source.SetData(Items(1));

        await Assert.That(completed).IsEqualTo(2);
        await Assert.That(sourceCompleted).IsFalse();
        await Assert.That(_source.CurrentState.CurrentData?.Count).IsEqualTo(1);
    }
}
