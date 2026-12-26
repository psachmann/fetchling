using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using TUnit.Mocks.Logging;

namespace Fetchling.Core.Tests;

/// <summary>Handing a client data fetched elsewhere, directly or through a payload from another client.</summary>
public partial class HydrationTests
{
    private readonly TestScheduler _scheduler = new();
    private readonly List<QueryClient> _clients = [];
    private MockLogger _logger = default!;
    private QueryClient _client = default!;
    private int _fetches;

    private static readonly QueryKey _key = ["users", 1];

    public sealed record User(string Name);

    // Has nothing in common with User, and refuses JSON without its property.
    public sealed record Order
    {
        [JsonRequired]
        public int Total { get; init; }
    }

    public sealed record Node
    {
        public Node? Next { get; init; }
    }

    public sealed class Unserializable
    {
        public string Value => throw new InvalidOperationException("boom");
    }

    [JsonSerializable(typeof(User))]
    [JsonSerializable(typeof(Order))]
    [JsonSerializable(typeof(Node))]
    [JsonSerializable(typeof(Unserializable))]
    [JsonSerializable(typeof(int))]
    [JsonSerializable(typeof(string))]
    private sealed partial class TestJson : JsonSerializerContext;

    [Before(Test)]
    public void Setup()
    {
        _logger = Mock.Logger();
        _scheduler.AdvanceTo(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks);
        _client = CreateClient();
    }

    [After(Test)]
    public void Teardown() => _clients.ForEach(client => client.Dispose());

    private DateTimeOffset Now => _scheduler.Now;

    private QueryClient CreateClient(QueryClientOptions? options = null)
    {
        var client = new QueryClient(options ?? new(), _scheduler, new QueryInstrumentation(_logger));
        _clients.Add(client);
        return client;
    }

    private QueryOptions<int, User> Options(TimeSpan? staleTime = null) =>
        new()
        {
            KeyFactory = id => ["users", id],
            Fetcher = (_, _) => Task.FromResult(new User($"fetched {++_fetches}")),
            StaleTime = staleTime,
            Persist = TestJson.Default.User,
        };

    private InfiniteQueryOptions<int, User, int> InfiniteOptions() =>
        new()
        {
            KeyFactory = id => ["users", id],
            Fetcher = (_, page, _) =>
            {
                _fetches++;
                return Task.FromResult(new User($"fetched page {page}"));
            },
            InitialPageParam = 1,
            GetNextPageParam = info => info.PageParam < 4 ? PageParam<int>.Some(info.PageParam + 1) : default,
            Persist = TestJson.Default.User,
            PersistPageParam = TestJson.Default.Int32,
        };

    private static IQuery<int, TData> Start<TData>(IQuery<int, TData> query)
        where TData : class
    {
        query.State.Subscribe(_ => { });
        query.SetArgs(1);
        return query;
    }

    private static IInfiniteQuery<int, User, int> Start(IInfiniteQuery<int, User, int> query)
    {
        query.State.Subscribe(_ => { });
        query.SetArgs(1);
        return query;
    }

    private void Advance(TimeSpan by) => _scheduler.AdvanceBy(by.Ticks);

    private IEnumerable<string> Warnings =>
        _logger.Entries.Where(entry => entry.LogLevel == LogLevel.Warning).Select(entry => entry.Message);

    // ── Regular queries ──────────────────────────────────────────────────────

    [Test]
    public async Task Hydrate_BeforeQueryExists_StartsAsSuccessWithoutFetching()
    {
        _client.Hydrate(_key, new User("hydrated"), Now.AddSeconds(-1));

        var states = new List<QueryState<User>>();
        var query = _client.CreateQuery(Options());
        query.SetArgs(1);
        query.State.Subscribe(states.Add);

        using var _ = Assert.Multiple();
        await Assert.That(states.Single().IsSuccess).IsTrue();
        await Assert.That(states.Single().CurrentData).IsEqualTo(new User("hydrated"));
        await Assert.That(_fetches).IsEqualTo(0);
    }

    [Test]
    public async Task Hydrate_OtherKey_FetchesAsUsual()
    {
        _client.Hydrate(["users", 2], new User("hydrated"), Now);

        var query = Start(_client.CreateQuery(Options()));

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
    }

    [Test]
    public async Task Hydrate_SecondObserverWithinWindow_DoesNotFetch()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        Start(_client.CreateQuery(Options()));
        Advance(TimeSpan.FromSeconds(9));

        Start(_client.CreateQuery(Options()));

        await Assert.That(_fetches).IsEqualTo(0);
    }

    [Test]
    public async Task Hydrate_ObserverAfterWindow_ShowsDataAndRefetches()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        var states = new List<QueryState<User>>();
        Start(_client.CreateQuery(Options())).State.Subscribe(states.Add);
        Advance(TimeSpan.FromSeconds(10));

        Start(_client.CreateQuery(Options()));

        using var _ = Assert.Multiple();
        await Assert.That(_fetches).IsEqualTo(1);
        await Assert.That(states.Any(state => state.IsFetching && state.LastData == new User("hydrated"))).IsTrue();
    }

    [Test]
    public async Task Hydrate_StaleTimeLongerThanWindow_StaysFreshForStaleTimeSinceUpdatedAt()
    {
        _client.Hydrate(_key, new User("hydrated"), Now.AddSeconds(-30));
        Start(_client.CreateQuery(Options(TimeSpan.FromSeconds(60))));

        Advance(TimeSpan.FromSeconds(29));
        Start(_client.CreateQuery(Options(TimeSpan.FromSeconds(60))));
        var before = _fetches;
        Advance(TimeSpan.FromSeconds(1));
        Start(_client.CreateQuery(Options(TimeSpan.FromSeconds(60))));

        using var _ = Assert.Multiple();
        await Assert.That(before).IsEqualTo(0);
        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    [Arguments(-3600)]
    [Arguments(3600)]
    public async Task Hydrate_ClocksDiffer_WindowRunsOnThisClock(int skewSeconds)
    {
        _client.Hydrate(_key, new User("hydrated"), Now.AddSeconds(skewSeconds));
        Start(_client.CreateQuery(Options()));
        var atStart = _fetches;
        Advance(TimeSpan.FromSeconds(10));
        Start(_client.CreateQuery(Options()));

        using var _ = Assert.Multiple();
        await Assert.That(atStart).IsEqualTo(0);
        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    public async Task Hydrate_ZeroHydrationStaleTime_RefetchesRightAway()
    {
        var client = CreateClient(new() { HydrationStaleTime = TimeSpan.Zero });
        client.Hydrate(_key, new User("hydrated"), Now);

        Start(client.CreateQuery(Options()));

        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    public async Task Hydrate_InvalidatedWithinWindow_Fetches()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        Start(_client.CreateQuery(Options()));

        _client.Invalidate(_key);

        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    public async Task Hydrate_InvalidateStaleWithinWindow_GoesByStaleTimeOnly()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        Start(_client.CreateQuery(Options()));

        _client.InvalidateStale(_ => true);

        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    public async Task Hydrate_FailedRefetchWithinWindow_NextObserverFetches()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        var failing = Options() with { Fetcher = (_, _) => throw new InvalidOperationException($"{++_fetches}") };
        Start(_client.CreateQuery(failing)).Refetch();

        Start(_client.CreateQuery(failing));

        await Assert.That(_fetches).IsEqualTo(2);
    }

    [Test]
    public async Task Hydrate_WrittenWithinWindow_WindowEnds()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        Start(_client.CreateQuery(Options()));
        _client.SetData(_key, new User("written"));

        Start(_client.CreateQuery(Options()));

        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    public async Task Hydrate_Prefetch_DoesNotFetch()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);

        await _client.CreateQuery(Options()).PrefetchAsync(1);

        await Assert.That(_fetches).IsEqualTo(0);
    }

    [Test]
    public async Task Hydrate_InitialData_HydratedDataWins()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);

        var query = Start(_client.CreateQuery(Options() with { InitialData = new User("initial") }));

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("hydrated"));
    }

    [Test]
    public async Task Hydrate_LiveEntryNewerData_Overwrites()
    {
        var query = Start(_client.CreateQuery(Options()));
        Advance(TimeSpan.FromSeconds(5));

        _client.Hydrate(_key, new User("hydrated"), Now.AddSeconds(-1));

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("hydrated"));
        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task Hydrate_LiveEntryNotNewer_IsIgnored(int offsetSeconds)
    {
        var query = Start(_client.CreateQuery(Options()));
        var fetchedAt = Now;
        Advance(TimeSpan.FromSeconds(5));

        _client.Hydrate(_key, new User("hydrated"), fetchedAt.AddSeconds(offsetSeconds));

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
    }

    [Test]
    public async Task Hydrate_LiveEntryFetching_IsLeftAlone()
    {
        var result = new TaskCompletionSource<User>();
        var query = Start(_client.CreateQuery(Options() with { Fetcher = (_, _) => result.Task }));

        _client.Hydrate(_key, new User("hydrated"), Now);
        var during = query.CurrentState;
        result.SetResult(new User("fetched"));
        var settled = await query.Settled.FirstAsync();

        using var _ = Assert.Multiple();
        await Assert.That(during.IsFetching).IsTrue();
        await Assert.That(settled.CurrentData).IsEqualTo(new User("fetched"));
    }

    [Test]
    public async Task Hydrate_LiveEntryEqualData_KeepsInstance()
    {
        var query = Start(_client.CreateQuery(Options()));
        var original = query.CurrentState.CurrentData;
        Advance(TimeSpan.FromSeconds(1));

        _client.Hydrate(_key, new User("fetched 1"), Now);

        await Assert.That(query.CurrentState.CurrentData).IsSameReferenceAs(original);
    }

    [Test]
    public async Task Hydrate_SameKeyTwice_NewestWins()
    {
        _client.Hydrate(_key, new User("newer"), Now);
        _client.Hydrate(_key, new User("older"), Now.AddSeconds(-1));

        var query = Start(_client.CreateQuery(Options()));

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("newer"));
    }

    [Test]
    public async Task Hydrate_Unclaimed_ExpiresAfterCacheTime()
    {
        _client.Hydrate(["users", 2], new User("early"), Now);
        Advance(TimeSpan.FromMinutes(3));
        _client.Hydrate(_key, new User("late"), Now);
        Advance(TimeSpan.FromMinutes(2));

        var early = _client.CreateQuery(Options());
        early.State.Subscribe(_ => { });
        early.SetArgs(2);
        var late = _client.CreateQuery(Options());
        late.SetArgs(1);

        using var _ = Assert.Multiple();
        await Assert.That(early.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
        await Assert.That(late.CurrentState.CurrentData).IsEqualTo(new User("late"));
    }

    [Test]
    public async Task HydrationStore_ExpiredAndClaimedData_IsReleased()
    {
        using var store = new HydrationStore(_scheduler);
        var data = new HydratedValue<User>(new User("a"), Now);
        store.Add(_key, data, TimeSpan.FromSeconds(1));
        store.Add("encoded", data, TimeSpan.FromSeconds(3));
        store.Add(["other"], data, TimeSpan.MaxValue);

        var counts = new List<int> { store.Count };
        Advance(TimeSpan.FromSeconds(1));
        counts.Add(store.Count);
        Advance(TimeSpan.FromSeconds(2));
        counts.Add(store.Count);
        store.Take(["other"]);
        counts.Add(store.Count);

        await Assert.That(counts).IsEquivalentTo([3, 2, 1, 0]);
    }

    [Test]
    public async Task Hydrate_OtherDataType_WarnsAndFetches()
    {
        _client.Hydrate(_key, new Order { Total = 1 }, Now);

        var query = Start(_client.CreateQuery(Options()));

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
        await Assert.That(Warnings.Single()).Contains("users:1");
    }

    [Test]
    public async Task Hydrate_ThrowingComparer_WarnsAndFetches()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);
        var options = Options() with { InitialData = new User("initial"), DataComparer = new ThrowOnce() };

        Start(_client.CreateQuery(options));

        using var _ = Assert.Multiple();
        await Assert.That(_fetches).IsEqualTo(1);
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    private sealed class ThrowOnce : IEqualityComparer<User>
    {
        private bool _thrown;

        public bool Equals(User? x, User? y) =>
            _thrown || !(_thrown = true) ? x == y : throw new InvalidOperationException("boom");

        public int GetHashCode(User obj) => obj.GetHashCode();
    }

    [Test]
    public async Task Hydrate_StreamedQuery_WarnsAndStreams()
    {
        _client.Hydrate(_key, "hydrated", Now);

        var query = Start(
            _client.CreateStreamedQuery(
                new StreamedQueryOptions<int, string, string>
                {
                    KeyFactory = id => ["users", id],
                    Fetcher = (_, _) => AsyncEnumerable.Repeat("chunk", 1),
                    InitialValue = "",
                    Reducer = (text, chunk) => text + chunk,
                }
            )
        );
        var settled = await query.Settled.FirstAsync();

        using var _ = Assert.Multiple();
        await Assert.That(settled.CurrentData).IsEqualTo("chunk");
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task Hydrate_ConcurrentWithAttach_NeverStaysPending()
    {
        for (var i = 0; i < 500; i++)
        {
            using var client = new QueryClient(new(), _scheduler, new QueryInstrumentation(NullLogger.Instance));
            var query = client.CreateQuery(Options() with { IsEnabled = false });
            using var barrier = new Barrier(2);

            await Task.WhenAll(
                Task.Run(() =>
                {
                    barrier.SignalAndWait();
                    client.Hydrate(_key, new User("hydrated"), Now);
                }),
                Task.Run(() =>
                {
                    barrier.SignalAndWait();
                    query.SetArgs(1);
                })
            );

            await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("hydrated"));
        }
    }

    [Test]
    public async Task Hydrate_CustomClientWithoutSupport_Throws()
    {
        var custom = Mock.Of<IQueryClient>().Object;

        await Assert.That(custom.TryGetPersistence(out _)).IsFalse();
        await Assert.That(_client.TryGetPersistence(out var persistence)).IsTrue();
        await Assert.That(persistence).IsSameReferenceAs(_client);
    }

    [Test]
    public async Task Hydrate_AfterDispose_DoesNothing()
    {
        _client.Dispose();

        _client.Hydrate(_key, new User("hydrated"), Now);

        await Assert.That(_client.Dehydrate()).IsNull();
    }

    // ── Infinite queries ─────────────────────────────────────────────────────

    [Test]
    public async Task HydrateInfinite_StartsWithAllPagesAndContinuesAfterThem()
    {
        _client.HydrateInfinite(_key, [new User("a"), new User("b")], [1, 2], Now);

        var query = Start(_client.CreateInfiniteQuery(InfiniteOptions()));
        var initial = query.CurrentState;
        var fetchesAtStart = _fetches;
        query.FetchNextPage();

        using var _ = Assert.Multiple();
        await Assert.That(fetchesAtStart).IsEqualTo(0);
        await Assert.That(initial.IsSuccess).IsTrue();
        await Assert.That(initial.HasNextPage).IsTrue();
        await Assert
            .That(query.CurrentState.Pages.Select(page => page.Name))
            .IsEquivalentTo(["a", "b", "fetched page 3"]);
        await Assert.That(query.CurrentState.PageParams).IsEquivalentTo([1, 2, 3]);
    }

    [Test]
    public async Task HydrateInfinite_ObserverAfterWindow_RefetchesEveryPage()
    {
        _client.HydrateInfinite(_key, [new User("a"), new User("b")], [1, 2], Now);
        Start(_client.CreateInfiniteQuery(InfiniteOptions()));
        Advance(TimeSpan.FromSeconds(10));

        Start(_client.CreateInfiniteQuery(InfiniteOptions()));

        await Assert.That(_fetches).IsEqualTo(2);
    }

    [Test]
    public async Task HydrateInfinite_InvalidatedWithinWindow_Fetches()
    {
        _client.HydrateInfinite(_key, [new User("a")], [1], Now);
        Start(_client.CreateInfiniteQuery(InfiniteOptions()));

        _client.Invalidate(_key);

        await Assert.That(_fetches).IsEqualTo(1);
    }

    [Test]
    [Arguments(1, "hydrated")]
    [Arguments(-1, "fetched page 1")]
    public async Task HydrateInfinite_LiveEntry_TakesOnlyNewerPages(int offsetSeconds, string expected)
    {
        var query = Start(_client.CreateInfiniteQuery(InfiniteOptions()));
        var fetchedAt = Now;
        Advance(TimeSpan.FromSeconds(5));

        _client.HydrateInfinite(_key, [new User("hydrated")], [1], fetchedAt.AddSeconds(offsetSeconds));

        await Assert.That(query.CurrentState.Pages.Single().Name).IsEqualTo(expected);
    }

    [Test]
    public async Task HydrateInfinite_LiveEntryFetching_IsLeftAlone()
    {
        var result = new TaskCompletionSource<User>();
        var options = InfiniteOptions() with { Fetcher = (_, _, _) => result.Task };
        var query = Start(_client.CreateInfiniteQuery(options));

        _client.HydrateInfinite(_key, [new User("hydrated")], [1], Now);
        var during = query.CurrentState;
        result.SetResult(new User("fetched"));
        var settled = await query.Settled.FirstAsync();

        using var _ = Assert.Multiple();
        await Assert.That(during.IsFetching).IsTrue();
        await Assert.That(settled.Pages.Single().Name).IsEqualTo("fetched");
    }

    [Test]
    public async Task Hydrate_RegularDataForInfiniteQuery_WarnsAndFetches()
    {
        _client.Hydrate(_key, new User("hydrated"), Now);

        var query = Start(_client.CreateInfiniteQuery(InfiniteOptions()));

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.Pages.Single().Name).IsEqualTo("fetched page 1");
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task HydrateInfinite_PagesForRegularQuery_WarnsAndFetches()
    {
        _client.HydrateInfinite(_key, [new User("hydrated")], [1], Now);

        var query = Start(_client.CreateQuery(Options()));

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task HydrateInfinite_InvalidPages_Throws()
    {
        await Assert.That(() => _client.HydrateInfinite<User, int>(_key, [], [], Now)).Throws<ArgumentException>();
        await Assert
            .That(() => _client.HydrateInfinite(_key, [new User("a")], [1, 2], Now))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task CreateInfiniteQuery_PersistWithoutPageParam_Throws()
    {
        await Assert
            .That(() => _client.CreateInfiniteQuery(InfiniteOptions() with { PersistPageParam = null }))
            .Throws<ArgumentException>();
    }

    // ── Payloads ─────────────────────────────────────────────────────────────

    [Test]
    public async Task Payload_RoundTrip_RestoresQueriesWithoutFetching()
    {
        var server = CreateClient();
        Start(server.CreateQuery(Options()));
        var infinite = InfiniteOptions() with { KeyFactory = id => ["pages", id] };
        Start(server.CreateInfiniteQuery(infinite)).FetchNextPage();
        var payload = server.Dehydrate();
        var fetchesOnServer = _fetches;

        _client.Hydrate(payload);
        var query = Start(_client.CreateQuery(Options()));
        var pages = Start(_client.CreateInfiniteQuery(infinite));

        using var _ = Assert.Multiple();
        await Assert.That(_fetches).IsEqualTo(fetchesOnServer);
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
        await Assert
            .That(pages.CurrentState.Pages.Select(page => page.Name))
            .IsEquivalentTo(["fetched page 1", "fetched page 2"]);
        await Assert.That(pages.CurrentState.PageParams).IsEquivalentTo([1, 2]);
        await Assert.That(Warnings).IsEmpty();
    }

    [Test]
    public async Task Payload_LiveEntry_TakesNewerData()
    {
        var query = Start(_client.CreateQuery(Options()));
        Advance(TimeSpan.FromSeconds(1));
        var server = CreateClient();
        Start(server.CreateQuery(Options()));

        _client.Hydrate(server.Dehydrate());

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 2"));
    }

    [Test]
    public async Task Dehydrate_OnlyIncludesOptedInQueries()
    {
        var secret = Options() with
        {
            KeyFactory = id => ["secret", id],
            Fetcher = (_, _) => Task.FromResult(new User("password")),
            Persist = null,
        };
        Start(_client.CreateQuery(secret));
        var withoutOptIn = _client.Dehydrate();
        Start(_client.CreateQuery(Options()));

        var payload = Encoding.UTF8.GetString(_client.Dehydrate()!);

        using var _ = Assert.Multiple();
        await Assert.That(withoutOptIn).IsNull();
        await Assert.That(payload).Contains("fetched 1");
        await Assert.That(payload).DoesNotContain("secret");
        await Assert.That(payload).DoesNotContain("password");
    }

    [Test]
    public async Task Dehydrate_NothingFetched_ReturnsNull()
    {
        var initial = Options() with { InitialData = new User("initial"), IsEnabled = false };
        Start(_client.CreateQuery(initial));
        Start(
            _client.CreateQuery(
                Options() with
                {
                    KeyFactory = id => ["failed", id],
                    Fetcher = (_, _) => throw new InvalidOperationException(),
                }
            )
        );

        await Assert.That(_client.Dehydrate()).IsNull();
    }

    [Test]
    public async Task Dehydrate_UnserializableDataOrKey_SkipsQueryWithWarning()
    {
        Start(
            _client.CreateQuery(
                new QueryOptions<int, Unserializable>
                {
                    KeyFactory = id => ["bad-data", id],
                    Fetcher = (_, _) => Task.FromResult(new Unserializable()),
                    Persist = TestJson.Default.Unserializable,
                }
            )
        );
        Start(_client.CreateQuery(Options() with { KeyFactory = _ => ["bad-key", new User("part")] }));
        Start(_client.CreateQuery(Options()));

        var payload = Encoding.UTF8.GetString(_client.Dehydrate()!);

        using var _ = Assert.Multiple();
        await Assert.That(payload).DoesNotContain("bad-");
        await Assert.That(payload).Contains("users");
        await Assert.That(Warnings.Count()).IsEqualTo(2);
    }

    [Test]
    public async Task Payload_DataNestedDeeperThanReaderDefault_RoundTrips()
    {
        // The serializer allows 64 levels, to which the payload adds its own.
        var node = Enumerable.Range(0, 62).Aggregate(new Node(), (next, _) => new Node { Next = next });
        var options = new QueryOptions<int, Node>
        {
            KeyFactory = id => ["users", id],
            Fetcher = (_, _) => Task.FromResult(node),
            Persist = TestJson.Default.Node,
        };
        var server = CreateClient();
        Start(server.CreateQuery(options));

        _client.Hydrate(server.Dehydrate());
        var query = _client.CreateQuery(options with { IsEnabled = false });
        query.SetArgs(1);

        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(node);
    }

    [Test]
    [Arguments("")]
    [Arguments("not json")]
    [Arguments("[]")]
    [Arguments("{}")]
    [Arguments("""{"version":2,"queries":[]}""")]
    [Arguments("""{"version":1,"queries":[{"key":"string:5:users;int:1:1;"}]}""")]
    [Arguments(
        """{"version":1,"queries":[{"key":null,"infinite":false,"updatedAt":"2026-01-01T00:00:00Z","data":{}}]}"""
    )]
    [Arguments("""{"version":1,"queries":[{"key":"k","infinite":false,"updatedAt":"yesterday","data":{}}]}""")]
    public async Task Payload_Unreadable_WarnsAndFetches(string payload)
    {
        _client.Hydrate(Encoding.UTF8.GetBytes(payload));

        var query = Start(_client.CreateQuery(Options()));

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.CurrentData).IsEqualTo(new User("fetched 1"));
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task Payload_DataOfOtherShape_WarnsAndFetches()
    {
        var server = CreateClient();
        Start(server.CreateQuery(Options()));
        _client.Hydrate(server.Dehydrate());

        var query = Start(
            _client.CreateQuery(
                new QueryOptions<int, Order>
                {
                    KeyFactory = id => ["users", id],
                    Fetcher = (_, _) => Task.FromResult(new Order { Total = 5 }),
                    Persist = TestJson.Default.Order,
                }
            )
        );

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.CurrentData!.Total).IsEqualTo(5);
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task Payload_QueryKindDiffers_WarnsAndFetches()
    {
        var server = CreateClient();
        Start(server.CreateQuery(Options()));
        _client.Hydrate(server.Dehydrate());

        var query = Start(_client.CreateInfiniteQuery(InfiniteOptions()));

        using var _ = Assert.Multiple();
        await Assert.That(query.CurrentState.Pages.Single().Name).IsEqualTo("fetched page 1");
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }

    [Test]
    public async Task Payload_ReceivingQueryDidNotOptIn_WarnsAndFetches()
    {
        var server = CreateClient();
        Start(server.CreateQuery(Options()));
        _client.Hydrate(server.Dehydrate());

        Start(_client.CreateQuery(Options() with { Persist = null }));

        using var _ = Assert.Multiple();
        await Assert.That(_fetches).IsEqualTo(2);
        await Assert.That(Warnings.Count()).IsEqualTo(1);
    }
}
