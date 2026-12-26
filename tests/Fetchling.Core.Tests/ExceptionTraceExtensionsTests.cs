namespace Fetchling.Core.Tests;

public class ExceptionTraceExtensionsTests
{
    private readonly string _name = $"trace-{Guid.NewGuid():N}";
    private readonly InvalidOperationException _error = new("boom");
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
    public async Task UntracedException_HasNoTraceId()
    {
        var found = _error.TryGetTraceId(out var traceId);

        using var _ = Assert.Multiple();
        await Assert.That(found).IsFalse();
        await Assert.That(traceId).IsNull();
        await Assert.That(_error.GetTraceId()).IsNull();
    }

    [Test]
    public async Task SetTraceId_IsReturnedByBothAccessors()
    {
        using var activity = new Activity("op").Start();

        _error.SetTraceId(activity);
        var found = _error.TryGetTraceId(out var traceId);

        using var _ = Assert.Multiple();
        await Assert.That(found).IsTrue();
        await Assert.That(traceId).IsEqualTo(activity.TraceId.ToHexString());
        await Assert.That(_error.GetTraceId()).IsEqualTo(traceId);
    }

    [Test]
    public async Task SetTraceId_OnReusedException_LatestWins()
    {
        using var first = StartRoot();
        _error.SetTraceId(first);
        using var second = StartRoot();
        _error.SetTraceId(second);

        using var _ = Assert.Multiple();
        await Assert.That(second.TraceId).IsNotEqualTo(first.TraceId);
        await Assert.That(_error.GetTraceId()).IsEqualTo(second.TraceId.ToHexString());
    }

    [Test]
    public async Task SetTraceId_WithoutTrace_ClearsEarlierId()
    {
        using (var activity = StartRoot())
        {
            _error.SetTraceId(activity);
        }

        Activity.Current = null;
        _error.SetTraceId(null);

        await Assert.That(_error.GetTraceId()).IsNull();
    }

    [Test]
    public async Task SetTraceId_WithNonW3CActivity_HasNoTraceId()
    {
        // It would inherit the trace ID of a W3C parent, such as the test runner's own activity.
        Activity.Current = null;
        using var activity = new Activity("op").SetIdFormat(ActivityIdFormat.Hierarchical).Start();

        _error.SetTraceId(activity);

        await Assert.That(_error.GetTraceId()).IsNull();
    }

    [Test]
    public async Task Query_OnFailure_ErrorHasTraceIdOfFetchSpan()
    {
        using var query = _client.CreateQuery(
            new QueryOptions<int, string>
            {
                Name = _name,
                KeyFactory = id => QueryKey.From(_name, id),
                Fetcher = (_, _) => Task.FromException<string>(_error),
            }
        );

        await AssertTraceIdMatchesSpan(query.Failure, () => query.SetArgs(1));
    }

    [Test]
    public async Task StreamedQuery_OnFailure_ErrorHasTraceIdOfFetchSpan()
    {
        using var query = _client.CreateStreamedQuery(
            new StreamedQueryOptions<int, string, string>
            {
                Name = _name,
                KeyFactory = id => QueryKey.From(_name, id),
                Fetcher = (_, _) => FailingStream(),
                InitialValue = "",
                Reducer = (text, chunk) => text + chunk,
            }
        );

        await AssertTraceIdMatchesSpan(query.Failure, () => query.SetArgs(1));
    }

    [Test]
    public async Task InfiniteQuery_OnFailure_ErrorHasTraceIdOfFetchSpan()
    {
        using var query = _client.CreateInfiniteQuery(
            new InfiniteQueryOptions<int, string, int>
            {
                Name = _name,
                KeyFactory = id => QueryKey.From(_name, id),
                Fetcher = (_, _, _) => Task.FromException<string>(_error),
                InitialPageParam = 0,
                GetNextPageParam = info => info.PageParam + 1,
            }
        );

        await AssertTraceIdMatchesSpan(query.Failure, () => query.SetArgs(1));
    }

    [Test]
    public async Task Mutation_OnFailure_ErrorHasTraceIdOfExecuteSpan()
    {
        var callbackTraceId = new TaskCompletionSource<string?>();
        using var mutation = _client.CreateMutation(
            new MutationOptions<int, string>
            {
                Name = _name,
                Mutator = (_, _) => Task.FromException<string>(_error),
                OnFailure = error => callbackTraceId.TrySetResult(error.GetTraceId()),
            }
        );

        var traceId = await AssertTraceIdMatchesSpan(mutation.Failure, () => mutation.Execute(1));

        await Assert.That(await callbackTraceId.Task).IsEqualTo(traceId);
    }

    [Test]
    public async Task Mutation_WhenOnMutateThrows_ErrorHasTraceIdOfExecuteSpan()
    {
        using var mutation = _client.CreateMutation(
            new MutationOptions<int, string>
            {
                Name = _name,
                Mutator = (_, _) => Task.FromResult("ok"),
                OnMutate = _ => throw _error,
            }
        );

        await AssertTraceIdMatchesSpan(mutation.Failure, () => mutation.Execute(1));
    }

    // Holds whether or not a parallel test listens to the Fetchling source: its span would join this trace.
    [Test]
    public async Task Mutation_UnderAmbientActivity_ErrorHasAmbientTraceId()
    {
        using var ambient = StartRoot();
        using var mutation = _client.CreateMutation(
            new MutationOptions<int, string> { Mutator = (_, _) => Task.FromException<string>(_error) }
        );

        mutation.Execute(1);
        var error = await mutation.Failure.FirstAsync();

        await Assert.That(error.GetTraceId()).IsEqualTo(ambient.TraceId.ToHexString());
    }

    private static Activity StartRoot()
    {
        Activity.Current = null;
        return new Activity("root").Start();
    }

    private async IAsyncEnumerable<string> FailingStream()
    {
        yield return "a";
        await Task.Yield();
        throw _error;
    }

    /// <summary>
    /// Reads the trace ID inside the failure subscription, so it must be set before the state is published.
    /// </summary>
    private async Task<string?> AssertTraceIdMatchesSpan(IObservable<Exception> failure, Action start)
    {
        var span = new TaskCompletionSource<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == QueryTelemetry.SourceName,
            Sample = (ref _) => ActivitySamplingResult.AllData,
            ActivityStopped = a =>
            {
                if (
                    Equals(a.GetTagItem(QueryTelemetryTags.TagQueryName), _name)
                    || Equals(a.GetTagItem(QueryTelemetryTags.TagMutationName), _name)
                )
                {
                    span.TrySetResult(a);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);

        var published = new TaskCompletionSource<string?>();
        using var subscription = failure.Subscribe(error => published.TrySetResult(error.GetTraceId()));
        start();

        var traceId = await published.Task;
        await Assert.That(traceId).IsEqualTo((await span.Task).TraceId.ToHexString());
        return traceId;
    }
}
