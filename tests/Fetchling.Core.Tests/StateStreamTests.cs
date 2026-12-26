using TUnit.Assertions.Enums;

namespace Fetchling.Core.Tests;

public class StateStreamTests
{
    [Test]
    public async Task Subscribe_ReplaysCurrentValueSynchronously_ThenLaterOnes()
    {
        using var sut = new StateStream<int>(1);
        sut.OnNext(2);
        var received = new List<int>();

        using var sub = sut.Subscribe(received.Add);
        var replayed = received.ToArray();
        sut.OnNext(3);

        await Assert.That(replayed).IsEquivalentTo([2]);
        await Assert.That(received).IsEquivalentTo([2, 3], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Publish_InsideNestedScopes_IsDeliveredWhenTheOutermostEnds()
    {
        using var sut = new StateStream<int>(0);
        var received = new List<int>();
        using var sub = sut.Skip(1).Subscribe(received.Add);
        int whileHeld;

        using (sut.Enter())
        {
            using (sut.Enter())
            {
                sut.Publish(1);
            }

            whileHeld = received.Count;
        }

        await Assert.That(whileHeld).IsEqualTo(0);
        await Assert.That(sut.Value).IsEqualTo(1);
        await Assert.That(received).IsEquivalentTo([1]);
    }

    [Test]
    public async Task Defer_RunsAfterDelivery_InOrder_AndNeverNested()
    {
        using var sut = new StateStream<int>(0);
        var log = new List<string>();
        using var sub = sut.Skip(1).Subscribe(value => log.Add($"value {value}"));

        using (sut.Enter())
        {
            sut.Defer(() =>
            {
                log.Add("first begins");
                using (sut.Enter())
                {
                    sut.Defer(() => log.Add("second"));
                    sut.Publish(2);
                }
                log.Add("first ends");
            });
            sut.Publish(1);
        }

        await Assert
            .That(log)
            .IsEquivalentTo(
                ["value 1", "first begins", "value 2", "first ends", "second"],
                CollectionOrdering.Matching
            );
    }

    [Test]
    public async Task OnNext_FromAnObserver_ReachesEveryObserverInOrder()
    {
        using var sut = new StateStream<int>(0);
        var first = new List<int>();
        var second = new List<int>();
        using var firstSub = sut.Subscribe(value =>
        {
            first.Add(value);
            if (value == 1)
            {
                sut.OnNext(2);
            }
        });
        using var secondSub = sut.Subscribe(second.Add);

        sut.OnNext(1);

        await Assert.That(first).IsEquivalentTo([0, 1, 2], CollectionOrdering.Matching);
        await Assert.That(second).IsEquivalentTo([0, 1, 2], CollectionOrdering.Matching);
    }

    [Test]
    public async Task OnNext_FromManyThreads_DeliversTheSameOrderToAllObserversOneAtATime()
    {
        const int threads = 4;
        const int perThread = 2_000;
        using var sut = new StateStream<int>(-1);
        var received = new[] { new List<int>(), new List<int>() };
        var active = new int[2];
        var overlapped = false;
        var subs = received
            .Select(
                (list, i) =>
                    sut.Subscribe(value =>
                    {
                        overlapped |= Interlocked.Increment(ref active[i]) != 1;
                        list.Add(value);
                        Interlocked.Decrement(ref active[i]);
                    })
            )
            .ToList();

        await Task.WhenAll(
            Enumerable
                .Range(0, threads)
                .Select(t =>
                    Task.Run(() =>
                    {
                        for (var i = 0; i < perThread; i++)
                        {
                            sut.OnNext((t * perThread) + i);
                        }
                    })
                )
        );
        // Each value is delivered either by its publisher or by a publisher still running, so all are in by now.
        using var _ = Assert.Multiple();
        await Assert.That(overlapped).IsFalse();
        await Assert.That(received[0].Count).IsEqualTo((threads * perThread) + 1);
        await Assert.That(received[0].SequenceEqual(received[1])).IsTrue();
        await Assert.That(received[0][^1]).IsEqualTo(sut.Value);
        subs.ForEach(sub => sub.Dispose());
    }

    [Test]
    public async Task ThrowingObserver_SurfacesError_AfterTheOthersWereServed()
    {
        using var sut = new StateStream<int>(0);
        using var throwing = sut.Skip(1).Subscribe(_ => throw new InvalidOperationException("boom"));
        var received = new List<int>();
        using var sub = sut.Subscribe(received.Add);

        await Assert.That(() => sut.OnNext(1)).Throws<InvalidOperationException>();
        await Assert.That(received).IsEquivalentTo([0, 1], CollectionOrdering.Matching);
    }

    [Test]
    public async Task DisposedSubscription_ReceivesNothingMore_EvenIfQueued()
    {
        using var sut = new StateStream<int>(0);
        var received = new List<int>();
        var sub = sut.Subscribe(received.Add);

        using (sut.Enter())
        {
            sut.Publish(1);
            sub.Dispose();
        }

        await Assert.That(received).IsEquivalentTo([0]);
    }

    // Other tests assert process-wide that no ObjectDisposedException is thrown, which this one does on purpose.
    [Test]
    [NotInParallel]
    public async Task Dispose_CompletesAfterQueuedValues_AndRejectsFurtherUse()
    {
        var sut = new StateStream<int>(0);
        var received = new List<string>();
        using var sub = sut.Subscribe(value => received.Add($"{value}"), () => received.Add("done"));

        using (sut.Enter())
        {
            sut.Publish(1);
            sut.Dispose();
        }

        await Assert.That(received).IsEquivalentTo(["0", "1", "done"], CollectionOrdering.Matching);
        await Assert.That(() => sut.OnNext(2)).Throws<ObjectDisposedException>();
        await Assert.That(() => sut.Subscribe(_ => { })).Throws<ObjectDisposedException>();
        await Assert.That(() => sut.Value).Throws<ObjectDisposedException>();
    }
}
