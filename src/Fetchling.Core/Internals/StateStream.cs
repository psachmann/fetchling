using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace Fetchling.Core.Internals;

/// <summary>
/// A <see cref="BehaviorSubject{T}"/> that never calls an observer while holding a lock. Values are queued per
/// observer under the gate and delivered once the outermost <see cref="Enter"/> scope has released it.
/// </summary>
/// <remarks>
/// <para>
/// An observer can need any other lock: its own code's, or that of an Rx operator it runs through (completing
/// <c>FirstAsync</c> unsubscribes upstream). Calling it under the gate, or replaying to it under a lock as
/// <see cref="BehaviorSubject{T}"/> does, deadlocks with a thread that takes the two in the opposite order.
/// </para>
/// <para>
/// Each observer gets every value in order and one at a time. A value published while the observer is still
/// handling an earlier one, on another thread or by the observer itself, is delivered by that same thread
/// afterwards. The replay to a new observer is synchronous, unless it subscribes inside an <see cref="Enter"/> scope.
/// </para>
/// </remarks>
internal sealed class StateStream<T>(T initial, Lock gate) : IObservable<T>, IDisposable
{
    private volatile StrongBox<T> _current = new(initial);

    // Copy on write, so it can be iterated without the gate.
    private volatile Subscription[] _observers = [];
    private volatile bool _disposed;

    // Work to start once the gate is released, run by one thread at a time. Guarded by the gate.
    private readonly Queue<(Action Action, ExecutionContext? Context)> _deferred = new();
    private bool _isRunningDeferred;

    /// <summary>A stream that shares its gate with nothing else.</summary>
    public StateStream(T initial)
        : this(initial, new Lock()) { }

    /// <summary>The latest value, which observers may not have received yet.</summary>
    public T Value
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _current.Value!;
        }
    }

    /// <summary>
    /// Takes the gate; disposing the scope releases it and delivers what was published meanwhile. Use this instead
    /// of <c>lock</c> around anything that may <see cref="Publish"/>, directly or by starting a fetch.
    /// </summary>
    public Scope Enter()
    {
        gate.Enter();
        return new Scope(this);
    }

    /// <summary>Sets the value and queues it for every observer. Called inside an <see cref="Enter"/> scope.</summary>
    public void Publish(T value)
    {
        Debug.Assert(gate.IsHeldByCurrentThread);
        ObjectDisposedException.ThrowIf(_disposed, this);

        _current = new(value);

        foreach (var observer in _observers)
        {
            observer.Pending.Enqueue(value);
        }
    }

    /// <summary>
    /// Queues <paramref name="action"/> to run once the gate is released and the values published so far have been
    /// delivered. Actions run one at a time in the order queued, in their caller's <see cref="ExecutionContext"/>;
    /// one queued while another runs is left to the thread running that one. Called inside an <see cref="Enter"/> scope.
    /// </summary>
    public void Defer(Action action)
    {
        Debug.Assert(gate.IsHeldByCurrentThread);
        _deferred.Enqueue((action, ExecutionContext.Capture()));
    }

    /// <summary>Publishes a value that needs no other state changed with it.</summary>
    public void OnNext(T value)
    {
        using (Enter())
        {
            Publish(value);
        }
    }

    public IDisposable Subscribe(IObserver<T> observer)
    {
        var subscription = new Subscription(this, observer);

        using (Enter())
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            subscription.Pending.Enqueue(_current.Value!);
            _observers = [.. _observers, subscription];
        }

        return subscription;
    }

    /// <summary>Completes every observer after the values already queued for it.</summary>
    public void Dispose()
    {
        using (Enter())
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            foreach (var observer in _observers)
            {
                observer.IsCompleting = true;
            }
        }
    }

    private void Exit()
    {
        gate.Exit();

        // A nested scope leaves delivery to the outermost one.
        if (gate.IsHeldByCurrentThread)
        {
            return;
        }

        ExceptionDispatchInfo? error = null;

        foreach (var observer in _observers)
        {
            observer.Deliver(ref error);
        }

        RunDeferred(ref error);
        error?.Throw();
    }

    private void RunDeferred(ref ExceptionDispatchInfo? error)
    {
        for (var isFirst = true; TryTakeDeferred(isFirst, out var next); isFirst = false)
        {
            try
            {
                if (next.Context is { } context)
                {
                    ExecutionContext.Run(context, static action => ((Action)action!)(), next.Action);
                }
                else
                {
                    next.Action();
                }
            }
            catch (Exception ex)
            {
                error ??= ExceptionDispatchInfo.Capture(ex);
            }
        }
    }

    private bool TryTakeDeferred(bool isFirst, out (Action Action, ExecutionContext? Context) next)
    {
        lock (gate)
        {
            next = default;

            if (isFirst && _isRunningDeferred)
            {
                return false;
            }

            _isRunningDeferred = _deferred.TryDequeue(out next);
            return _isRunningDeferred;
        }
    }

    private void Remove(Subscription subscription)
    {
        lock (gate)
        {
            subscription.IsRemoved = true;
            subscription.Pending.Clear();
            _observers = [.. _observers.Where(other => !ReferenceEquals(other, subscription))];
        }
    }

    internal readonly ref struct Scope(StateStream<T> stream)
    {
        public void Dispose() => stream.Exit();
    }

    /// <summary>One observer and the values it has yet to receive. All members are guarded by the gate.</summary>
    private sealed class Subscription(StateStream<T> stream, IObserver<T> observer) : IDisposable
    {
        private bool _isDelivering;

        public Queue<T> Pending { get; } = new();

        public bool IsCompleting { get; set; }

        public bool IsRemoved { get; set; }

        /// <summary>
        /// Delivers the queued values, unless a call further up this stack or another thread already is. A throwing
        /// observer neither keeps the others from being served nor loses later values; the first error is kept.
        /// </summary>
        public void Deliver(ref ExceptionDispatchInfo? error)
        {
            for (var isFirst = true; TryTake(isFirst, out var value, out var isCompletion); isFirst = false)
            {
                try
                {
                    if (isCompletion)
                    {
                        observer.OnCompleted();
                    }
                    else
                    {
                        observer.OnNext(value);
                    }
                }
                catch (Exception ex)
                {
                    error ??= ExceptionDispatchInfo.Capture(ex);
                }
            }
        }

        public void Dispose() => stream.Remove(this);

        private bool TryTake(bool isFirst, out T value, out bool isCompletion)
        {
            value = default!;
            isCompletion = false;

            lock (stream.Gate)
            {
                if (isFirst && _isDelivering)
                {
                    return false;
                }

                _isDelivering = !IsRemoved && (Pending.TryDequeue(out value!) || (isCompletion = IsCompleting));

                if (isCompletion)
                {
                    // Nothing follows a completion.
                    IsRemoved = true;
                }

                return _isDelivering;
            }
        }
    }

    private Lock Gate => gate;
}
