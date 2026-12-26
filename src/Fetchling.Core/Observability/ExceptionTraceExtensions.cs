using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Fetchling.Core;

/// <summary>
/// Extension methods for reading the trace ID of the fetch or mutation that failed with an <see cref="Exception"/>.
/// </summary>
/// <remarks>
/// The ID is available on every exception Fetchling hands out: the <c>Error</c> of a state, the <c>Failure</c>
/// observables, <c>OnFailure</c> callbacks, the <c>Failure</c> fragments of the Blazor components and the
/// <c>Error</c> of the MVVM view models. It belongs to the exact instance, so an exception that wraps it has none.
/// When the same instance fails more than one operation, the latest failure wins.
/// </remarks>
public static class ExceptionTraceExtensions
{
    // Not Exception.Data: it is virtual, so user code could throw inside the fetch routine, and it is not
    // thread-safe, while one exception instance (e.g. of a shared faulted task) can fail several queries at once.
    private static readonly ConditionalWeakTable<Exception, string> _traceIds = new();

    /// <summary>
    /// Gets the W3C trace ID (32 hexadecimal characters) of the fetch or mutation that failed with
    /// <paramref name="exception"/>.
    /// </summary>
    /// <remarks>
    /// When nothing collects the <see cref="QueryTelemetry.SourceName"/> source, this is the ID of the trace that
    /// surrounded the operation, if any. An ID does not guarantee that the trace was sampled and exported.
    /// </remarks>
    /// <param name="exception">The exception to read the trace ID of.</param>
    /// <returns>The trace ID, or <c>null</c> when the operation was not traced.</returns>
    public static string? GetTraceId(this Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        return _traceIds.TryGetValue(exception, out var traceId) ? traceId : null;
    }

    /// <summary>
    /// Tries to get the W3C trace ID of the fetch or mutation that failed with <paramref name="exception"/>.
    /// </summary>
    /// <inheritdoc cref="GetTraceId" path="/remarks"/>
    /// <param name="exception">The exception to read the trace ID of.</param>
    /// <param name="traceId">When this method returns <c>true</c>, the trace ID.</param>
    /// <returns><c>true</c> when the operation was traced; otherwise <c>false</c>.</returns>
    public static bool TryGetTraceId(this Exception exception, [NotNullWhen(true)] out string? traceId)
    {
        traceId = exception.GetTraceId();
        return traceId is not null;
    }

    /// <summary>
    /// Associates <paramref name="exception"/> with the trace of <paramref name="activity"/>, falling back to the
    /// ambient <see cref="Activity.Current"/>. Must be called before the exception is published.
    /// </summary>
    internal static void SetTraceId(this Exception exception, Activity? activity)
    {
        var traceId = (activity ?? Activity.Current)?.TraceId ?? default;

        if (traceId == default)
        {
            // A reused exception instance must not keep the ID of an earlier failure.
            _traceIds.Remove(exception);
            return;
        }

        _traceIds.AddOrUpdate(exception, traceId.ToHexString());
    }
}
