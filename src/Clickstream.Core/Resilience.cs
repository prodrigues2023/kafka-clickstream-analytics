using System.Diagnostics;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Clickstream.Core;

public static class Backoff
{
    /// <summary>
    /// Repeats <paramref name="action"/> while it throws <see cref="TransientException"/>, waiting
    /// longer each time, until the next wait would pass the budget. Other errors are not repeated.
    /// </summary>
    public static async Task<T> RetryTransientAsync<T>(
        Func<Task<T>> action, TimeSpan budget, Action<TransientException> onRetry, CancellationToken ct)
    {
        var watch = Stopwatch.StartNew();
        var delay = TimeSpan.FromMilliseconds(500);
        while (true)
        {
            try
            {
                return await action();
            }
            catch (TransientException ex) when (watch.Elapsed + delay < budget)
            {
                onRetry(ex);
                await Task.Delay(delay, ct);
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 5_000));
            }
        }
    }
}

public static class KafkaLogging
{
    /// <summary>
    /// For SetErrorHandler. The client reconnects by itself, so these report a condition; only a
    /// fatal error means the client instance can no longer be used.
    /// </summary>
    public static void KafkaError(this ILogger log, string client, Error error)
    {
        var level = error.IsFatal ? LogLevel.Critical
            : error.Code == ErrorCode.Local_AllBrokersDown ? LogLevel.Error
            : LogLevel.Warning;
        log.Log(level, "kafka {Client}: {Code}: {Reason}", client, error.Code, error.Reason);
    }
}
