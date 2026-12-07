using System.Collections.Concurrent;
using Clickstream.Core;
using Confluent.Kafka;

namespace Clickstream.Dashboard;

/// <summary>
/// The fast, approximate path: its own consumer group, per-second counters in memory. It may count
/// duplicates and loses its history on restart, which is why the console labels it approximate.
/// </summary>
public sealed class LiveMetrics(ILogger<LiveMetrics> log) : BackgroundService
{
    private const int Window = 90;
    private readonly ConcurrentDictionary<long, long> _perSecond = new();
    private long _skipped;

    // Monotonic, so a wall-clock jump does not blank or scramble the chart.
    private static long Second() => Environment.TickCount64 / 1000;

    public long Skipped => Interlocked.Read(ref _skipped);

    /// <summary>Events read in each of the last <paramref name="seconds"/> complete seconds.</summary>
    public long[] Series(int seconds)
    {
        var now = Second();
        return Enumerable.Range(0, seconds)
            .Select(i => _perSecond.GetValueOrDefault(now - seconds + i))
            .ToArray();
    }

    protected override Task ExecuteAsync(CancellationToken ct) =>
        Task.Factory.StartNew(() => Run(ct), ct, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Run(CancellationToken ct)
    {
        var decoder = new RecordDecoder(new SchemaRegistry(Settings.SchemaRegistryHttp()));
        using var consumer = new ConsumerBuilder<Ignore, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Settings.Kafka,
            GroupId = Topics.LiveGroup,
            AutoOffsetReset = AutoOffsetReset.Latest,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        })
        .SetErrorHandler((_, error) => log.KafkaError("live-metrics", error))
        .Build();
        consumer.Subscribe(Topics.Events);

        long second = 0, count = 0;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var record = consumer.Consume(TimeSpan.FromMilliseconds(100));
                var now = Second();
                if (now != second)
                {
                    second = now;
                    count = 0;
                    foreach (var old in _perSecond.Keys.Where(k => k < now - Window)) _perSecond.TryRemove(old, out _);
                }
                if (record is null) continue;

                var result = decoder.DecodeAsync(record.Message.Value, DateTime.UtcNow, ct).AsTask().GetAwaiter().GetResult();
                if (result.Ok) _perSecond[second] = ++count;
                else Interlocked.Increment(ref _skipped);
            }
            catch (Exception ex) when (ex is TransientException or ConsumeException { Error.IsFatal: false })
            {
                log.LogWarning("live metrics: {Message}", ex.Message);
                ct.WaitHandle.WaitOne(1000);
            }
        }
        consumer.Close();
    }
}
