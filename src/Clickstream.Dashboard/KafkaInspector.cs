using System.Text;
using Clickstream.Core;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Clickstream.Dashboard;

public sealed record PartitionLag(int Partition, long Lag, long EndOffset);

public sealed class KafkaInspector(ILogger<KafkaInspector> log) : IDisposable
{
    private IAdminClient? _shared;
    private readonly object _gate = new();

    private IAdminClient Shared
    {
        get { lock (_gate) return _shared ??= CreateAdmin(); }
    }

    private IAdminClient CreateAdmin() =>
        new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Settings.Kafka })
            .SetErrorHandler((_, error) => log.KafkaError("console-admin", error))
            .Build();

    private static readonly TopicPartition[] Partitions =
        Enumerable.Range(0, 12).Select(p => new TopicPartition(Topics.Events, p)).ToArray();

    // Short, so the console keeps refreshing while a broker is down.
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Records written but not yet confirmed as processed by the group.</summary>
    public async Task<IReadOnlyList<PartitionLag>> LagAsync(string group)
    {
        try
        {
            return await ReadLagAsync(Shared, group);
        }
        catch (ListOffsetsException)
        {
            // The long-lived client can keep asking the old leader after a broker leaves and returns.
            // A new client starts from current metadata.
            using var fresh = CreateAdmin();
            try
            {
                return await ReadLagAsync(fresh, group);
            }
            catch (ListOffsetsException ex)
            {
                var failed = ex.Result.ResultInfos
                    .Select(r => r.TopicPartitionOffsetError)
                    .Where(r => r.Error.IsError)
                    .Select(r => $"partition {r.Partition.Value}: {r.Error.Code}");
                throw new TransientException($"could not list offsets ({string.Join(", ", failed)})");
            }
        }
    }

    private static async Task<IReadOnlyList<PartitionLag>> ReadLagAsync(IAdminClient admin, string group)
    {
        var end = await OffsetsAsync(admin, OffsetSpec.Latest());
        var committedResult = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(group, Partitions.ToList())],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = RequestTimeout });
        var committed = committedResult[0].Partitions.ToDictionary(p => p.Partition.Value, p => p.Offset.Value);
        // A partition with no commit yet is behind by everything still retained.
        var earliest = committed.Values.Any(o => o < 0) ? await OffsetsAsync(admin, OffsetSpec.Earliest()) : null;

        return Partitions.Select(tp =>
        {
            var p = tp.Partition.Value;
            var from = committed.GetValueOrDefault(p, -1);
            if (from < 0) from = earliest?[p] ?? 0;
            return new PartitionLag(p, Math.Max(0, end[p] - from), end[p]);
        }).ToList();
    }

    private static async Task<Dictionary<int, long>> OffsetsAsync(IAdminClient admin, OffsetSpec spec)
    {
        var result = await admin.ListOffsetsAsync(
            Partitions.Select(tp => new TopicPartitionOffsetSpec { TopicPartition = tp, OffsetSpec = spec }),
            new ListOffsetsOptions { RequestTimeout = RequestTimeout });
        return result.ResultInfos.ToDictionary(
            r => r.TopicPartitionOffsetError.Partition.Value, r => r.TopicPartitionOffsetError.Offset.Value);
    }

    /// <summary>Distinct source positions in the dead-letter topic for one run.</summary>
    public long CountRejections(string runId, CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = Settings.Kafka,
            GroupId = $"reconciliation-{Guid.NewGuid()}",
            EnableAutoCommit = false,
            EnablePartitionEof = true,
        })
        .SetErrorHandler((_, error) => log.KafkaError("console-reconciliation", error))
        .Build();
        consumer.Assign(Enumerable.Range(0, 3).Select(p => new TopicPartitionOffset(Topics.DeadLetter, p, Offset.Beginning)));

        var seen = new HashSet<(string, string)>();
        var finished = new HashSet<int>();
        var deadline = Environment.TickCount64 + 30_000;
        while (finished.Count < 3)
        {
            ct.ThrowIfCancellationRequested();
            if (Environment.TickCount64 > deadline) throw new TransientException("could not read the dead-letter topic in time");
            var record = consumer.Consume(TimeSpan.FromMilliseconds(200));
            if (record is null) continue;
            if (record.IsPartitionEOF)
            {
                finished.Add(record.Partition.Value);
                continue;
            }
            if (Header(record.Message.Headers, "run_id") == runId)
                seen.Add((Header(record.Message.Headers, "dlq.source.partition"), Header(record.Message.Headers, "dlq.source.offset")));
        }
        return seen.Count;
    }

    private static string Header(Headers headers, string name) =>
        headers.TryGetLastBytes(name, out var bytes) ? Encoding.UTF8.GetString(bytes) : "";

    public void Dispose() => _shared?.Dispose();
}
