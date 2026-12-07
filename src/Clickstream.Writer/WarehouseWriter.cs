using System.Diagnostics;
using System.Globalization;
using System.Text;
using Clickstream.Core;
using Confluent.Kafka;

namespace Clickstream.Writer;

/// <summary>
/// At-least-once: decode, send rejects to the dead-letter topic, insert, and only then store the
/// offsets. Settings and failure handling follow docs/contracts/topics.md.
/// </summary>
public sealed class WarehouseWriter(ILogger<WarehouseWriter> log) : BackgroundService
{
    private const int MaxBatch = 10_000;
    private static readonly TimeSpan MaxBatchAge = TimeSpan.FromSeconds(1);
    // A different group replays the retained log from the start.
    private static readonly string Group = Settings.Get("WRITER_GROUP", Topics.WriterGroup);

    private readonly RecordDecoder _decoder = new(new SchemaRegistry(Settings.SchemaRegistryHttp()));
    private readonly ClickHouse _clickHouse = Settings.ClickHouse();
    private readonly List<ConsumeResult<byte[], byte[]>> _batch = new(MaxBatch);

    protected override Task ExecuteAsync(CancellationToken ct) =>
        Task.Factory.StartNew(() => Run(ct), ct, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Run(CancellationToken ct)
    {
        using var deadLetters = new ProducerBuilder<byte[], byte[]>(new ProducerConfig
        {
            BootstrapServers = Settings.Kafka, Acks = Acks.All, EnableIdempotence = true, MessageTimeoutMs = 30_000,
        })
        .SetErrorHandler((_, error) => log.KafkaError("writer-dead-letters", error))
        .Build();

        using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = Settings.Kafka,
            GroupId = Group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,
        })
        .SetErrorHandler((_, error) => log.KafkaError("writer-consumer", error))
        // Unwritten records of a partition we no longer own are dropped; the new owner reads them.
        .SetPartitionsRevokedHandler((_, partitions) => Drop(partitions.Select(p => p.TopicPartition)))
        .SetPartitionsLostHandler((_, partitions) => Drop(partitions.Select(p => p.TopicPartition)))
        .Build();

        consumer.Subscribe(Topics.Events);
        var age = Stopwatch.StartNew();
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var record = Poll(consumer);
                if (record is not null)
                {
                    if (_batch.Count == 0) age.Restart();
                    _batch.Add(record);
                }
                if (_batch.Count >= MaxBatch || (_batch.Count > 0 && age.Elapsed >= MaxBatchAge))
                    FlushUntilWritten(consumer, deadLetters, ct);
            }
        }
        catch (OperationCanceledException)
        {
            // shutting down: the unflushed batch has no stored offsets and will be read again
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>
    /// A passing consume error is logged and the loop goes on. A fatal one ends the process, and the
    /// container's restart policy starts a new client.
    /// </summary>
    private ConsumeResult<byte[], byte[]>? Poll(IConsumer<byte[], byte[]> consumer)
    {
        try
        {
            return consumer.Consume(TimeSpan.FromMilliseconds(100));
        }
        catch (ConsumeException ex) when (!ex.Error.IsFatal)
        {
            log.LogWarning("consume failed, continuing: {Code}: {Reason}", ex.Error.Code, ex.Error.Reason);
            Thread.Sleep(500);
            return null;
        }
    }

    private void Drop(IEnumerable<TopicPartition> partitions)
    {
        var gone = partitions.ToHashSet();
        _batch.RemoveAll(r => gone.Contains(r.TopicPartition));
    }

    private void FlushUntilWritten(IConsumer<byte[], byte[]> consumer, IProducer<byte[], byte[]> deadLetters, CancellationToken ct)
    {
        var delay = TimeSpan.FromMilliseconds(500);
        var paused = false;
        while (_batch.Count > 0)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                FlushAsync(deadLetters, ct).GetAwaiter().GetResult();
                foreach (var partition in _batch.GroupBy(r => r.TopicPartition))
                    consumer.StoreOffset(new TopicPartitionOffset(partition.Key, partition.Max(r => r.Offset.Value) + 1));
                _batch.Clear();
            }
            catch (Exception ex) when (ex is TransientException or KafkaException)
            {
                log.LogWarning("batch of {Count} not written, retrying: {Message}", _batch.Count, ex.Message);
                // Keep polling while paused so the group does not think this member is dead.
                consumer.Pause(consumer.Assignment);
                paused = true;
                var wait = Stopwatch.StartNew();
                while (wait.Elapsed < delay && !ct.IsCancellationRequested)
                {
                    var unexpected = Poll(consumer);
                    if (unexpected is not null)
                    {
                        // a newly assigned partition: rewind and pause it too
                        consumer.Seek(unexpected.TopicPartitionOffset);
                        consumer.Pause([unexpected.TopicPartition]);
                    }
                }
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 10_000));
            }
        }
        if (paused) consumer.Resume(consumer.Assignment);
    }

    private async Task FlushAsync(IProducer<byte[], byte[]> deadLetters, CancellationToken ct)
    {
        var rows = new List<(ClickEvent, int, long)>(_batch.Count);
        var rejects = new List<Task>();
        var now = DateTime.UtcNow;
        foreach (var record in _batch)
        {
            var result = await _decoder.DecodeAsync(record.Message.Value, now, ct);
            if (result.Ok) rows.Add((result.Event!, record.Partition.Value, record.Offset.Value));
            else rejects.Add(deadLetters.ProduceAsync(Topics.DeadLetter, DeadLetter(record, result), ct));
        }
        await Task.WhenAll(rejects);
        await _clickHouse.InsertAsync(rows, ct);
    }

    private static Message<byte[], byte[]> DeadLetter(ConsumeResult<byte[], byte[]> source, DecodeResult result)
    {
        var headers = new Headers();
        foreach (var header in source.Message.Headers) headers.Add(header.Key, header.GetValueBytes());
        void Add(string name, string value) => headers.Add(name, Encoding.UTF8.GetBytes(value));
        Add("dlq.reason", result.RejectReason!);
        Add("dlq.detail", result.Detail ?? "");
        Add("dlq.source.topic", source.Topic);
        Add("dlq.source.partition", source.Partition.Value.ToString(CultureInfo.InvariantCulture));
        Add("dlq.source.offset", source.Offset.Value.ToString(CultureInfo.InvariantCulture));
        Add("dlq.consumer.group", Group);
        Add("dlq.failed_at", DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture));
        return new() { Key = source.Message.Key, Value = source.Message.Value, Headers = headers };
    }
}
