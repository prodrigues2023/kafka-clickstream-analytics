using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Clickstream.Core;
using Confluent.Kafka;

namespace Clickstream.Generator;

public sealed record StartRequest(int Seed = 42, int Rate = 1000, int Workers = 4, int? DurationSeconds = null);

public sealed record ScenarioRequest(string Type, int DurationSeconds = 30);

public static class Scenarios
{
    public const string FlashSale = "flash_sale";
    public const string Bot = "bot";
    public const string Duplicates = "duplicates";
    public const string Malformed = "malformed";
    public const string LateEvents = "late_events";

    public static readonly string[] All = [FlashSale, Bot, Duplicates, Malformed, LateEvents];
}

public sealed class Run
{
    public required ManifestRecorder Manifest { get; init; }
    public required string RunId { get; init; }
    public required int SchemaId { get; init; }
    public volatile int Rate;
    // Deadlines on the monotonic clock: a wall-clock jump must not end or extend a scenario.
    public readonly ConcurrentDictionary<string, long> ScenarioEnds = new();
    public readonly CancellationTokenSource Stop = new();
    public Task Completion { get; set; } = Task.CompletedTask;
    public double AchievedRate;
    public volatile bool Active = true;
    public string FinalStatus = RunStatus.Completed;

    public bool Has(string scenario) => ScenarioEnds.TryGetValue(scenario, out var end) && end > Environment.TickCount64;

    public int EffectiveRate => Has(Scenarios.FlashSale) ? Math.Min(Rate * 10, GeneratorService.MaxRate) : Rate;
}

public sealed class GeneratorService(ILogger<GeneratorService> log) : IHostedService
{
    public const int MaxRate = 200_000;
    private static readonly TimeSpan RegistryBudget = TimeSpan.FromSeconds(45);
    // How long the client keeps retrying a send. Retries inside the client keep order and add no duplicates.
    private static readonly int DeliveryTimeoutMs = int.Parse(Settings.Get("PRODUCER_DELIVERY_TIMEOUT_MS", "120000"));

    private readonly SchemaRegistry _registry = new(Settings.SchemaRegistryHttp());
    private readonly string _directory = Settings.Get("MANIFEST_DIR", "manifests");
    private readonly SemaphoreSlim _starting = new(1);
    private Run? _run;

    public Run? Current => _run is { Active: true } ? _run : null;

    public Task StartAsync(CancellationToken ct)
    {
        Directory.CreateDirectory(_directory);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken ct) => StopRunAsync();

    /// <returns>null when a run is already active.</returns>
    public async Task<Run?> StartRunAsync(StartRequest request, CancellationToken ct)
    {
        await _starting.WaitAsync(ct);
        try
        {
            if (Current is not null) return null;
            var runId = Guid.NewGuid().ToString();
            var manifest = new RunManifest
            {
                RunId = runId, Seed = request.Seed, Workers = request.Workers, StartedAt = DateTime.UtcNow,
            };
            var run = new Run
            {
                RunId = runId,
                Manifest = new ManifestRecorder(manifest),
                SchemaId = await Backoff.RetryTransientAsync(
                    () => _registry.LookupIdAsync(Topics.Subject, ct), RegistryBudget,
                    ex => log.LogWarning("schema id lookup failed, retrying: {Message}", ex.Message), ct),
                Rate = request.Rate,
            };
            _run = run;
            Save(run);
            if (request.DurationSeconds is { } seconds) run.Stop.CancelAfter(TimeSpan.FromSeconds(seconds));
            run.Completion = Task.Run(() => RunAsync(run, request));
            return run;
        }
        finally
        {
            _starting.Release();
        }
    }

    public async Task StopRunAsync()
    {
        if (Current is not { } run) return;
        run.FinalStatus = RunStatus.Stopped;
        run.Stop.Cancel();
        await run.Completion;
    }

    public string? ReadManifest(string runId)
    {
        if (!Guid.TryParse(runId, out var id)) return null;
        var path = Path.Combine(_directory, $"{id}.json");
        return File.Exists(path) ? File.ReadAllText(path) : null;
    }

    private async Task RunAsync(Run run, StartRequest request)
    {
        var workers = Enumerable.Range(0, request.Workers)
            .Select(i => Task.Factory.StartNew(() => Work(run, request, i), TaskCreationOptions.LongRunning))
            .ToArray();
        var all = Task.WhenAll(workers);

        var watch = Stopwatch.StartNew();
        long previous = 0;
        while (!all.IsCompleted)
        {
            await Task.WhenAny(all, Task.Delay(1000));
            var acknowledged = run.Manifest.Read(m => m.Acknowledged.Events);
            run.AchievedRate = (acknowledged - previous) / Math.Max(watch.Elapsed.TotalSeconds, 0.001);
            previous = acknowledged;
            watch.Restart();
            Save(run);
        }

        if (all.IsFaulted)
        {
            run.FinalStatus = RunStatus.Failed;
            log.LogError(all.Exception, "run {RunId} failed", run.RunId);
        }
        run.Manifest.Close(run.FinalStatus, DateTime.UtcNow);
        Save(run);
        run.AchievedRate = 0;
        run.Active = false;
    }

    private void Save(Run run)
    {
        var json = run.Manifest.Read(m => JsonSerializer.Serialize(m, JsonSerializerOptions.Web));
        var path = Path.Combine(_directory, $"{run.RunId}.json");
        File.WriteAllText(path + ".tmp", json);
        File.Move(path + ".tmp", path, overwrite: true);
    }

    private void Work(Run run, StartRequest request, int index)
    {
        var simulator = new FunnelSimulator(request.Seed * 1000 + index, run.RunId);
        var chance = new Random(request.Seed * 7919 + index); // scenario decisions only
        var duplicates = new ConcurrentQueue<Message<string, byte[]>>();
        var headers = new Headers { { "run_id", Encoding.UTF8.GetBytes(run.RunId) } };

        // Overridable so the load tests can compare them; the defaults are the contract.
        var acks = Settings.Get("PRODUCER_ACKS", "all") switch { "0" => Acks.None, "1" => Acks.Leader, _ => Acks.All };
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = Settings.Kafka,
            Acks = acks,
            EnableIdempotence = acks == Acks.All,
            Partitioner = Confluent.Kafka.Partitioner.Murmur2Random,
            CompressionType = Enum.Parse<CompressionType>(Settings.Get("PRODUCER_COMPRESSION", "lz4"), ignoreCase: true),
            LingerMs = int.Parse(Settings.Get("PRODUCER_LINGER_MS", "20")),
            MessageTimeoutMs = DeliveryTimeoutMs,
        })
        .SetErrorHandler((_, error) => log.KafkaError("generator-producer", error))
        .Build();

        void Send(RecordKind kind, ClickEvent? e, Message<string, byte[]> message, bool duplicate)
        {
            run.Manifest.Sending(kind, e);
            while (true)
            {
                try
                {
                    producer.Produce(Topics.Events, message, report =>
                    {
                        var delivery = !report.Error.IsError ? Delivery.Acknowledged
                            : report.Status == PersistenceStatus.NotPersisted ? Delivery.NotWritten
                            : Delivery.Unknown;
                        run.Manifest.Delivered(kind, e, delivery);
                        // The copy is sent only once the original is confirmed, so counts stay exact.
                        if (duplicate && delivery == Delivery.Acknowledged) duplicates.Enqueue(message);
                    });
                    return;
                }
                catch (ProduceException<string, byte[]> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
                {
                    producer.Poll(TimeSpan.FromMilliseconds(50)); // wait for room; never drop
                    if (run.Stop.IsCancellationRequested)
                    {
                        run.Manifest.Delivered(kind, e, Delivery.NotWritten);
                        return;
                    }
                }
            }
        }

        Message<string, byte[]> Message(string key, byte[] value) => new() { Key = key, Value = value, Headers = headers };

        var watch = Stopwatch.StartNew();
        var last = 0.0;
        var allowance = 0.0;
        while (!run.Stop.IsCancellationRequested)
        {
            var now = watch.Elapsed.TotalSeconds;
            var rate = (double)run.EffectiveRate / request.Workers;
            allowance = Math.Min(allowance + (now - last) * rate, Math.Max(1, rate * 0.5));
            last = now;

            while (allowance >= 1 && !run.Stop.IsCancellationRequested)
            {
                allowance--;
                var bot = run.Has(Scenarios.Bot) && chance.NextDouble() < 0.5;
                var e = bot ? simulator.NextBot(DateTime.UtcNow) : simulator.Next(DateTime.UtcNow);
                if (run.Has(Scenarios.LateEvents) && chance.NextDouble() < 0.05)
                    e = e with { OccurredAt = e.OccurredAt.AddMinutes(-chance.Next(1, 60)) };

                var duplicate = run.Has(Scenarios.Duplicates) && chance.NextDouble() < 0.05;
                Send(RecordKind.Event, e, Message(e.SessionId, AvroCodec.Encode(e, run.SchemaId)), duplicate);

                if (run.Has(Scenarios.Malformed) && chance.NextDouble() < 0.01)
                {
                    if (chance.Next(2) == 0)
                    {
                        Send(RecordKind.Undecodable, null, Message(e.SessionId, Encoding.UTF8.GetBytes("{not avro")), false);
                    }
                    else
                    {
                        var broken = e with { EventId = Guid.NewGuid().ToString(), EventType = "not_a_type" };
                        Send(RecordKind.Invalid, null, Message(e.SessionId, AvroCodec.Encode(broken, run.SchemaId)), false);
                    }
                }

                while (duplicates.TryDequeue(out var copy)) Send(RecordKind.DuplicateCopy, null, copy, false);
                producer.Poll(TimeSpan.Zero);
            }

            producer.Poll(TimeSpan.Zero);
            Thread.Sleep(5);
        }

        // Long enough for every pending send to be answered, even if the cluster is away right now.
        var flush = TimeSpan.FromMilliseconds(DeliveryTimeoutMs) + TimeSpan.FromSeconds(5);
        producer.Flush(flush);
        while (duplicates.TryDequeue(out var copy)) Send(RecordKind.DuplicateCopy, null, copy, false);
        producer.Flush(flush);
    }
}
