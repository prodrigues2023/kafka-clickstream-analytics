// Creates the topics, registers the schema and creates the table. Safe to run again.
using Clickstream.Core;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

var ct = new CancellationTokenSource(TimeSpan.FromMinutes(3)).Token;
var retentionBytes = Settings.Get("RETENTION_BYTES", (256L * 1024 * 1024).ToString());
var segmentBytes = Settings.Get("SEGMENT_BYTES", (64L * 1024 * 1024).ToString());

await Retry("topics", async () =>
{
    using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Settings.Kafka }).Build();
    TopicSpecification Topic(string name, int partitions, TimeSpan retention, string bytes, string segment) => new()
    {
        Name = name,
        NumPartitions = partitions,
        ReplicationFactor = 3,
        Configs = new()
        {
            ["min.insync.replicas"] = "2",
            ["cleanup.policy"] = "delete",
            ["retention.ms"] = ((long)retention.TotalMilliseconds).ToString(),
            ["retention.bytes"] = bytes,
            ["segment.bytes"] = segment,
        },
    };

    foreach (var topic in new[]
    {
        Topic(Topics.Events, 12, TimeSpan.FromHours(24), retentionBytes, segmentBytes),
        Topic(Topics.DeadLetter, 3, TimeSpan.FromDays(7), (256L * 1024 * 1024).ToString(), (64L * 1024 * 1024).ToString()),
    })
    {
        try
        {
            await admin.CreateTopicsAsync([topic]);
            Console.WriteLine($"created topic {topic.Name}");
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            Console.WriteLine($"topic {topic.Name} exists");
        }
    }
});

await Retry("schema", async () =>
{
    var registry = new SchemaRegistry(Settings.SchemaRegistryHttp());
    await registry.SetCompatibilityAsync(Topics.Subject, "FULL_TRANSITIVE", ct);
    Console.WriteLine($"schema id {await registry.RegisterAsync(Topics.Subject, ct)}");
});

await Retry("table", async () =>
{
    await Settings.ClickHouse().ExecuteAsync(ClickHouse.CreateTable, ct);
    Console.WriteLine("table ready");
});

async Task Retry(string step, Func<Task> action)
{
    while (true)
    {
        try
        {
            await action();
            return;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            Console.WriteLine($"{step}: {ex.Message}; retrying");
            await Task.Delay(2000, ct);
        }
    }
}
