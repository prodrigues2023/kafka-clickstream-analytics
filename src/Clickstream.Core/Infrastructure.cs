using System.Net;
using System.Text;
using System.Text.Json;

namespace Clickstream.Core;

public static class Settings
{
    public static string Kafka => Get("KAFKA_BOOTSTRAP", "localhost:9092");
    public static string SchemaRegistryUrl => Get("SCHEMA_REGISTRY_URL", "http://localhost:8081");
    public static string ClickHouseUrl => Get("CLICKHOUSE_URL", "http://localhost:8123");
    public static string ClickHouseUser => Get("CLICKHOUSE_USER", "clickstream");
    public static string ClickHousePassword => Get("CLICKHOUSE_PASSWORD", "clickstream");

    public static string Get(string name, string fallback) =>
        Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? value : fallback;

    public static HttpClient SchemaRegistryHttp() =>
        new() { BaseAddress = new Uri(SchemaRegistryUrl + "/"), Timeout = TimeSpan.FromSeconds(10) };

    public static ClickHouse ClickHouse()
    {
        var http = new HttpClient { BaseAddress = new Uri(ClickHouseUrl + "/"), Timeout = TimeSpan.FromSeconds(60) };
        http.DefaultRequestHeaders.Add("X-ClickHouse-User", ClickHouseUser);
        http.DefaultRequestHeaders.Add("X-ClickHouse-Key", ClickHousePassword);
        return new ClickHouse(http);
    }
}

/// <summary>ClickHouse over its HTTP interface.</summary>
public sealed class ClickHouse(HttpClient http)
{
    public const string CreateTable = """
        CREATE TABLE IF NOT EXISTS clickstream_events
        (
            event_id        String,
            run_id          String,
            event_type      LowCardinality(String),
            session_id      String,
            visitor_id      String,
            sequence        Int64,
            occurred_at     DateTime64(3, 'UTC'),
            page            String,
            product_id      Nullable(String),
            quantity        Nullable(Int32),
            amount_cents    Nullable(Int64),
            order_id        Nullable(String),
            kafka_partition Int32,
            kafka_offset    Int64,
            ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
        )
        ENGINE = ReplacingMergeTree(ingested_at)
        PARTITION BY toYYYYMMDD(occurred_at)
        ORDER BY (run_id, event_type, occurred_at, event_id)
        TTL toDateTime(occurred_at) + INTERVAL 24 HOUR
        """;

    public Task ExecuteAsync(string sql, CancellationToken ct) => SendAsync("", sql, ct);

    public Task InsertAsync(IEnumerable<(ClickEvent Event, int Partition, long Offset)> rows, CancellationToken ct)
    {
        var body = new StringBuilder();
        foreach (var (e, partition, offset) in rows)
        {
            body.Append(JsonSerializer.Serialize(new
            {
                event_id = e.EventId,
                run_id = e.RunId,
                event_type = e.EventType,
                session_id = e.SessionId,
                visitor_id = e.VisitorId,
                sequence = e.Sequence,
                occurred_at = e.OccurredAt.ToString("yyyy-MM-dd HH:mm:ss.fff", System.Globalization.CultureInfo.InvariantCulture),
                page = e.Page,
                product_id = e.ProductId,
                quantity = e.Quantity,
                amount_cents = e.AmountCents,
                order_id = e.OrderId,
                kafka_partition = partition,
                kafka_offset = offset,
            })).Append('\n');
        }
        if (body.Length == 0) return Task.CompletedTask;
        var query = "?query=" + Uri.EscapeDataString("INSERT INTO clickstream_events FORMAT JSONEachRow");
        return SendAsync(query, body.ToString(), ct);
    }

    public async Task<List<JsonElement>> QueryAsync(string sql, CancellationToken ct, params (string Name, string Value)[] parameters)
    {
        var query = "?output_format_json_quote_64bit_integers=0" +
            string.Concat(parameters.Select(p => $"&param_{p.Name}={Uri.EscapeDataString(p.Value)}"));
        var text = await SendAsync(query, sql + " FORMAT JSONEachRow", ct);
        return text.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => JsonSerializer.Deserialize<JsonElement>(line))
            .ToList();
    }

    private async Task<string> SendAsync(string query, string body, CancellationToken ct)
    {
        try
        {
            using var response = await http.PostAsync(query, new StringContent(body, Encoding.UTF8), ct);
            var text = await response.Content.ReadAsStringAsync(ct);
            if (response.StatusCode != HttpStatusCode.OK)
                throw new TransientException($"clickhouse returned {(int)response.StatusCode}: {text}");
            return text;
        }
        catch (Exception ex) when (ex is HttpRequestException || (ex is TaskCanceledException && !ct.IsCancellationRequested))
        {
            throw new TransientException("clickhouse unavailable", ex);
        }
    }
}
