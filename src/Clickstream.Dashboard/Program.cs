using System.Net.Http.Json;
using System.Text.Json;
using Clickstream.Core;
using Clickstream.Dashboard;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<LiveMetrics>();
builder.Services.AddHostedService(s => s.GetRequiredService<LiveMetrics>());
builder.Services.AddSingleton<KafkaInspector>();
builder.Services.AddSingleton(_ => Settings.ClickHouse());
builder.Services.AddSingleton(_ => new HttpClient
{
    BaseAddress = new Uri(Settings.Get("GENERATOR_URL", "http://localhost:8090") + "/"),
    // A stop during a Kafka outage waits for the pending sends (up to the delivery timeout).
    Timeout = TimeSpan.FromSeconds(300),
});
var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();

app.MapGet("/api/overview", async (string? runId, LiveMetrics live, KafkaInspector kafka,
    ClickHouse clickHouse, HttpClient generator, CancellationToken ct) =>
{
    var errors = new List<string>();

    // Each source can fail on its own; the console shows what it can.
    async Task<T?> Try<T>(string name, Func<Task<T>> read) where T : class
    {
        try { return await read(); }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            errors.Add($"{name}: {ex.Message}");
            return null;
        }
    }

    var status = await Try("generator", async () => (object)await generator.GetFromJsonAsync<JsonElement>("api/status", ct));
    var lag = await Try("kafka", () => kafka.LagAsync(Topics.WriterGroup));

    List<JsonElement>? funnel = null, delay = null;
    if (!string.IsNullOrEmpty(runId))
    {
        funnel = await Try("clickhouse", () => clickHouse.QueryAsync(
            "SELECT event_type, count() AS events, sum(ifNull(amount_cents, 0)) AS amount_cents " +
            "FROM clickstream_events FINAL WHERE run_id = {run_id:String} GROUP BY event_type",
            ct, ("run_id", runId)));
        delay = await Try("clickhouse delay", () => clickHouse.QueryAsync(
            "SELECT quantile(0.5)(dateDiff('millisecond', occurred_at, ingested_at)) AS p50, " +
            "quantile(0.95)(dateDiff('millisecond', occurred_at, ingested_at)) AS p95, count() AS samples " +
            "FROM clickstream_events WHERE run_id = {run_id:String} AND occurred_at > now64(3) - INTERVAL 30 SECOND",
            ct, ("run_id", runId)));
    }

    return Results.Ok(new
    {
        generator = status,
        live = live.Series(60),
        skipped = live.Skipped,
        lag,
        funnel,
        delay = delay?.FirstOrDefault(),
        errors,
    });
});

app.MapGet("/api/runs/{runId:guid}/reconciliation", async (Guid runId, KafkaInspector kafka,
    ClickHouse clickHouse, HttpClient generator, CancellationToken ct) =>
{
    var id = runId.ToString();
    using var response = await generator.GetAsync($"api/runs/{id}/manifest", ct);
    if (!response.IsSuccessStatusCode) return Results.NotFound("no manifest for this run");
    var manifest = (await response.Content.ReadFromJsonAsync<RunManifest>(ct))!;
    var status = await generator.GetFromJsonAsync<JsonElement>("api/status", ct);
    var active = status.GetProperty("runId").ValueKind == JsonValueKind.String && status.GetProperty("runId").GetString() == id;

    // Lag is read first: if it is already zero, what is queried next includes everything.
    long lag;
    try
    {
        lag = (await kafka.LagAsync(Topics.WriterGroup)).Sum(p => p.Lag);
    }
    catch (Exception ex) when (ex is TransientException or Confluent.Kafka.KafkaException)
    {
        return Results.Text(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    var stored = (await clickHouse.QueryAsync(
        "SELECT count() AS events, sumIf(ifNull(amount_cents, 0), event_type = 'order_placed') AS order_cents " +
        "FROM clickstream_events FINAL WHERE run_id = {run_id:String}", ct, ("run_id", id)))[0];
    var rejections = kafka.CountRejections(id, ct);

    return Results.Ok(Reconciliation.Evaluate(
        manifest, stored.GetProperty("events").GetInt64(), stored.GetProperty("order_cents").GetInt64(),
        rejections, lag, active, DateTime.UtcNow));
});

// The browser only talks to this service; these forward to the generator control API.
async Task<IResult> Forward(HttpClient generator, HttpMethod method, string path, HttpRequest request, CancellationToken ct)
{
    using var message = new HttpRequestMessage(method, path);
    if (request.ContentLength > 0)
    {
        message.Content = new StreamContent(request.Body);
        message.Content.Headers.TryAddWithoutValidation("Content-Type", request.ContentType);
    }
    using var response = await generator.SendAsync(message, ct);
    var body = await response.Content.ReadAsStringAsync(ct);
    return Results.Text(body, "application/json", statusCode: (int)response.StatusCode);
}

app.MapPost("/api/runs", (HttpClient g, HttpRequest r, CancellationToken ct) => Forward(g, HttpMethod.Post, "api/runs", r, ct));
app.MapPatch("/api/runs/current", (HttpClient g, HttpRequest r, CancellationToken ct) => Forward(g, HttpMethod.Patch, "api/runs/current", r, ct));
app.MapPost("/api/runs/current/scenarios", (HttpClient g, HttpRequest r, CancellationToken ct) => Forward(g, HttpMethod.Post, "api/runs/current/scenarios", r, ct));
app.MapPost("/api/runs/current/stop", (HttpClient g, HttpRequest r, CancellationToken ct) => Forward(g, HttpMethod.Post, "api/runs/current/stop", r, ct));

app.Run();
