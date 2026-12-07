using Clickstream.Core;
using Clickstream.Generator;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<GeneratorService>();
builder.Services.AddHostedService(s => s.GetRequiredService<GeneratorService>());
var app = builder.Build();

// Contract: docs/contracts/generator-api.md
app.MapGet("/api/status", (GeneratorService generator) =>
{
    var run = generator.Current;
    return Results.Ok(new
    {
        state = run is null ? "idle" : "running",
        runId = run?.RunId,
        targetRate = run?.EffectiveRate ?? 0,
        achievedRate = run is null ? 0 : Math.Round(run.AchievedRate),
        scenarios = run is null ? [] : Scenarios.All.Where(run.Has).ToArray(),
    });
});

app.MapPost("/api/runs", async (StartRequest request, GeneratorService generator, CancellationToken ct) =>
{
    if (request.Rate is < 1 or > GeneratorService.MaxRate) return Results.BadRequest("rate must be 1 to 200000");
    if (request.Workers is < 1 or > 32) return Results.BadRequest("workers must be 1 to 32");
    if (request.DurationSeconds is < 1) return Results.BadRequest("durationSeconds must be positive");
    Run? run;
    try
    {
        run = await generator.StartRunAsync(request, ct);
    }
    catch (TransientException ex)
    {
        return Results.Text(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    return run is null
        ? Results.Conflict("a run is already active")
        : Results.Created($"/api/runs/{run.RunId}/manifest", new { runId = run.RunId });
});

app.MapPatch("/api/runs/current", (RateRequest request, GeneratorService generator) =>
{
    if (request.Rate is < 1 or > GeneratorService.MaxRate) return Results.BadRequest("rate must be 1 to 200000");
    if (generator.Current is not { } run) return Results.NotFound();
    run.Rate = request.Rate;
    return Results.Ok();
});

app.MapPost("/api/runs/current/scenarios", (ScenarioRequest request, GeneratorService generator) =>
{
    if (!Scenarios.All.Contains(request.Type)) return Results.BadRequest("unknown scenario type");
    if (request.DurationSeconds is < 1 or > 3600) return Results.BadRequest("durationSeconds must be 1 to 3600");
    if (generator.Current is not { } run) return Results.NotFound();
    run.ScenarioEnds[request.Type] = Environment.TickCount64 + request.DurationSeconds * 1000L;
    return Results.Accepted();
});

app.MapPost("/api/runs/current/stop", async (GeneratorService generator) =>
{
    await generator.StopRunAsync();
    return Results.Ok();
});

app.MapGet("/api/runs/{runId}/manifest", (string runId, GeneratorService generator) =>
    generator.ReadManifest(runId) is { } json ? Results.Text(json, "application/json") : Results.NotFound());

app.Run();

internal sealed record RateRequest(int Rate);
