using Clickstream.Core;
using Xunit;

namespace Clickstream.Tests;

public class CoreTests
{
    private static readonly DateTime Now = new(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);

    private sealed class Schemas(Func<int, Avro.Schema?> get) : ISchemaSource
    {
        public ValueTask<Avro.Schema?> GetAsync(int schemaId, CancellationToken ct) => ValueTask.FromResult(get(schemaId));
    }

    private static RecordDecoder Decoder() => new(new Schemas(id => id == 7 ? AvroCodec.Schema : null));

    private static List<ClickEvent> Simulate(int seed, int count)
    {
        var simulator = new FunnelSimulator(seed, "run-1");
        return Enumerable.Range(0, count).Select(_ => simulator.Next(Now)).ToList();
    }

    [Fact]
    public void Everything_the_simulator_produces_is_valid_and_covers_the_funnel()
    {
        var events = Simulate(1, 20_000);

        Assert.All(events, e => Assert.Null(EventValidator.Validate(e, Now)));
        Assert.Equal(EventTypes.All.Order(), events.Select(e => e.EventType).Distinct().Order());
        Assert.Equal(events.Count, events.Select(e => e.EventId).Distinct().Count());
    }

    [Fact]
    public void Same_seed_repeats_the_events_and_another_seed_does_not()
    {
        Assert.Equal(Simulate(5, 2_000), Simulate(5, 2_000));
        Assert.NotEqual(Simulate(5, 100), Simulate(6, 100));
    }

    [Fact]
    public void All_workers_of_a_run_feed_one_bot_session()
    {
        var events = Enumerable.Range(0, 4)
            .Select(worker => new FunnelSimulator(worker, "run-1").NextBot(Now))
            .ToList();

        Assert.Single(events.Select(e => e.SessionId).Distinct());
        Assert.Equal(4, events.Select(e => e.Sequence).Distinct().Count());
        Assert.All(events, e => Assert.Null(EventValidator.Validate(e, Now)));
    }

    [Fact]
    public void Sequence_increases_by_one_within_each_session()
    {
        foreach (var session in Simulate(2, 10_000).GroupBy(e => e.SessionId))
            Assert.Equal(Enumerable.Range(1, session.Count()).Select(i => (long)i), session.Select(e => e.Sequence));
    }

    [Fact]
    public async Task Avro_round_trip_keeps_every_field()
    {
        foreach (var original in Simulate(3, 500))
        {
            var result = await Decoder().DecodeAsync(AvroCodec.Encode(original, 7), Now, default);
            Assert.True(result.Ok, result.Detail);
            Assert.Equal(original, result.Event);
        }
    }

    [Theory]
    [InlineData(new byte[] { })]
    [InlineData(new byte[] { 123, 110, 111, 116, 32, 97, 118, 114, 111 })] // no magic byte
    [InlineData(new byte[] { 0, 0, 0, 0, 7, 255 })]                        // truncated body
    [InlineData(new byte[] { 0, 0, 0, 0, 99, 1 })]                         // schema id the registry lacks
    public async Task Undecodable_records_are_rejected(byte[] value)
    {
        var result = await Decoder().DecodeAsync(value, Now, default);
        Assert.Equal(RejectReasons.Deserialization, result.RejectReason);
    }

    [Fact]
    public async Task A_decodable_record_that_breaks_a_rule_is_rejected_as_invalid()
    {
        var broken = Simulate(1, 1)[0] with { EventType = "not_a_type" };
        var result = await Decoder().DecodeAsync(AvroCodec.Encode(broken, 7), Now, default);
        Assert.Equal(RejectReasons.Validation, result.RejectReason);
    }

    [Fact]
    public async Task An_unavailable_registry_is_not_a_bad_record()
    {
        var decoder = new RecordDecoder(new Schemas(_ => throw new TransientException("down")));
        var value = AvroCodec.Encode(Simulate(1, 1)[0], 7);
        await Assert.ThrowsAsync<TransientException>(async () => await decoder.DecodeAsync(value, Now, default));
    }

    [Theory]
    [InlineData(-1500, "older")]
    [InlineData(10, "future")]
    public void Timestamps_outside_the_limits_are_invalid(int minutes, string expected)
    {
        var e = Simulate(1, 1)[0] with { OccurredAt = Now.AddMinutes(minutes) };
        Assert.Contains(expected, EventValidator.Validate(e, Now));
    }

    [Fact]
    public void A_late_event_inside_24_hours_is_valid() =>
        Assert.Null(EventValidator.Validate(Simulate(1, 1)[0] with { OccurredAt = Now.AddHours(-1) }, Now));

    [Fact]
    public void Unanswered_sends_are_counted_as_unknown_when_the_run_closes()
    {
        var manifest = new RunManifest();
        var recorder = new ManifestRecorder(manifest);
        var order = new ClickEvent("e", "r", EventTypes.OrderPlaced, "s", "v", 1, Now, "/", AmountCents: 900, OrderId: "o");

        recorder.Sending(RecordKind.Event, order);
        recorder.Delivered(RecordKind.Event, order, Delivery.Acknowledged);
        recorder.Sending(RecordKind.Event, order);
        recorder.Sending(RecordKind.Undecodable, null);
        recorder.Close(RunStatus.Stopped, Now);

        Assert.Equal((1, 900), (manifest.Acknowledged.Events, manifest.Acknowledged.OrderAmountCents));
        Assert.Equal((1, 1, 900, 1),
            (manifest.Unknown.Events, manifest.Unknown.OrderEvents, manifest.Unknown.OrderAmountCents, manifest.Unknown.Malformed));
    }

    [Fact]
    public void Events_the_client_gave_up_on_are_counted_apart()
    {
        var manifest = new RunManifest();
        var recorder = new ManifestRecorder(manifest);
        var e = Simulate(1, 1)[0];

        recorder.Sending(RecordKind.Event, e);
        recorder.Delivered(RecordKind.Event, e, Delivery.NotWritten);
        recorder.Close(RunStatus.Stopped, Now);

        Assert.Equal((1, 0, 0), (manifest.NotWritten, manifest.Acknowledged.Events, manifest.Unknown.Events));
    }

    private sealed class Answer(System.Net.HttpStatusCode status) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(status));
    }

    private static Task<int> Lookup(System.Net.HttpStatusCode status) =>
        new SchemaRegistry(new HttpClient(new Answer(status)) { BaseAddress = new Uri("http://registry/") })
            .LookupIdAsync("subject", default);

    [Fact]
    public async Task A_registry_server_error_is_transient_and_a_missing_subject_is_not()
    {
        await Assert.ThrowsAsync<TransientException>(() => Lookup(System.Net.HttpStatusCode.ServiceUnavailable));
        await Assert.ThrowsAsync<HttpRequestException>(() => Lookup(System.Net.HttpStatusCode.NotFound));
    }

    [Fact]
    public async Task Backoff_repeats_transient_failures_until_success_or_the_budget()
    {
        var calls = 0;
        Task<int> FailsOnce() => ++calls == 1 ? throw new TransientException("down") : Task.FromResult(calls);

        Assert.Equal(2, await Backoff.RetryTransientAsync(FailsOnce, TimeSpan.FromSeconds(5), _ => { }, default));
        await Assert.ThrowsAsync<TransientException>(() => Backoff.RetryTransientAsync<int>(
            () => throw new TransientException("down"), TimeSpan.Zero, _ => { }, default));
    }

    private static RunManifest Closed() => new()
    {
        Status = RunStatus.Completed,
        StartedAt = Now.AddMinutes(-5),
        Acknowledged = new() { Events = 100, OrderAmountCents = 5000 },
        Unknown = new() { Events = 2, OrderAmountCents = 300 },
        MalformedSent = new() { Undecodable = 2, Invalid = 1 },
    };

    [Theory]
    [InlineData(100, 5000, 3, 0, false, "PASS")]
    [InlineData(102, 5300, 3, 0, false, "PASS")]    // unknown sends did arrive
    [InlineData(99, 5000, 3, 0, false, "FAIL")]     // one lost
    [InlineData(103, 5000, 3, 0, false, "FAIL")]    // counted twice
    [InlineData(100, 5000, 2, 0, false, "FAIL")]    // a rejection is missing
    [InlineData(40, 1000, 0, 60, false, "PENDING")]
    [InlineData(100, 5000, 3, 0, true, "PENDING")]
    public void Reconciliation_verdicts(long events, long cents, long rejections, long lag, bool active, string verdict) =>
        Assert.Equal(verdict, Reconciliation.Evaluate(Closed(), events, cents, rejections, lag, active, Now).Verdict);

    [Fact]
    public void A_manifest_that_never_closed_is_inconclusive()
    {
        var manifest = Closed();
        manifest.Status = RunStatus.Running;
        Assert.Equal("INCONCLUSIVE", Reconciliation.Evaluate(manifest, 100, 5000, 3, 0, false, Now).Verdict);
    }
}
