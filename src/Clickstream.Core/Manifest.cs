namespace Clickstream.Core;

public sealed class AcknowledgedCounts
{
    public long Events { get; set; }
    public Dictionary<string, long> ByType { get; set; } = EventTypes.All.ToDictionary(t => t, _ => 0L);
    public long OrderAmountCents { get; set; }
}

public sealed class UnknownCounts
{
    public long Events { get; set; }
    public long OrderEvents { get; set; }
    public long OrderAmountCents { get; set; }
    public long Malformed { get; set; }
}

public sealed class MalformedCounts
{
    public long Undecodable { get; set; }
    public long Invalid { get; set; }
}

public sealed class RunManifest
{
    public string RunId { get; set; } = "";
    public int Seed { get; set; }
    public int Workers { get; set; }
    public string Status { get; set; } = RunStatus.Running;
    public DateTime StartedAt { get; set; }
    public DateTime? StoppedAt { get; set; }
    public AcknowledgedCounts Acknowledged { get; set; } = new();
    public UnknownCounts Unknown { get; set; } = new();
    /// <summary>Events the client gave up on and knows are not in the log.</summary>
    public long NotWritten { get; set; }
    public long DuplicateCopiesSent { get; set; }
    public MalformedCounts MalformedSent { get; set; } = new();
}

public static class RunStatus
{
    public const string Running = "running";
    public const string Completed = "completed";
    public const string Stopped = "stopped";
    public const string Failed = "failed";
}

public enum RecordKind { Event, DuplicateCopy, Undecodable, Invalid }

public enum Delivery { Acknowledged, NotWritten, Unknown }

/// <summary>
/// Counts what Kafka confirmed. Every send is registered first, so anything still unanswered when
/// the run closes is counted as unknown instead of being forgotten.
/// </summary>
public sealed class ManifestRecorder(RunManifest manifest)
{
    private readonly object _gate = new();
    private long _pendingEvents, _pendingOrders, _pendingOrderCents, _pendingMalformed;
    private bool _closed;

    public void Sending(RecordKind kind, ClickEvent? e)
    {
        lock (_gate) Pending(kind, e, +1);
    }

    public void Delivered(RecordKind kind, ClickEvent? e, Delivery delivery)
    {
        lock (_gate)
        {
            if (_closed) return;
            Pending(kind, e, -1);
            if (delivery == Delivery.Unknown)
            {
                if (kind == RecordKind.Event) AddUnknown(1, IsOrder(e) ? 1 : 0, IsOrder(e) ? e!.AmountCents ?? 0 : 0, 0);
                else if (kind is RecordKind.Undecodable or RecordKind.Invalid) AddUnknown(0, 0, 0, 1);
                return;
            }
            if (delivery == Delivery.NotWritten)
            {
                if (kind == RecordKind.Event) manifest.NotWritten++;
                return;
            }

            switch (kind)
            {
                case RecordKind.Event:
                    manifest.Acknowledged.Events++;
                    manifest.Acknowledged.ByType[e!.EventType]++;
                    if (IsOrder(e)) manifest.Acknowledged.OrderAmountCents += e.AmountCents ?? 0;
                    break;
                case RecordKind.DuplicateCopy: manifest.DuplicateCopiesSent++; break;
                case RecordKind.Undecodable: manifest.MalformedSent.Undecodable++; break;
                case RecordKind.Invalid: manifest.MalformedSent.Invalid++; break;
            }
        }
    }

    public void Close(string status, DateTime nowUtc)
    {
        lock (_gate)
        {
            if (_closed) return;
            AddUnknown(_pendingEvents, _pendingOrders, _pendingOrderCents, _pendingMalformed);
            manifest.Status = status;
            manifest.StoppedAt = nowUtc;
            _closed = true;
        }
    }

    public T Read<T>(Func<RunManifest, T> read)
    {
        lock (_gate) return read(manifest);
    }

    private static bool IsOrder(ClickEvent? e) => e?.EventType == EventTypes.OrderPlaced;

    private void Pending(RecordKind kind, ClickEvent? e, int sign)
    {
        if (kind == RecordKind.Event)
        {
            _pendingEvents += sign;
            if (IsOrder(e))
            {
                _pendingOrders += sign;
                _pendingOrderCents += sign * (e!.AmountCents ?? 0);
            }
        }
        else if (kind is RecordKind.Undecodable or RecordKind.Invalid) _pendingMalformed += sign;
    }

    private void AddUnknown(long events, long orders, long orderCents, long malformed)
    {
        manifest.Unknown.Events += events;
        manifest.Unknown.OrderEvents += orders;
        manifest.Unknown.OrderAmountCents += orderCents;
        manifest.Unknown.Malformed += malformed;
    }
}

public sealed record Check(string Name, long Actual, long Min, long Max)
{
    public bool Passed => Actual >= Min && Actual <= Max;
}

public sealed record ReconciliationReport(string Verdict, string Reason, IReadOnlyList<Check> Checks);

/// <summary>The checks and verdicts of docs/contracts/run-manifest.md.</summary>
public static class Reconciliation
{
    public static ReconciliationReport Evaluate(
        RunManifest m, long storedEvents, long storedOrderCents, long rejections,
        long writerLag, bool runActive, DateTime nowUtc)
    {
        var malformed = m.MalformedSent.Undecodable + m.MalformedSent.Invalid;
        Check[] checks =
        [
            new("events", storedEvents, m.Acknowledged.Events, m.Acknowledged.Events + m.Unknown.Events),
            new("order_amount_cents", storedOrderCents, m.Acknowledged.OrderAmountCents,
                m.Acknowledged.OrderAmountCents + m.Unknown.OrderAmountCents),
            new("rejections", rejections, malformed, malformed + m.Unknown.Malformed),
        ];

        if (runActive) return new("PENDING", "the run is still sending", checks);
        if (m.Status == RunStatus.Running) return new("INCONCLUSIVE", "the manifest was never closed", checks);
        if (m.StartedAt < nowUtc - TimeSpan.FromHours(24)) return new("INCONCLUSIVE", "data has expired", checks);
        if (checks.All(c => c.Passed)) return new("PASS", "stored data matches the manifest", checks);
        return writerLag > 0
            ? new("PENDING", $"the writer is {writerLag} records behind", checks)
            : new("FAIL", "the writer has caught up and a check does not match", checks);
    }
}
