namespace Clickstream.Core;

/// <summary>
/// Visitors walking the funnel. The same seed yields the same sequence of events; only run_id and
/// the clock differ. Scenarios draw from their own random source so they do not shift this stream.
/// </summary>
public sealed class FunnelSimulator
{
    private const int ActiveSessions = 500;
    private const int Products = 1000;

    private readonly Random _random;
    private readonly string _runId;
    private readonly Session[] _sessions = new Session[ActiveSessions];
    private static long _botSequence; // shared: every worker feeds the same bot session

    public FunnelSimulator(int seed, string runId)
    {
        _random = new Random(seed);
        _runId = runId;
        for (var i = 0; i < _sessions.Length; i++) _sessions[i] = NewSession();
    }

    public ClickEvent Next(DateTime nowUtc)
    {
        var slot = _random.Next(_sessions.Length);
        var session = _sessions[slot];
        var type = session.Next;
        var eventId = NewId();
        session.Sequence++;

        ClickEvent e = new(eventId, _runId, type, session.Id, session.Visitor, session.Sequence, nowUtc, "/");
        switch (type)
        {
            case EventTypes.PageView:
                e = e with { Page = _random.Next(3) == 0 ? "/deals" : "/" };
                break;
            case EventTypes.ProductView:
                session.Product = PickProduct();
                e = e with { Page = $"/p/{session.Product}", ProductId = $"sku-{session.Product}" };
                break;
            case EventTypes.AddToCart:
                var quantity = 1 + _random.Next(3);
                var line = quantity * Price(session.Product);
                session.Cart += line;
                e = e with { Page = $"/p/{session.Product}", ProductId = $"sku-{session.Product}", Quantity = quantity, AmountCents = line };
                break;
            case EventTypes.CheckoutStarted:
                e = e with { Page = "/checkout", AmountCents = session.Cart };
                break;
            case EventTypes.OrderPlaced:
                e = e with { Page = "/checkout/done", AmountCents = session.Cart, OrderId = $"order-{eventId}" };
                break;
        }

        var next = Advance(type);
        if (next is null) _sessions[slot] = NewSession();
        else session.Next = next;
        return e;
    }

    /// <summary>One very active session per run, for the hot-partition scenario.</summary>
    public ClickEvent NextBot(DateTime nowUtc) => new(
        Guid.NewGuid().ToString(), _runId, EventTypes.PageView, $"bot-{_runId}", "bot",
        Interlocked.Increment(ref _botSequence), nowUtc, "/");

    private string? Advance(string current)
    {
        var roll = _random.NextDouble();
        return current switch
        {
            EventTypes.PageView => roll < 0.6 ? EventTypes.ProductView : roll < 0.8 ? EventTypes.PageView : null,
            EventTypes.ProductView => roll < 0.2 ? EventTypes.AddToCart : roll < 0.6 ? EventTypes.ProductView : null,
            EventTypes.AddToCart => roll < 0.5 ? EventTypes.CheckoutStarted : roll < 0.8 ? EventTypes.ProductView : null,
            EventTypes.CheckoutStarted => roll < 0.7 ? EventTypes.OrderPlaced : null,
            _ => null,
        };
    }

    // Cubing a uniform value makes low product numbers far more popular than high ones.
    private int PickProduct() => (int)(Math.Pow(_random.NextDouble(), 3) * Products);

    private static long Price(int product) => 500 + product * 37 % 200 * 100;

    private string NewId()
    {
        Span<byte> bytes = stackalloc byte[16];
        _random.NextBytes(bytes);
        return new Guid(bytes).ToString();
    }

    private Session NewSession() => new() { Id = NewId(), Visitor = $"v-{_random.Next(200_000)}" };

    private sealed class Session
    {
        public required string Id { get; init; }
        public required string Visitor { get; init; }
        public string Next { get; set; } = EventTypes.PageView;
        public long Sequence { get; set; }
        public int Product { get; set; }
        public long Cart { get; set; }
    }
}
