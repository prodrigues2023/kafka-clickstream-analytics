namespace Clickstream.Core;

public sealed record ClickEvent(
    string EventId,
    string RunId,
    string EventType,
    string SessionId,
    string VisitorId,
    long Sequence,
    DateTime OccurredAt,
    string Page,
    string? ProductId = null,
    int? Quantity = null,
    long? AmountCents = null,
    string? OrderId = null);

public static class EventTypes
{
    public const string PageView = "page_view";
    public const string ProductView = "product_view";
    public const string AddToCart = "add_to_cart";
    public const string CheckoutStarted = "checkout_started";
    public const string OrderPlaced = "order_placed";

    public static readonly string[] All = [PageView, ProductView, AddToCart, CheckoutStarted, OrderPlaced];
}

public static class Topics
{
    public const string Events = "clickstream.events";
    public const string DeadLetter = "clickstream.events.dlq";
    public const string Subject = "clickstream.events-value";
    public const string WriterGroup = "warehouse-writer";
    public const string LiveGroup = "live-metrics";
}

/// <summary>Field rules from docs/contracts/event-schema.md.</summary>
public static class EventValidator
{
    public static readonly TimeSpan MaxFuture = TimeSpan.FromMinutes(5);
    public static readonly TimeSpan MaxAge = TimeSpan.FromHours(24);

    /// <returns>null when the event is valid, otherwise why it is not.</returns>
    public static string? Validate(ClickEvent e, DateTime nowUtc)
    {
        if (!EventTypes.All.Contains(e.EventType)) return $"unknown event_type '{e.EventType}'";
        foreach (var (name, value) in new[]
        {
            ("event_id", e.EventId), ("run_id", e.RunId), ("session_id", e.SessionId),
            ("visitor_id", e.VisitorId), ("page", e.Page),
        })
        {
            if (string.IsNullOrEmpty(value)) return $"{name} is empty";
        }
        if (e.Sequence < 1) return "sequence is below 1";
        if (e.OccurredAt > nowUtc + MaxFuture) return "occurred_at is in the future";
        if (e.OccurredAt < nowUtc - MaxAge) return "occurred_at is older than 24 hours";

        var needsProduct = e.EventType is EventTypes.ProductView or EventTypes.AddToCart;
        var needsQuantity = e.EventType is EventTypes.AddToCart;
        var needsAmount = e.EventType is EventTypes.AddToCart or EventTypes.CheckoutStarted or EventTypes.OrderPlaced;
        var needsOrder = e.EventType is EventTypes.OrderPlaced;

        if (needsProduct != !string.IsNullOrEmpty(e.ProductId)) return Wrong("product_id", needsProduct);
        if (needsQuantity != e.Quantity.HasValue) return Wrong("quantity", needsQuantity);
        if (needsAmount != e.AmountCents.HasValue) return Wrong("amount_cents", needsAmount);
        if (needsOrder != !string.IsNullOrEmpty(e.OrderId)) return Wrong("order_id", needsOrder);
        if (e.Quantity is <= 0) return "quantity must be positive";
        if (e.AmountCents is < 0) return "amount_cents is negative";
        return null;

        string Wrong(string field, bool required) =>
            required ? $"{field} is required for {e.EventType}" : $"{field} must be null for {e.EventType}";
    }
}
