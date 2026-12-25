namespace Orders.Sales;

public sealed class InboxReceipt
{
    public Guid OrderId { get; init; }
    public DateTime ProcessedAt { get; init; } = DateTime.UtcNow;
}
