using System.Text.Json;
using Orders.Ordering;

namespace Orders.Outbox;

public sealed class OutboxMessage
{
    public Guid OrderId { get; init; }
    public required string Payload { get; init; }
    public string? TraceParent { get; init; }
    public DateTime CreatedAt { get; init; }
    public DateTime AvailableAt { get; set; }
    public DateTime? PublishedAt { get; set; }
    public Guid? LeaseId { get; set; }
    public int Attempts { get; set; }
    public string? LastError { get; set; }

    public static OutboxMessage For(OrderPlaced placed, string? traceParent) => new()
    {
        OrderId = placed.OrderId,
        Payload = JsonSerializer.Serialize(placed),
        TraceParent = traceParent,
        CreatedAt = DateTime.UtcNow,
        AvailableAt = DateTime.UnixEpoch
    };
}
