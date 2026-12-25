namespace Orders.Ordering;

public sealed record PlaceOrder(Guid OrderId, int Units)
{
    public bool IsValid => OrderId != Guid.Empty && Units is >= 1 and <= 10_000;
}
