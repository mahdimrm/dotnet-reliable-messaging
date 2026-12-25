namespace Orders.Ordering;

public sealed class Order
{
    public Guid Id { get; init; }
    public int Units { get; init; }
}
