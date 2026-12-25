namespace Orders.Sales;

public sealed class SalesTotal
{
    public bool Singleton { get; init; } = true;
    public long Units { get; set; }
}
