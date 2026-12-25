using Orders.Messaging;
using Orders.Ordering;
using Orders.Sales;

namespace Orders.Api;

public static class OrderEndpoints
{
    public static void MapOrders(this WebApplication app)
    {
        app.MapPut("/orders/{id:guid}", PlaceAsync);
        app.MapGet("/sales", async (SalesProjection sales, CancellationToken ct) =>
            Results.Ok(new { units = await sales.UnitsAsync(ct) }));
    }

    private static async Task<IResult> PlaceAsync(Guid id, OrderInput body, PlaceOrderHandler handler, CancellationToken ct)
    {
        var command = new PlaceOrder(id, body.Units);
        if (!command.IsValid) return Results.BadRequest("Supply a nonempty UUID and 1 to 10000 units.");

        using var span = OrderQueue.Tracing.StartActivity("accept order");
        span?.SetTag("order.id", id.ToString());
        return await handler.HandleAsync(command, ct) switch
        {
            Placement.Created => Results.Accepted(value: command),
            Placement.Duplicate => Results.Ok(command),
            _ => Results.Conflict("Order ID already exists with a different quantity.")
        };
    }
}
