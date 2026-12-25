using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Orders.Outbox;
using Orders.Persistence;

namespace Orders.Ordering;

public sealed class PlaceOrderHandler(IDbContextFactory<OrdersDbContext> contexts)
{
    public async Task<Placement> HandleAsync(PlaceOrder command, CancellationToken ct = default)
    {
        if (!command.IsValid) throw new ArgumentException("Invalid order ID or quantity.", nameof(command));

        await using var db = await contexts.CreateDbContextAsync(ct);
        var order = new Order { Id = command.OrderId, Units = command.Units };
        var placed = new OrderPlaced(order.Id, order.Units);
        db.Orders.Add(order);
        db.Outbox.Add(OutboxMessage.For(placed, Activity.Current?.Id));

        try
        {
            // One SaveChanges transaction commits both the order and its event.
            await db.SaveChangesAsync(ct);
            return Placement.Created;
        }
        catch (DbUpdateException ex) when (ex.IsDuplicateKey())
        {
            var existing = await db.Orders.AsNoTracking().SingleOrDefaultAsync(x => x.Id == order.Id, ct);
            if (existing is null) throw;
            return existing.Units == order.Units ? Placement.Duplicate : Placement.Conflict;
        }
    }
}
