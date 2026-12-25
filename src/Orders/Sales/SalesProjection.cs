using Microsoft.EntityFrameworkCore;
using Orders.Ordering;
using Orders.Persistence;

namespace Orders.Sales;

public sealed class SalesProjection(IDbContextFactory<OrdersDbContext> contexts)
{
    public async Task<bool> ApplyAsync(OrderPlaced order, CancellationToken ct = default)
    {
        await using var db = await contexts.CreateDbContextAsync(ct);
        await using var transaction = await db.Database.BeginTransactionAsync(ct);
        db.Inbox.Add(new InboxReceipt { OrderId = order.OrderId });
        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.IsDuplicateKey())
        {
            return false;
        }

        // Increment in the database so independent orders cannot overwrite each other's totals.
        int updated = await db.Sales.Where(x => x.Singleton)
            .ExecuteUpdateAsync(set => set.SetProperty(x => x.Units, x => x.Units + order.Units), ct);
        if (updated != 1) throw new InvalidOperationException("The sales total is missing.");

        await transaction.CommitAsync(ct);
        return true;
    }

    public async Task<long> UnitsAsync(CancellationToken ct = default)
    {
        await using var db = await contexts.CreateDbContextAsync(ct);
        return await db.Sales.Where(x => x.Singleton).Select(x => x.Units).SingleAsync(ct);
    }
}
