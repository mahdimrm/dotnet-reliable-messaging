using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Orders.Ordering;
using Orders.Persistence;

namespace Orders.Outbox;

public sealed class OutboxStore(IDbContextFactory<OrdersDbContext> contexts)
{
    private const int LeaseSeconds = 30;

    public async Task<OutboxLease?> ClaimAsync(CancellationToken ct = default)
    {
        await using var db = await contexts.CreateDbContextAsync(ct);
        var due = db.Outbox.AsNoTracking()
            .Where(x => x.PublishedAt == null && x.AvailableAt <= DateTime.UtcNow);

        // A competing worker may win between the read and update. Recheck eligibility
        // and the attempt number in the update, then retry with a new candidate.
        while (true)
        {
            var candidate = await due.OrderBy(x => x.AvailableAt).ThenBy(x => x.CreatedAt)
                .ThenBy(x => x.OrderId).FirstOrDefaultAsync(ct);
            if (candidate is null) return null;

            var token = Guid.NewGuid();
            int claimed = await due.Where(x => x.OrderId == candidate.OrderId && x.Attempts == candidate.Attempts)
                .ExecuteUpdateAsync(set => set
                    .SetProperty(x => x.LeaseId, token)
                    .SetProperty(x => x.AvailableAt, x => DateTime.UtcNow.AddSeconds(LeaseSeconds))
                    .SetProperty(x => x.Attempts, x => x.Attempts + 1), ct);
            if (claimed == 0) continue;

            var placed = JsonSerializer.Deserialize<OrderPlaced>(candidate.Payload)
                ?? throw new InvalidDataException("Null order event.");
            return new OutboxLease(token, placed, candidate.TraceParent ?? "", candidate.Attempts + 1);
        }
    }

    public async Task<bool> CompleteAsync(OutboxLease lease, CancellationToken ct = default)
    {
        await using var db = await contexts.CreateDbContextAsync(ct);
        int updated = await OwnedBy(db, lease).ExecuteUpdateAsync(set => set
            .SetProperty(x => x.PublishedAt, x => DateTime.UtcNow)
            .SetProperty(x => x.LeaseId, (Guid?)null)
            .SetProperty(x => x.LastError, (string?)null), ct);
        return updated == 1;
    }

    public async Task<bool> RescheduleAsync(OutboxLease lease, string error, CancellationToken ct = default)
    {
        await using var db = await contexts.CreateDbContextAsync(ct);
        int seconds = Math.Min(60, 1 << Math.Clamp(lease.Attempt - 1, 0, 6));
        int updated = await OwnedBy(db, lease).ExecuteUpdateAsync(set => set
            .SetProperty(x => x.AvailableAt, x => DateTime.UtcNow.AddSeconds(seconds))
            .SetProperty(x => x.LeaseId, (Guid?)null)
            .SetProperty(x => x.LastError, error), ct);
        return updated == 1;
    }

    private static IQueryable<OutboxMessage> OwnedBy(OrdersDbContext db, OutboxLease lease) =>
        db.Outbox.Where(x => x.OrderId == lease.Event.OrderId && x.LeaseId == lease.Token && x.PublishedAt == null);
}
