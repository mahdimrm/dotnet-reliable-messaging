using Microsoft.EntityFrameworkCore.Diagnostics;
using Orders.Outbox;

namespace Orders.Tests;

internal sealed class InvalidPayloadInterceptor : SaveChangesInterceptor
{
    public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        // Force PostgreSQL to reject the JSON column during the same save as the order.
        var message = eventData.Context!.ChangeTracker.Entries<OutboxMessage>().Single();
        message.Property(x => x.Payload).CurrentValue = "{";
        return ValueTask.FromResult(result);
    }
}
