using Orders.Ordering;

namespace Orders.Outbox;

public sealed class OutboxDispatcher(OutboxStore store, ILogger<OutboxDispatcher> log)
{
    public async Task<bool> DispatchOneAsync(
        Func<OrderPlaced, string, CancellationToken, Task> publish, CancellationToken ct = default)
    {
        var lease = await store.ClaimAsync(ct);
        if (lease is null) return false;

        try
        {
            await publish(lease.Event, lease.TraceParent, ct);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            // Store only the exception type. Connection details stay out of the outbox.
            await store.RescheduleAsync(lease, ex.GetType().Name, ct);
            throw;
        }

        // If the process stops here, lease expiry permits another publish with the same ID.
        if (!await store.CompleteAsync(lease, ct))
            log.LogWarning("Lost lease for order {OrderId} after publish attempt {Attempt}",
                lease.Event.OrderId, lease.Attempt);
        return true;
    }
}
