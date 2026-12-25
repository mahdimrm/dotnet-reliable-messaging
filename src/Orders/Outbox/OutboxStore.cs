using System.Text.Json;
using Npgsql;
using Orders.Ordering;

namespace Orders.Outbox;

public sealed class OutboxStore(NpgsqlDataSource db)
{
    // One statement owns the row lock. No transaction stays open during broker I/O.
    public async Task<OutboxLease?> ClaimAsync(CancellationToken ct = default)
    {
        await using var cmd = db.CreateCommand("""
            WITH candidate AS (
                SELECT order_id FROM outbox
                WHERE published_at IS NULL AND available_at <= now()
                ORDER BY available_at, created_at, order_id
                LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox AS e
            SET lease_id = $1, available_at = now() + interval '30 seconds',
                attempts = attempts + 1
            FROM candidate AS c
            WHERE e.order_id = c.order_id
            RETURNING e.payload, coalesce(e.trace_parent, ''), e.attempts
            """);
        var token = Guid.NewGuid();
        cmd.Parameters.AddWithValue(token);
        await using var row = await cmd.ExecuteReaderAsync(ct);
        if (!await row.ReadAsync(ct)) return null;
        var placed = JsonSerializer.Deserialize<OrderPlaced>(row.GetString(0))
            ?? throw new InvalidDataException("Null order event.");
        return new OutboxLease(token, placed, row.GetString(1), row.GetInt32(2));
    }

    public async Task<bool> CompleteAsync(OutboxLease lease, CancellationToken ct = default)
    {
        await using var cmd = db.CreateCommand("""
            UPDATE outbox SET published_at = now(), lease_id = NULL, last_error = NULL
            WHERE order_id = $1 AND lease_id = $2 AND published_at IS NULL
            """);
        cmd.Parameters.AddWithValue(lease.Event.OrderId);
        cmd.Parameters.AddWithValue(lease.Token);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task<bool> RescheduleAsync(OutboxLease lease, string error, CancellationToken ct = default)
    {
        var delay = TimeSpan.FromSeconds(Math.Min(60, 1 << Math.Clamp(lease.Attempt - 1, 0, 6)));
        await using var cmd = db.CreateCommand("""
            UPDATE outbox SET available_at = now() + $3, lease_id = NULL, last_error = $4
            WHERE order_id = $1 AND lease_id = $2 AND published_at IS NULL
            """);
        cmd.Parameters.AddWithValue(lease.Event.OrderId);
        cmd.Parameters.AddWithValue(lease.Token);
        cmd.Parameters.AddWithValue(delay);
        cmd.Parameters.AddWithValue(error);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }
}
