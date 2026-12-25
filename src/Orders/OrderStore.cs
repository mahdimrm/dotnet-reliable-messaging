using System.Diagnostics;
using Npgsql;

namespace Orders;

public record OrderPlaced(Guid OrderId, int Units);
public enum Placement { Created, Duplicate, Conflict }

public class OrderStore(NpgsqlDataSource db)
{
    public async Task InitializeAsync(CancellationToken ct = default)
    {
        using var stream = typeof(OrderStore).Assembly.GetManifestResourceStream("Orders.schema.sql")!;
        using var reader = new StreamReader(stream);
        await using var cmd = db.CreateCommand(await reader.ReadToEndAsync(ct));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<Placement> PlaceAsync(OrderPlaced order, CancellationToken ct = default)
    {
        // The data-modifying CTE is one atomic PostgreSQL statement.
        await using var cmd = db.CreateCommand("""
            WITH inserted AS (
                INSERT INTO orders (id, units) VALUES ($1, $2)
                ON CONFLICT DO NOTHING RETURNING id
            )
            INSERT INTO outbox (order_id, trace_parent) SELECT id, $3 FROM inserted
            """);
        cmd.Parameters.AddWithValue(order.OrderId);
        cmd.Parameters.AddWithValue(order.Units);
        cmd.Parameters.AddWithValue(Activity.Current?.Id ?? "");
        if (await cmd.ExecuteNonQueryAsync(ct) == 1) return Placement.Created;

        // A separate statement sees a concurrent insert after ON CONFLICT waited for it.
        await using var existing = db.CreateCommand("SELECT units FROM orders WHERE id = $1");
        existing.Parameters.AddWithValue(order.OrderId);
        return (int)(await existing.ExecuteScalarAsync(ct))! == order.Units
            ? Placement.Duplicate : Placement.Conflict;
    }

    public async Task<bool> DispatchOneAsync(
        Func<OrderPlaced, string, CancellationToken, Task> publish, CancellationToken ct = default)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await using var select = new NpgsqlCommand("""
            SELECT o.id, o.units, e.trace_parent
            FROM outbox e JOIN orders o ON o.id = e.order_id
            WHERE e.published_at IS NULL
            ORDER BY e.created_at LIMIT 1 FOR UPDATE OF e SKIP LOCKED
            """, connection, tx);
        OrderPlaced order;
        string parent;
        await using (var row = await select.ExecuteReaderAsync(ct))
        {
            if (!await row.ReadAsync(ct)) return false;
            order = new(row.GetGuid(0), row.GetInt32(1));
            parent = row.GetString(2);
        }

        // If a publish succeeds but this transaction rolls back, the same ID will be sent again.
        await publish(order, parent, ct);
        await using var mark = new NpgsqlCommand(
            "UPDATE outbox SET published_at = now() WHERE order_id = $1", connection, tx);
        mark.Parameters.AddWithValue(order.OrderId);
        await mark.ExecuteNonQueryAsync(ct);
        await tx.CommitAsync(ct);
        return true;
    }

    public async Task<bool> ApplyAsync(OrderPlaced order, CancellationToken ct = default)
    {
        // Only the transaction that inserted the inbox row can increment the counter.
        await using var cmd = db.CreateCommand("""
            WITH accepted AS (
                INSERT INTO inbox (order_id) VALUES ($1)
                ON CONFLICT DO NOTHING RETURNING order_id
            )
            UPDATE sales SET units = units + $2 WHERE EXISTS (SELECT FROM accepted)
            """);
        cmd.Parameters.AddWithValue(order.OrderId);
        cmd.Parameters.AddWithValue(order.Units);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task<long> UnitsAsync(CancellationToken ct = default)
    {
        await using var cmd = db.CreateCommand("SELECT units FROM sales");
        return (long)(await cmd.ExecuteScalarAsync(ct))!;
    }
}
