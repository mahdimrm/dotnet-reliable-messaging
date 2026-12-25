using System.Diagnostics;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace Orders.Ordering;

public sealed class PlaceOrderHandler(NpgsqlDataSource db)
{
    public async Task<Placement> HandleAsync(PlaceOrder command, CancellationToken ct = default)
    {
        if (!command.IsValid) throw new ArgumentException("Invalid order ID or quantity.", nameof(command));

        var placed = new OrderPlaced(command.OrderId, command.Units);

        // A duplicate order leaves the CTE empty, so it cannot enqueue another event.
        await using var insert = db.CreateCommand("""
            WITH created AS (
                INSERT INTO orders (id, units) VALUES ($1, $2)
                ON CONFLICT (id) DO NOTHING RETURNING id
            )
            INSERT INTO outbox (order_id, payload, trace_parent)
            SELECT id, $3, $4 FROM created
            """);
        insert.Parameters.AddWithValue(command.OrderId);
        insert.Parameters.AddWithValue(command.Units);
        insert.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(placed));
        insert.Parameters.AddWithValue(Activity.Current?.Id ?? "");
        if (await insert.ExecuteNonQueryAsync(ct) == 1) return Placement.Created;

        // A fresh statement sees the winning transaction after ON CONFLICT has waited for it.
        await using var existing = db.CreateCommand("SELECT units FROM orders WHERE id = $1");
        existing.Parameters.AddWithValue(command.OrderId);
        return (int)(await existing.ExecuteScalarAsync(ct))! == command.Units
            ? Placement.Duplicate : Placement.Conflict;
    }
}
