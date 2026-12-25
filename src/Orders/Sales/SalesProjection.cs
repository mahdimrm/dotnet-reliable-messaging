using Npgsql;
using Orders.Ordering;

namespace Orders.Sales;

public sealed class SalesProjection(NpgsqlDataSource db)
{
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
