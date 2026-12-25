using Npgsql;

namespace Orders.Persistence;

public static class Database
{
    public static async Task InitializeAsync(NpgsqlDataSource db, CancellationToken ct = default)
    {
        using var stream = typeof(Database).Assembly.GetManifestResourceStream("Orders.Persistence.schema.sql")!;
        using var reader = new StreamReader(stream);
        await using var cmd = db.CreateCommand(await reader.ReadToEndAsync(ct));
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
