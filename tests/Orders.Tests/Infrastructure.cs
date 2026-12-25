using Orders.Persistence;
using Npgsql;
using Orders;
using RabbitMQ.Client;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit;

namespace Orders.Tests;

public sealed class Infrastructure : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:16-alpine").Build();
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:management-alpine").Build();
    public NpgsqlDataSource Db { get; private set; } = null!;
    public IConnection Connection { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
        Db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await Database.InitializeAsync(Db);
        var factory = new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) };
        Connection = await factory.CreateConnectionAsync();
    }

    public async Task DisposeAsync()
    {
        if (Connection is not null) await Connection.DisposeAsync();
        if (Db is not null) await Db.DisposeAsync();
        await _rabbit.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}
