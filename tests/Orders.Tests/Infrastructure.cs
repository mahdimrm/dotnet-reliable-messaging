using Orders.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using RabbitMQ.Client;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit;

namespace Orders.Tests;

public sealed class Infrastructure : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:16-alpine").Build();
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:management-alpine").Build();
    public IDbContextFactory<OrdersDbContext> Db { get; private set; } = null!;
    public IConnection Connection { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
        Db = CreateFactory();
        await using var db = await Db.CreateDbContextAsync();
        await db.Database.MigrateAsync();
        var factory = new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) };
        Connection = await factory.CreateConnectionAsync();
    }

    public IDbContextFactory<OrdersDbContext> CreateFactory(params Microsoft.EntityFrameworkCore.Diagnostics.IInterceptor[] interceptors)
    {
        var options = new DbContextOptionsBuilder<OrdersDbContext>()
            .UseNpgsql(_postgres.GetConnectionString())
            .AddInterceptors(interceptors);
        return new PooledDbContextFactory<OrdersDbContext>(options.Options);
    }

    public async Task DisposeAsync()
    {
        if (Connection is not null) await Connection.DisposeAsync();
        await _rabbit.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}
