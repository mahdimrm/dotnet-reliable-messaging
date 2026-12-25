using Microsoft.Extensions.Logging.Abstractions;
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
        await new OrderStore(Db).InitializeAsync();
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

public sealed class DeliveryTests(Infrastructure infra) : IClassFixture<Infrastructure>, IAsyncLifetime
{
    private readonly OrderPlaced _order = new(Guid.NewGuid(), 7);
    private readonly OrderStore _store = new(infra.Db);
    private IChannel _channel = null!;
    private OrderQueue _queue = null!;

    public async Task InitializeAsync()
    {
        _channel = await OrderQueue.OpenAsync(infra.Connection);
        _queue = new OrderQueue(_channel, NullLogger<OrderQueue>.Instance);
        await _channel.QueuePurgeAsync(OrderQueue.Ready);
        await _channel.QueuePurgeAsync(OrderQueue.Dead);
        await using var reset = infra.Db.CreateCommand("TRUNCATE orders, outbox, inbox; UPDATE sales SET units = 0");
        await reset.ExecuteNonQueryAsync();
    }

    public async Task DisposeAsync() => await _channel.DisposeAsync();

    [Fact]
    public async Task Concurrent_requests_with_one_id_create_one_event_and_reject_a_changed_quantity()
    {
        var requests = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => _store.PlaceAsync(_order)));
        Assert.Single(requests, result => result == Placement.Created);
        Assert.Equal(9, requests.Count(result => result == Placement.Duplicate));
        Assert.Equal(Placement.Conflict, await _store.PlaceAsync(_order with { Units = 8 }));
        Assert.True(await _store.DispatchOneAsync(_queue.PublishAsync));
        Assert.False(await _store.DispatchOneAsync(_queue.PublishAsync));
        Assert.True(await _queue.ConsumeOneAsync(_store.ApplyAsync));
        Assert.Equal(7, await _store.UnitsAsync());
    }

    [Fact]
    public async Task Unroutable_publish_leaves_the_event_pending()
    {
        await _store.PlaceAsync(_order);
        await _channel.QueueDeleteAsync(OrderQueue.Ready);
        await Assert.ThrowsAsync<RabbitMQ.Client.Exceptions.PublishReturnException>(
            () => _store.DispatchOneAsync(_queue.PublishAsync));
        await using var restored = await OrderQueue.OpenAsync(infra.Connection);
        var queue = new OrderQueue(restored, NullLogger<OrderQueue>.Instance);
        Assert.True(await _store.DispatchOneAsync(queue.PublishAsync));
        Assert.True(await queue.ConsumeOneAsync(_store.ApplyAsync));
        Assert.Equal(7, await _store.UnitsAsync());
    }

    [Fact]
    public async Task Crash_after_broker_confirm_republishes_without_double_counting()
    {
        await _store.PlaceAsync(_order);
        await Assert.ThrowsAsync<IOException>(() => _store.DispatchOneAsync(async (order, parent, ct) =>
        {
            await _queue.PublishAsync(order, parent, ct);
            throw new IOException("Process lost before the outbox commit");
        }));

        Assert.True(await _store.DispatchOneAsync(_queue.PublishAsync));
        Assert.True(await _queue.ConsumeOneAsync(_store.ApplyAsync));
        Assert.True(await _queue.ConsumeOneAsync(_store.ApplyAsync));
        Assert.False(await _queue.ConsumeOneAsync(_store.ApplyAsync));
        Assert.Equal(7, await _store.UnitsAsync());
    }

    [Fact]
    public async Task Crash_after_projection_commit_redelivers_the_unacknowledged_message()
    {
        await _queue.PublishAsync(_order, "", default);
        await using (var interrupted = await OrderQueue.OpenAsync(infra.Connection))
        {
            var queue = new OrderQueue(interrupted, NullLogger<OrderQueue>.Instance);
            await Assert.ThrowsAsync<IOException>(() => queue.ConsumeOneAsync(async (order, ct) =>
            {
                await _store.ApplyAsync(order, ct);
                throw new IOException("Process lost before ack");
            }));
        }
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!await _queue.ConsumeOneAsync(_store.ApplyAsync, timeout.Token))
            await Task.Delay(25, timeout.Token);
        Assert.Equal(7, await _store.UnitsAsync());
    }

    [Fact]
    public async Task Racing_consumers_only_increment_once()
    {
        var applied = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => _store.ApplyAsync(_order)));
        Assert.Single(applied, result => result);
        Assert.Equal(7, await _store.UnitsAsync());
    }

    [Theory]
    [InlineData(2, 7)]
    [InlineData(3, 0)]
    public async Task Transient_failures_are_retried_then_parked(int failures, long expectedUnits)
    {
        await _queue.PublishAsync(_order, "", default);
        int attempts = 0;
        await _queue.ConsumeOneAsync((order, ct) =>
            ++attempts <= failures ? throw new TimeoutException() : _store.ApplyAsync(order, ct));
        Assert.Equal(3, attempts);
        Assert.Equal(expectedUnits, await _store.UnitsAsync());
        Assert.Null(await _channel.BasicGetAsync(OrderQueue.Ready, true));
        var parked = await _channel.BasicGetAsync(OrderQueue.Dead, true);
        if (failures == 3) Assert.Equal(_order.OrderId.ToString(), parked?.BasicProperties.MessageId);
        else Assert.Null(parked);
    }

    [Fact]
    public async Task Malformed_json_is_parked_without_blocking_the_next_order()
    {
        await _channel.BasicPublishAsync("", OrderQueue.Ready, "broken"u8.ToArray());
        await _queue.PublishAsync(_order, "", default);
        Assert.True(await _queue.ConsumeOneAsync(_store.ApplyAsync));
        var parked = await _channel.BasicGetAsync(OrderQueue.Dead, true);
        Assert.NotNull(parked);
        Assert.Equal("broken"u8.ToArray(), parked.Body.ToArray());
        Assert.True(await _queue.ConsumeOneAsync(_store.ApplyAsync));
        Assert.Equal(7, await _store.UnitsAsync());
    }
}
