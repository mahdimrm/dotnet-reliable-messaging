using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Messaging;
using Orders.Ordering;
using Orders.Outbox;
using Orders.Sales;
using RabbitMQ.Client;
using Xunit;

namespace Orders.Tests;

public sealed class DeliveryTests(Infrastructure infra) : IClassFixture<Infrastructure>, IAsyncLifetime
{
    private readonly OrderPlaced _order = new(Guid.NewGuid(), 7);
    private readonly PlaceOrderHandler _handler = new(infra.Db);
    private readonly OutboxStore _outbox = new(infra.Db);
    private readonly SalesProjection _sales = new(infra.Db);
    private OutboxDispatcher _dispatcher = null!;
    private PlaceOrder Command => new(_order.OrderId, _order.Units);
    private IChannel _channel = null!;
    private OrderQueue _queue = null!;

    public async Task InitializeAsync()
    {
        _dispatcher = new OutboxDispatcher(_outbox, NullLogger<OutboxDispatcher>.Instance);
        _channel = await OrderQueue.OpenAsync(infra.Connection);
        _queue = new OrderQueue(_channel, NullLogger<OrderQueue>.Instance);
        await _channel.QueuePurgeAsync(OrderQueue.Ready);
        await _channel.QueuePurgeAsync(OrderQueue.Dead);
        await using var db = await infra.Db.CreateDbContextAsync();
        await db.Outbox.ExecuteDeleteAsync();
        await db.Orders.ExecuteDeleteAsync();
        await db.Inbox.ExecuteDeleteAsync();
        await db.Sales.ExecuteDeleteAsync();
        db.Sales.Add(new SalesTotal());
        await db.SaveChangesAsync();
    }

    public async Task DisposeAsync() => await _channel.DisposeAsync();

    [Fact]
    public async Task Concurrent_requests_with_one_id_create_one_event_and_reject_a_changed_quantity()
    {
        var requests = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => _handler.HandleAsync(Command)));
        Assert.Single(requests, result => result == Placement.Created);
        Assert.Equal(9, requests.Count(result => result == Placement.Duplicate));
        Assert.Equal(Placement.Conflict, await _handler.HandleAsync(Command with { Units = 8 }));
        Assert.True(await _dispatcher.DispatchOneAsync(_queue.PublishAsync));
        Assert.False(await _dispatcher.DispatchOneAsync(_queue.PublishAsync));
        Assert.True(await _queue.ConsumeOneAsync(_sales.ApplyAsync));
        Assert.Equal(7, await _sales.UnitsAsync());
    }

    [Fact]
    public async Task Unroutable_publish_leaves_the_event_pending()
    {
        await _handler.HandleAsync(Command);
        await _channel.QueueDeleteAsync(OrderQueue.Ready);
        await Assert.ThrowsAsync<RabbitMQ.Client.Exceptions.PublishReturnException>(
            () => _dispatcher.DispatchOneAsync(_queue.PublishAsync));
        Assert.Null(await _outbox.ClaimAsync());
        await using var db = await infra.Db.CreateDbContextAsync();
        var pending = await db.Outbox.SingleAsync(x => x.LeaseId == null && x.PublishedAt == null);
        Assert.Equal("PublishReturnException", pending.LastError);
        await MakeDueAsync();
        await using var restored = await OrderQueue.OpenAsync(infra.Connection);
        var queue = new OrderQueue(restored, NullLogger<OrderQueue>.Instance);
        Assert.True(await _dispatcher.DispatchOneAsync(queue.PublishAsync));
        Assert.True(await queue.ConsumeOneAsync(_sales.ApplyAsync));
        Assert.Equal(7, await _sales.UnitsAsync());
    }

    [Fact]
    public async Task Crash_after_broker_confirm_republishes_without_double_counting()
    {
        await _handler.HandleAsync(Command);
        var abandoned = Assert.IsType<OutboxLease>(await _outbox.ClaimAsync());
        await _queue.PublishAsync(abandoned.Event, abandoned.TraceParent, default);
        // No completion call: recovery must work even when no catch or finally runs.
        await MakeDueAsync();

        Assert.True(await _dispatcher.DispatchOneAsync(_queue.PublishAsync));
        Assert.True(await _queue.ConsumeOneAsync(_sales.ApplyAsync));
        Assert.True(await _queue.ConsumeOneAsync(_sales.ApplyAsync));
        Assert.False(await _queue.ConsumeOneAsync(_sales.ApplyAsync));
        Assert.Equal(7, await _sales.UnitsAsync());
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
                await _sales.ApplyAsync(order, ct);
                throw new IOException("Process lost before ack");
            }));
        }
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!await _queue.ConsumeOneAsync(_sales.ApplyAsync, timeout.Token))
            await Task.Delay(25, timeout.Token);
        Assert.Equal(7, await _sales.UnitsAsync());
    }

    [Fact]
    public async Task Racing_consumers_only_increment_once()
    {
        var applied = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => _sales.ApplyAsync(_order)));
        Assert.Single(applied, result => result);
        Assert.Equal(7, await _sales.UnitsAsync());
    }

    [Theory]
    [InlineData(2, 7)]
    [InlineData(3, 0)]
    public async Task Transient_failures_are_retried_then_parked(int failures, long expectedUnits)
    {
        await _queue.PublishAsync(_order, "", default);
        int attempts = 0;
        await _queue.ConsumeOneAsync((order, ct) =>
            ++attempts <= failures ? throw new TimeoutException() : _sales.ApplyAsync(order, ct));
        Assert.Equal(3, attempts);
        Assert.Equal(expectedUnits, await _sales.UnitsAsync());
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
        Assert.True(await _queue.ConsumeOneAsync(_sales.ApplyAsync));
        var parked = await _channel.BasicGetAsync(OrderQueue.Dead, true);
        Assert.NotNull(parked);
        Assert.Equal("broken"u8.ToArray(), parked.Body.ToArray());
        Assert.True(await _queue.ConsumeOneAsync(_sales.ApplyAsync));
        Assert.Equal(7, await _sales.UnitsAsync());
    }

    [Fact]
    public async Task One_worker_can_claim_an_event_and_the_old_token_cannot_change_a_new_claim()
    {
        await _handler.HandleAsync(Command);
        var claims = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => _outbox.ClaimAsync()));
        var first = Assert.Single(claims.OfType<OutboxLease>());
        Assert.Equal(1, first.Attempt);

        await MakeDueAsync();
        var second = Assert.IsType<OutboxLease>(await _outbox.ClaimAsync());
        Assert.NotEqual(first.Token, second.Token);
        Assert.Equal(2, second.Attempt);
        Assert.False(await _outbox.CompleteAsync(first));
        Assert.False(await _outbox.RescheduleAsync(first, "timeout"));
        Assert.True(await _outbox.CompleteAsync(second));
        Assert.Null(await _outbox.ClaimAsync());
    }

    [Fact]
    public async Task An_in_flight_publish_does_not_block_another_order()
    {
        await _handler.HandleAsync(Command);
        var first = Assert.IsType<OutboxLease>(await _outbox.ClaimAsync());
        var other = Command with { OrderId = Guid.NewGuid() };
        await _handler.HandleAsync(other);
        var second = Assert.IsType<OutboxLease>(await _outbox.ClaimAsync());
        Assert.Equal(other.OrderId, second.Event.OrderId);
        Assert.True(await _outbox.CompleteAsync(second));
        Assert.True(await _outbox.CompleteAsync(first));
    }

    [Fact]
    public async Task An_outbox_write_failure_rolls_back_the_order()
    {
        var handler = new PlaceOrderHandler(infra.CreateFactory(new InvalidPayloadInterceptor()));
        await Assert.ThrowsAsync<DbUpdateException>(() => handler.HandleAsync(Command));

        await using var db = await infra.Db.CreateDbContextAsync();
        Assert.False(await db.Orders.AnyAsync());
        Assert.False(await db.Outbox.AnyAsync());
    }

    [Fact]
    public async Task Failed_projection_rolls_back_its_receipt_so_delivery_can_retry()
    {
        await using var db = await infra.Db.CreateDbContextAsync();
        await db.Sales.ExecuteDeleteAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => _sales.ApplyAsync(_order));
        Assert.False(await db.Inbox.AnyAsync());
        db.Sales.Add(new SalesTotal());
        await db.SaveChangesAsync();
        Assert.True(await _sales.ApplyAsync(_order));
        Assert.Equal(7, await _sales.UnitsAsync());
    }

    [Fact]
    public async Task Concurrent_distinct_orders_do_not_lose_increments()
    {
        var orders = Enumerable.Range(1, 10).Select(i => new OrderPlaced(Guid.NewGuid(), i)).ToArray();
        await Task.WhenAll(orders.Select(order => _sales.ApplyAsync(order)));
        Assert.Equal(55, await _sales.UnitsAsync());
    }

    private async Task MakeDueAsync()
    {
        await using var db = await infra.Db.CreateDbContextAsync();
        await db.Outbox.Where(x => x.OrderId == _order.OrderId)
            .ExecuteUpdateAsync(set => set.SetProperty(x => x.AvailableAt, DateTime.UnixEpoch));
    }
}
