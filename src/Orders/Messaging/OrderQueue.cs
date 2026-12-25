using Orders.Ordering;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;

namespace Orders.Messaging;

public sealed class OrderQueue(IChannel channel, ILogger<OrderQueue> log)
{
    public const string Ready = "orders.placed.v1";
    public const string Dead = "orders.dead.v1";
    public static readonly ActivitySource Tracing = new("Orders.Messaging");

    public static async Task<IChannel> OpenAsync(IConnection connection, CancellationToken ct = default)
    {
        var channel = await connection.CreateChannelAsync(new CreateChannelOptions(
            publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
        foreach (var name in new[] { Ready, Dead })
            await channel.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false,
                cancellationToken: ct);
        return channel;
    }

    public async Task PublishAsync(OrderPlaced order, string parent, CancellationToken ct)
    {
        ActivityContext.TryParse(parent, null, out var context);
        using var span = Tracing.StartActivity("publish order", ActivityKind.Producer, context);
        span?.SetTag("order.id", order.OrderId.ToString());
        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            MessageId = order.OrderId.ToString(),
            Headers = new Dictionary<string, object?> { ["traceparent"] = span?.Id ?? parent }
        };
        await SendAsync(Ready, properties, JsonSerializer.SerializeToUtf8Bytes(order), ct);
    }

    private async Task SendAsync(string queue, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        await channel.BasicPublishAsync("", queue, mandatory: true, properties, body, timeout.Token);
    }

    public async Task<bool> ConsumeOneAsync(Func<OrderPlaced, CancellationToken, Task<bool>> apply,
        CancellationToken ct = default)
    {
        var delivery = await channel.BasicGetAsync(Ready, autoAck: false, ct);
        if (delivery is null) return false;

        var properties = delivery.BasicProperties;
        var parent = properties.Headers?.TryGetValue("traceparent", out var value) == true && value is byte[] bytes
            ? Encoding.UTF8.GetString(bytes) : null;
        ActivityContext.TryParse(parent, null, isRemote: true, out var context);
        using var span = Tracing.StartActivity("project order", ActivityKind.Consumer, context);
        span?.SetTag("order.id", properties.MessageId);

        OrderPlaced? order;
        try { order = JsonSerializer.Deserialize<OrderPlaced>(delivery.Body.Span); }
        catch (JsonException) { order = null; }

        if (order is null || order.OrderId == Guid.Empty || order.Units is < 1 or > 10000 ||
            order.OrderId.ToString() != properties.MessageId)
        {
            await ParkAsync(delivery, "invalid-message", ct);
            return true;
        }

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var applied = await apply(order, ct);
                span?.SetTag("order.duplicate", !applied);
                break;
            }
            catch (Exception ex) when (ex is NpgsqlException { IsTransient: true } or TimeoutException)
            {
                log.LogWarning("Projection timed out or lost connectivity for {Id}, attempt {Attempt}",
                    order.OrderId, attempt);
                if (attempt == 3)
                {
                    await ParkAsync(delivery, "retries-exhausted", ct);
                    return true;
                }
                await Task.Delay(TimeSpan.FromMilliseconds(100 * attempt), ct);
            }
        }

        await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, ct);
        return true;
    }

    private async Task ParkAsync(BasicGetResult delivery, string reason, CancellationToken ct)
    {
        // Confirm the parked copy before releasing the original delivery.
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = delivery.BasicProperties.MessageId,
            Headers = new Dictionary<string, object?> { ["reason"] = reason }
        };
        await SendAsync(Dead, properties, delivery.Body, ct);
        log.LogWarning("Parked message {Id} in {Queue}: {Reason}", properties.MessageId, Dead, reason);
        await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, ct);
    }
}
