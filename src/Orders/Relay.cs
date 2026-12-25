using RabbitMQ.Client;

namespace Orders;

public sealed class Relay(OrderStore store, ConnectionFactory broker,
    ILogger<OrderQueue> queueLog, ILogger<Relay> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await broker.CreateConnectionAsync(stoppingToken);
                await using var channel = await OrderQueue.OpenAsync(connection, stoppingToken);
                var queue = new OrderQueue(channel, queueLog);
                while (!stoppingToken.IsCancellationRequested)
                {
                    var sent = await store.DispatchOneAsync(queue.PublishAsync, stoppingToken);
                    var consumed = await queue.ConsumeOneAsync(store.ApplyAsync, stoppingToken);
                    if (!sent && !consumed) await Task.Delay(250, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                log.LogError(ex, "Relay interrupted. Reconnecting in two seconds");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }
}
