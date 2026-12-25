using Npgsql;
using OpenTelemetry;
using OpenTelemetry.Trace;
using Orders;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);
string Required(string key) => builder.Configuration.GetConnectionString(key)
    ?? throw new InvalidOperationException($"Set ConnectionStrings__{key}.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(Required("Postgres")));
builder.Services.AddSingleton<OrderStore>();
builder.Services.AddSingleton(new ConnectionFactory
{
    Uri = new Uri(Required("Rabbit")),
    AutomaticRecoveryEnabled = false // Relay recreates the channel after a failed delivery.
});
builder.Services.AddHostedService<Relay>();
using var traces = Sdk.CreateTracerProviderBuilder()
    .AddSource(OrderQueue.Tracing.Name)
    .SetSampler(new AlwaysOnSampler())
    .AddConsoleExporter()
    .Build();

var app = builder.Build();
await app.Services.GetRequiredService<OrderStore>().InitializeAsync();

app.MapPut("/orders/{id:guid}", async (Guid id, OrderInput body, OrderStore store, CancellationToken ct) =>
{
    if (id == Guid.Empty || body.Units is < 1 or > 10000)
        return Results.BadRequest("Supply a nonempty UUID and 1 to 10000 units.");

    using var span = OrderQueue.Tracing.StartActivity("accept order");
    span?.SetTag("order.id", id.ToString());
    var order = new OrderPlaced(id, body.Units);
    return await store.PlaceAsync(order, ct) switch
    {
        Placement.Created => Results.Accepted(value: order),
        Placement.Duplicate => Results.Ok(order),
        _ => Results.Conflict("Order ID already exists with a different quantity.")
    };
});
app.MapGet("/sales", async (OrderStore store, CancellationToken ct) =>
    Results.Ok(new { units = await store.UnitsAsync(ct) }));
app.Run();

record OrderInput(int Units);
