using Npgsql;
using OpenTelemetry;
using OpenTelemetry.Trace;
using Orders.Api;
using Orders.Messaging;
using Orders.Ordering;
using Orders.Outbox;
using Orders.Persistence;
using Orders.Sales;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);
string Required(string key) => builder.Configuration.GetConnectionString(key)
    ?? throw new InvalidOperationException($"Set ConnectionStrings__{key}.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(Required("Postgres")));
builder.Services.AddSingleton<PlaceOrderHandler>();
builder.Services.AddSingleton<OutboxStore>();
builder.Services.AddSingleton<OutboxDispatcher>();
builder.Services.AddSingleton<SalesProjection>();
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
await Database.InitializeAsync(app.Services.GetRequiredService<NpgsqlDataSource>());
app.MapOrders();
app.Run();
