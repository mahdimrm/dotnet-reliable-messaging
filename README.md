# What if RabbitMQ goes down after checkout?

A .NET 10 order API accepts an order while RabbitMQ is offline. When the broker returns, the sales total catches up. You can interrupt the publisher or consumer at either commit boundary and verify that the same order only increments sales once.

## Run the outage drill

You need Docker Compose, a POSIX shell, OpenSSL and curl. Start with a fresh project. The script stops and restarts the **broker in this Compose project** and expects zero previous sales.

```sh
./setup.sh
./verify.sh
```

| Step | HTTP result | Projected units |
| --- | --- | --- |
| Stop the broker and submit 7 units | 202 Accepted | 0 |
| Retry with the same order ID | 200 OK | 0 |
| Reuse the ID with 8 units | 409 Conflict | 0 |
| Restart RabbitMQ and poll sales | 200 OK | 7 |

The API binds to localhost on port 5089. Set `API_PORT` to change it. Setup generates local credentials in an ignored `.env` file. No database or broker ports are exposed to the host.

To watch a trace after the drill, run the following. The three spans for the first order share a trace ID. Each HTTP retry starts a new trace.

```sh
docker compose logs api | grep -E 'Activity.(TraceId|DisplayName)'
```

To remove the demo and its data before repeating the drill, run `docker compose down -v`.

## Where duplicates come from

```mermaid
sequenceDiagram
    participant A as API
    participant D as PostgreSQL
    participant P as Publisher
    participant R as RabbitMQ
    participant C as Consumer
    A->>D: Commit order and outbox row together
    A-->>A: Return 202
    P->>D: Lock a pending row
    P->>R: Publish persistent message
    R-->>P: Confirm
    Note over P,D: Crash here causes a second publish
    P->>D: Commit published timestamp
    R->>C: Deliver order
    C->>D: Insert inbox ID and increment sales atomically
    Note over C,R: Crash here causes redelivery
    C->>R: Acknowledge
```

**One business effect across multiple deliveries.** The client supplies a UUID in `PUT /orders/{id}` and a JSON body such as `{"units":7}`. Each immutable order produces one event, so the order ID is also its message ID. A unique inbox key gates the sales increment in the same SQL statement. Concurrent consumers cannot both increment the counter. `GET /sales` reports the latest committed projection, which can lag behind accepted orders.

- [OrderStore](src/Orders/OrderStore.cs) contains both atomic SQL statements and the outbox lock.
- [OrderQueue](src/Orders/OrderQueue.cs) requires a routable message and broker confirmation. It retries transient projection failures twice, after 100 ms and 200 ms. Malformed messages and exhausted retries go to `orders.dead.v1`. The consumer confirms the parked copy before acknowledging the original.
- [Relay](src/Orders/Relay.cs) recreates the connection and channel on failure. Unacknowledged deliveries can return to the queue. A failed publish leaves the outbox row pending.
- [DeliveryTests](tests/Orders.Tests/DeliveryTests.cs) interrupt both commit boundaries, remove the destination queue, race ten writers and ten consumers, and check retry and parking behavior.

## Run integration tests

With Docker running and the .NET 10 SDK installed, run `dotnet test -c Release`. Testcontainers starts separate PostgreSQL and RabbitMQ instances. The tests do not touch the Compose stack.

## Design limits

The sample uses one process, one polling relay and one aggregate row. Holding a row lock while waiting for confirmation simplifies recovery but occupies a database connection. A five-second publish timeout bounds that wait. At higher throughput, measure contention before moving to batched claims and leases.

The delivery guarantee depends on retaining inbox IDs and durable broker state. Parked messages need operator review and replay. Retries reset on process restart. If more event types are added per order, each needs its own stable ID. A remote payment or email provider would need its own idempotency strategy.

This local exercise omits authentication, broker clustering, automated retention and production secret management.
