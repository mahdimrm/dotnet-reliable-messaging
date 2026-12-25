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
    P->>D: Claim an event for 30 seconds
    P->>R: Publish persistent message
    R-->>P: Confirm
    Note over P,D: Crash here causes a second publish
    P->>D: Complete only if lease ID still matches
    R->>C: Deliver order
    C->>D: Insert inbox ID and increment sales atomically
    Note over C,R: Crash here causes redelivery
    C->>R: Acknowledge
```

**One business effect across multiple deliveries.** The client supplies a UUID in `PUT /orders/{id}` and a JSON body such as `{"units":7}`. Each immutable order produces one event, so the order ID is also its message ID. An explicit EF Core transaction commits the unique inbox receipt and sales increment together. Concurrent consumers cannot both increment the counter. `GET /sales` reports the latest committed projection, which can lag behind accepted orders.

## Implementation rules

1. **Commit the order and event together.** The [command handler](src/Orders/Ordering/PlaceOrderHandler.cs) stages the order and an immutable event snapshot in one EF Core context and calls `SaveChangesAsync` once. The database key decides which request wins. Compare the stored quantity before accepting a duplicate.
2. **Claim work before publishing.** [OutboxStore](src/Orders/Outbox/OutboxStore.cs) reads the oldest eligible candidate and conditionally updates its lease, attempt number and next eligible time. Only the worker that updates one row may publish. Close the context before broker I/O.
3. **Require a confirmed, routable publish.** The [dispatcher](src/Orders/Outbox/OutboxDispatcher.cs) completes or reschedules a row only when the current lease ID matches. A late worker cannot overwrite another worker’s claim.
4. **Commit before acknowledging.** [SalesProjection](src/Orders/Sales/SalesProjection.cs) inserts the inbox receipt and increments the total with `ExecuteUpdateAsync` in the same transaction. An atomic increment preserves concurrent updates from different orders. [OrderQueue](src/Orders/Messaging/OrderQueue.cs) acknowledges the delivery after commit.

Each operation obtains its own context from the pooled [OrdersDbContext](src/Orders/Persistence/OrdersDbContext.cs) factory. The HTTP handler and background worker never share tracked entities.

### Recovering a stalled delivery

| Failure | Recovery |
| --- | --- |
| Publisher receives a failure | Save the exception type and retry after 1, 2, 4, 8, 16, 32, then 60 seconds. |
| Publisher disappears | After 30 seconds another worker can claim the event. PostgreSQL supplies the clock. |
| Publish succeeds but completion fails | The next worker may publish the same event again. The inbox prevents a second increment. |
| Projection times out | Retry twice, after 100 ms and 200 ms. Park exhausted or malformed messages in `orders.dead.v1` before acknowledging the original. |

## Deploy the schema before the service

Compose runs the EF Core [migrations](src/Orders/Persistence/Migrations) as a separate one-shot job before starting the API. To check for model changes, run the following from the repository root.

```sh
dotnet tool restore
ConnectionStrings__Postgres='Host=localhost;Database=orders' dotnet ef migrations has-pending-model-changes --project src/Orders
```

The initial migration targets an empty database. If you have an older development database created before EF migrations, use a fresh Compose project for the drill. Preserve any data you need before switching. The migration does not import unversioned schemas.

[DeliveryTests](tests/Orders.Tests/DeliveryTests.cs) interrupt both commit boundaries, remove the destination queue, force an insert failure, race ten writers and ten consumers, and simulate a late completion after another worker has taken the lease.

## Run integration tests

With Docker running and the .NET 10 SDK installed, run `dotnet test -c Release`. Testcontainers starts separate PostgreSQL and RabbitMQ instances. The tests do not touch the Compose stack.

## Design limits

The sample uses one process, one polling relay and one aggregate row. A worker claims one event at a time to keep the lifetime of each lease predictable. Multiple workers can claim different events concurrently. Completion order can differ from insertion order, which is safe here because addition is commutative.

The delivery guarantee depends on retaining inbox IDs and durable broker state. Parked messages need operator review and replay. Publisher attempts survive restarts. Consumer retry counts reset on redelivery. If more event types are added per order, each needs its own stable ID. A remote payment or email provider would need its own idempotency strategy.

This local exercise omits authentication, broker clustering, automated retention and production secret management.
