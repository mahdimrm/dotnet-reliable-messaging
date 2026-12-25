using Orders.Ordering;

namespace Orders.Outbox;

public sealed record OutboxLease(Guid Token, OrderPlaced Event, string TraceParent, int Attempt);
