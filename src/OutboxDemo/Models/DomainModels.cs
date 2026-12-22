namespace OutboxDemo.Models;

public sealed record Order(
    string Id,
    string CustomerId,
    decimal Amount,
    string Status,
    DateTime CreatedAtUtc);

public sealed record OrderCreatedEvent(
    string EventId,
    string OrderId,
    string CustomerId,
    decimal Amount,
    DateTime OccurredAtUtc);

public sealed record OutboxMessage(
    string Id,
    string EventType,
    string Payload,
    DateTime OccurredAtUtc,
    DateTime? ProcessedAtUtc,
    int RetryCount,
    string? LastError,
    bool IsDeadLettered);
