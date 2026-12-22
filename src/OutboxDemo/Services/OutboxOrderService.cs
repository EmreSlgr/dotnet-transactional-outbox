using System.Text.Json;
using OutboxDemo.Infrastructure;
using OutboxDemo.Models;

namespace OutboxDemo.Services;

/// <summary>
/// SAFE PATTERN (Transactional Outbox):
/// Writes both the Order record and the OutboxMessage record inside a SINGLE ACID database transaction.
/// Either both succeed or both roll back. Zero event loss even during total broker outages.
/// </summary>
public sealed class OutboxOrderService
{
    private readonly SqliteDatabase _db;

    public OutboxOrderService(SqliteDatabase db)
    {
        _db = db;
    }

    public (Order Order, string EventId) PlaceOrder(
        string customerId,
        decimal amount,
        bool simulateDbFailureAfterOrderInsert = false)
    {
        var now = DateTime.UtcNow;
        var order = new Order(
            Id: $"ORD-{Guid.NewGuid().ToString("N")[..8].ToUpperInvariant()}",
            CustomerId: customerId,
            Amount: amount,
            Status: "Confirmed",
            CreatedAtUtc: now);

        var evt = new OrderCreatedEvent(
            EventId: Guid.NewGuid().ToString("N"),
            OrderId: order.Id,
            CustomerId: order.CustomerId,
            Amount: order.Amount,
            OccurredAtUtc: now);

        using var conn = _db.OpenConnection();
        using var tx = conn.BeginTransaction();

        try
        {
            // 1. Insert Order
            using (var orderCmd = conn.CreateCommand())
            {
                orderCmd.Transaction = tx;
                orderCmd.CommandText = """
                    INSERT INTO Orders (Id, CustomerId, Amount, Status, CreatedAtUtc)
                    VALUES ($id, $customerId, $amount, $status, $createdAt);
                    """;
                orderCmd.Parameters.AddWithValue("$id", order.Id);
                orderCmd.Parameters.AddWithValue("$customerId", order.CustomerId);
                orderCmd.Parameters.AddWithValue("$amount", (double)order.Amount);
                orderCmd.Parameters.AddWithValue("$status", order.Status);
                orderCmd.Parameters.AddWithValue("$createdAt", order.CreatedAtUtc.ToString("O"));
                orderCmd.ExecuteNonQuery();
            }

            if (simulateDbFailureAfterOrderInsert)
            {
                throw new InvalidOperationException("Simulated mid-transaction database failure.");
            }

            // 2. Insert OutboxMessage in the EXACT SAME ACID transaction
            using (var outboxCmd = conn.CreateCommand())
            {
                outboxCmd.Transaction = tx;
                outboxCmd.CommandText = """
                    INSERT INTO OutboxMessages (Id, EventType, Payload, OccurredAtUtc, ProcessedAtUtc, RetryCount, LastError, IsDeadLettered)
                    VALUES ($id, $eventType, $payload, $occurredAt, NULL, 0, NULL, 0);
                    """;
                outboxCmd.Parameters.AddWithValue("$id", evt.EventId);
                outboxCmd.Parameters.AddWithValue("$eventType", nameof(OrderCreatedEvent));
                outboxCmd.Parameters.AddWithValue("$payload", JsonSerializer.Serialize(evt));
                outboxCmd.Parameters.AddWithValue("$occurredAt", now.ToString("O"));
                outboxCmd.ExecuteNonQuery();
            }

            tx.Commit();
            return (order, evt.EventId);
        }
        catch
        {
            tx.Rollback();
            throw;
        }
    }
}
