using System.Text.Json;
using OutboxDemo.Infrastructure;
using OutboxDemo.Models;

namespace OutboxDemo.Services;

/// <summary>
/// ANTI-PATTERN (Dual-Write):
/// 1) Commits the order to SQLite.
/// 2) Attempts to publish the event directly to the message broker.
/// If the broker is down or network drops between step 1 and step 2,
/// the order is permanently committed in DB while downstream services NEVER receive the event!
/// </summary>
public sealed class NaiveOrderService
{
    private readonly SqliteDatabase _db;
    private readonly SimulatedMessageBroker _broker;

    public NaiveOrderService(SqliteDatabase db, SimulatedMessageBroker broker)
    {
        _db = db;
        _broker = broker;
    }

    public async Task<(Order Order, bool EventPublished, string? Error)> PlaceOrderAsync(
        string customerId,
        decimal amount,
        CancellationToken ct = default)
    {
        var order = new Order(
            Id: $"ORD-{Guid.NewGuid().ToString("N")[..8].ToUpperInvariant()}",
            CustomerId: customerId,
            Amount: amount,
            Status: "Confirmed",
            CreatedAtUtc: DateTime.UtcNow);

        // Step 1: Commit to relational database
        using (var conn = _db.OpenConnection())
        using (var tx = conn.BeginTransaction())
        {
            using var cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT INTO Orders (Id, CustomerId, Amount, Status, CreatedAtUtc)
                VALUES ($id, $customerId, $amount, $status, $createdAt);
                """;
            cmd.Parameters.AddWithValue("$id", order.Id);
            cmd.Parameters.AddWithValue("$customerId", order.CustomerId);
            cmd.Parameters.AddWithValue("$amount", (double)order.Amount);
            cmd.Parameters.AddWithValue("$status", order.Status);
            cmd.Parameters.AddWithValue("$createdAt", order.CreatedAtUtc.ToString("O"));
            cmd.ExecuteNonQuery();
            tx.Commit();
        }

        // Step 2: Dual-write to external broker (NOT part of the DB transaction!)
        var evt = new OrderCreatedEvent(
            EventId: Guid.NewGuid().ToString("N"),
            OrderId: order.Id,
            CustomerId: order.CustomerId,
            Amount: order.Amount,
            OccurredAtUtc: DateTime.UtcNow);

        try
        {
            await _broker.PublishAsync(evt.EventId, nameof(OrderCreatedEvent), JsonSerializer.Serialize(evt), ct);
            return (order, true, null);
        }
        catch (Exception ex)
        {
            // Order is already committed in DB, but event is LOST forever!
            return (order, false, ex.Message);
        }
    }
}
