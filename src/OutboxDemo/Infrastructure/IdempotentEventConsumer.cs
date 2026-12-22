using Microsoft.Data.Sqlite;

namespace OutboxDemo.Infrastructure;

/// <summary>
/// Downstream consumer (e.g. Billing / Notification service) that guarantees
/// Exactly-Once business effects under At-Least-Once delivery via ProcessedEvents deduplication.
/// </summary>
public sealed class IdempotentEventConsumer
{
    private readonly SqliteDatabase _db;
    private readonly string _consumerName;

    public int UniqueProcessedCount { get; private set; }
    public int DuplicateIgnoredCount { get; private set; }
    public List<string> ProcessedOrderEventIds { get; } = [];

    public IdempotentEventConsumer(SqliteDatabase db, string consumerName = "BillingAndShippingConsumer")
    {
        _db = db;
        _consumerName = consumerName;
    }

    public Task<bool> HandleAsync(BrokerEnvelope envelope)
    {
        using var conn = _db.OpenConnection();
        using var tx = conn.BeginTransaction();

        using var insertCmd = conn.CreateCommand();
        insertCmd.Transaction = tx;
        insertCmd.CommandText = """
            INSERT OR IGNORE INTO ProcessedEvents (EventId, ConsumerName, ProcessedAtUtc)
            VALUES ($eventId, $consumerName, $processedAt);
            """;
        insertCmd.Parameters.AddWithValue("$eventId", envelope.EventId);
        insertCmd.Parameters.AddWithValue("$consumerName", _consumerName);
        insertCmd.Parameters.AddWithValue("$processedAt", DateTime.UtcNow.ToString("O"));

        var rowsAffected = insertCmd.ExecuteNonQuery();
        tx.Commit();

        if (rowsAffected == 0)
        {
            DuplicateIgnoredCount++;
            return Task.FromResult(false);
        }

        UniqueProcessedCount++;
        ProcessedOrderEventIds.Add(envelope.EventId);
        return Task.FromResult(true);
    }
}
