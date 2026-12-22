using OutboxDemo.Infrastructure;
using OutboxDemo.Models;

namespace OutboxDemo.Services;

public sealed record RelayBatchResult(int Published, int Failed, int DeadLettered);

/// <summary>
/// Background relay worker that polls pending OutboxMessages, publishes them to the broker,
/// marks them ProcessedAtUtc on success, increments RetryCount on transient failures,
/// and moves poison messages to Dead-Letter after MaxRetries.
/// </summary>
public sealed class OutboxRelayWorker
{
    private readonly SqliteDatabase _db;
    private readonly SimulatedMessageBroker _broker;
    private readonly int _maxRetries;

    public OutboxRelayWorker(SqliteDatabase db, SimulatedMessageBroker broker, int maxRetries = 3)
    {
        _db = db;
        _broker = broker;
        _maxRetries = maxRetries;
    }

    public async Task<RelayBatchResult> ProcessPendingBatchAsync(int batchSize = 20, CancellationToken ct = default)
    {
        var pending = FetchPendingMessages(batchSize);
        int published = 0, failed = 0, deadLettered = 0;

        foreach (var msg in pending)
        {
            try
            {
                await _broker.PublishAsync(msg.Id, msg.EventType, msg.Payload, ct);
                MarkAsProcessed(msg.Id);
                published++;
            }
            catch (Exception ex)
            {
                var nextRetryCount = msg.RetryCount + 1;
                var isDeadLetter = nextRetryCount >= _maxRetries;
                MarkAsFailed(msg.Id, nextRetryCount, ex.Message, isDeadLetter);
                failed++;
                if (isDeadLetter)
                {
                    deadLettered++;
                }
            }
        }

        return new RelayBatchResult(published, failed, deadLettered);
    }

    private List<OutboxMessage> FetchPendingMessages(int batchSize)
    {
        using var conn = _db.OpenConnection();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT Id, EventType, Payload, OccurredAtUtc, ProcessedAtUtc, RetryCount, LastError, IsDeadLettered
            FROM OutboxMessages
            WHERE ProcessedAtUtc IS NULL AND IsDeadLettered = 0
            ORDER BY OccurredAtUtc ASC
            LIMIT $limit;
            """;
        cmd.Parameters.AddWithValue("$limit", batchSize);

        var messages = new List<OutboxMessage>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            messages.Add(new OutboxMessage(
                Id: reader.GetString(0),
                EventType: reader.GetString(1),
                Payload: reader.GetString(2),
                OccurredAtUtc: DateTime.Parse(reader.GetString(3)),
                ProcessedAtUtc: null,
                RetryCount: reader.GetInt32(5),
                LastError: reader.IsDBNull(6) ? null : reader.GetString(6),
                IsDeadLettered: false));
        }

        return messages;
    }

    private void MarkAsProcessed(string messageId)
    {
        using var conn = _db.OpenConnection();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE OutboxMessages
            SET ProcessedAtUtc = $processedAt, LastError = NULL
            WHERE Id = $id;
            """;
        cmd.Parameters.AddWithValue("$processedAt", DateTime.UtcNow.ToString("O"));
        cmd.Parameters.AddWithValue("$id", messageId);
        cmd.ExecuteNonQuery();
    }

    private void MarkAsFailed(string messageId, int retryCount, string error, bool isDeadLetter)
    {
        using var conn = _db.OpenConnection();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE OutboxMessages
            SET RetryCount = $retryCount,
                LastError = $error,
                IsDeadLettered = $deadLetter
            WHERE Id = $id;
            """;
        cmd.Parameters.AddWithValue("$retryCount", retryCount);
        cmd.Parameters.AddWithValue("$error", error);
        cmd.Parameters.AddWithValue("$deadLetter", isDeadLetter ? 1 : 0);
        cmd.Parameters.AddWithValue("$id", messageId);
        cmd.ExecuteNonQuery();
    }
}
