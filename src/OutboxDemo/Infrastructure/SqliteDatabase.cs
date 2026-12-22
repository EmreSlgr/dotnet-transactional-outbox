using Microsoft.Data.Sqlite;
using OutboxDemo.Models;

namespace OutboxDemo.Infrastructure;

/// <summary>
/// Manages an in-memory (shared-cache) or file-backed SQLite database with strict ACID transactions.
/// Keeps a master connection open for the lifetime of the database when running in-memory.
/// </summary>
public sealed class SqliteDatabase : IDisposable
{
    private readonly SqliteConnection _masterConnection;
    public string ConnectionString { get; }

    public SqliteDatabase(string? dbName = null)
    {
        var name = dbName ?? $"outbox_{Guid.NewGuid():N}";
        ConnectionString = $"Data Source={name};Mode=Memory;Cache=Shared";
        _masterConnection = new SqliteConnection(ConnectionString);
        _masterConnection.Open();
        InitializeSchema();
    }

    public SqliteConnection OpenConnection()
    {
        var conn = new SqliteConnection(ConnectionString);
        conn.Open();
        return conn;
    }

    private void InitializeSchema()
    {
        using var cmd = _masterConnection.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS Orders (
                Id TEXT PRIMARY KEY,
                CustomerId TEXT NOT NULL,
                Amount REAL NOT NULL CHECK (Amount > 0),
                Status TEXT NOT NULL,
                CreatedAtUtc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS OutboxMessages (
                Id TEXT PRIMARY KEY,
                EventType TEXT NOT NULL,
                Payload TEXT NOT NULL,
                OccurredAtUtc TEXT NOT NULL,
                ProcessedAtUtc TEXT NULL,
                RetryCount INTEGER NOT NULL DEFAULT 0,
                LastError TEXT NULL,
                IsDeadLettered INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS IX_OutboxMessages_Pending
                ON OutboxMessages (ProcessedAtUtc, IsDeadLettered, OccurredAtUtc);

            CREATE TABLE IF NOT EXISTS ProcessedEvents (
                EventId TEXT PRIMARY KEY,
                ConsumerName TEXT NOT NULL,
                ProcessedAtUtc TEXT NOT NULL
            );
            """;
        cmd.ExecuteNonQuery();
    }

    public int GetOrderCount()
    {
        using var conn = OpenConnection();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM Orders;";
        return Convert.ToInt32(cmd.ExecuteScalar());
    }

    public List<OutboxMessage> GetAllOutboxMessages()
    {
        using var conn = OpenConnection();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT Id, EventType, Payload, OccurredAtUtc, ProcessedAtUtc, RetryCount, LastError, IsDeadLettered
            FROM OutboxMessages
            ORDER BY OccurredAtUtc ASC;
            """;

        var result = new List<OutboxMessage>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            result.Add(new OutboxMessage(
                Id: reader.GetString(0),
                EventType: reader.GetString(1),
                Payload: reader.GetString(2),
                OccurredAtUtc: DateTime.Parse(reader.GetString(3)),
                ProcessedAtUtc: reader.IsDBNull(4) ? null : DateTime.Parse(reader.GetString(4)),
                RetryCount: reader.GetInt32(5),
                LastError: reader.IsDBNull(6) ? null : reader.GetString(6),
                IsDeadLettered: reader.GetInt32(7) == 1));
        }

        return result;
    }

    public void Dispose()
    {
        _masterConnection.Dispose();
    }
}
