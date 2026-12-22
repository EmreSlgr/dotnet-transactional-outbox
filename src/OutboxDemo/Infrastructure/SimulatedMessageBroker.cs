namespace OutboxDemo.Infrastructure;

public sealed record BrokerEnvelope(string EventId, string EventType, string Payload, DateTime PublishedAtUtc);

/// <summary>
/// Simulates an external message broker (RabbitMQ / Kafka / Webhook endpoint)
/// with controllable network outages and optional duplicate deliveries.
/// </summary>
public sealed class SimulatedMessageBroker
{
    private readonly List<BrokerEnvelope> _published = [];
    public bool IsOnline { get; set; } = true;
    public int FailedPublishAttempts { get; private set; }
    public IReadOnlyList<BrokerEnvelope> PublishedMessages => _published;

    public event Func<BrokerEnvelope, Task>? OnMessageDelivered;

    public async Task PublishAsync(string eventId, string eventType, string payload, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        if (!IsOnline)
        {
            FailedPublishAttempts++;
            throw new IOException("Broker unavailable: Connection refused (simulated RabbitMQ/Kafka outage).");
        }

        var envelope = new BrokerEnvelope(eventId, eventType, payload, DateTime.UtcNow);
        _published.Add(envelope);

        if (OnMessageDelivered is not null)
        {
            await OnMessageDelivered.Invoke(envelope);
        }
    }
}
