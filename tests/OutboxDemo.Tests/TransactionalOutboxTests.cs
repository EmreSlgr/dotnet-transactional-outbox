using OutboxDemo.Infrastructure;
using OutboxDemo.Services;
using Xunit;

namespace OutboxDemo.Tests;

public sealed class TransactionalOutboxTests
{
    [Fact]
    public async Task NaiveDualWrite_WhenBrokerIsOffline_CommitsOrderButLosesEventPermanently()
    {
        using var db = new SqliteDatabase();
        var broker = new SimulatedMessageBroker { IsOnline = false };
        var service = new NaiveOrderService(db, broker);

        var (order, eventPublished, error) = await service.PlaceOrderAsync("CUST-01", 500m);

        Assert.NotNull(order);
        Assert.Equal(1, db.GetOrderCount());
        Assert.False(eventPublished);
        Assert.NotNull(error);
        Assert.Empty(broker.PublishedMessages);
    }

    [Fact]
    public void OutboxOrderService_WritesOrderAndOutboxMessageAtomically()
    {
        using var db = new SqliteDatabase();
        var service = new OutboxOrderService(db);

        var (order, eventId) = service.PlaceOrder("CUST-02", 750m);

        Assert.Equal(1, db.GetOrderCount());
        var outboxMessages = db.GetAllOutboxMessages();
        var msg = Assert.Single(outboxMessages);
        Assert.Equal(eventId, msg.Id);
        Assert.Contains(order.Id, msg.Payload);
        Assert.Null(msg.ProcessedAtUtc);
        Assert.Equal(0, msg.RetryCount);
        Assert.False(msg.IsDeadLettered);
    }

    [Fact]
    public void OutboxOrderService_WhenMidTransactionFails_RollsBackBothOrderAndOutbox()
    {
        using var db = new SqliteDatabase();
        var service = new OutboxOrderService(db);

        Assert.Throws<InvalidOperationException>(() =>
            service.PlaceOrder("CUST-03", 1000m, simulateDbFailureAfterOrderInsert: true));

        Assert.Equal(0, db.GetOrderCount());
        Assert.Empty(db.GetAllOutboxMessages());
    }

    [Fact]
    public async Task OutboxRelayWorker_RecoversAllEventsOnceBrokerReturnsOnline()
    {
        using var db = new SqliteDatabase();
        var broker = new SimulatedMessageBroker { IsOnline = false };
        var consumer = new IdempotentEventConsumer(db);
        broker.OnMessageDelivered += async env => await consumer.HandleAsync(env);

        var service = new OutboxOrderService(db);
        var worker = new OutboxRelayWorker(db, broker, maxRetries: 3);

        service.PlaceOrder("CUST-04", 200m);
        service.PlaceOrder("CUST-05", 300m);

        // Attempt 1 while broker is offline
        var firstRun = await worker.ProcessPendingBatchAsync();
        Assert.Equal(0, firstRun.Published);
        Assert.Equal(2, firstRun.Failed);
        Assert.Equal(0, firstRun.DeadLettered);
        Assert.Equal(0, consumer.UniqueProcessedCount);

        // Broker recovers -> Attempt 2 succeeds
        broker.IsOnline = true;
        var secondRun = await worker.ProcessPendingBatchAsync();
        Assert.Equal(2, secondRun.Published);
        Assert.Equal(0, secondRun.Failed);
        Assert.Equal(2, consumer.UniqueProcessedCount);

        var messages = db.GetAllOutboxMessages();
        Assert.All(messages, m => Assert.NotNull(m.ProcessedAtUtc));
    }

    [Fact]
    public async Task OutboxRelayWorker_DoesNotRepublishAlreadyProcessedMessages()
    {
        using var db = new SqliteDatabase();
        var broker = new SimulatedMessageBroker { IsOnline = true };
        var service = new OutboxOrderService(db);
        var worker = new OutboxRelayWorker(db, broker);

        service.PlaceOrder("CUST-06", 150m);

        var run1 = await worker.ProcessPendingBatchAsync();
        var run2 = await worker.ProcessPendingBatchAsync();

        Assert.Equal(1, run1.Published);
        Assert.Equal(0, run2.Published);
        Assert.Single(broker.PublishedMessages);
    }

    [Fact]
    public async Task OutboxRelayWorker_MovesMessageToDeadLetterAfterMaxRetries()
    {
        using var db = new SqliteDatabase();
        var broker = new SimulatedMessageBroker { IsOnline = false };
        var service = new OutboxOrderService(db);
        var worker = new OutboxRelayWorker(db, broker, maxRetries: 3);

        service.PlaceOrder("CUST-07", 400m);

        await worker.ProcessPendingBatchAsync(); // Retry 1
        await worker.ProcessPendingBatchAsync(); // Retry 2
        var thirdRun = await worker.ProcessPendingBatchAsync(); // Retry 3 -> Dead-Letter

        Assert.Equal(1, thirdRun.DeadLettered);

        var msg = Assert.Single(db.GetAllOutboxMessages());
        Assert.True(msg.IsDeadLettered);
        Assert.Equal(3, msg.RetryCount);
        Assert.NotNull(msg.LastError);

        // Even after broker comes back, dead-lettered message is skipped until manual intervention
        broker.IsOnline = true;
        var fourthRun = await worker.ProcessPendingBatchAsync();
        Assert.Equal(0, fourthRun.Published);
        Assert.Empty(broker.PublishedMessages);
    }

    [Fact]
    public async Task IdempotentEventConsumer_IgnoresDuplicateAtLeastOnceDeliveries()
    {
        using var db = new SqliteDatabase();
        var broker = new SimulatedMessageBroker { IsOnline = true };
        var consumer = new IdempotentEventConsumer(db);
        broker.OnMessageDelivered += async env => await consumer.HandleAsync(env);

        var service = new OutboxOrderService(db);
        var worker = new OutboxRelayWorker(db, broker);

        service.PlaceOrder("CUST-08", 999m);
        await worker.ProcessPendingBatchAsync();

        // Simulate duplicate redelivery of the exact same envelope
        var envelope = Assert.Single(broker.PublishedMessages);
        var secondHandleResult = await consumer.HandleAsync(envelope);
        var thirdHandleResult = await consumer.HandleAsync(envelope);

        Assert.False(secondHandleResult);
        Assert.False(thirdHandleResult);
        Assert.Equal(1, consumer.UniqueProcessedCount);
        Assert.Equal(2, consumer.DuplicateIgnoredCount);
    }

    [Fact]
    public void OutboxOrderService_RejectsNonPositiveOrderAmountViaCheckConstraint()
    {
        using var db = new SqliteDatabase();
        var service = new OutboxOrderService(db);

        Assert.ThrowsAny<Exception>(() => service.PlaceOrder("CUST-09", 0m));
        Assert.Equal(0, db.GetOrderCount());
        Assert.Empty(db.GetAllOutboxMessages());
    }
}
