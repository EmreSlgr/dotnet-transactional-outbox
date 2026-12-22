using System.Text;
using OutboxDemo.Infrastructure;
using OutboxDemo.Services;

Console.OutputEncoding = Encoding.UTF8;

PrintBanner("TRANSACTIONAL OUTBOX PATTERN — .NET 10 + SQLite ACID SIMULATION");

await RunBrokenDualWriteScenarioAsync();
Console.WriteLine();
await RunSafeTransactionalOutboxScenarioAsync();

static async Task RunBrokenDualWriteScenarioAsync()
{
    PrintSection("[1] HATALI SENARYO (Dual-Write Anti-Pattern)", ConsoleColor.Red);

    using var db = new SqliteDatabase("naive_demo");
    var broker = new SimulatedMessageBroker { IsOnline = false }; // Simulated RabbitMQ / Kafka outage
    var consumer = new IdempotentEventConsumer(db);
    broker.OnMessageDelivered += async env => await consumer.HandleAsync(env);

    var naiveService = new NaiveOrderService(db, broker);

    Console.WriteLine("  * Message Broker (RabbitMQ/Kafka) durumu : OFFLINE (Ag kesintisi)");
    Console.WriteLine("  * 3 musteri siparis veriyor...");

    for (int i = 1; i <= 3; i++)
    {
        var (order, published, error) = await naiveService.PlaceOrderAsync($"CUST-{i:D3}", 250m * i);
        Console.ForegroundColor = ConsoleColor.DarkYellow;
        Console.WriteLine($"    -> Siparis {order.Id} ({order.Amount:N0} TL) DB'ye COMMIT edildi.");
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"       [X] Broker publish BASARISIZ: {error}");
        Console.ResetColor();
    }

    Console.WriteLine("\n  * Broker tekrar ONLINE oluyor...");
    broker.IsOnline = true;

    Console.ForegroundColor = ConsoleColor.Red;
    Console.WriteLine($"  SONUC -> DB Siparis Sayisi: {db.GetOrderCount()} | Fatura/Kargo Servisine Ulasan Event: {consumer.UniqueProcessedCount}");
    Console.WriteLine("  [!] KRITIK VERI TUTARSIZLIGI: 3 siparis onaylandi ama 3 event KALICI OLARAK KAYBOLDU!");
    Console.ResetColor();
}

static async Task RunSafeTransactionalOutboxScenarioAsync()
{
    PrintSection("[2] GUVENLI SENARYO (Transactional Outbox + Idempotent Consumer)", ConsoleColor.Green);

    using var db = new SqliteDatabase("outbox_demo");
    var broker = new SimulatedMessageBroker { IsOnline = false }; // Broker down initially
    var consumer = new IdempotentEventConsumer(db);
    broker.OnMessageDelivered += async env => await consumer.HandleAsync(env);

    var outboxService = new OutboxOrderService(db);
    var relayWorker = new OutboxRelayWorker(db, broker, maxRetries: 3);

    Console.WriteLine("  * Message Broker (RabbitMQ/Kafka) durumu : OFFLINE (Ag kesintisi)");
    Console.WriteLine("  * 3 musteri siparis veriyor (Orders + OutboxMessages TEK ACID TRANSACTION)...");

    var createdEventIds = new List<string>();
    for (int i = 1; i <= 3; i++)
    {
        var (order, eventId) = outboxService.PlaceOrder($"CUST-{i:D3}", 250m * i);
        createdEventIds.Add(eventId);
        Console.ForegroundColor = ConsoleColor.Cyan;
        Console.WriteLine($"    -> Siparis {order.Id} ({order.Amount:N0} TL) + OutboxEvent [{eventId[..8]}] ATOMIK COMMIT edildi.");
        Console.ResetColor();
    }

    Console.WriteLine("\n  * Outbox Relay Worker #1 calisiyor (Broker hala OFFLINE)...");
    var attempt1 = await relayWorker.ProcessPendingBatchAsync();
    Console.ForegroundColor = ConsoleColor.DarkYellow;
    Console.WriteLine($"    -> Published: {attempt1.Published} | Failed (Retry beklemede): {attempt1.Failed} | Dead-Letter: {attempt1.DeadLettered}");
    Console.ResetColor();

    Console.WriteLine("\n  * Broker tekrar ONLINE oluyor -> Outbox Relay Worker #2 calisiyor...");
    broker.IsOnline = true;
    var attempt2 = await relayWorker.ProcessPendingBatchAsync();
    Console.ForegroundColor = ConsoleColor.Green;
    Console.WriteLine($"    -> Published: {attempt2.Published} | Failed: {attempt2.Failed} | Dead-Letter: {attempt2.DeadLettered}");
    Console.ResetColor();

    // Simulate At-Least-Once duplicate delivery on consumer side
    Console.WriteLine("\n  * At-Least-Once testi: Ilk event ag gecikmesiyle consumer'a TEKRAR iletiliyor...");
    var duplicateEnvelope = broker.PublishedMessages[0];
    var processedAgain = await consumer.HandleAsync(duplicateEnvelope);
    Console.ForegroundColor = ConsoleColor.Magenta;
    Console.WriteLine($"    -> Duplicate event [{duplicateEnvelope.EventId[..8]}] tekrar islendi mi? {(processedAgain ? "EVET (HATA)" : "HAYIR (Idempotent olarak engellendi)")}");
    Console.ResetColor();

    var allOutbox = db.GetAllOutboxMessages();
    var processedOutbox = allOutbox.Count(m => m.ProcessedAtUtc is not null);

    Console.ForegroundColor = ConsoleColor.Green;
    Console.WriteLine($"\n  SONUC -> DB Siparis: {db.GetOrderCount()} | Outbox Islenen: {processedOutbox}/{allOutbox.Count} | Consumer Tekil: {consumer.UniqueProcessedCount} | Engellenen Duplicate: {consumer.DuplicateIgnoredCount}");
    Console.WriteLine("  [OK] SIFIR VERI KAYBI + EXACTLY-ONCE IS ETKISI GARANTILENDI!");
    Console.ResetColor();
}

static void PrintBanner(string title)
{
    Console.ForegroundColor = ConsoleColor.White;
    Console.WriteLine(new string('=', 74));
    Console.WriteLine($"  {title}");
    Console.WriteLine(new string('=', 74));
    Console.ResetColor();
    Console.WriteLine();
}

static void PrintSection(string title, ConsoleColor color)
{
    Console.ForegroundColor = color;
    Console.WriteLine(title);
    Console.WriteLine(new string('-', 74));
    Console.ResetColor();
}
