# Transactional Outbox Pattern in C# .NET 10

![.NET](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet)
![C#](https://img.shields.io/badge/C%23-14-239120?logo=csharp)
![Database](https://img.shields.io/badge/SQLite-In--Memory%20ACID-003B57?logo=sqlite)
![Tests](https://img.shields.io/badge/xUnit-8%20Passing%20Tests-brightgreen?logo=xunit)
![License](https://img.shields.io/badge/license-MIT-blue.svg)

**[🇹🇷 Türkçe](#-türkçe) | [🇬🇧 English](#-english)**

![Transactional Outbox Pattern Architecture & Live Simulation](docs/outbox-linkedin-visual.png)

---

## 🇹🇷 Türkçe

Bu repo, fintech, e-ticaret ve dağıtık mikroservis sistemlerinde **Dual-Write (Çift Yazma) Problemi** nedeniyle oluşan sessiz veri tutarsızlığını ve bu sorunun **Transactional Outbox Pattern + Idempotent Consumer** mimarisiyle nasıl kesin olarak çözüldüğünü gösteren uygulamalı bir **.NET 10** simülasyonudur.

### 📌 Problem: Dual-Write (Çift Yazma) Neden Tehlikelidir?

Bir servis hem kendi veritabanına yazıp hem de harici bir mesaj kuyruğuna (RabbitMQ, Kafka, Webhook) olay (event) göndermeye çalıştığında, bu iki kaynak tek bir ACID transaction altında birleşemez:

1. Kullanıcı 750 TL'lik sipariş verir; sipariş `Orders` tablosuna başarıyla kaydedilir (`COMMIT`).
2. Servis hemen ardından fatura ve kargo servislerini tetiklemek için `OrderCreatedEvent` mesajını broker'a (RabbitMQ / Kafka) göndermeye çalışır.
3. 💥 **Kritik Hata:** Tam o anda ağ kopar veya broker geçici olarak yanıt vermez (`Connection refused`).
4. **Sonuç:** Veritabanında sipariş **"Onaylandı"** görünür ama ne fatura kesilir ne de kargo servisi haberdar olur. **Event kalıcı olarak kaybolur.**

### 🛡️ Çözüm: Transactional Outbox + Idempotent Consumer

Sipariş kaydı ile yayınlanacak olay (**Outbox Message**), **AYNI ACID Transaction** içinde aynı veritabanına yazılır. Harici broker o an tamamen kapalı olsa bile veri kaybı yaşanmaz:

```sql
BEGIN TRANSACTION;

-- 1. Sipariş kaydı oluşturulur
INSERT INTO Orders (Id, CustomerId, Amount, Status, CreatedAtUtc)
VALUES ($id, $customerId, $amount, 'Confirmed', $now);

-- 2. Yayınlanacak event AYNI transaction içinde Outbox tablosuna yazılır
INSERT INTO OutboxMessages (Id, EventType, Payload, OccurredAtUtc, RetryCount, IsDeadLettered)
VALUES ($eventId, 'OrderCreatedEvent', $payload, $now, 0, 0);

COMMIT; -- Ya ikisi birden kaydolur ya hiçbiri!
```

Bağımsız çalışan **Outbox Relay Worker** (`OutboxRelayWorker`), `ProcessedAtUtc IS NULL` olan kayıtları periyodik olarak okuyup broker'a iletir:
- Broker geçici olarak kapalıysa `RetryCount` artırılır ve mesaj sıradaki turda tekrar denenir.
- `MaxRetries` aşılırsa zehirli mesajlar (poison messages) **`IsDeadLettered = 1`** olarak işaretlenir.
- Ağ gecikmesi nedeniyle aynı mesaj consumer'a iki kez ulaşsa bile (**At-Least-Once Delivery**), tüketici tarafındaki `ProcessedEvents` tablosu (**Idempotent Consumer**) mükerrer işlemi güvenle engeller.

---

## 🇬🇧 English

This repository is a hands-on **.NET 10** simulation demonstrating how the **Dual-Write Problem** causes silent data inconsistency in fintech, e-commerce, and distributed microservices—and how the **Transactional Outbox Pattern + Idempotent Consumer** completely eliminates event loss.

### 📌 The Problem: Why Dual-Write Fails in Production

When a service writes to its local relational database and directly publishes an event to an external message broker (RabbitMQ, Kafka, or webhooks), those two systems cannot participate in a single ACID transaction:

1. A customer places a 750 TL order; the record is committed to the `Orders` table (`COMMIT`).
2. Immediately afterward, the service attempts to publish `OrderCreatedEvent` to the message broker.
3. 💥 **Critical Failure:** The network drops or the broker is temporarily unreachable (`Connection refused`).
4. **Result:** The order is permanently marked **"Confirmed"** in the database, while downstream billing and shipping services **never receive the event**.

### 🛡️ The Solution: Transactional Outbox + Idempotent Consumer

Both the business entity (`Orders`) and the outgoing integration event (`OutboxMessages`) are written inside the **EXACT SAME ACID database transaction**:

- **Atomic Commit / Rollback:** Either both records commit together, or both roll back on failure.
- **Outbox Relay Worker (`OutboxRelayWorker`):** Polls unprocessed records (`ProcessedAtUtc IS NULL AND IsDeadLettered = 0`), publishes them to the broker, tracks `RetryCount`, and moves poison messages to Dead-Letter after `MaxRetries`.
- **Idempotent Consumer (`IdempotentEventConsumer`):** Uses a `ProcessedEvents` deduplication table (`INSERT OR IGNORE`) to guarantee **Exactly-Once business effects** under At-Least-Once delivery.

---

## 🔄 Architecture Flow (Mermaid Sequence Diagram)

```mermaid
sequenceDiagram
    autonumber
    actor Client as Client (Web / Mobile)
    participant API as OutboxOrderService
    participant DB as SQLite / RDBMS (ACID)
    participant Relay as OutboxRelayWorker
    participant Broker as Message Broker (Kafka / RabbitMQ)
    participant Consumer as IdempotentEventConsumer

    rect rgb(230, 245, 255)
    note over Client,DB: 1. Atomic Write (Safe Even When Broker Is Offline)
    Client->>API: POST /orders (750 TL)
    API->>DB: BEGIN TRANSACTION
    API->>DB: INSERT INTO Orders
    API->>DB: INSERT INTO OutboxMessages (ProcessedAt = NULL)
    API->>DB: COMMIT
    API-->>Client: 201 Created
    end

    rect rgb(255, 243, 224)
    note over Relay,Broker: 2. Broker Outage & Automatic Retry
    Relay->>DB: SELECT Pending OutboxMessages
    Relay->>Broker: Publish(OrderCreatedEvent)
    Broker--xRelay: Connection Refused (Offline)
    Relay->>DB: UPDATE RetryCount = RetryCount + 1
    end

    rect rgb(232, 245, 233)
    note over Relay,Consumer: 3. Recovery & Idempotent Consumption
    Relay->>DB: SELECT Pending OutboxMessages
    Relay->>Broker: Publish(OrderCreatedEvent)
    Broker->>Consumer: Deliver(EventId)
    Consumer->>DB: INSERT OR IGNORE INTO ProcessedEvents (EventId)
    Broker-->>Relay: ACK
    Relay->>DB: UPDATE ProcessedAtUtc = NOW()
    end
```

---

## 📂 Project Structure / Proje Yapısı

```text
dotnet-transactional-outbox/
├── dotnet-transactional-outbox.slnx
├── docs/outbox-linkedin-visual.png
├── src/OutboxDemo/
│   ├── Models/DomainModels.cs                # Order, OrderCreatedEvent, OutboxMessage
│   ├── Infrastructure/
│   │   ├── SqliteDatabase.cs                 # ACID schema (Orders, OutboxMessages, ProcessedEvents)
│   │   ├── SimulatedMessageBroker.cs         # Controllable outage & delivery simulator
│   │   └── IdempotentEventConsumer.cs        # At-Least-Once duplicate protection
│   ├── Services/
│   │   ├── NaiveOrderService.cs              # ❌ Dual-Write anti-pattern
│   │   ├── OutboxOrderService.cs             # ✅ Atomic ACID Outbox writer
│   │   └── OutboxRelayWorker.cs              # ✅ Background relay with Retry & Dead-Letter
│   └── Program.cs                            # Live terminal simulation
└── tests/OutboxDemo.Tests/
    └── TransactionalOutboxTests.cs           # 8 comprehensive xUnit tests
```

---

## 🚀 Quick Start / Kurulum ve Çalıştırma

### Run Live Simulation / Canlı Simülasyonu Çalıştır
```bash
dotnet run --project src/OutboxDemo/OutboxDemo.csproj
```

### Run Unit Tests / Birim Testlerini Çalıştır (xUnit)
```bash
dotnet test
```

---

## 🧪 Test Suite (8 xUnit Tests)

| Test | Verified Behavior / Doğrulanan Davranış |
| :--- | :--- |
| `NaiveDualWrite_WhenBrokerIsOffline_CommitsOrderButLosesEventPermanently` | Proves Dual-Write permanently loses events during broker outages. |
| `OutboxOrderService_WritesOrderAndOutboxMessageAtomically` | Verifies Order + OutboxMessage are committed atomically. |
| `OutboxOrderService_WhenMidTransactionFails_RollsBackBothOrderAndOutbox` | Verifies full rollback of both tables on mid-transaction failure. |
| `OutboxRelayWorker_RecoversAllEventsOnceBrokerReturnsOnline` | Verifies all queued events are delivered once broker recovers. |
| `OutboxRelayWorker_DoesNotRepublishAlreadyProcessedMessages` | Ensures already processed messages are never republished. |
| `OutboxRelayWorker_MovesMessageToDeadLetterAfterMaxRetries` | Moves failing poison messages to Dead-Letter after `MaxRetries`. |
| `IdempotentEventConsumer_IgnoresDuplicateAtLeastOnceDeliveries` | Guarantees duplicate deliveries with the same `EventId` are safely ignored. |
| `OutboxOrderService_RejectsNonPositiveOrderAmountViaCheckConstraint` | Enforces domain integrity via SQLite `CHECK (Amount > 0)` constraint. |

---

## 🔗 Related Engineering Showcases

- 🚦 **[ASP.NET Core Rate Limiting](https://github.com/EmreSlgr/aspnetcore-rate-limiting)** — Sliding Window API protection
- ⚡ **[Race Condition & Double-Spend Defense](https://github.com/EmreSlgr/dotnet-race-condition-double-spend)** — Concurrency & double-spend prevention
- 🛡️ **[Transactional Idempotency](https://github.com/EmreSlgr/dotnet-transactional-idempotency)** — Double-charge prevention on retries
- 🔄 **[Mobile Offline-First Sync Engine](https://github.com/EmreSlgr/mobile-offline-first-sync-engine)** — Delta Sync & LWW conflict resolution
- 🧩 **[.NET 10 Server-Driven UI Engine](https://github.com/EmreSlgr/dotnet-server-driven-ui)** — SemVer, ETag 304 & SwiftUI/Jetpack Compose
- 🌐 **[EEL Software Portfolio](https://www.eelsoftware.com/)** — Apps & open-source engineering hub
