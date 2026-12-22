# Transactional Outbox Pattern in C# .NET 10

![.NET](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet)
![C#](https://img.shields.io/badge/C%23-14-239120?logo=csharp)
![Database](https://img.shields.io/badge/SQLite-In--Memory%20ACID-003B57?logo=sqlite)
![Tests](https://img.shields.io/badge/xUnit-8%20Passing%20Tests-brightgreen?logo=xunit)
![License](https://img.shields.io/badge/license-MIT-blue.svg)

Bu repo, fintech, e-ticaret ve dağıtık mikroservis sistemlerinde **Dual-Write (Çift Yazma) Problemi** nedeniyle oluşan sessiz veri tutarsızlığını ve bu sorunun **Transactional Outbox Pattern + Idempotent Consumer** mimarisiyle nasıl kesin olarak çözüldüğünü gösteren uygulamalı bir **.NET 10** simülasyonudur.

---

## 📌 Problem: Dual-Write (Çift Yazma) Neden Tehlikelidir?

Bir servis hem kendi veritabanına yazıp hem de harici bir mesaj kuyruğuna (RabbitMQ, Kafka, Webhook) olay (event) göndermeye çalıştığında, bu iki kaynak tek bir ACID transaction altında birleşemez:

1. Kullanıcı 750 TL'lik sipariş verir; sipariş `Orders` tablosuna başarıyla kaydedilir (`COMMIT`).
2. Servis hemen ardından fatura ve kargo servislerini tetiklemek için `OrderCreatedEvent` mesajını broker'a (RabbitMQ / Kafka) göndermeye çalışır.
3. 💥 **Kritik Hata:** Tam o anda ağ kopar veya broker geçici olarak yanıt vermez (`Connection refused`).
4. **Sonuç:** Veritabanında sipariş **"Onaylandı"** görünür ama ne fatura kesilir ne de kargo servisi haberdar olur. **Event kalıcı olarak kaybolur.**

---

## 🛡️ Çözüm: Transactional Outbox + Idempotent Consumer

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

## 🔄 Mimari Akış Şeması (Mermaid Sequence Diagram)

```mermaid
sequenceDiagram
    autonumber
    actor Client as İstemci (Web / Mobil)
    participant API as OutboxOrderService
    participant DB as SQLite / RDBMS (ACID)
    participant Relay as OutboxRelayWorker
    participant Broker as Message Broker (Kafka / RabbitMQ)
    participant Consumer as IdempotentEventConsumer

    rect rgb(230, 245, 255)
    note over Client,DB: 1. Atomik Yazma (Broker Offline Olsa Bile Güvenli)
    Client->>API: POST /orders (750 TL)
    API->>DB: BEGIN TRANSACTION
    API->>DB: INSERT INTO Orders
    API->>DB: INSERT INTO OutboxMessages (ProcessedAt = NULL)
    API->>DB: COMMIT
    API-->>Client: 201 Created
    end

    rect rgb(255, 243, 224)
    note over Relay,Broker: 2. Broker Kesintisi & Otomatik Retry
    Relay->>DB: SELECT Pending OutboxMessages
    Relay->>Broker: Publish(OrderCreatedEvent)
    Broker--xRelay: Connection Refused (Offline)
    Relay->>DB: UPDATE RetryCount = RetryCount + 1
    end

    rect rgb(232, 245, 233)
    note over Relay,Consumer: 3. Kurtarma (Recovery) & Idempotent Tüketim
    Relay->>DB: SELECT Pending OutboxMessages
    Relay->>Broker: Publish(OrderCreatedEvent)
    Broker->>Consumer: Deliver(EventId)
    Consumer->>DB: INSERT OR IGNORE INTO ProcessedEvents (EventId)
    Broker-->>Relay: ACK
    Relay->>DB: UPDATE ProcessedAtUtc = NOW()
    end
```

---

## 📂 Proje Yapısı

```text
dotnet-transactional-outbox/
├── dotnet-transactional-outbox.slnx
├── src/OutboxDemo/
│   ├── Models/DomainModels.cs                # Order, OrderCreatedEvent, OutboxMessage
│   ├── Infrastructure/
│   │   ├── SqliteDatabase.cs                 # ACID şema (Orders, OutboxMessages, ProcessedEvents)
│   │   ├── SimulatedMessageBroker.cs         # Kontrollü kesinti ve event teslim simülatörü
│   │   └── IdempotentEventConsumer.cs        # At-Least-Once duplicate koruması
│   ├── Services/
│   │   ├── NaiveOrderService.cs              # ❌ Dual-Write anti-pattern
│   │   ├── OutboxOrderService.cs             # ✅ Atomik ACID Outbox yazıcı
│   │   └── OutboxRelayWorker.cs              # ✅ Retry & Dead-Letter destekli arka plan relay
│   └── Program.cs                            # Canlı terminal simülasyonu
└── tests/OutboxDemo.Tests/
    └── TransactionalOutboxTests.cs           # 8 adet kapsamlı xUnit birim testi
```

---

## 🚀 Kurulum ve Çalıştırma

### Canlı Simülasyonu Çalıştır
```bash
dotnet run --project src/OutboxDemo/OutboxDemo.csproj
```

### Birim Testlerini Çalıştır (xUnit)
```bash
dotnet test
```

---

## 🧪 Test Senaryoları (8 xUnit Test)

| Test | Doğrulanan Davranış |
| :--- | :--- |
| `NaiveDualWrite_WhenBrokerIsOffline_CommitsOrderButLosesEventPermanently` | Dual-Write yönteminde broker kesintisinde event'in kalıcı olarak kaybolduğunu kanıtlar. |
| `OutboxOrderService_WritesOrderAndOutboxMessageAtomically` | Sipariş ve Outbox kaydının aynı transaction içinde atomik yazıldığını doğrular. |
| `OutboxOrderService_WhenMidTransactionFails_RollsBackBothOrderAndOutbox` | Transaction ortasında hata oluştuğunda her iki tablonun da geri alındığını (rollback) doğrular. |
| `OutboxRelayWorker_RecoversAllEventsOnceBrokerReturnsOnline` | Broker geri geldiğinde bekleyen tüm mesajların eksiksiz iletildiğini doğrular. |
| `OutboxRelayWorker_DoesNotRepublishAlreadyProcessedMessages` | İşlenmiş (`ProcessedAtUtc != NULL`) mesajların tekrar yayınlanmadığını doğrular. |
| `OutboxRelayWorker_MovesMessageToDeadLetterAfterMaxRetries` | Maksimum deneme sayısını aşan mesajların Dead-Letter durumuna alındığını doğrular. |
| `IdempotentEventConsumer_IgnoresDuplicateAtLeastOnceDeliveries` | Ağ gecikmesiyle mükerrer gelen aynı `EventId`'nin ikinci kez işlenmediğini doğrular. |
| `OutboxOrderService_RejectsNonPositiveOrderAmountViaCheckConstraint` | Geçersiz tutarlı siparişlerin DB constraint ile engellendiğini doğrular. |

---

## 🔗 Serinin Diğer Repoları

- 🚦 **[ASP.NET Core Rate Limiting](https://github.com/EmreSlgr/aspnetcore-rate-limiting)** — Sliding Window API koruması
- ⚡ **[Race Condition & Double-Spend Defense](https://github.com/EmreSlgr/dotnet-race-condition-double-spend)** — Eşzamanlılık ve çifte harcama koruması
- 🛡️ **[Transactional Idempotency](https://github.com/EmreSlgr/dotnet-transactional-idempotency)** — Ağ kesintisi & retry mükerrer tahsilat koruması
- 🔄 **[Mobile Offline-First Sync Engine](https://github.com/EmreSlgr/mobile-offline-first-sync-engine)** — Delta Sync & LWW çakışma çözümü
- 🧩 **[.NET 10 Server-Driven UI Engine](https://github.com/EmreSlgr/dotnet-server-driven-ui)** — SemVer, ETag 304 & SwiftUI/Jetpack Compose
