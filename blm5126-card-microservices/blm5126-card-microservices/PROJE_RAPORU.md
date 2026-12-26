# BLM5126 İleri Yazılım Mimarisi - Kredi Kartı Finansal İşlem Simülasyonu

## 1. Konu Tanımı, Senaryolar ve İşlevsel Olmayan Gereksinimler
Bu proje, kredi kartı provizyon, limit yönetimi, dolandırıcılık (fraud) kontrolü, hesap defteri (ledger) ve müşteri bildirimi/denetim izi süreçlerini mikroservis mimarisi ile birbirinden bağımsız servisler hâlinde modelleyen bir finansal işlem simülasyonudur.

### Temel Kullanım Senaryoları
1. Kart tanımlama ve durum yönetimi (`ACTIVE` / `BLOCKED`).
2. Provizyon alma (limit kontrolü ve dolandırıcılık kuralı).
3. Çift çekim önleme (`Idempotency-Key`).
4. Telafi (fraud reddi durumunda ayrılan limitin serbest bırakılması).
5. Asenkron defter (`DEBIT`) ve bildirim/audit kaydı üretimi.

## 2. Analiz Modeli (UML Kullanım Senaryosu)
- Müşteri / Test Kullanıcısı: Kart oluşturma, durum değiştirme, ekstre ve audit kayıtlarını görüntüleme.
- Üye İşyeri / POS: Provizyon isteği gönderme (`<<include>>` Fraud ve Velocity kontrolü).

## 3. Tasarım Modeli (Provizyon, Outbox ve Saga)
1. Web istemci `POST /api/transactions/authorize` isteğini `Idempotency-Key` ile Nginx API Gateway'e iletir. Transaction Service bir correlation ID üretir (veya gelen `X-Correlation-ID` değerini korur) ve aşağı akış servislerine iletir.
2. Transaction Service idempotency key'i `PROCESSING` durumuyla kaydeder. Aynı key/payload tekrar gelirse tamamlanmış sonucu döndürür; farklı payload ile tekrar kullanılırsa `409 Conflict` verir. Eşzamanlı tekrarlar ikinci provizyonu başlatmaz.
3. `card-service`, SQLite `BEGIN IMMEDIATE` işlemiyle kartın durum/limit kontrolünü ve rezervasyonu atomik yapar. Rezervasyon key'i tekrar güvenlidir.
4. `fraud-service`, Redis 60 saniyelik sayaç ve tutar kuralını (`>= 25000 TL` veya 60 sn içinde `> 3` işlem) değerlendirir. Fraud reddi veya Fraud Service kesintisinde limit telafi edilir. Telafi anlık olarak yapılamazsa saga compensation tablosuna kalıcı görev yazılır; worker exponential backoff ile tekrar dener. Yeniden başlatma sırasında yarım kalmış `PROCESSING` kayıtları `FAILED` yapılır, failure event'i outbox'a ve rezervasyon iadesi compensation tablosuna eklenir.
5. Transaction sonucu ve RabbitMQ olayı aynı SQLite transaction'ında Outbox tablosuna yazılır. Arka plan yayınlayıcısı olayı durable `card.events` exchange'ine publisher confirm ile yollar; başarısız yayınlar gecikmeli exponential backoff ile tekrar denenir.
6. `ledger-service` onaylı işlemleri, `notification-audit-service` tüm transaction olaylarını işler. İki tüketici de başarılı DB yazımından sonra ack verir. Transaction ID / `(event_type, tx_id)` unique kısıtları tekrar teslimi etkisizleştirir; hatalı mesajlar dead-letter queue'ya yönlendirilir.

```mermaid
sequenceDiagram
    participant UI as Web UI / Gateway
    participant TX as Transaction Service
    participant Card as Card Service
    participant Fraud as Fraud Service
    participant DB as Transaction DB + Outbox
    participant MQ as RabbitMQ
    participant Ledger as Ledger Service
    participant Audit as Notification/Audit

    UI->>TX: authorize + Idempotency-Key + Correlation-ID
    TX->>DB: PROCESSING kaydı (benzersiz key)
    TX->>Card: limit rezerve et (aynı correlation ID)
    Card-->>TX: rezervasyon sonucu
    TX->>Fraud: risk kontrolü
    Fraud-->>TX: APPROVE / DECLINE
    alt Onay
        TX->>DB: AUTHORIZED + outbox olayı (tek DB transaction)
    else Red
        TX->>Card: rezervasyonu telafi et
        TX->>DB: DECLINED/FAILED + outbox olayı
    end
    TX-->>UI: transaction sonucu
    DB->>MQ: outbox worker, publisher confirm + retry
    MQ-->>Ledger: TransactionAuthorized
    MQ-->>Audit: transaction olayı
    Ledger->>Ledger: tx_id unique ile idempotent yazım
    Audit->>Audit: (event_type, tx_id) unique ile idempotent yazım
```

## 4. Mimari Tasarım
- `api-gateway` (Nginx 1.27)
- `card-service` (FastAPI + SQLite)
- `fraud-service` (FastAPI + Redis)
- `transaction-service` (FastAPI + SQLite + RabbitMQ Publisher)
- `ledger-service` (FastAPI + SQLite + RabbitMQ Consumer)
- `notification-audit-service` (FastAPI + SQLite + RabbitMQ Consumer)

### Container görünümü
```mermaid
flowchart LR
    User[POS / Demo User] --> Gateway[Nginx API Gateway]
    Gateway --> TX[Transaction Service]
    Gateway --> Card[Card Service]
    Gateway --> Fraud[Fraud Service]
    Gateway --> Ledger[Ledger Service]
    Gateway --> Audit[Notification / Audit Service]
    TX --> Card
    TX --> Fraud
    Card --> CardDB[(Cards SQLite)]
    Fraud --> Redis[(Redis velocity counters)]
    TX --> TxDB[(Transactions + Outbox SQLite)]
    TX -->|durable events| Rabbit{{RabbitMQ card.events}}
    Rabbit --> Ledger
    Rabbit --> Audit
    Ledger --> LedgerDB[(Ledger SQLite)]
    Audit --> AuditDB[(Audit SQLite)]
```

### Dayanıklılık ve gözlemlenebilirlik
- Transactional Outbox, işlem kaydı ile event üretimini atomik tutar; yayın retry/backoff ve RabbitMQ publisher confirms kullanır.
- Saga compensation worker başarısız limit iadesini kalıcı olarak tekrar dener. `GET /api/transactions/sagas/{tx_id}` telafi durumunu, `GET /api/transactions/metrics` işlem/outbox/telafi sayaçlarını verir.
- Tüketiciler durable queue, manual ack, `prefetch_count=1` ve dead-letter queue kullanır. DB unique key'leri at-least-once teslimatı idempotent etkiye dönüştürür.
- Correlation ID HTTP istekleri boyunca ve RabbitMQ event payload'ında taşınır; servis loglarında transaction ID ile birlikte bulunur.
- Docker Compose healthcheck'leri servis hazır olmadan bağımlı servisleri başlatmaz.

### Doğrulama
`tests/test_live_flow.py` gerçek HTTP servisleri üzerinde healthcheck'leri, provizyonu, correlation ID'yi, idempotency replay ve çakışmasını, eşzamanlı aynı-key isteklerini, Outbox yayınını, Ledger/Audit yayılımını, fraud telafisini, negatif tutar reddini ve hatalı mesajların DLQ'ya yönlendirilmesini doğrular. `tests/test_outbox_unit.py` transaction+event commit'ini, publisher confirm/retry durum geçişini, yarım kalmış Saga recovery'sini ve compensation retry davranışını izole test eder. GitHub Actions bu testleri her push ve pull request'te çalıştırır.

```bash
cd blm5126-card-microservices
docker compose up -d --build
docker compose run --rm \
  -v "$PWD/tests:/tests:ro" \
  transaction-service python -m unittest discover -s /tests -v
```

## 5. Çözümün Değerlendirilmesi ve İyileştirme Önerileri
- Demo SQLite kullandığından tek Transaction Service instance varsayar. Yatay ölçeklemede PostgreSQL, satır kilitleme/claim mekanizması ve çoklu publisher koordinasyonu gerekir.
- Outbox teslimatı at-least-once'dur; ağ kesintisinde broker confirm alındıktan sonra DB işaretlemesi yapılamazsa event tekrar gelebilir. Consumer idempotency bu nedenle gereklidir.
- DLQ içeriği için kontrollü inceleme ve replay operasyonu gerekir; demo otomatik DLQ replay yapmaz.
- Üretim ortamı için mTLS, JWT/servis kimliği, hız sınırlama, OpenTelemetry trace export, secret yönetimi ve PostgreSQL eklenebilir.
