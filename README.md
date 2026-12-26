# BLM5126 · İleri Yazılım Mimarisi

Kredi kartı finansal işlem simülasyonu, bağımsız mikroservisler ve asenkron olay işleme ile geliştirilmiştir.

## Servisler

- **Card Service** — kart ve limit rezervasyonları.
- **Fraud Service** — Redis tabanlı hız ve yüksek tutar risk kontrolü.
- **Transaction Service** — provizyon akışı, Saga telafisi ve Transactional Outbox.
- **Ledger Service** — onaylı hareketlerin asenkron defteri.
- **Notification/Audit Service** — transaction event'lerinin denetim izi.
- **Nginx API Gateway** — tarayıcı ve API isteklerinin yönlendirilmesi.

## Çalıştırma

```bash
cd blm5126-card-microservices
docker compose up -d --build
```

Arayüz: `http://localhost:8080` · RabbitMQ yönetimi: `http://localhost:15672`

## Mimari özellikler

- İşlem sonucu ve event aynı veritabanı transaction'ında Outbox'a yazılır; RabbitMQ publisher confirms ve exponential backoff kayıp event riskini azaltır.
- Fraud reddi veya servis kesintisinde limit telafisi Saga compensation tablosuna kalıcı görev olarak yazılır ve retry edilir; servis yeniden başladığında yarım kalmış `PROCESSING` işlemleri `FAILED` olarak işaretlenip güvenli telafiye alınır.
- Idempotency key/payload eşleşmesi doğrulanır; aynı key ile farklı istek `409` döndürür. Kart rezervasyonları ve event tüketicileri duplicate teslimata dayanıklıdır.
- Correlation ID servis çağrıları, event payload'ı ve JSON logları boyunca taşınır. `GET /api/transactions/metrics` temel işlem/outbox/telafi sayaçlarını; `GET /api/transactions/sagas/{tx_id}` telafi durumunu sunar.
- RabbitMQ tüketicileri manual ack ve dead-letter queue kullanır. Hatalı event'ler sessizce kaybolmaz; DLQ'ya yönlendirilir.

## Entegrasyon testi

Çalışan Compose servislerine karşı uçtan uca senaryoları çalıştırır:

```bash
docker compose run --rm \
  -v "$PWD/tests:/tests:ro" \
  transaction-service python -m unittest discover -s /tests -v
```

Testler; Outbox atomicity/publisher confirm ve retry davranışını, saga compensation'ı; ayrıca beş servisin sağlık uç noktalarını, provizyon/idempotency akışını, eşzamanlı aynı-key isteklerini, Ledger/Audit yayılımını, fraud telafisini ve geçersiz tutar reddini kontrol eder.
Bu testler GitHub Actions tarafından push ve pull request'lerde otomatik çalıştırılır.

## Canlı sistem demosu

Türkçe açıklama panelleriyle mimariyi ve gerçek tarayıcı/API akışını gösteren güncel demo (MP4/WebM):

- [Canlı demo (MP4)](sistem-canli-demo.mp4)
- [Canlı demo (WebM)](sistem-canli-demo.webm)

Video yaklaşık iki dakika sürer; beş servisin sağlık durumunu ve rollerini, gerçek provizyon girdisi/yanıtını, Transactional Outbox ve RabbitMQ üzerinden Ledger/Audit kayıtlarını, idempotency replay'i ve fraud reddinde Saga limit telafisini adım adım açıklar.

Teslim için [Proje Raporu (PDF)](blm5126-card-microservices/blm5126-card-microservices/PROJE_RAPORU.pdf) veya düzenlenebilir [Markdown kaynağı](blm5126-card-microservices/blm5126-card-microservices/PROJE_RAPORU.md) kullanılabilir. Rapor; gereksinimleri, UML kullanım/sequence diyagramlarını, bileşen görünümünü, testleri ve sınırlamaları kapsar. Mimari kararlar için ayrıca [Outbox/Saga ADR'sine](blm5126-card-microservices/blm5126-card-microservices/docs/adr/0001-reliable-transaction-events.md) bakın.
