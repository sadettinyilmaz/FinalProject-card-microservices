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

## 3. Tasarım Modeli (Provizyon ve Telafi Akışı)
1. Web istemci `POST /api/transactions/authorize` isteğini `Idempotency-Key` ile Nginx API Gateway'e iletir.
2. `transaction-service`, `card-service` üzerinden limit rezervasyonu yapar (`POST /internal/reserve`).
3. `fraud-service`, Redis 60 saniyelik sayaç ve tutar kuralını (`>= 25000 TL` veya 60 sn içinde `> 3` işlem) değerlendirir.
4. Red durumunda `card-service` üzerinde `POST /internal/release` ile limit iade edilir; sonuç RabbitMQ `card.events` exchange'ine yayınlanır.
5. `ledger-service` onaylı işlemleri deftere, `notification-audit-service` tüm olayları denetim izine yazar.

## 4. Mimari Tasarım
- `api-gateway` (Nginx 1.27)
- `card-service` (FastAPI + SQLite)
- `fraud-service` (FastAPI + Redis)
- `transaction-service` (FastAPI + SQLite + RabbitMQ Publisher)
- `ledger-service` (FastAPI + SQLite + RabbitMQ Consumer)
- `notification-audit-service` (FastAPI + SQLite + RabbitMQ Consumer)

## 5. Çözümün Değerlendirilmesi ve İyileştirme Önerileri
- Transactional Outbox deseni ile olay kaybı tamamen sıfırlanabilir.
- Üretim ortamında SQLite yerine servis başına ayrı PostgreSQL kümeleri kullanılabilir.
- mTLS, JWT kimlik doğrulama, hız sınırlama ve OpenTelemetry izleme eklenebilir.
