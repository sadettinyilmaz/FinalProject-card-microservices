# Yıldız Teknik Üniversitesi
## BLM5126 — İleri Yazılım Mimarisi
## Dönem Projesi: Kredi Kartı Finansal İşlem Simülasyonu

**Dönem:** 2026–2027 Güz
**Rapor tarihi:** 26 Aralık 2026

## Özet

Bu proje, kredi kartı provizyonunu beş bağımsız uygulama servisine ayıran bir mikroservis sistemidir. Kart limiti ayrılır, işlem Fraud Service tarafından değerlendirilir ve sonuç Transaction Service'te kalıcılaştırılır. Onaylanan işlemler RabbitMQ üzerinden Ledger Service'e; onay, ret ve hata olayları ise Notification/Audit Service'e asenkron iletilir. Dağıtık işlem sınırlarında kayıp olayları ve yarım kalan limit rezervasyonlarını ele almak için Transactional Outbox ve Saga telafisi uygulanmıştır.

Çözüm, ders yönergesindeki kredi kartı finansal işlem simülasyonu konusunu seçer; beş uygulama servisi şartını karşılar ve basit bir web arayüzüyle işlevsel kullanımı gösterir. Bu rapor konu ve gereksinimleri, UML analiz/tasarım modellerini, bileşen seçimlerini, uygulama ve doğrulama yaklaşımını, sınırlamaları ve geliştirme önerilerini açıklar.

## 1. Konu, kapsam ve hedefler

### 1.1 Problem tanımı

Kart provizyonu tek bir veritabanı işlemi değildir: kart limitinin ayrılması, fraud kararı, işlem sonucunun kaydı ve birden fazla aşağı akış servisine olay gönderilmesi gerekir. Bu adımlar farklı servisler ve veri depoları arasında gerçekleştiğinde servis/broker kesintileri, tekrar teslim ve süreç ortasında çökme tutarsızlık riski yaratır.

Proje, bu süreci mikroservislerle modelleyerek servis sınırlarını, senkron istekleri, asenkron olaylaşmayı, telafi işlemlerini ve idempotent davranışı çalışan bir örnek üzerinde gösterir. Kart ve işlem verileri simülasyon amaçlıdır; gerçek ödeme ağına, bankaya veya gerçek kart numaralarına bağlanılmaz.

### 1.2 Kapsam içi senaryolar

1. Kullanıcı yeni bir simüle kart oluşturur ve kartları listeler.
2. Kart `ACTIVE` veya `BLOCKED` durumuna alınır.
3. Üye işyeri/POS, tutar ve kartla provizyon isteği gönderir.
4. Kart servisi kart durumunu ve kullanılabilir limiti kontrol ederek tutarı atomik ayırır.
5. Fraud servisi tutar ve son 60 saniyedeki işlem sayısına göre karar verir.
6. Onaylı işlem için Ledger kaydı; bütün sonuç olayları için Audit kaydı asenkron oluşturulur.
7. Aynı idempotency anahtarı tekrar kullanıldığında yeni bir provizyon oluşturulmaz; anahtar farklı içerikle kullanılırsa istek çakışma olarak reddedilir.
8. Fraud reddi, bağımlı servis kesintisi veya işlem yarıda kalması halinde limit rezervasyonu telafi edilir ya da kalıcı telafi kuyruğunda yeniden denenir.
9. Kullanıcı ekstreyi, transaction kayıtlarını ve audit kayıtlarını görüntüler; işletim metrikleri ve saga durumları sorgulanabilir.

### 1.3 Kapsam dışı

Gerçek kart verisi/PAN işleme, banka veya ödeme kuruluşu entegrasyonu, kimlik doğrulama ve yetkilendirme, gerçek para mutabakatı, üretim SLA'sı ve otomatik DLQ replay bu eğitim prototipinin kapsamı dışındadır.

## 2. Gereksinimler

### 2.1 İşlevsel gereksinimler

| Kimlik | Gereksinim | Uygulama karşılığı |
|---|---|---|
| FR-01 | Yeni kart oluşturma, listeleme ve kart durumunu değiştirme | Card Service `/cards` API'leri |
| FR-02 | Yalnız aktif kartta ve yeterli kullanılabilir limitte rezervasyon yapma | Card Service atomik `reserve` işlemi |
| FR-03 | Kart, tutar ve işyeri bilgisiyle provizyon başlatma | Transaction Service `/authorize` |
| FR-04 | Yüksek tutar ve işlem sıklığı kurallarını değerlendirme | Fraud Service `/check`; Redis sayacı |
| FR-05 | Onay, ret ve hata sonuçlarını kalıcılaştırma | Transaction Service SQLite işlemleri |
| FR-06 | Onaylı işlemi ekstreye, transaction olaylarını audit izine aktarma | RabbitMQ tüketicileri: Ledger ve Audit |
| FR-07 | Tekrarlı istekleri güvenli ele alma; anahtar/payload uyuşmazlığını reddetme | `Idempotency-Key`; uyuşmazlıkta HTTP 409 |
| FR-08 | Başarısız/yarım kalmış akışta ayrılan limiti serbest bırakma ve tekrar deneme | Kalıcı Saga compensation worker |
| FR-09 | İşlem, outbox, ekstre ve audit bilgilerini sorgulama | Gateway üzerinden servis sorgu API'leri |
| FR-10 | Bir isteği servisler ve mesajlar boyunca takip edebilme | `X-Correlation-ID`, yapılandırılmış log ve event payload'ı |

Fraud kuralı prototipte şu şekilde tanımlıdır: tutar **25.000 TL veya üzerindeyse** yüksek tutar riski oluşur; son 60 saniyedeki kontrol sayısı **3'ü aşarsa** hız sınırı riski oluşur. Her iki kuralda da risk skoru ret eşiğine ulaşır.

### 2.2 İşlevsel olmayan gereksinimler ve karşılanma biçimi

| Nitelik | Tasarım hedefi | Çözüm / mevcut sınır |
|---|---|---|
| Veri bütünlüğü | Kart limitini aşmamak, tekrarlarla mükerrer işlem üretmemek | SQLite `BEGIN IMMEDIATE`, unique idempotency key ve atomik rezervasyon |
| Mesaj dayanıklılığı | Veritabanına kaydedilen sonuç için olayın kaybolma riskini azaltmak | Transactional Outbox; kalıcı RabbitMQ exchange/queue; publisher confirm ve retry |
| Hata toleransı | Servis/broker kesintisinde işlemi izlenebilir tutmak ve kurtarmak | Kalıcı compensation/outbox kayıtları, retry/backoff, restart recovery, DLQ |
| Tutarlılık | Servisler arası ortak veritabanı kullanmadan sonuçları yakınsatmak | Yerel transaction + Saga telafisi; Ledger/Audit için eventual consistency |
| İzlenebilirlik | İstek ve event zincirini araştırabilmek | Correlation ID, servis adı/istek bilgisi içeren JSON logları, metrik ve saga uçları |
| Dağıtım | Geliştirme ortamında tekrarlanabilir kurulum | Docker Compose, servis healthcheck'leri ve bağımlılık hazır olma koşulları |
| Modülerlik | Servis sorumluluklarını ayırıp bağımsız değiştirebilmek | Servis başına API, SQLite veritabanı veya Redis; gateway ile tek giriş |
| Ölçeklenebilirlik | Senkron provizyonu event tüketiminden ayırmak | Ledger/Audit asenkron tüketicidir; ancak mevcut SQLite/tek publisher düzeni yatay ölçek için tasarlanmamıştır |
| Güvenlik | Gerçek hassas ödeme verisini prototipte kullanmamak | Yalnız simüle ve maskeli kart gösterimi; kimlik doğrulama, mTLS ve secret yönetimi uygulanmamıştır |

Rapor kapsamında sayısal gecikme, throughput, kullanılabilirlik veya yük testi SLA'sı ölçülmemiştir; performans hedefleri üretim garantisi olarak değerlendirilmemelidir.

## 3. Analiz modeli

### 3.1 Aktörler ve kullanım senaryoları

- **Kart sahibi / demo kullanıcısı:** kart oluşturur, durum ve kullanılabilir limiti görüntüler; provizyon, ekstre ve audit sonucunu inceler.
- **Üye işyeri / POS:** provizyon isteği ve idempotency anahtarını gönderir, işlem sonucunu alır.
- **Operatör / geliştirici:** health, metrik, saga ve DLQ bilgileriyle prototipin işletimini gözlemler.

```mermaid
flowchart LR
    User["Kart sahibi / Demo kullanıcısı"]
    POS["Üye işyeri / POS"]
    Ops["Operatör"]

    subgraph System["Kredi Kartı İşlem Sistemi"]
        UC1(["Kart oluştur / listele"])
        UC2(["Kartı aktif et / bloke et"])
        UC3(["Provizyon isteği gönder"])
        UC4(["Kart ve limit kontrolü"])
        UC5(["Fraud kontrolü"])
        UC6(["Ledger ekstresini görüntüle"])
        UC7(["Audit kayıtlarını görüntüle"])
        UC8(["Metrik ve Saga durumunu incele"])
    end

    User --> UC1
    User --> UC2
    User --> UC3
    User --> UC6
    User --> UC7
    POS --> UC3
    UC3 -. "include" .-> UC4
    UC3 -. "include" .-> UC5
    Ops --> UC8
```

### 3.2 Başlıca kullanım senaryosu: provizyon

**Ön koşul:** kart sistemde kayıtlıdır; provizyon isteğinde pozitif tutar, işyeri ve benzersiz `Idempotency-Key` bulunur.
**Başarılı akış:** Transaction Service isteği kaydeder; Card Service limiti ayırır; Fraud Service onay verir; işlem `AUTHORIZED` olur ve Outbox'a event yazılır; yanıt istemciye döner; Ledger ve Audit tüketicileri mesajları sonradan işler.
**Alternatif akışlar:** kart bloke/limit yetersiz ise provizyon reddedilir; fraud ret verirse ayrılmış limit serbest bırakılır; aynı anahtar ve aynı payload önceki sonucu döndürür; aynı anahtar farklı payload ile kullanılırsa HTTP 409 döner.
**Hata akışı:** Card/Fraud servisine ulaşılamazsa uygun hata sonucu kaydedilir ve gerekiyorsa limit telafisi kalıcı kuyruğa alınır; Transaction Service süreç ortasında kapanırsa başlangıç kurtarması `PROCESSING` kaydını başarısız olarak tamamlar ve telafiyi planlar.

## 4. Tasarım modeli ve mimari

### 4.1 Servis/bileşen kataloğu

Sistem **beş uygulama mikroservisinden** oluşur. Nginx API Gateway, Redis ve RabbitMQ altyapı bileşenleridir; beş uygulama servisi sayısına dahil değildir.

| Bileşen | Sorumluluk | Teknoloji / veri |
|---|---|---|
| API Gateway | Web arayüzü ve dış API isteklerini ilgili servise yönlendirmek | Nginx |
| Card Service | Simüle kart, durum, kullanılabilir limit, rezervasyon ve limit iadesi | FastAPI, SQLite |
| Fraud Service | Tutar/hız risk puanı ve karar üretmek | FastAPI, Redis |
| Transaction Service | Provizyon orkestrasyonu, idempotency, işlem durumu, Outbox ve Saga | FastAPI, SQLite, RabbitMQ publisher |
| Ledger Service | Yalnız onaylı işlemleri ekstre/ledger kaydına çevirmek | FastAPI, SQLite, RabbitMQ consumer |
| Notification/Audit Service | Transaction olaylarını audit izine kaydetmek | FastAPI, SQLite, RabbitMQ consumer |
| Mesaj aracısı | Kalıcı fanout event dağıtımı ve DLQ | RabbitMQ |

Uygulama servisleri birbirlerinin veritabanını okumaz. Her servis kendi API'sini sunar ve kendi veri deposunun sahibidir.

### 4.2 Dağıtım ve bileşen görünümü

```mermaid
flowchart LR
    Client["Tarayıcı / POS"]
    Gateway["Nginx API Gateway"]
    Card["Card Service"]
    Fraud["Fraud Service"]
    Tx["Transaction Service"]
    Ledger["Ledger Service"]
    Audit["Notification / Audit Service"]
    CardDB[("Card SQLite")]
    TxDB[("Transaction + Outbox SQLite")]
    FraudDB[("Redis velocity counter")]
    Broker{{"RabbitMQ card.events"}}
    LedgerDB[("Ledger SQLite")]
    AuditDB[("Audit SQLite")]

    Client --> Gateway
    Gateway --> Card
    Gateway --> Fraud
    Gateway --> Tx
    Gateway --> Ledger
    Gateway --> Audit
    Tx -->|"reserve / release"| Card
    Tx -->|"risk check"| Fraud
    Card --> CardDB
    Fraud --> FraudDB
    Tx --> TxDB
    Tx -->|"outbox publisher"| Broker
    Broker --> Ledger
    Broker --> Audit
    Ledger --> LedgerDB
    Audit --> AuditDB
```

### 4.3 Provizyon sequence modelleri

```mermaid
sequenceDiagram
    actor POS as POS / Tarayıcı
    participant GW as Gateway
    participant TX as Transaction Service
    participant Card as Card Service
    participant Fraud as Fraud Service
    participant DB as Transaction DB

    POS->>GW: Provizyon isteği ve idempotency key
    GW->>TX: İstek ve correlation ID
    TX->>DB: Anahtar kontrolü ve PROCESSING kaydı
    TX->>Card: Limit rezerve et
    Card-->>TX: Rezervasyon sonucu
    TX->>Fraud: Tutar ve hız kontrolü
    Fraud-->>TX: Onay veya ret kararı
    alt Onay
        TX->>DB: AUTHORIZED ve Outbox event birlikte kaydedilir
    else Ret veya hata
        TX->>Card: Rezervasyonu serbest bırak
        TX->>DB: Sonuç ve Outbox event kaydedilir
    end
    TX-->>POS: Provizyon sonucu
```

```mermaid
sequenceDiagram
    participant TX as Transaction Service
    participant DB as Outbox DB
    participant MQ as RabbitMQ
    participant Ledger as Ledger Service
    participant Audit as Audit Service

    TX->>DB: İşlem durumu ve event atomik kaydedilir
    loop Broker onayı alınana kadar retry
        DB->>MQ: Kalıcı event yayınla
        MQ-->>DB: Publisher confirm
    end
    MQ-->>Ledger: TransactionAuthorized
    MQ-->>Audit: Transaction event
    Ledger->>Ledger: tx_id unique, kaydet ve ACK
    Audit->>Audit: event_type ve tx_id unique, kaydet ve ACK
```

### 4.4 Örnek API alışverişi

Gateway üzerinden provizyon çağrısı:

```http
POST /api/transactions/authorize
Idempotency-Key: demo-key-001
X-Correlation-ID: demo-correlation-001
Content-Type: application/json

{
  "card_id": "a1b2c3d4",
  "amount": 1250,
  "merchant": "Demo Market"
}
```

Başarılı yanıtın temel alanları `tx_id`, `status: "AUTHORIZED"`, `reason`, `card_id`, `amount` ve `correlation_id` değerleridir. Aynı istek tekrarında önceki transaction kimliği ve replay bilgisi döner; event yayımı ve Ledger/Audit yazımları HTTP yanıtından sonra asenkron tamamlanabilir. Fraud reddi transaction sonucu olarak döner; ret edilen tutar Ledger'da debit yaratmaz.

### 4.5 Mimari kararlar

#### Transactional Outbox ve at-least-once mesajlaşma

İşlem sonucu ile yayınlanacak event aynı SQLite transaction'ında kaydedilir. Arka plan worker'ı kalıcı Outbox satırını RabbitMQ'ya publisher confirm ile yollar; başarısız denemeyi sonraki zamana planlar. Broker onayı alınmış fakat Outbox satırı işaretlenemeden süreç kapanmış olabilir; bu nedenle teslimat **at-least-once** varsayılır, exactly-once olduğu iddia edilmez. Consumer tarafındaki benzersiz anahtarlar tekrar teslimin etkisini sınırlar.

#### Saga telafisi

Kart limiti rezervasyonu ile fraud kararı farklı servislerde olduğundan ortak ACID transaction kullanılmaz. İşlemin devamı başarısız olduğunda rezervasyon iadesi denenir; iade başarısızsa `saga_compensations` tablosuna kalıcı görev yazılır ve exponential backoff ile tekrar denenir. Yeniden başlatma sırasında yarım kalmış `PROCESSING` kayıtları `FAILED` olarak uzlaştırılır, failure event'i ve limit iadesi görevi oluşturulur.

#### Idempotency ve atomik rezervasyon

Transaction idempotency anahtarı veritabanında benzersizdir. Aynı anahtar ve aynı istek önceki sonucu tekrar kullanır; payload uyuşmazlığı HTTP 409'dur. Kart rezervasyonu `BEGIN IMMEDIATE` ile limit kontrolü ve azaltımını tek yerel veritabanı işleminde yapar. Rezervasyon ve iade çağrıları aynı anahtarla tekrar güvenlidir.

#### Event tüketimi ve hata kuyruğu

RabbitMQ exchange/queue'ları durable'dır. Ledger ve Audit consumer'ları mesajı veritabanı işlemi başarılı olduktan sonra ack eder; bozuk veya işlenemeyen mesajlar servislerine ait DLQ'lara yönlenir. Ledger, `TransactionAuthorized` olaylarını işler; Audit bütün transaction olaylarını saklar.

#### İzlenebilirlik ve sağlık

`X-Correlation-ID` gelen istekte korunur veya üretilir; servisler arası çağrılara ve event payload'ına aktarılır. JSON logları servis ve correlation bilgisi taşır. Healthcheck uçları Compose başlangıç bağımlılıklarında kullanılır. Transaction Service `/metrics` ve `/sagas/{tx_id}` uçları Outbox ve compensation durumunu gözlemlemeyi sağlar.

Bu kararların gerekçeleri ve alternatifler [ADR 0001](docs/adr/0001-reliable-transaction-events.md) belgesinde kayıtlıdır.

## 5. Uygulama ve işletim

### 5.1 Teknoloji seçimi

- **Python, FastAPI ve Pydantic:** hafif HTTP API'leri ve istek şeması doğrulaması.
- **SQLite:** her uygulama servisi için ayrı, eğitim ortamında kolayca çalıştırılabilen kalıcı veri deposu.
- **Redis:** Fraud Service'in 60 saniyelik hız sayacı.
- **RabbitMQ:** servisler arası asenkron ve dayanıklı olay dağıtımı.
- **Nginx:** tek giriş adresi ve statik demo arayüzü.
- **Docker Compose:** servisleri ve bağımlılıklarını tek komutla başlatma; healthcheck'lerle hazır olma kontrolü.
- **GitHub Actions:** push ve pull request'lerde Compose tabanlı test iş akışı.

### 5.2 Başlatma ve test

Repo kökünden:

```bash
cd blm5126-card-microservices/blm5126-card-microservices
docker compose up -d --build
```

Web arayüzü `http://localhost:8080` adresindedir; RabbitMQ yönetim arayüzü geliştirme ortamında `http://localhost:15672` adresinden açılır.

Çalışan Compose servislerine karşı testler:

```bash
docker compose run --rm \
  -v "$PWD/tests:/tests:ro" \
  transaction-service python -m unittest discover -s /tests -v
```

Otomatik testler beş `unittest` senaryosundan oluşur: HTTP servis sağlıkları; başarılı provizyon ve correlation ID; idempotency replay, çakışma ve eşzamanlı tekrar; Ledger/Audit eventual consistency; fraud reddinde limit telafisi ve Ledger'a debit yazılmaması; geçersiz tutar ve DLQ yönlendirmesi; ayrıca Outbox atomicity/publisher confirm-retry, restart recovery ve compensation retry birim doğrulamaları. GitHub Actions aynı test komutunu push ve pull request'lerde çalıştırır.

### 5.3 Demo videosu

Repo kökündeki [canlı demo (MP4)](../../sistem-canli-demo.mp4) ve [canlı demo (WebM)](../../sistem-canli-demo.webm) yaklaşık iki dakikadır. Genişletilmiş walkthrough, her adımda açıklama ve işlem süresini artırarak beş servisin rolünü, gerçek girdi/yanıtları, Outbox → RabbitMQ → Ledger/Audit akışını, idempotency replay'i ve fraud reddinde Saga limit telafisini takip etmeyi kolaylaştırır. Yönergedeki beş dakika sınırının altındadır.

## 6. Doğrulama ve değerlendirme

### 6.1 Doğrulama kapsamı

Testler yalnızca tekil mutlu yolu değil, mimarinin hedeflediği hata davranışlarını da kapsar:

- Beş uygulama servisinin health endpoint'lerinin yanıt vermesi.
- Provizyonun onaylanması ve correlation ID'nin yanıtta/transaction'da korunması.
- Aynı idempotency anahtarının tekrarında mükerrer transaction oluşmaması; farklı payload'da 409 dönmesi.
- Eşzamanlı aynı anahtarlı isteklerde tek rezervasyon ve tek transaction oluşması.
- Onay olayının eventual consistency ile Ledger ve Audit'e ulaşması; audit tekrarlarının tek kayıt olarak kalması.
- Fraud ret kuralının çalışması, rezervasyon limitinin iadesi ve reddedilen işlemin Ledger debit'i üretmemesi.
- Negatif tutar reddi ve bozuk RabbitMQ mesajlarının DLQ'ya ulaşması.
- İşlem sonucu/outbox atomicity'si; broker erişim hatasında retry; servis yeniden başladığında yarım Saga recovery'si; Card Service kesintisinde compensation retry'si.

### 6.2 Yönergeyle uyum özeti

| Yönerge beklentisi | Projedeki karşılığı |
|---|---|
| Serbest konu; örnekler arasında kredi kartı finansal işlem simülasyonu | Proje konusu doğrudan bu örnektir |
| En az beş servis | Card, Fraud, Transaction, Ledger, Notification/Audit: 5 uygulama servisi |
| Endüstri standardı altyapı araçları serbest | RabbitMQ, Redis, Nginx, Docker Compose kullanılır |
| Basit web arayüzü yeterlidir | Gateway üzerinden çalışan tarayıcı arayüzü ve canlı demo |
| Konu, senaryolar ve işlevsel olmayan gereksinimler | Rapor Bölüm 1 ve 2 |
| Analiz modeli (UML kullanılabilir) | Aktörler, kullanım senaryoları ve kullanım senaryosu diyagramı, Bölüm 3 |
| Tasarım modeli (UML kullanılabilir) | Provizyon sequence diyagramı, Bölüm 4 |
| Ayrıntılı mimari, bileşenler ve servisler | Bileşen kataloğu, dağıtım diyagramı ve tasarım kararları, Bölüm 4 |
| Değerlendirme ve iyileştirme önerileri | Bölüm 6 ve 7 |
| Kaynak kodu ve beş dakikayı geçmeyen işlev videosu | Repo kaynak kodu; yaklaşık iki dakikalık MP4/WebM |

## 7. Sınırlamalar ve iyileştirme önerileri

Bu çözüm ders/prototip kapsamındaki mimari ilkeleri sergiler; üretim ödeme altyapısı olarak değerlendirilmemelidir.

1. **Yatay ölçekleme:** SQLite ve tek Transaction Service publisher varsayımı kullanılır. Çoklu instance için PostgreSQL, satır kilitleme/atomik Outbox claim mekanizması ve eşzamanlı publisher koordinasyonu gerekir.
2. **Güvenlik:** Üretimde JWT/OAuth2 veya servis kimliği, TLS/mTLS, secret yönetimi, istek hız sınırlama, yetkilendirme ve güvenlik denetimi eklenmelidir. Demo gerçek PAN saklamaz; yine de üretim kart verisi işlememelidir.
3. **Gözlemlenebilirlik:** Mevcut metrikler temel sayaçlardır. Prometheus/Grafana, OpenTelemetry trace export, merkezi log toplama ve alarm eşikleri eklenebilir.
4. **Operasyonel DLQ:** DLQ mesajları inceleme içindir; otomatik replay yoktur. Yetkili, denetlenebilir bir replay aracı ve mesaj şeması sürümleme politikası geliştirilmelidir.
5. **Performans ve kapasite:** Yük/latency testleri ve sayısal SLA hedefleri tanımlanmamıştır. Ölçek iddiası için farklı işlem yüklerinde ölçüm ve darboğaz analizi gereklidir.
6. **Kalıcı veri teknolojisi:** Eğitim kolaylığı için SQLite seçilmiştir. Üretim ortamında yüksek eşzamanlılık, yedekleme, migration ve felaket kurtarma gereksinimleri için yönetilen ilişkisel veritabanı tercih edilmelidir.
7. **Fraud kuralları:** Örnek kurallar basit ve deterministiktir. Gerçek risk değerlendirmesi için kuralların iş birimi tarafından yönetimi, özelliklerin kalibrasyonu, yanlış pozitif ölçümü ve denetlenebilir karar açıklaması gerekir.
8. **Sözleşme ve entegrasyon:** API/event şemaları OpenAPI/JSON Schema ile sürümlenebilir; uyumluluk ve consumer contract testleri eklenebilir.

## 8. Sonuç

Proje, kredi kartı provizyon akışını beş ayrı uygulama servisine bölerek ders yönergesindeki asgari servis kapsamını karşılar. Senkron kart/fraud kontrolleri ile asenkron Ledger/Audit işlerini ayırır; Outbox, Saga compensation, idempotency, correlation ID, DLQ ve healthcheck'lerle dağıtık sistem hata durumlarını görünür ve tekrarlanabilir kılar. Bu rapor; yönergede istenen gereksinim, analiz, tasarım, ayrıntılı mimari ve değerlendirme başlıklarını tek yerde toplar. Üretim seviyesine geçiş için Bölüm 7'deki güvenlik, ölçekleme, operasyon ve performans işleri ayrıca ele alınmalıdır.
