# BLM5126

## Canlı Sistem Demosu

Mikroservislerin tarayıcı üzerinden uçtan uca kullanımını gösteren video:

- [Canlı demo (MP4)](sistem-canli-demo.mp4)
- [Canlı demo (WebM)](sistem-canli-demo.webm)

Video, uygulama arayüzüyle gerçek tarayıcı etkileşimini ve API istek/yanıtlarını gösterir. Üst panelde istek girdisi, yanıt sonucu ve servis sağlık kontrolleri bulunur.

Gösterilen beş mikroservis:

- **Card Service** — kartı oluşturur ve harcama limitini rezerve eder.
- **Fraud Service** — provizyonu risk kurallarına göre değerlendirir.
- **Transaction Service** — provizyon isteğini koordine eder ve sonucu döndürür.
- **Ledger Service** — RabbitMQ'dan gelen onaylı işlemi deftere yazar.
- **Notification/Audit Service** — aynı olayı denetim kaydı olarak saklar.

Demo akışı:

1. Tarayıcıdan `http://localhost:8080` arayüzü açılır; beş servisin `/health` yanıtı doğrulanır.
2. `Canli Demo Kullanici` adına `30000 TL` limitli kart oluşturulur; gerçek kart API yanıtı gösterilir.
3. Bu kart için `Canli Demo Market` işyerinde `1250 TL` provizyon isteği gönderilir; kart ID ve `Idempotency-Key` dahil istek gövdesi ile gerçek yanıt gösterilir.
4. `AUTHORIZED` işlem RabbitMQ üzerinden Ledger ve Audit servislerine iletilir; işleme ait iki kayıt sonuç panelinde gösterilir.

Video testini Playwright ile Chromium tarayıcısında çalıştırdım. Beş sağlık uç noktası `HTTP 200` ve `status: ok` döndürdü; kart oluşturma, provizyon ve Ledger/Audit yayılımı doğrulandı.
