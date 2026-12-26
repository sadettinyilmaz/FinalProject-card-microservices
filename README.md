# BLM5126

## Canlı Sistem Demosu

Mikroservislerin tarayıcı üzerinden uçtan uca kullanımını gösteren video:

- [Canlı demo (MP4)](sistem-canli-demo.mp4)
- [Canlı demo (WebM)](sistem-canli-demo.webm)

Demo sırasıyla şu adımları gösterir:

1. Tarayıcıdan `http://localhost:8080` adresine bağlanır.
2. Kredi kartı oluşturur.
3. 1250 TL tutarında provizyon/harcama işlemi gönderir.
4. İşlemin `AUTHORIZED` olduğunu doğrular.
5. RabbitMQ olaylarından gelen Ledger ve Audit kayıtlarını yeniler.
