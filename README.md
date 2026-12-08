# EAI Final Project - Kelompok 3

Sistem microservice untuk:

- **App A — Pemesanan Ruang**: menerima pemesanan, menyimpan status awal, dan memperbarui status setelah event masuk.
- **App B — Pengelola Ruang**: memvalidasi slot, memproses command, menyimpan booking, dan menerbitkan event status.

## Arsitektur

```text
App A SQLite bookings + command outbox
              |
              | RabbitMQ durable queue
              v
App B inbox + SQLite bookings + event outbox
              |
              | Kafka topic booking.status.changed
              v
App A processed events + SQLite booking status
```

- App A memanggil App B melalui gRPC untuk memeriksa slot sebelum menerima pemesanan.
- App A mengirim command RabbitMQ melalui transactional outbox.
- App B menyimpan command yang sudah diproses di inbox agar dedupikasi.
- App B menerbitkan event `BookingStatusChanged` ke Kafka melalui event outbox.
- App A mengonsumsi event Kafka, memverifikasi versi agregat, lalu memperbarui status booking.

## Layanan

| Layanan | URL lokal |
| --- | --- |
| UI App A | `http://127.0.0.1:8001/` |
| App A API | `http://127.0.0.1:8001/v1/rooms` |
| UI App B | `http://127.0.0.1:8002/` |
| App B API | `http://127.0.0.1:8002/v1/rooms` |
| RabbitMQ management | `http://127.0.0.1:15672/` |

Port hanya di-bind ke `127.0.0.1`.

## Menjalankan

Salin konfigurasi demo lokal:

```bash
cp .env.example .env
```

Jalankan semua layanan:

```bash
docker compose up -d --build
docker compose ps
```

Buka:

```text
http://127.0.0.1:8001/
```

Hentikan tanpa menghapus data:

```bash
docker compose stop
```

## Endpoint

### App A

- `GET /health`
- `GET /v1/rooms`
- `GET /v1/slots/check`
- `POST /v1/bookings`
- `GET /v1/bookings`
- `GET /v1/bookings/{transaction_id}`

### App B

- `GET /health`
- `GET /v1/rooms`
- `GET /v1/bookings`
- `GET /v1/worker/status` — butuh `Authorization: Bearer <OPERATOR_TOKEN>`
- `POST /v1/worker/pause` — butuh `Authorization: Bearer <OPERATOR_TOKEN>`
- `POST /v1/worker/resume` — butuh `Authorization: Bearer <OPERATOR_TOKEN>`

Token operator diambil dari `.env`. Jika token tidak dikirim atau salah, API mengembalikan `401`. Jika `OPERATOR_TOKEN` kosong, API menolak dengan `503`.

## UI App A

- Menampilkan kategori ruang.
- Meminta jumlah peserta secara manual.
- Memvalidasi jumlah peserta terhadap kapasitas ruang sebelum submit.
- Menyimpan Transaction ID agar tetap terlihat setelah booking dibuat.
- Mengecek status secara manual menggunakan tombol **Cek Status**.
- Menampilkan setiap booking sebagai kartu history terpisah.

## UI App B

- Menampilkan daftar ruangan dan booking dari database App B.
- Menyimpan token operator hanya pada `sessionStorage` browser.
- Membuka kontrol worker untuk pause, resume, dan cek status.
- Menampilkan `correlation_id` pada tabel booking.

## Kontrak Pesan

Command `ProcessBooking` dan event `BookingStatusChanged` memakai:

- `schema_version` untuk mengunci versi kontrak pesan.
- `correlation_id` untuk menelusuri satu alur booking lintas service.
- `transaction_id` sebagai kunci agregat status booking.
- `aggregate_version` sebagai version guard pada App A.

## Operasional

Panduan backup SQLite, restore, rollback, pembacaan DLQ, recovery command, dan replay Kafka tersedia di:

```text
docs/operations.md
```

## Pengujian

Unit test tidak memerlukan broker:

```bash
python3 -m pytest -m "not integration" tests -v
```

Integration test dijalankan pada Docker project terpisah agar tidak mengubah data demo utama:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  run --build --rm integration-tests
```

Bersihkan resource pengujian:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  down --remove-orphans --volumes
```

Integration test mencakup:

- health dan konsistensi daftar 12 ruangan;
- panggilan gRPC langsung ke App B;
- alur REST `pending` menjadi `confirmed`;
- propagation `correlation_id` ke App B dan event Kafka;
- RabbitMQ DLQ untuk command invalid;
- pause/resume worker RabbitMQ dengan token operator;
- penolakan endpoint operator tanpa token;
- replay Kafka dengan consumer group baru;
- Kafka DLQ untuk event transaksi asing;
- dedupikasi command yang dikirim berulang.

## Reliability

### RabbitMQ command

- Queue utama: `eai.commands.process-booking`.
- Retry queue: `eai.commands.process-booking.retry` dengan delay 5 detik.
- Dead-letter queue: `eai.commands.process-booking.dlq`.
- Command invalid dikirim langsung ke DLQ.
- Kegagalan pemrosesan dicoba ulang maksimal 3 kali.
- Setelah retry habis, command dikirim ke DLQ.

### Kafka event

- Topic event: `booking.status.changed`.
- Consumer group App A: `app-a-booking-status`.
- Topic DLQ: `booking.status.changed.dlq`.
- Offset Kafka di-commit setelah transaksi SQLite App A berhasil.
- Event invalid atau transaksi asing dikirim ke Kafka DLQ.
- Kegagalan sementara dicoba maksimal 3 kali sebelum event dikirim ke Kafka DLQ.

## Catatan Pengembang

Dua file berikut merupakan artefak lokal yang tidak boleh di-commit:

```text
app-a/src/Dockerfile
app-b/src/Dockerfile
```

Dockerfile aplikasi yang benar berada di:

```text
app-a/Dockerfile
app-b/Dockerfile
```
