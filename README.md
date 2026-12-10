# EAI Final Project - Kelompok 3

Sistem microservice untuk:

- **App A — Pemesanan Ruang**: menerima pemesanan, menyimpan status awal, mengirim command ke RabbitMQ, dan memperbarui status setelah event Kafka masuk.
- **App B — Pengelola Ruang**: memvalidasi slot, memproses command, menyimpan booking, menerbitkan event status, dan menyediakan operator UI.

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
| UI Operator App B | `http://127.0.0.1:8002/` |
| App A API | `http://127.0.0.1:8001/v1/rooms` |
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
http://127.0.0.1:8002/
```

Hentikan tanpa menghapus data:

```bash
docker compose stop
```

Nyalakan kembali tanpa build ulang:

```bash
docker compose start
```

## Konfigurasi

Variabel utama berada di `.env`:

```text
RABBITMQ_USER
RABBITMQ_PASS
COMMAND_QUEUE
BOOKING_EVENTS_TOPIC
BOOKING_EVENTS_GROUP
KAFKA_HEAP_OPTS
OPERATOR_TOKEN
```

`OPERATOR_TOKEN` dipakai untuk melindungi endpoint worker App B. Nilai pada `.env.example` adalah token demo lokal.

## Message Contract

Command dari App A ke RabbitMQ memuat:

```text
message_id
transaction_id
correlation_id
schema_version
type
occurred_at
payload.booking_id
payload.room_id
payload.booking_date
payload.start_time
payload.end_time
```

Event dari App B ke Kafka memuat:

```text
event_id
type
transaction_id
correlation_id
schema_version
occurred_at
aggregate_version
payload.booking_id
payload.status
payload.reason
```

`correlation_id` yang sama dipertahankan dari pemesanan App A, command RabbitMQ, booking App B, sampai event Kafka.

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
- `GET /v1/worker/status`
- `POST /v1/worker/pause`
- `POST /v1/worker/resume`

Endpoint worker App B memerlukan header:

```text
Authorization: Bearer <OPERATOR_TOKEN>
```

Contoh:

```bash
OPERATOR_TOKEN=$(grep '^OPERATOR_TOKEN=' .env | cut -d= -f2-)
curl -s -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/status
```

## UI App A

- Menampilkan kategori ruang.
- Meminta jumlah peserta secara manual.
- Memvalidasi jumlah peserta terhadap kapasitas ruang sebelum submit.
- Menyimpan Transaction ID agar tetap terlihat setelah booking dibuat.
- Mengecek status secara manual menggunakan tombol **Cek Status**.
- Menampilkan setiap booking sebagai kartu history terpisah.

## UI Operator App B

- Input token operator.
- Token disimpan hanya di `sessionStorage` browser.
- Menampilkan status worker.
- Tombol pause dan resume worker.
- Menampilkan daftar ruang.
- Menampilkan daftar booking beserta `transaction_id` dan `correlation_id`.
- Tombol manual untuk me-refresh data ruang dan booking.

## Pengujian

Unit test tidak memerlukan broker dan dijalankan di dalam container Python:

```bash
docker run --rm \
  -v "$PWD:/workspace" \
  -w /workspace \
  python:3.12-slim bash -lc \
  "pip install --no-cache-dir -r app-a/requirements.txt -r app-b/requirements.txt -r requirements-test.txt && python -m pytest -m 'not integration' tests -v"
```

Hasil unit test:

```text
13 passed
```

Integration test dijalankan pada Docker project terpisah agar tidak mengubah data demo utama:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  run --build --rm integration-tests
```

Hasil integration test:

```text
9 passed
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

- health dan konsistensi daftar ruang;
- panggilan gRPC langsung ke App B;
- alur REST `pending` menjadi `confirmed`;
- proteksi token operator untuk endpoint worker;
- RabbitMQ DLQ untuk command invalid;
- pause/resume worker RabbitMQ;
- replay Kafka dengan consumer group baru;
- Kafka DLQ untuk event transaksi asing;
- dedupikasi command yang dikirim berulang.

## Reliability

### RabbitMQ command

- Queue utama: `eai.commands.process-booking`.
- Retry queue: `eai.commands.process-booking.retry` dengan delay.
- Dead-letter queue: `eai.commands.process-booking.dlq`.
- Command invalid dikirim langsung ke DLQ.
- Kegagalan pemrosesan dicoba ulang sebelum command dikirim ke DLQ.
- Worker dapat di-pause dan di-resume melalui endpoint operator.
- Pesan dihitung sebagai kombinasi `messages` dan `messages_unacknowledged` saat verifikasi queue.

### Kafka event

- Topic event: `booking.status.changed`.
- Consumer group App A: `app-a-booking-status`.
- Topic DLQ: `booking.status.changed.dlq`.
- Offset Kafka di-commit setelah transaksi SQLite App A berhasil.
- Event invalid atau transaksi asing dikirim ke Kafka DLQ.
- Header `x-dlq-reason` menandai alasan event dipindahkan.

## Bukti Demo

Tiga skenario kegagalan telah didemonstrasikan:

| Skenario | Bukti utama |
| --- | --- |
| Worker pause/resume | `TRANSACTION_ID=4e8543aa-a2f7-45b9-bc4f-3e75a759e950` |
| RabbitMQ DLQ | DLQ bertambah dari `5` ke `6` setelah command JSON tidak valid |
| Kafka DLQ | `TRANSACTION_ID=e8aadfcb-4460-448b-a4d4-d55b7ac61ea1`, `x-dlq-reason=invalid_event` |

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
