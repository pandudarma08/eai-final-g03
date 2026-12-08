# Panduan Operasional

Dokumen ini berisi perintah yang dijalankan di Terminal Mac pada folder proyek.

```bash
cd "/Users/pandudarma/Desktop/Semester 5/eai_final_g03"
```

## Start dan Stop Aman

Pastikan `.env` sudah dibuat:

```bash
cp .env.example .env
```

Jalankan layanan:

```bash
docker compose up -d --build
docker compose ps
docker compose logs --tail 100 app-a app-b rabbitmq kafka
```

Berhenti tanpa menghapus data:

```bash
docker compose stop
```

Jangan menjalankan `docker compose down -v` sebagai rutinitas harian karena perintah itu menghapus volume database, RabbitMQ, dan Kafka.

## Autentikasi Operator

Endpoint kontrol worker App B memerlukan header:

```text
Authorization: Bearer <OPERATOR_TOKEN>
```

Nilai token diambil dari `.env`. Untuk cek status:

```bash
source .env
OPERATOR_TOKEN=$(grep '^OPERATOR_TOKEN=' .env | cut -d= -f2-)
curl -sS -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/status
```

Pause worker:

```bash
OPERATOR_TOKEN=$(grep '^OPERATOR_TOKEN=' .env | cut -d= -f2-)
curl -sS -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/pause
```

Resume worker:

```bash
OPERATOR_TOKEN=$(grep '^OPERATOR_TOKEN=' .env | cut -d= -f2-)
curl -sS -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/resume
```

Permintaan tanpa token atau dengan token salah menghasilkan `401`. Jika `OPERATOR_TOKEN` kosong, endpoint menolak dengan `503`.

## UI App B

Setelah `docker compose up -d`, buka:

```text
http://127.0.0.1:8002/
```

UI ini digunakan untuk:

- memasukkan token operator;
- melihat status worker;
- pause dan resume worker;
- melihat daftar ruangan;
- melihat booking App B beserta `correlation_id`.

## Kontrak Pesan

Command RabbitMQ dari App A ke App B membawa:

```json
{
  "message_id": "uuid",
  "transaction_id": "uuid",
  "correlation_id": "uuid",
  "schema_version": 1,
  "type": "ProcessBooking",
  "occurred_at": "2026-12-08T00:00:00+00:00",
  "payload": {
    "booking_id": "uuid",
    "room_id": "R01",
    "booking_date": "2030-08-01",
    "start_time": "10:00",
    "end_time": "11:00"
  }
}
```

Event Kafka dari App B ke App A membawa `event_id`, `transaction_id`, `correlation_id`, `schema_version`, `aggregate_version`, dan payload status. `correlation_id` dipakai untuk menelusuri satu alur booking dari App A ke App B tanpa mengubah `transaction_id` sebagai kunci agregat.

## Membaca DLQ RabbitMQ

Untuk command tidak valid atau retry habis, periksa queue:

```text
eai.commands.process-booking.dlq
```

Baca isi DLQ tanpa menghapus:

```bash
RABBITMQ_USER=$(grep '^RABBITMQ_USER=' .env | cut -d= -f2-)
RABBITMQ_PASS=$(grep '^RABBITMQ_PASS=' .env | cut -d= -f2-)
curl -sS -u "$RABBITMQ_USER:$RABBITMQ_PASS" \
  -H 'Content-Type: application/json' \
  -d '{"count":10,"ackmode":"ack_requeue_false","encoding":"auto"}' \
  http://127.0.0.1:15672/api/queues/%2F/eai.commands.process-booking.dlq/get
```

Perhatikan header:

- `x-dead-letter-reason=invalid_command`: JSON rusak atau kontrak command tidak valid.
- `x-dead-letter-reason=retry_exhausted`: kegagalan sementara sudah dicoba ulang hingga batas maksimal.

## Recover Command RabbitMQ

Recover hanya dilakukan setelah payload diperbaiki dan dipastikan belum diproses. Publish ulang command yang sudah valid ke queue utama:

```bash
RABBITMQ_USER=$(grep '^RABBITMQ_USER=' .env | cut -d= -f2-)
RABBITMQ_PASS=$(grep '^RABBITMQ_PASS=' .env | cut -d= -f2-)
curl -sS -u "$RABBITMQ_USER:$RABBITMQ_PASS" \
  -H 'Content-Type: application/json' \
  -X POST \
  http://127.0.0.1:15672/api/exchanges/%2F/amq.default/publish \
  -d '{
    "properties": {
      "delivery_mode": 2,
      "content_type": "application/json",
      "message_id": "ganti-dengan-message-id-lama"
    },
    "routing_key": "eai.commands.process-booking",
    "payload": "{\"message_id\":\"ganti-dengan-message-id-lama\",\"transaction_id\":\"ganti-dengan-transaction-id\",\"correlation_id\":\"ganti-dengan-correlation-id\",\"schema_version\":1,\"type\":\"ProcessBooking\",\"occurred_at\":\"2026-12-08T00:00:00+00:00\",\"payload\":{\"booking_id\":\"ganti-dengan-booking-id\",\"room_id\":\"R01\",\"booking_date\":\"2030-08-01\",\"start_time\":\"10:00\",\"end_time\":\"11:00\"}}",
    "payload_encoding": "string"
  }'
```

Setelah publish, cek status booking App A dan App B:

```bash
curl -sS http://127.0.0.1:8001/v1/bookings/<transaction_id>
curl -sS http://127.0.0.1:8002/v1/bookings
```

## Membaca DLQ Kafka

Topic DLQ:

```text
booking.status.changed.dlq
```

Baca dengan header:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic booking.status.changed.dlq \
  --from-beginning \
  --property print.headers=true \
  --property print.key=true \
  --max-messages 20
```

Header penting:

- `x-dlq-reason=invalid_event`: event tidak dapat diproses karena kontrak atau transaksi tidak dikenal.
- `x-dlq-reason=processing_failed`: kegagalan sementara terjadi setelah retry Kafka habis.

## Replay Kafka

Replay dilakukan dengan consumer group baru agar offset lama tidak memengaruhi pembacaan:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic booking.status.changed \
  --group kafka-replay-$(date +%s) \
  --from-beginning \
  --property print.key=true \
  --max-messages 20
```

Untuk membuktikan consumer group baru dipakai oleh test, jalankan satu test replay saja:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  run --build --rm integration-tests \
  pytest tests/test_integration_broker.py::test_kafka_event_can_be_replayed_with_new_consumer_group -v
```

## Backup SQLite

Backup paling aman dilakukan saat aplikasi berhenti agar file SQLite tidak sedang ditulis.

Buat folder backup lokal:

```bash
mkdir -p backups/$(date +%Y%m%d-%H%M%S)
BACKUP_DIR=backups/$(date +%Y%m%d-%H%M%S)
```

Stop hanya App A dan App B:

```bash
docker compose stop app-a app-b
```

Salin database dari volume:

```bash
docker compose cp app-a:/data/app-a.db "$BACKUP_DIR/app-a.db"
docker compose cp app-b:/data/rooms.db "$BACKUP_DIR/rooms.db"
```

Jalankan kembali aplikasi:

```bash
docker compose up -d app-a app-b
```

Integritas SQLite dapat dicek dari dalam container:

```bash
docker compose exec app-a python -c "import sqlite3; sqlite3.connect('/data/app-a.db').execute('PRAGMA integrity_check').fetchone()"
docker compose exec app-b python -c "import sqlite3; sqlite3.connect('/data/rooms.db').execute('PRAGMA integrity_check').fetchone()"
```

## Restore SQLite

Gunakan file backup dari folder yang sama. Stop aplikasi terlebih dahulu:

```bash
docker compose stop app-a app-b
```

Restore:

```bash
BACKUP_DIR=backups/ganti-dengan-folder-backup
docker compose cp "$BACKUP_DIR/app-a.db" app-a:/data/app-a.db
docker compose cp "$BACKUP_DIR/rooms.db" app-b:/data/rooms.db
```

Jalankan kembali:

```bash
docker compose up -d app-a app-b
docker compose ps
```

## Rollback Aplikasi

Rollback aplikasi berbeda dari restore database. Untuk rollback kode:

```bash
git log --oneline -10
git switch main
git pull origin main
git checkout <commit-sebelum-perubahan>
docker compose up -d --build app-a app-b
docker compose ps
```

Kembali ke `main` setelah rollback:

```bash
git switch -
docker compose up -d --build app-a app-b
```

Jika rollback melibatkan perubahan struktur database, backup dulu kedua SQLite, lalu restore database yang cocok dengan kode rollback.

## Membersihkan Resource Test

Perintah ini hanya untuk project integration test terpisah:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  down --remove-orphans --volumes
```
