# Operations

Dokumen ini berisi cara menjalankan, memeriksa, mendiagnosis, dan membersihkan environment proyek.

## Prasyarat

Pastikan Docker CLI dan Docker Compose tersedia:

```bash
docker --version
docker compose version
```

## Konfigurasi

Salin konfigurasi demo lokal:

```bash
cp .env.example .env
```

Variabel penting:

```text
RABBITMQ_USER
RABBITMQ_PASS
COMMAND_QUEUE
BOOKING_EVENTS_TOPIC
BOOKING_EVENTS_GROUP
KAFKA_HEAP_OPTS
OPERATOR_TOKEN
```

Nilai pada `.env.example` adalah nilai demo lokal. File `.env` tidak boleh di-commit.

## Menyalakan Layanan

```bash
docker compose up -d --build
docker compose ps
```

Status normal:

```text
app-a       healthy
app-b       healthy
kafka       healthy
rabbitmq    healthy
```

## URL Lokal

```text
App A UI: http://127.0.0.1:8001/
App A API: http://127.0.0.1:8001/v1/rooms
App B UI: http://127.0.0.1:8002/
App B API: http://127.0.0.1:8002/v1/rooms
RabbitMQ management: http://127.0.0.1:15672/
```

## Memeriksa Health

```bash
curl -s http://127.0.0.1:8001/health
curl -s http://127.0.0.1:8002/health
```

Output yang diharapkan:

```json
{"status":"ok","service":"app-a"}
{"status":"ok","service":"app-b"}
```

## Token Operator App B

Ambil token dari `.env`:

```bash
OPERATOR_TOKEN=$(grep '^OPERATOR_TOKEN=' .env | cut -d= -f2-)
```

Cek status worker:

```bash
curl -s -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/status
```

Pause worker:

```bash
curl -s -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/pause
```

Resume worker:

```bash
curl -s -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/resume
```

## Menghentikan Layanan

Gunakan perintah ini agar data volume demo tetap tersimpan:

```bash
docker compose stop
```

Menyalakan kembali tanpa build ulang:

```bash
docker compose start
```

## Reset Data

Perintah berikut menghapus volume Docker milik project ini dan mengembalikan database, RabbitMQ, dan Kafka ke kondisi awal. Jalankan hanya jika data demo memang ingin dibersihkan.

```bash
docker compose down --remove-orphans --volumes
docker compose up -d --build
```

## Melihat Log

Log semua layanan:

```bash
docker compose logs --tail=100
```

Log service tertentu:

```bash
docker compose logs --tail=100 app-a
docker compose logs --tail=100 app-b
docker compose logs --tail=100 kafka
docker compose logs --tail=100 rabbitmq
```

Log realtime:

```bash
docker compose logs -f app-b
```

## Memeriksa RabbitMQ

Buka management UI:

```text
http://127.0.0.1:15672/
```

Login dengan nilai `RABBITMQ_USER` dan `RABBITMQ_PASS` dari `.env`.

Queue utama:

```text
eai.commands.process-booking
```

Queue retry:

```text
eai.commands.process-booking.retry
```

Queue DLQ:

```text
eai.commands.process-booking.dlq
```

Catatan penting saat membaca jumlah pesan:

```text
total = messages + messages_unacknowledged
```

## Memeriksa Kafka

Daftar topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Topic utama:

```text
booking.status.changed
```

Topic DLQ:

```text
booking.status.changed.dlq
```

Baca beberapa pesan dari topic utama:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic booking.status.changed \
  --from-beginning \
  --max-messages 5
```

Baca beberapa pesan dari DLQ:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic booking.status.changed.dlq \
  --from-beginning \
  --max-messages 5 \
  --property print.key=true \
  --property print.headers=true
```

## Unit Tests

Unit test tidak membutuhkan RabbitMQ atau Kafka. Jalankan di dalam container Python:

```bash
docker run --rm \
  -v "$PWD:/workspace" \
  -w /workspace \
  python:3.12-slim bash -lc \
  "pip install --no-cache-dir -r app-a/requirements.txt -r app-b/requirements.txt -r requirements-test.txt && python -m pytest -m 'not integration' tests -v"
```

Hasil diharapkan:

```text
13 passed
```

## Integration Tests

Integration test menggunakan RabbitMQ dan Kafka pada Compose project terpisah:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  run --build --rm integration-tests
```

Hasil diharapkan:

```text
9 passed
```

Bersihkan setelah selesai:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  down --remove-orphans --volumes
```

## Troubleshooting

### `OPERATOR_TOKEN belum dikonfigurasi`

Pastikan `.env` berisi:

```text
OPERATOR_TOKEN=...
```

Pastikan `compose.yaml` mengirim variabel itu ke container:

```yaml
OPERATOR_TOKEN: ${OPERATOR_TOKEN}
```

Lalu jalankan ulang:

```bash
docker compose up -d --build
```

### Worker status `401 Unauthorized`

Token yang dikirim tidak sama dengan `OPERATOR_TOKEN`. Ambil ulang dari `.env`:

```bash
OPERATOR_TOKEN=$(grep '^OPERATOR_TOKEN=' .env | cut -d= -f2-)
```

### Booking lama tetap `pending`

Cek worker:

```bash
curl -s -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/status
```

Jika hasilnya `{"running":false}`, resume worker:

```bash
curl -s -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" http://127.0.0.1:8002/v1/worker/resume
```

### Booking tidak muncul di App B

Cek RabbitMQ:

```text
eai.commands.process-booking.retry
eai.commands.process-booking.dlq
```

Jika command masuk DLQ, buka log App B:

```bash
docker compose logs --tail=200 app-b
```

### Event masuk Kafka DLQ

Cek topic:

```text
booking.status.changed.dlq
```

Header `x-dlq-reason` menjelaskan alasan event dipindahkan.

## Demo Cepat

1. Buka App A dan App B.
2. Paste token operator ke UI App B.
3. Pause worker.
4. Buat booking di App A.
5. Tunjukkan App A masih `pending` dan booking belum ada di App B.
6. Resume worker.
7. Tunjukkan App A menjadi `confirmed` dan booking muncul di App B.
