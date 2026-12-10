# Reproducibility

## Ringkasan Validasi

Seluruh validasi final dilakukan pada satu mesin lokal yang sama.

| Item | Hasil |
| --- | --- |
| Unit tests | `13 passed` |
| Broker integration tests | `9 passed` |
| Demo worker pause/resume | Lulus |
| Demo RabbitMQ DLQ | Lulus |
| Demo Kafka DLQ | Lulus |

## Environment Pengujian

| Item | Value |
| --- | --- |
| Tanggal pengujian | 2026-12-10 |
| Docker | Docker CLI dan Docker Compose |
| Branch lokal | `feat/panduan-gap-kelompok3` |
| HEAD saat validasi | `fc227c0` |
| RabbitMQ | `rabbitmq:3.13-management-alpine` |
| Kafka | `apache/kafka:3.9.0` |

## Persiapan

Jalankan dari root repository:

```bash
cd /path/to/eai_final_g03
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Konfirmasi `OPERATOR_TOKEN` terbaca oleh container App B:

```bash
docker compose exec app-b python -c "import os; print('OPERATOR_TOKEN=' + os.getenv('OPERATOR_TOKEN', ''))"
```

Status yang diharapkan:

```text
app-a       healthy
app-b       healthy
kafka       healthy
rabbitmq    healthy
```

## Unit Tests

Unit test dijalankan di dalam container Python agar hasil tidak bergantung pada package pytest di mesin host:

```bash
cd /path/to/eai_final_g03

docker run --rm \
  -v "$PWD:/workspace" \
  -w /workspace \
  python:3.12-slim bash -lc \
  "pip install --no-cache-dir -r app-a/requirements.txt -r app-b/requirements.txt -r requirements-test.txt && python -m pytest -m 'not integration' tests -v"
```

Hasil:

```text
13 passed
```

Cakupan unit test:

1. App A menulis booking dan command outbox.
2. App A menerapkan version guard untuk event.
3. App A mengabaikan event lama.
4. App A melakukan dedupikasi event berdasarkan event ID.
5. App A menolak `aggregate_version` tidak valid.
6. App B menolak overlap slot dan menerima slot bersebelahan.
7. App B menulis booking, inbox, dan event outbox dalam satu proses.
8. App B melakukan dedupikasi message ID dan transaction ID.
9. App B menolak room tidak dikenal.
10. App B menolak rentang waktu terbalik.
11. App B menolak `schema_version` yang tidak didukung.
12. App B mewajibkan `correlation_id`.

## Broker Integration Tests

Integration test dijalankan pada Compose project terpisah agar tidak mengubah data demo utama:

```bash
cd /path/to/eai_final_g03

docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  run --build --rm integration-tests
```

Hasil:

```text
9 passed
```

Skenario lulus:

1. `test_services_are_healthy_and_share_room_data`
2. `test_direct_grpc_check_slot_availability`
3. `test_booking_flow_updates_both_services`
4. `test_worker_control_requires_operator_token`
5. `test_invalid_command_rabbitmq_goes_to_dlq`
6. `test_worker_pause_and_resume_delays_booking`
7. `test_kafka_event_can_be_replayed_with_new_consumer_group`
8. `test_unknown_room_event_is_forwarded_to_kafka_dlq`
9. `test_duplicate_command_is_processed_only_once`

Bersihkan resource setelah pengujian:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  down --remove-orphans --volumes
```

## RabbitMQ Verification

Queue:

```text
eai.commands.process-booking
eai.commands.process-booking.retry
eai.commands.process-booking.dlq
```

Perilaku terverifikasi:

- command invalid berpindah ke DLQ;
- retry queue memiliki delay;
- command gagal dicoba ulang sebelum masuk DLQ;
- worker pause mencegah pemrosesan command;
- worker resume melanjutkan pemrosesan;
- duplicate command hanya menghasilkan satu booking di App B;
- endpoint worker App B memerlukan token operator.

## Kafka Verification

Topic:

```text
booking.status.changed
booking.status.changed.dlq
```

Perilaku terverifikasi:

- App A menerima event status dari consumer group utama;
- replay dengan consumer group baru dapat membaca event lama dari topic;
- event untuk transaksi asing masuk Kafka DLQ;
- header `x-dlq-reason` menandai alasan event dipindahkan;
- event membawa `transaction_id`, `correlation_id`, `schema_version`, dan `aggregate_version`.

## Demo Langsung Tiga Skenario Kegagalan

Demo dijalankan melalui API yang tersedia pada Docker network utama:

```text
App A: http://127.0.0.1:8001
App B: http://127.0.0.1:8002
RabbitMQ management: http://127.0.0.1:15672
```

### Skenario 1 — Worker Pause dan Resume

Bukti:

```text
TRANSACTION_ID=4e8543aa-a2f7-45b9-bc4f-3e75a759e950
CORRELATION_ID=e9150ea7-71ba-480f-b292-4bc189cca3f0
ROOM_ID=R06
BOOKING_DATE=2030-10-04
START_TIME=09:30
END_TIME=10:30
```

Hasil:

- saat worker di-pause, App A tetap `pending`;
- saat worker di-pause, booking belum muncul di App B;
- setelah worker di-resume, status App A menjadi `confirmed`;
- setelah worker di-resume, booking sudah muncul di App B.

### Skenario 2 — RabbitMQ DLQ untuk Command Tidak Valid

Bukti:

```text
COMMAND_QUEUE=eai.commands.process-booking
DLQ_QUEUE=eai.commands.process-booking.dlq
BEFORE=5
PUBLISH_RESULT={"routed":true}
AFTER=6
MAIN_TOTAL=0
```

Hasil:

- command dengan body JSON tidak valid berhasil dirutekan ke queue utama;
- jumlah pesan pada RabbitMQ DLQ bertambah dari `5` menjadi `6`;
- queue utama kembali kosong setelah pesan diproses dan dikirim ke DLQ.

### Skenario 3 — Kafka DLQ untuk Room Tidak Dikenal

Bukti:

```text
TRANSACTION_ID=e8aadfcb-4460-448b-a4d4-d55b7ac61ea1
CORRELATION_ID=51a69c5c-f381-403b-8107-b7c59b0a361b
EVENT_ID=9748268f-178f-4559-9ba7-25765a040aa7
BOOKING_ID=b866d9f5-6dd3-4654-9f2f-85fa8bd321e6
ROOM_ID=R99
PUBLISH_RESULT={"routed":true}
APP_B_STATUS=rejected
KAFKA_DLQ_STATUS=FOUND
X_DLQ_REASON=invalid_event
```

Hasil:

- command untuk room `R99` diproses App B sebagai `rejected`;
- App B tetap menerbitkan event status;
- event yang tidak dikenal oleh booking App A dipindahkan ke topic `booking.status.changed.dlq`;
- header Kafka DLQ memuat `x-dlq-reason=invalid_event`.

## Status Akhir Demo

Setelah demo, kondisi sistem kembali normal:

```text
worker App B: running
queue utama RabbitMQ: 0 pesan
```

## Lokasi Bukti

Bukti demo disimpan terpisah dari repository agar tidak mengikutsertakan artefak runtime atau tangkapan layar ke dalam branch tugas:

```text
skenario-1.txt
skenario-2-rabbitmq-dlq.txt
skenario-3-kafka-dlq.txt
```
