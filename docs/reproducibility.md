# Reproducibility

## Environment Mac

| Item | Value |
| --- | --- |
| Tanggal pengujian | 2026-12-08 |
| Perangkat | Mac |
| macOS | 27.2.1 |
| Arsitektur | arm64 |
| Docker | 29.9.3 |
| Docker Compose | v5.7.0 |
| Python host | 3.15.2 |
| Basis commit `main` | `ee99f80` |
| RabbitMQ | `rabbitmq:3.13-management-alpine` |
| Kafka | `apache/kafka:3.9.0` |

## Persiapan

```bash
cd "/Users/pandudarma/Desktop/Semester 5/eai_final_g03"
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Status yang diharapkan:

```text
app-a       healthy
app-b       healthy
kafka       healthy
rabbitmq    healthy
```

## Unit Tests

```bash
python3 -m pytest -m "not integration" tests -v
```

Hasil:

```text
13 passed, 9 deselected
```

Unit test mencakup:

- transactional outbox App A;
- version guard dan event deduplication App A;
- overlap slot App B;
- transactional processing App B;
- inbox dan event outbox App B;
- validasi room dan rentang waktu;
- penolakan `schema_version` yang tidak didukung;
- keharusan `correlation_id` pada command.

## Broker Integration Tests

Integration test dijalankan pada Compose project terpisah:

```bash
docker compose \
  -p eai-final-g03-it \
  -f compose.yaml \
  -f compose.integration.yaml \
  run --build --rm integration-tests
```

Hasil:

```text
9 passed, 13 deselected in 20.43s
```

Skenario lulus:

1. `test_services_are_healthy_and_share_room_data`
2. `test_direct_grpc_check_slot_availability`
3. `test_booking_flow_updates_both_services`
4. `test_invalid_command_rabbitmq_goes_to_dlq`
5. `test_worker_pause_and_resume_delays_booking`
6. `test_worker_control_requires_operator_token`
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

- App B menyediakan 12 ruangan seed;
- command invalid berpindah ke DLQ;
- retry menggunakan delay 5 detik;
- retry maksimal 3 kali;
- command yang retry-nya habis masuk DLQ;
- worker pause mencegah pemrosesan command;
- worker resume melanjutkan pemrosesan;
- endpoint worker menolak token kosong dan token salah dengan `401`;
- duplicate command hanya menghasilkan satu booking di App B.

## Kafka Verification

Topic:

```text
booking.status.changed
booking.status.changed.dlq
```

Perilaku terverifikasi:

- App A menerima event status dari consumer group utama;
- replay dengan consumer group baru dapat membaca event lama dari topic;
- event membawa `correlation_id` dan `schema_version`;
- event untuk transaksi asing masuk Kafka DLQ;
- header `x-dlq-reason` menandai alasan event dipindahkan.

## Demo Langsung Tiga Skenario Kegagalan

Demo dijalankan melalui API yang tersedia pada Docker network utama setelah penambahan `schema_version`, `correlation_id`, UI operator App B, token operator, dan perluasan seed ruangan.

| Skenario | Bukti hasil |
| --- | --- |
| Worker pause/resume | Transaction `bb6fdb41-d6ed-44a4-9350-d46e1bd6ca91` dengan correlation `25740acc-7142-4c4c-81db-933d5ae1f8d7` tetap `pending` di App A dan belum muncul di App B saat worker di-pause. Setelah resume, status berubah menjadi `confirmed` dan App B menyimpan `correlation_id` yang sama. |
| RabbitMQ DLQ | Command dengan body JSON tidak valid menyebabkan jumlah pesan pada `eai.commands.process-booking.dlq` bertambah dari `4` menjadi `5`. |
| Kafka DLQ | Command untuk room `R99` dengan transaction `e3049d4e-3376-4fd0-9f12-8170b1b4e213` dan correlation `a29e107b-6c55-4bd2-ab05-79c5ed52aae3` menghasilkan booking `rejected` di App B. Event dapat dibaca pada topic utama dan topic `booking.status.changed.dlq` dengan header `x-dlq-reason=invalid_event`. |

Setelah demo dan jeda singkat, kondisi sistem kembali normal:

```text
worker App B: running
eai.commands.process-booking: 0 ready, 0 unacked
eai.commands.process-booking.retry: 0 ready, 0 unacked
```

## Bukti App B UI dan Operator

Endpoint operator dan UI diverifikasi melalui container yang berjalan:

```text
http://127.0.0.1:8002/
```

Hasil:

- UI App B memuat halaman `Pengelola Ruang`.
- `/v1/worker/status` tanpa token mengembalikan `401`.
- `/v1/worker/resume` dengan token dari `.env` mengembalikan `{"running":true}`.
- `/v1/rooms` mengembalikan 12 ruangan.

## Status Windows

Validasi Windows tidak dilakukan. Seluruh unit test, integration test, demo tiga skenario kegagalan, dan dokumentasi reproduksi diverifikasi pada Mac.
