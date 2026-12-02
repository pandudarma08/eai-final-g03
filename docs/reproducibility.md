# Reproducibility

## Environment Mac

| Item | Value |
| --- | --- |
| Tanggal pengujian | 2026-11-29 |
| Perangkat | Mac |
| macOS | 27.2.1 |
| Arsitektur | arm64 |
| Docker | 29.9.3 |
| Docker Compose | v5.7.0 |
| Python host | 3.15.2 |
| Basis commit `main` | `7f9cf7b` |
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
11 passed
```

Unit test mencakup:

- transactional outbox App A;
- version guard dan event deduplication App A;
- overlap slot App B;
- transactional processing App B;
- inbox dan event outbox App B;
- validasi room dan rentang waktu.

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
8 passed, 11 deselected in 21.82s
```

Skenario lulus:

1. `test_services_are_healthy_and_share_room_data`
2. `test_direct_grpc_check_slot_availability`
3. `test_booking_flow_updates_both_services`
4. `test_invalid_command_rabbitmq_goes_to_dlq`
5. `test_worker_pause_and_resume_delays_booking`
6. `test_kafka_event_can_be_replayed_with_new_consumer_group`
7. `test_unknown_room_event_is_forwarded_to_kafka_dlq`
8. `test_duplicate_command_is_processed_only_once`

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
- retry menggunakan delay 5 detik;
- retry maksimal 3 kali;
- command yang retry-nya habis masuk DLQ;
- worker pause mencegah pemrosesan command;
- worker resume melanjutkan pemrosesan;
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
- event untuk transaksi asing masuk Kafka DLQ;
- header `x-dlq-reason` menandai alasan event dipindahkan.

## Demo Langsung Tiga Skenario Kegagalan

Demo dijalankan melalui API yang tersedia pada Docker network utama.

| Skenario | Bukti hasil |
| --- | --- |
| Worker pause/resume | Transaction `edfc1c50-834d-45f2-b45a-064dce0d5104` tetap `pending` di App A dan belum muncul di App B saat worker di-pause. Setelah resume, status berubah menjadi `confirmed`. |
| RabbitMQ DLQ | Command dengan body JSON tidak valid menyebabkan jumlah pesan pada `eai.commands.process-booking.dlq` bertambah dari `2` menjadi `3`. |
| Kafka DLQ | Command untuk room `R99` menghasilkan booking `rejected` di App B. Event dengan key `b64fa277-082f-4dcb-886f-10ca5aff67d8` dapat dibaca pada topic utama dan topic `booking.status.changed.dlq` dengan header `x-dlq-reason=invalid_event`. |

Setelah demo, kondisi sistem kembali normal:

```text
worker App B: running
eai.commands.process-booking: 0 pesan
eai.commands.process-booking.retry: 0 pesan
```

## Status Windows

Validasi Windows dilanjutkan pada laptop anggota. Setup fresh-clone sudah terverifikasi:

| Item | Value |
| --- | --- |
| Pengguna | Anisa |
| Lingkungan | WSL2 Ubuntu |
| Kernel | `Linux Anisa 6.18.58.1-microsoft-standard-WSL2` |
| Arsitektur | x86_64 |
| Docker | 29.9.2 |
| Docker Compose | v5.6.1 |
| Commit | `7f9cf7b` |
| Status service | `app-a`, `app-b`, `kafka`, `rabbitmq` healthy |

Bukti unit test, integration test, UI, dan RabbitMQ pada Windows masih menunggu hasil pengujian lanjutan dan akan dicatat setelah lengkap.
