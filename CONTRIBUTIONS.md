# Kontribusi Kelompok 3

Dokumen ini memisahkan kontribusi teknis berdasarkan pekerjaan yang dibuktikan pada repository dan pengujian lokal di Mac.

| Kontributor | Peran | Kontribusi | Bukti |
| --- | --- | --- | --- |
| M. Pandu Darma Putra (`@pandudarma08`) | Pengembangan utama dan dokumentasi | Membangun App A, App B, UI, REST, gRPC, RabbitMQ, Kafka, outbox, inbox, retry, DLQ, version guard, unit test, integration test, demo tiga skenario kegagalan, serta dokumentasi pengumpulan. | Commit dan PR pada repository; `docs/reproducibility.md` dan `docs/operations.md`. |
| Anisa | Dukungan validasi lingkungan | Menyiapkan WSL2, Docker Desktop, dan Docker Compose untuk percobaan fresh clone pada commit `7f9cf7b`. | Catatan konfigurasi pada `docs/reproducibility.md`. Bukti Windows tidak digunakan sebagai bukti utama pengumpulan. |

## Pembagian Modul

- **App A — Pemesanan Ruang**
  - UI pemesanan, daftar ruangan, validasi kapasitas, dan history booking.
  - REST untuk memanggil daftar ruangan App B.
  - gRPC client untuk `CheckSlotAvailability`.
  - Command outbox RabbitMQ.
  - Event consumer Kafka dengan commit offset setelah transaksi SQLite berhasil.

- **App B — Pengelola Ruang**
  - UI operator, daftar ruangan, daftar booking, dan kontrol worker.
  - REST untuk data ruangan dan booking.
  - gRPC server untuk pemeriksaan slot.
  - RabbitMQ consumer dengan pause, resume, retry queue, dan DLQ.
  - SQLite inbox untuk dedupikasi message dan transaction.
  - Event outbox Kafka dengan `schema_version`, `correlation_id`, dan `aggregate_version`.

## Aturan Konfirmasi

Setiap perubahan yang masuk ke `main` melalui Pull Request. Sebelum merge, perubahan diperiksa dengan:

```bash
python3 -m pytest -m "not integration" tests -v
docker compose -p eai-final-g03-it -f compose.yaml -f compose.integration.yaml run --build --rm integration-tests
```

Data demo, `.env`, database SQLite, volume broker, `node_modules`, dan `.venv` tidak di-commit.
