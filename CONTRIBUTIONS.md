# Contributions

Dokumen ini menjelaskan kontribusi pada proyek Kelompok 3.

## Anggota

| Anggota | Peran | Kontribusi |
| --- | --- | --- |
| Muhammad Pandu Darma | Team lead dan developer utama | Merancang arsitektur microservice, mengimplementasikan App A dan App B, menyusun message contract, membangun RabbitMQ/Kafka reliability, menyiapkan gRPC, menulis unit test dan integration test, melindungi endpoint operator, dan menyusun dokumentasi teknis. |
| Anisa Kustiawati | Developer pendukung dan penguji demo | Membantu penyempurnaan UI pemesanan dan UI operator, menjalankan skenario validasi, memeriksa bukti Terminal, menyiapkan struktur laporan, dan membantu merapikan dokumentasi final. |

## Kontribusi Per Bidang

| Bidang | Kontribusi utama | Kontribusi pendukung |
| --- | --- | --- |
| App A — Pemesanan Ruang | Backend FastAPI, SQLite booking, command outbox, Kafka consumer, version guard, dan integrasi gRPC. | Pengujian alur pemesanan dan validasi status booking. |
| App B — Pengelola Ruang | Backend FastAPI, SQLite rooms/bookings, inbox deduplication, event outbox, RabbitMQ worker, dan gRPC server. | Pemeriksaan hasil booking dan validasi daftar ruang. |
| Message Contract | Penambahan `correlation_id`, `schema_version`, `transaction_id`, `message_id`, `event_id`, dan `aggregate_version`. | Verifikasi konsistensi ID pada demo. |
| UI App A | Struktur form pemesanan dan tampilan history booking. | Penyempurnaan interaksi pengguna dan validasi input. |
| UI Operator App B | Integrasi endpoint worker dan tampilan data booking. | Input token operator, pause/resume, dan refresh data. |
| Reliability | Transactional outbox, retry queue, RabbitMQ DLQ, Kafka DLQ, idempotency, pause/resume worker. | Pengujian skenario command invalid dan event transaksi asing. |
| Testing | Unit test dan integration test RabbitMQ/Kafka. | Bantuan eksekusi demo dan pencatatan hasil. |
| Documentation | `README.md`, `docs/reproducibility.md`, dan `docs/operations.md`. | Penyusunan `CONTRIBUTIONS.md` dan perapian bukti pengumpulan. |
| Demo dan Bukti | Perancangan tiga skenario demo dan diagnosis teknis. | Pengumpulan output Terminal, tangkapan layar, dan persiapan video. |

## Kontribusi Teknis Utama

### App A

- Menerima pemesanan dari pengguna.
- Memeriksa ketersediaan slot melalui App B sebelum booking dibuat.
- Menyimpan booking awal dengan status `pending`.
- Menyimpan command ke outbox SQLite pada transaction yang sama.
- Mengirim command ke RabbitMQ.
- Mengonsumsi event `BookingStatusChanged` dari Kafka.
- Menerapkan version guard agar event lama tidak menimpa status terbaru.
- Melakukan dedupikasi event berdasarkan `event_id`.
- Memindahkan event transaksi asing atau tidak valid ke Kafka DLQ.

### App B

- Menyediakan daftar ruang dan booking.
- Menyediakan gRPC `CheckSlotAvailability`.
- Membaca command dari RabbitMQ.
- Menyimpan `message_id` dan `transaction_id` pada inbox untuk mencegah pemrosesan ganda.
- Memvalidasi `schema_version`.
- Memvalidasi room, rentang waktu, dan ketersediaan slot.
- Menyimpan hasil booking sebagai `confirmed` atau `rejected`.
- Menyimpan event ke outbox SQLite.
- Menerbitkan event ke Kafka.
- Menyediakan endpoint pause/resume worker yang dilindungi token operator.

### Operator UI

- Input token operator.
- Menampilkan status worker.
- Tombol pause dan resume.
- Menampilkan daftar ruang.
- Menampilkan daftar booking beserta `transaction_id` dan `correlation_id`.
- Refresh manual tanpa reload penuh.
