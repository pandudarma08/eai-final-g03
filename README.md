# EAI Final Project - Kelompok 3

Pemesanan Ruang (App A) dan Pengelola Ruang (App B).

Status: Backend minimal App A dan App B berjalan dengan Docker Compose.

Status: REST daftar ruang dengan SQLite telah tersedia.

## Endpoint

- `GET http://localhost:8001/v1/rooms` — daftar ruang melalui App A
- `GET http://localhost:8002/v1/rooms` — daftar ruang langsung dari App B

Status: REST daftar ruang dan gRPC pemeriksaan slot telah tersedia.

## Endpoint

- `GET http://localhost:8001/v1/rooms` — daftar ruang melalui App A
- `GET http://localhost:8002/v1/rooms` — daftar ruang langsung dari App B
- `GET http://localhost:8001/v1/slots/check` — pemeriksaan slot melalui gRPC

Status: REST, gRPC, dan alur command pemesanan RabbitMQ telah tersedia.

## Endpoint

- `GET http://localhost:8001/v1/rooms`
- `GET http://localhost:8002/v1/rooms`
- `GET http://localhost:8001/v1/slots/check`
- `POST http://localhost:8001/v1/bookings`
- `GET http://localhost:8001/v1/bookings/{transaction_id}`
- `GET http://localhost:8002/v1/bookings`