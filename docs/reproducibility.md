# Reproducibility

## Environment

- Perangkat: Mac
- Versi macOS:
- Versi Docker:
- Versi Docker Compose:
- Tanggal pengujian:

## Broker Verification

- RabbitMQ management UI dapat dibuka: ya
- Login RabbitMQ berhasil: ya
- Status RabbitMQ: healthy
- Status Kafka: healthy
- Kafka topics command: berhasil, topic masih kosong

## Resource Usage
docker compose ps
NAME                       IMAGE                             COMMAND                  SERVICE    CREATED          STATUS                    PORTS
eai-final-g03-kafka-1      apache/kafka:3.9.0                "/__cacert_entrypoin…"   kafka      11 minutes ago   Up 11 minutes (healthy)   9092/tcp
eai-final-g03-rabbitmq-1   rabbitmq:3.13-management-alpine   "docker-entrypoint.s…"   rabbitmq   11 minutes ago   Up 11 minutes (healthy)   127.0.0.1:15672->15672/tcp

docker stats --no-stream
CONTAINER ID   NAME                       CPU %     MEM USAGE / LIMIT     MEM %     NET I/O          BLOCK I/O     PIDS
4c1b9be5978f   eai-final-g03-rabbitmq-1   0.73%     149.8MiB / 7.748GiB   1.89%     221kB / 1.27MB   0B / 635kB    44
2d2f072f34b7   eai-final-g03-kafka-1      1.37%     352MiB / 7.748GiB     4.44%     1.75kB / 126B    0B / 6.94MB   103

## RabbitMQ Command Verification

- Booking dari App A berhasil diproses App B.
- Status booking di App B menjadi confirmed.
- Queue kembali kosong setelah ACK.
- Duplicate command diabaikan oleh inbox.
- Jumlah booking dan inbox tetap sama setelah duplicate command.