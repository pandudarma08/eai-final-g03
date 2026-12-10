import asyncio
import json
import os
import random
import sys
import time
import urllib.parse
import uuid
from datetime import date, datetime, time as dt_time, timedelta, timezone
from pathlib import Path

import pytest

RUN_INTEGRATION_TESTS = os.getenv("RUN_INTEGRATION_TESTS") == "1"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not RUN_INTEGRATION_TESTS,
        reason="Integration test dijalankan melalui Docker service integration-tests",
    ),
]

if RUN_INTEGRATION_TESTS:
    import grpc
    import httpx
    from aiokafka import AIOKafkaConsumer

    ROOT = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(ROOT / "app-a" / "src"))

APP_A_BASE_URL = os.getenv("APP_A_BASE_URL", "http://app-a:8000").rstrip("/")
APP_B_BASE_URL = os.getenv("APP_B_BASE_URL", "http://app-b:8000").rstrip("/")
APP_B_GRPC_URL = os.getenv("APP_B_GRPC_URL", "app-b:50051")

RABBITMQ_MANAGEMENT_URL = os.getenv(
    "RABBITMQ_MANAGEMENT_URL",
    "http://rabbitmq:15672",
).rstrip("/")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "eai")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "demo_local_kelompok3")
COMMAND_QUEUE = os.getenv("COMMAND_QUEUE", "eai.commands.process-booking")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)
BOOKING_EVENTS_TOPIC = os.getenv(
    "BOOKING_EVENTS_TOPIC",
    "booking.status.changed",
)
BOOKING_EVENTS_DLQ_TOPIC = os.getenv(
    "BOOKING_EVENTS_DLQ_TOPIC",
    f"{BOOKING_EVENTS_TOPIC}.dlq",
)

OPERATOR_TOKEN = os.getenv("OPERATOR_TOKEN", "ganti_token_operator_lokal")

RABBITMQ_DLQ_QUEUE = f"{COMMAND_QUEUE}.dlq"
TIMEOUT_SECONDS = float(os.getenv("INTEGRATION_TIMEOUT_SECONDS", "45"))

EXPECTED_ROOM_IDS = {f"R{index:02d}" for index in range(1, 13)}


@pytest.fixture(scope="module")
def app_a_client():
    with httpx.Client(base_url=APP_A_BASE_URL, timeout=10.0) as client:
        yield client


@pytest.fixture(scope="module")
def app_b_client():
    with httpx.Client(base_url=APP_B_BASE_URL, timeout=10.0) as client:
        yield client


@pytest.fixture(scope="module")
def rabbit_client():
    with httpx.Client(timeout=10.0) as client:
        yield client


@pytest.fixture(scope="module")
def operator_headers():
    return {"Authorization": f"Bearer {OPERATOR_TOKEN}"}


@pytest.fixture(autouse=True)
def ensure_worker_running(app_b_client, operator_headers):
    response = app_b_client.post("/v1/worker/resume", headers=operator_headers)
    response.raise_for_status()
    yield


def wait_until(condition, description, timeout=None, interval=0.25):
    if timeout is None:
        timeout = TIMEOUT_SECONDS

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        result = condition()
        if result:
            return result

        time.sleep(interval)

    raise AssertionError(f"Batas waktu integration test: {description}")


def get_available_rooms(client):
    response = client.get("/v1/rooms")
    response.raise_for_status()
    rooms = response.json()

    assert isinstance(rooms, list)
    assert rooms

    return rooms


def make_slot():
    booking_date = date.today() + timedelta(days=random.randint(365, 1095))
    start_hour = random.randint(0, 21)
    start_minute = random.choice([0, 15, 30])
    start = datetime.combine(booking_date, dt_time(start_hour, start_minute))
    end = start + timedelta(minutes=random.choice([30, 45, 60]))

    return {
        "booking_date": booking_date.isoformat(),
        "start_time": start.strftime("%H:%M"),
        "end_time": end.strftime("%H:%M"),
    }


def pick_available_room(app_a_client):
    rooms = get_available_rooms(app_a_client)

    for _ in range(30):
        room = random.choice(rooms)
        slot = make_slot()

        response = app_a_client.get(
            "/v1/slots/check",
            params={
                "room_id": room["id"],
                **slot,
            },
        )
        response.raise_for_status()

        if response.json().get("available") is True:
            return room["id"], slot

    raise AssertionError("Tidak menemukan kombinasi ruang dan slot yang tersedia")


def post_booking_result(app_a_client, room_id, slot):
    response = app_a_client.post(
        "/v1/bookings",
        json={
            "room_id": room_id,
            **slot,
        },
    )
    response.raise_for_status()

    data = response.json()
    assert data["status"] == "pending"
    uuid.UUID(data["correlation_id"])

    return data


def post_booking(app_a_client, room_id, slot):
    return post_booking_result(app_a_client, room_id, slot)["transaction_id"]


def get_booking_detail(app_a_client, transaction_id):
    response = app_a_client.get(f"/v1/bookings/{transaction_id}")
    response.raise_for_status()

    return response.json()


def wait_for_booking_processed(app_a_client, transaction_id):
    def completed_status():
        booking = get_booking_detail(app_a_client, transaction_id)
        status = booking["status"]

        return status if status != "pending" else None

    return wait_until(
        completed_status,
        f"transaction {transaction_id} masih pending",
    )


def get_app_b_bookings(app_b_client):
    response = app_b_client.get("/v1/bookings")
    response.raise_for_status()

    return response.json()


def find_app_b_booking(app_b_client, transaction_id):
    return next(
        (
            booking
            for booking in get_app_b_bookings(app_b_client)
            if booking["transaction_id"] == transaction_id
        ),
        None,
    )


def wait_for_app_b_booking(app_b_client, transaction_id):
    return wait_until(
        lambda: find_app_b_booking(app_b_client, transaction_id),
        f"transaction {transaction_id} belum muncul di App B",
    )


def make_command(room_id, slot=None):
    booking_slot = slot or make_slot()

    return {
        "message_id": str(uuid.uuid4()),
        "transaction_id": str(uuid.uuid4()),
        "correlation_id": str(uuid.uuid4()),
        "schema_version": 1,
        "type": "ProcessBooking",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "payload": {
            "booking_id": str(uuid.uuid4()),
            "room_id": room_id,
            **booking_slot,
        },
    }


def rabbit_publish(client, queue, payload, message_id=None):
    properties = {
        "delivery_mode": 2,
        "content_type": "application/json",
    }

    if message_id:
        properties["message_id"] = message_id

    response = client.post(
        f"{RABBITMQ_MANAGEMENT_URL}/api/exchanges/%2F/amq.default/publish",
        auth=(RABBITMQ_USER, RABBITMQ_PASS),
        json={
            "properties": properties,
            "routing_key": queue,
            "payload": payload,
            "payload_encoding": "string",
        },
    )
    response.raise_for_status()

    assert response.json().get("routed") is True, response.text


def rabbit_queue_counts(client, queue):
    encoded_queue = urllib.parse.quote(queue, safe="")
    response = client.get(
        f"{RABBITMQ_MANAGEMENT_URL}/api/queues/%2F/{encoded_queue}",
        auth=(RABBITMQ_USER, RABBITMQ_PASS),
    )

    if response.status_code == 404:
        return 0, 0

    response.raise_for_status()
    data = response.json()

    return (
        int(data.get("messages", 0)),
        int(data.get("messages_unacknowledged", 0)),
    )


def rabbit_queue_total(client, queue):
    queued, unacked = rabbit_queue_counts(client, queue)
    return queued + unacked


async def _read_kafka_record(topic, transaction_id, timeout_seconds):
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"integration-replay-{uuid.uuid4()}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    await consumer.start()
    encoded_key = transaction_id.encode("utf-8") if transaction_id else None

    try:
        deadline = time.monotonic() + timeout_seconds

        while time.monotonic() < deadline:
            batches = await consumer.getmany(timeout_ms=1000)

            if isinstance(batches, dict):
                record_batches = batches.values()
            else:
                record_batches = (records for _, records in batches)

            for records in record_batches:
                for record in records:
                    if encoded_key is None or record.key == encoded_key:
                        return record

        return None

    finally:
        await consumer.stop()


def read_kafka_record(topic, transaction_id=None, timeout_seconds=None):
    if timeout_seconds is None:
        timeout_seconds = TIMEOUT_SECONDS

    return asyncio.run(
        _read_kafka_record(topic, transaction_id, timeout_seconds)
    )


def poll_kafka_record(topic, transaction_id, total_timeout=None):
    if total_timeout is None:
        total_timeout = TIMEOUT_SECONDS

    deadline = time.monotonic() + total_timeout

    while time.monotonic() < deadline:
        remaining = max(1.0, min(5.0, deadline - time.monotonic()))
        record = read_kafka_record(topic, transaction_id, remaining)

        if record is not None:
            return record

        time.sleep(0.25)

    return None


def find_header(record, wanted_name):
    for raw_name, raw_value in record.headers or []:
        name = raw_name.decode("utf-8") if isinstance(raw_name, bytes) else raw_name
        value = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value

        if name.lower() == wanted_name.lower():
            return value

    return None


def test_services_are_healthy_and_share_room_data(app_a_client, app_b_client):
    app_a_health = app_a_client.get("/health")
    app_a_health.raise_for_status()
    assert app_a_health.json() == {"status": "ok", "service": "app-a"}

    app_b_health = app_b_client.get("/health")
    app_b_health.raise_for_status()
    assert app_b_health.json() == {"status": "ok", "service": "app-b"}

    app_a_rooms = app_a_client.get("/v1/rooms")
    app_b_rooms = app_b_client.get("/v1/rooms")
    app_a_rooms.raise_for_status()
    app_b_rooms.raise_for_status()

    assert {room["id"] for room in app_a_rooms.json()} == EXPECTED_ROOM_IDS
    assert app_a_rooms.json() == app_b_rooms.json()


def test_direct_grpc_check_slot_availability(app_a_client):
    from room_pb2 import CheckSlotAvailabilityRequest
    from room_pb2_grpc import RoomServiceStub

    room_id, slot = pick_available_room(app_a_client)

    request = CheckSlotAvailabilityRequest(
        room_id=room_id,
        booking_date=slot["booking_date"],
        start_time=slot["start_time"],
        end_time=slot["end_time"],
    )

    with grpc.insecure_channel(APP_B_GRPC_URL) as channel:
        stub = RoomServiceStub(channel)
        response = stub.CheckSlotAvailability(request, timeout=10)

    assert response.available is True


def test_booking_flow_updates_both_services(app_a_client, app_b_client):
    room_id, slot = pick_available_room(app_a_client)
    result = post_booking_result(app_a_client, room_id, slot)

    transaction_id = result["transaction_id"]
    correlation_id = result["correlation_id"]

    assert wait_for_booking_processed(app_a_client, transaction_id) == "confirmed"

    app_a_booking = get_booking_detail(app_a_client, transaction_id)
    assert app_a_booking["room_id"] == room_id
    assert app_a_booking["status"] == "confirmed"

    app_b_booking = wait_for_app_b_booking(app_b_client, transaction_id)
    assert app_b_booking["status"] == "confirmed"
    assert app_b_booking["correlation_id"] == correlation_id

    history = {
        booking["transaction_id"]
        for booking in app_a_client.get("/v1/bookings").json()
    }
    assert transaction_id in history


def test_worker_control_requires_operator_token(app_b_client):
    unauthenticated = app_b_client.get("/v1/worker/status")
    assert unauthenticated.status_code == 401

    wrong_token = app_b_client.post(
        "/v1/worker/resume",
        headers={"Authorization": "Bearer token-salah"},
    )
    assert wrong_token.status_code == 401


def test_invalid_command_rabbitmq_goes_to_dlq(rabbit_client):
    before = rabbit_queue_total(rabbit_client, RABBITMQ_DLQ_QUEUE)

    rabbit_publish(
        rabbit_client,
        COMMAND_QUEUE,
        "{json rusak",
    )

    wait_until(
        lambda: rabbit_queue_total(rabbit_client, RABBITMQ_DLQ_QUEUE) >= before + 1,
        "command invalid belum masuk RabbitMQ DLQ",
    )


def test_worker_pause_and_resume_delays_booking(
    app_a_client,
    app_b_client,
    rabbit_client,
    operator_headers,
):
    initial_status = app_b_client.get("/v1/worker/status", headers=operator_headers)
    initial_status.raise_for_status()
    assert initial_status.json() == {"running": True}

    paused = app_b_client.post("/v1/worker/pause", headers=operator_headers)
    paused.raise_for_status()
    assert paused.json() == {"running": False}

    try:
        room_id, slot = pick_available_room(app_a_client)
        baseline_messages = rabbit_queue_total(rabbit_client, COMMAND_QUEUE)
        transaction_id = post_booking(app_a_client, room_id, slot)

        wait_until(
            lambda: rabbit_queue_total(rabbit_client, COMMAND_QUEUE)
            >= baseline_messages + 1,
            "command booking belum masuk RabbitMQ saat worker paused",
        )
        time.sleep(3)

        app_a_booking = get_booking_detail(app_a_client, transaction_id)
        assert app_a_booking["status"] == "pending"
        assert find_app_b_booking(app_b_client, transaction_id) is None

        resumed = app_b_client.post("/v1/worker/resume", headers=operator_headers)
        resumed.raise_for_status()
        assert resumed.json() == {"running": True}

        assert wait_for_booking_processed(app_a_client, transaction_id) == "confirmed"
    finally:
        app_b_client.post(
            "/v1/worker/resume",
            headers=operator_headers,
        ).raise_for_status()


def test_kafka_event_can_be_replayed_with_new_consumer_group(app_a_client):
    room_id, slot = pick_available_room(app_a_client)
    result = post_booking_result(app_a_client, room_id, slot)

    transaction_id = result["transaction_id"]
    correlation_id = result["correlation_id"]

    assert wait_for_booking_processed(app_a_client, transaction_id) == "confirmed"

    record = poll_kafka_record(BOOKING_EVENTS_TOPIC, transaction_id)
    assert record is not None
    assert record.key == transaction_id.encode("utf-8")

    event = json.loads(record.value)
    assert event["transaction_id"] == transaction_id
    assert event["correlation_id"] == correlation_id
    assert event["schema_version"] == 1
    assert event["type"] == "BookingStatusChanged"
    assert event["payload"]["status"] == "confirmed"


def test_unknown_room_event_is_forwarded_to_kafka_dlq(
    app_b_client,
    rabbit_client,
):
    command = make_command("R99")
    transaction_id = command["transaction_id"]
    correlation_id = command["correlation_id"]

    rabbit_publish(
        rabbit_client,
        COMMAND_QUEUE,
        json.dumps(command, separators=(",", ":")),
        message_id=command["message_id"],
    )

    app_b_booking = wait_for_app_b_booking(app_b_client, transaction_id)
    assert app_b_booking["status"] == "rejected"
    assert app_b_booking["correlation_id"] == correlation_id

    main_record = poll_kafka_record(BOOKING_EVENTS_TOPIC, transaction_id)
    assert main_record is not None

    main_event = json.loads(main_record.value)
    assert main_event["correlation_id"] == correlation_id
    assert main_event["schema_version"] == 1
    assert main_event["payload"]["status"] == "rejected"

    dlq_record = poll_kafka_record(BOOKING_EVENTS_DLQ_TOPIC, transaction_id)
    assert dlq_record is not None
    assert find_header(dlq_record, "x-dlq-reason") == "invalid_event"

    dlq_event = json.loads(dlq_record.value)
    assert dlq_event["transaction_id"] == transaction_id
    assert dlq_event["correlation_id"] == correlation_id
    assert dlq_event["schema_version"] == 1
    assert dlq_event["payload"]["status"] == "rejected"


def test_duplicate_command_is_processed_only_once(app_b_client, rabbit_client):
    command = make_command("R01")
    transaction_id = command["transaction_id"]
    payload = json.dumps(command, separators=(",", ":"))

    rabbit_publish(
        rabbit_client,
        COMMAND_QUEUE,
        payload,
        message_id=command["message_id"],
    )
    rabbit_publish(
        rabbit_client,
        COMMAND_QUEUE,
        payload,
        message_id=command["message_id"],
    )

    wait_until(
        lambda: len(
            [
                booking
                for booking in get_app_b_bookings(app_b_client)
                if booking["transaction_id"] == transaction_id
            ]
        )
        == 1,
        f"command pertama untuk {transaction_id} belum diproses",
    )

    rabbit_publish(
        rabbit_client,
        COMMAND_QUEUE,
        payload,
        message_id=command["message_id"],
    )
    time.sleep(5)

    duplicated = [
        booking
        for booking in get_app_b_bookings(app_b_client)
        if booking["transaction_id"] == transaction_id
    ]

    assert len(duplicated) == 1
    assert duplicated[0]["status"] in {"confirmed", "rejected"}