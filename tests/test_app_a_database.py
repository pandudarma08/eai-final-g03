import json
import sqlite3
from uuid import uuid4

import pytest


def make_command():
    return {
        "message_id": str(uuid4()),
        "transaction_id": str(uuid4()),
        "correlation_id": str(uuid4()),
        "schema_version": 1,
        "type": "ProcessBooking",
        "occurred_at": "2026-11-29T00:00:00+00:00",
        "payload": {
            "booking_id": str(uuid4()),
            "room_id": "R01",
            "booking_date": "2030-08-01",
            "start_time": "10:00",
            "end_time": "11:00",
        },
    }


def make_event(command, version=1, status="confirmed"):
    return {
        "event_id": str(uuid4()),
        "type": "BookingStatusChanged",
        "transaction_id": command["transaction_id"],
        "correlation_id": command["correlation_id"],
        "schema_version": command["schema_version"],
        "occurred_at": "2026-11-29T00:00:00+00:00",
        "aggregate_version": version,
        "payload": {
            "booking_id": command["payload"]["booking_id"],
            "status": status,
            "reason": "Slot available",
        },
    }


def test_create_booking_writes_booking_and_outbox(app_a_db):
    command = make_command()

    app_a_db.create_booking(command)

    booking = app_a_db.get_booking(command["transaction_id"])
    assert booking["status"] == "pending"

    commands = app_a_db.get_unpublished_commands()
    assert len(commands) == 1
    assert commands[0]["message_id"] == command["message_id"]

    payload = json.loads(commands[0]["payload"])
    assert payload["correlation_id"] == command["correlation_id"]
    assert payload["schema_version"] == 1

    app_a_db.mark_published(commands[0]["id"])
    assert app_a_db.get_unpublished_commands() == []


def test_apply_status_uses_newer_version_and_ignores_stale_event(app_a_db):
    command = make_command()
    app_a_db.create_booking(command)

    assert app_a_db.apply_booking_status(
        make_event(command, version=1, status="confirmed")
    ) is True

    assert app_a_db.apply_booking_status(
        make_event(command, version=2, status="rejected")
    ) is True

    assert app_a_db.apply_booking_status(
        make_event(command, version=1, status="confirmed")
    ) is False

    booking = app_a_db.get_booking(command["transaction_id"])
    assert booking["status"] == "rejected"


def test_apply_status_deduplicates_event(app_a_db):
    command = make_command()
    app_a_db.create_booking(command)
    event = make_event(command)

    assert app_a_db.apply_booking_status(event) is True
    assert app_a_db.apply_booking_status(event) is False

    with sqlite3.connect(app_a_db.DB_PATH) as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM processed_events"
        ).fetchone()[0]

    assert count == 1


@pytest.mark.parametrize("version", [0, True, "1"])
def test_apply_status_rejects_invalid_version(app_a_db, version):
    command = make_command()
    app_a_db.create_booking(command)

    with pytest.raises(ValueError, match="Invalid aggregate_version"):
        app_a_db.apply_booking_status(make_event(command, version=version))