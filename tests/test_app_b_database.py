import json
import sqlite3
from uuid import uuid4

import pytest


def make_command(room_id="R01", start_time="10:00", end_time="11:00"):
    return {
        "message_id": str(uuid4()),
        "transaction_id": str(uuid4()),
        "correlation_id": str(uuid4()),
        "schema_version": 1,
        "type": "ProcessBooking",
        "occurred_at": "2026-11-29T00:00:00+00:00",
        "payload": {
            "booking_id": str(uuid4()),
            "room_id": room_id,
            "booking_date": "2030-08-01",
            "start_time": start_time,
            "end_time": end_time,
        },
    }


def test_check_slot_rejects_overlap_and_accepts_adjacent_slots(app_b_db):
    command = make_command()
    assert app_b_db.process_command(command) is True

    assert app_b_db.check_slot_availability(
        "R01", "2030-08-01", "09:30", "10:30"
    ) == (False, "Slot already booked")

    assert app_b_db.check_slot_availability(
        "R01", "2030-08-01", "09:00", "10:00"
    ) == (True, "Slot available")

    assert app_b_db.check_slot_availability(
        "R01", "2030-08-01", "11:00", "12:00"
    ) == (True, "Slot available")

    with sqlite3.connect(app_b_db.DB_PATH) as connection:
        connection.execute(
            "UPDATE bookings SET status = 'rejected' WHERE transaction_id = ?",
            (command["transaction_id"],),
        )

    assert app_b_db.check_slot_availability(
        "R01", "2030-08-01", "10:00", "11:00"
    ) == (True, "Slot available")


def test_process_command_writes_booking_inbox_and_event(app_b_db):
    command = make_command()

    assert app_b_db.process_command(command) is True

    bookings = app_b_db.get_bookings()
    assert len(bookings) == 1
    assert bookings[0]["status"] == "confirmed"
    assert bookings[0]["correlation_id"] == command["correlation_id"]

    events = app_b_db.get_unpublished_events()
    assert len(events) == 1

    payload = json.loads(events[0]["payload"])
    assert payload["type"] == "BookingStatusChanged"
    assert payload["transaction_id"] == command["transaction_id"]
    assert payload["correlation_id"] == command["correlation_id"]
    assert payload["schema_version"] == 1
    assert set(payload["payload"]) == {
        "booking_id",
        "status",
        "reason",
    }

    with sqlite3.connect(app_b_db.DB_PATH) as connection:
        inbox_count = connection.execute(
            "SELECT COUNT(*) FROM inbox"
        ).fetchone()[0]

    assert inbox_count == 1

    app_b_db.mark_event_published(events[0]["id"])
    assert app_b_db.get_unpublished_events() == []


def test_process_command_deduplicates_message_and_transaction(app_b_db):
    command = make_command()

    assert app_b_db.process_command(command) is True
    assert app_b_db.process_command(command) is False

    retry = make_command()
    retry["transaction_id"] = command["transaction_id"]
    assert app_b_db.process_command(retry) is False

    assert len(app_b_db.get_bookings()) == 1
    assert len(app_b_db.get_unpublished_events()) == 1

    with sqlite3.connect(app_b_db.DB_PATH) as connection:
        inbox_count = connection.execute(
            "SELECT COUNT(*) FROM inbox"
        ).fetchone()[0]

    assert inbox_count == 2


def test_process_command_rejects_unknown_room(app_b_db):
    command = make_command(room_id="R99")

    assert app_b_db.process_command(command) is True
    assert app_b_db.get_bookings()[0]["status"] == "rejected"

    event = json.loads(app_b_db.get_unpublished_events()[0]["payload"])
    assert event["payload"]["reason"] == "Room not found"


def test_process_command_rejects_reversed_time_range(app_b_db):
    command = make_command(start_time="11:00", end_time="10:00")

    with pytest.raises(
        ValueError,
        match="end_time must be later than start_time",
    ):
        app_b_db.process_command(command)


def test_process_command_rejects_unsupported_schema_version(app_b_db):
    command = make_command()
    command["schema_version"] = 2

    with pytest.raises(ValueError, match="Unsupported command schema_version"):
        app_b_db.process_command(command)


def test_process_command_requires_correlation_id(app_b_db):
    command = make_command()
    command.pop("correlation_id")

    with pytest.raises(KeyError, match="correlation_id"):
        app_b_db.process_command(command)