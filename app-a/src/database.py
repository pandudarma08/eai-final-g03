import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

DB_PATH = Path(os.getenv("DATABASE_PATH", "data/app-a.db"))


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(DB_PATH) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS bookings (
                id TEXT PRIMARY KEY,
                transaction_id TEXT UNIQUE NOT NULL,
                room_id TEXT NOT NULL,
                booking_date TEXT NOT NULL,
                start_time TEXT NOT NULL,
                end_time TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                aggregate_version INTEGER NOT NULL DEFAULT 0
            )
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT UNIQUE NOT NULL,
                payload TEXT NOT NULL,
                published_at TEXT
            )
            """
        )

        columns = {
            row[1]
            for row in connection.execute("PRAGMA table_info(bookings)")
        }

        if "aggregate_version" not in columns:
            connection.execute(
                "ALTER TABLE bookings ADD COLUMN aggregate_version INTEGER NOT NULL DEFAULT 0"
            )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                aggregate_version INTEGER NOT NULL,
                processed_at TEXT NOT NULL
            )
            """
        )


def create_booking(command: dict) -> None:
    payload = command["payload"]

    with sqlite3.connect(DB_PATH) as connection:
        connection.execute(
            """
            INSERT INTO bookings (
                id,
                transaction_id,
                room_id,
                booking_date,
                start_time,
                end_time,
                status
            )
            VALUES (?, ?, ?, ?, ?, ?, 'pending')
            """,
            (
                payload["booking_id"],
                command["transaction_id"],
                payload["room_id"],
                payload["booking_date"],
                payload["start_time"],
                payload["end_time"],
            ),
        )

        connection.execute(
            """
            INSERT INTO outbox (message_id, payload)
            VALUES (?, ?)
            """,
            (
                command["message_id"],
                json.dumps(command, separators=(",", ":")),
            ),
        )


def get_unpublished_commands(limit: int = 20) -> list[dict]:
    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT id, message_id, payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    return [dict(row) for row in rows]


def mark_published(outbox_id: int) -> None:
    published_at = datetime.now(timezone.utc).isoformat()

    with sqlite3.connect(DB_PATH) as connection:
        connection.execute(
            "UPDATE outbox SET published_at = ? WHERE id = ?",
            (published_at, outbox_id),
        )


def apply_booking_status(event: dict) -> bool:
    if not isinstance(event, dict) or event.get("type") != "BookingStatusChanged":
        raise ValueError("Invalid event type")

    payload = event.get("payload")
    if not isinstance(payload, dict):
        raise ValueError("Invalid event payload")

    event_id = str(event["event_id"])
    transaction_id = str(event["transaction_id"])
    booking_id = str(payload["booking_id"])

    UUID(event_id)
    UUID(transaction_id)
    UUID(booking_id)

    aggregate_version = event["aggregate_version"]
    if (
        isinstance(aggregate_version, bool)
        or not isinstance(aggregate_version, int)
        or aggregate_version < 1
    ):
        raise ValueError("Invalid aggregate_version")

    status = payload["status"]
    if status not in {"confirmed", "rejected"}:
        raise ValueError("Invalid booking status")

    if not isinstance(payload["reason"], str):
        raise ValueError("Invalid booking reason")

    processed_at = datetime.now(timezone.utc).isoformat()
    applied = False

    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row

        duplicate = connection.execute(
            "SELECT 1 FROM processed_events WHERE event_id = ?",
            (event_id,),
        ).fetchone()

        if duplicate is not None:
            return False

        booking = connection.execute(
            """
            SELECT id, aggregate_version
            FROM bookings
            WHERE transaction_id = ?
            """,
            (transaction_id,),
        ).fetchone()

        if booking is None:
            raise ValueError("Booking not found")

        if booking["id"] != booking_id:
            raise ValueError("Event booking_id mismatch")

        if aggregate_version > booking["aggregate_version"]:
            connection.execute(
                """
                UPDATE bookings
                SET status = ?, aggregate_version = ?
                WHERE transaction_id = ?
                """,
                (status, aggregate_version, transaction_id),
            )
            applied = True

        connection.execute(
            """
            INSERT INTO processed_events (
                event_id,
                transaction_id,
                aggregate_version,
                processed_at
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                event_id,
                transaction_id,
                aggregate_version,
                processed_at,
            ),
        )

    return applied


def get_bookings() -> list[dict]:
    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT id, transaction_id, room_id, booking_date,
                   start_time, end_time, status
            FROM bookings
            ORDER BY rowid DESC
            """
        ).fetchall()

    return [dict(row) for row in rows]


def get_booking(transaction_id: str) -> dict | None:
    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row
        row = connection.execute(
            """
            SELECT id, transaction_id, room_id, booking_date,
                   start_time, end_time, status
            FROM bookings
            WHERE transaction_id = ?
            """,
            (transaction_id,),
        ).fetchone()

    return dict(row) if row is not None else None


def check_database() -> None:
    with sqlite3.connect(DB_PATH) as connection:
        connection.execute("SELECT 1").fetchone()