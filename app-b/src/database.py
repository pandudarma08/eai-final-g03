import json
import os
import sqlite3
from datetime import date, datetime, time, timezone
from pathlib import Path
from uuid import UUID, uuid4

DB_PATH = Path(os.getenv("DATABASE_PATH", "data/rooms.db"))


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(DB_PATH) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS rooms (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                capacity INTEGER NOT NULL,
                location TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1
            )
            """
        )

        connection.executemany(
            """
            INSERT OR IGNORE INTO rooms (id, name, capacity, location)
            VALUES (?, ?, ?, ?)
            """,
            [
                ("R01", "Ruang Rapat Utama", 12, "Lantai 1"),
                ("R02", "Ruang Diskusi", 6, "Lantai 2"),
            ],
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS bookings (
                id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                room_id TEXT NOT NULL,
                booking_date TEXT NOT NULL,
                start_time TEXT NOT NULL,
                end_time TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                aggregate_version INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY (room_id) REFERENCES rooms(id)
            )
            """
        )

        columns = {
            row[1]
            for row in connection.execute("PRAGMA table_info(bookings)")
        }

        if "transaction_id" not in columns:
            connection.execute(
                "ALTER TABLE bookings ADD COLUMN transaction_id TEXT"
            )

        if "aggregate_version" not in columns:
            connection.execute(
                "ALTER TABLE bookings ADD COLUMN aggregate_version INTEGER NOT NULL DEFAULT 0"
            )

        connection.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_bookings_transaction_id
            ON bookings(transaction_id)
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS inbox (
                message_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                received_at TEXT NOT NULL
            )
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT UNIQUE NOT NULL,
                transaction_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                published_at TEXT
            )
            """
        )


def get_rooms() -> list[dict]:
    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT id, name, capacity, location
            FROM rooms
            WHERE is_active = 1
            ORDER BY id
            """
        ).fetchall()

    return [dict(row) for row in rows]


def get_bookings() -> list[dict]:
    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT id, transaction_id, room_id, booking_date,
                   start_time, end_time, status
            FROM bookings
            ORDER BY booking_date, start_time
            """
        ).fetchall()

    return [dict(row) for row in rows]


def get_unpublished_events(limit: int = 20) -> list[dict]:
    with sqlite3.connect(DB_PATH) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT id, event_id, transaction_id, payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

    return [dict(row) for row in rows]


def mark_event_published(outbox_id: int) -> None:
    published_at = datetime.now(timezone.utc).isoformat()

    with sqlite3.connect(DB_PATH) as connection:
        connection.execute(
            "UPDATE outbox SET published_at = ? WHERE id = ?",
            (published_at, outbox_id),
        )


def check_slot_availability(
    room_id: str,
    booking_date: str,
    start_time: str,
    end_time: str,
) -> tuple[bool, str]:
    with sqlite3.connect(DB_PATH) as connection:
        room = connection.execute(
            "SELECT 1 FROM rooms WHERE id = ? AND is_active = 1",
            (room_id,),
        ).fetchone()

        if room is None:
            return False, "Room not found"

        overlap = connection.execute(
            """
            SELECT 1
            FROM bookings
            WHERE room_id = ?
              AND booking_date = ?
              AND status IN ('pending', 'confirmed')
              AND start_time < ?
              AND end_time > ?
            LIMIT 1
            """,
            (room_id, booking_date, end_time, start_time),
        ).fetchone()

    if overlap is not None:
        return False, "Slot already booked"

    return True, "Slot available"


def process_command(command: dict) -> bool:
    if not isinstance(command, dict) or command.get("type") != "ProcessBooking":
        raise ValueError("Invalid command type")

    payload = command.get("payload")
    if not isinstance(payload, dict):
        raise ValueError("Invalid command payload")

    message_id = str(command["message_id"])
    transaction_id = str(command["transaction_id"])
    booking_id = str(payload["booking_id"])

    UUID(message_id)
    UUID(transaction_id)
    UUID(booking_id)

    booking_date = date.fromisoformat(payload["booking_date"]).isoformat()
    start_time = time.fromisoformat(payload["start_time"])
    end_time = time.fromisoformat(payload["end_time"])

    if start_time >= end_time:
        raise ValueError("end_time must be later than start_time")

    start_time_text = start_time.strftime("%H:%M")
    end_time_text = end_time.strftime("%H:%M")
    received_at = datetime.now(timezone.utc).isoformat()

    with sqlite3.connect(DB_PATH) as connection:
        duplicate = connection.execute(
            "SELECT 1 FROM inbox WHERE message_id = ?",
            (message_id,),
        ).fetchone()

        if duplicate is not None:
            return False

        existing_transaction = connection.execute(
            "SELECT 1 FROM bookings WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()

        if existing_transaction is not None:
            connection.execute(
                """
                INSERT OR IGNORE INTO inbox (
                    message_id,
                    transaction_id,
                    received_at
                )
                VALUES (?, ?, ?)
                """,
                (message_id, transaction_id, received_at),
            )
            return False

        room = connection.execute(
            "SELECT 1 FROM rooms WHERE id = ? AND is_active = 1",
            (payload["room_id"],),
        ).fetchone()

        overlap = None
        if room is not None:
            overlap = connection.execute(
                """
                SELECT 1
                FROM bookings
                WHERE room_id = ?
                  AND booking_date = ?
                  AND status IN ('pending', 'confirmed')
                  AND start_time < ?
                  AND end_time > ?
                LIMIT 1
                """,
                (
                    payload["room_id"],
                    booking_date,
                    end_time_text,
                    start_time_text,
                ),
            ).fetchone()

        if room is None:
            status = "rejected"
            reason = "Room not found"
        elif overlap is not None:
            status = "rejected"
            reason = "Slot already booked"
        else:
            status = "confirmed"
            reason = "Slot available"

        connection.execute(
            """
            INSERT INTO bookings (
                id,
                transaction_id,
                room_id,
                booking_date,
                start_time,
                end_time,
                status,
                aggregate_version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, 1)
            """,
            (
                booking_id,
                transaction_id,
                payload["room_id"],
                booking_date,
                start_time_text,
                end_time_text,
                status,
            ),
        )

        connection.execute(
            """
            INSERT INTO inbox (
                message_id,
                transaction_id,
                received_at
            )
            VALUES (?, ?, ?)
            """,
            (message_id, transaction_id, received_at),
        )

        event = {
            "event_id": str(uuid4()),
            "type": "BookingStatusChanged",
            "transaction_id": transaction_id,
            "occurred_at": received_at,
            "aggregate_version": 1,
            "payload": {
                "booking_id": booking_id,
                "status": status,
                "reason": reason,
            },
        }

        connection.execute(
            """
            INSERT INTO outbox (event_id, transaction_id, payload)
            VALUES (?, ?, ?)
            """,
            (
                event["event_id"],
                transaction_id,
                json.dumps(event, separators=(",", ":")),
            ),
        )

    return True


def check_database() -> None:
    with sqlite3.connect(DB_PATH) as connection:
        connection.execute("SELECT 1").fetchone()