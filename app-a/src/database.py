import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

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
                status TEXT NOT NULL DEFAULT 'pending'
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