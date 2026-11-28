import os
import sqlite3
from pathlib import Path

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
                room_id TEXT NOT NULL,
                booking_date TEXT NOT NULL,
                start_time TEXT NOT NULL,
                end_time TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                FOREIGN KEY (room_id) REFERENCES rooms(id)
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


def check_database() -> None:
    with sqlite3.connect(DB_PATH) as connection:
        connection.execute("SELECT 1").fetchone()