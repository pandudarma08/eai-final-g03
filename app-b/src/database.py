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


def check_database() -> None:
    with sqlite3.connect(DB_PATH) as connection:
        connection.execute("SELECT 1").fetchone()