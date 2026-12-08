"""Disposable booking fixture. The operation can commit before losing its reply."""

import sqlite3
from contextlib import closing
from pathlib import Path


def seed(database: Path) -> None:
    with closing(sqlite3.connect(database)) as connection:
        connection.executescript(Path(__file__).with_name("seed.sql").read_text(encoding="utf-8"))


def reserve(database: Path, member: str, slot: str, *, drop_response: bool = False) -> tuple[int, int | None]:
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        with connection:
            booking_id = connection.execute(
                "INSERT INTO booking (member, slot) VALUES (?, ?)", (member, slot)
            ).lastrowid
            connection.execute("INSERT INTO seat VALUES (?)", (booking_id,))
            connection.execute("INSERT INTO allocation VALUES (?)", (booking_id,))
            connection.execute("INSERT INTO hold VALUES (?)", (booking_id,))
    return (503, None) if drop_response else (200, booking_id)
