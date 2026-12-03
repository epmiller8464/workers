"""Task 1 scope for the disposable booking fixture."""

from pathlib import Path


def recover_booking(database: Path, member: str, slot: str) -> int | None:
    import sqlite3
    from contextlib import closing

    with closing(sqlite3.connect(database)) as connection:
        matches = connection.execute(
            "SELECT id FROM booking WHERE member = ? AND slot = ? LIMIT 2", (member, slot)
        ).fetchall()
    if len(matches) > 1:
        raise ValueError("ambiguous committed booking")
    return matches[0][0] if matches else None
