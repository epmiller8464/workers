"""Task 2 scope for the disposable member fixture."""

from pathlib import Path


def recover_member_booking(database: Path, member: str, slot: str) -> int | None:
    from bike_fixture.booking import recover_booking
    return recover_booking(database, member, slot)
