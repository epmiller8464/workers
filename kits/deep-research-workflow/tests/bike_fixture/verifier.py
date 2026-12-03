"""Inspect durable booking state independently of the candidate process."""

import argparse
import json
import sqlite3
import stat
import sys
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path

TABLES = ("booking", "seat", "allocation", "hold")
PHASES = ("after_drop", "reload", "retry_1", "retry_2")


def booking_mismatches(
    original_id: int,
    original_rows: Mapping[str, tuple[tuple[object, ...], ...]],
    returned_id: int | None,
    observed_rows: Mapping[str, tuple[tuple[object, ...], ...]],
) -> tuple[str, ...]:
    mismatches = []
    if type(returned_id) is not int or returned_id != original_id:
        mismatches.append("returned booking ID")
    mismatches.extend(table for table in TABLES if original_rows[table] != observed_rows[table])
    return tuple(mismatches)


def observe(database: Path) -> dict[str, tuple[tuple[object, ...], ...]]:
    try:
        metadata = database.lstat()
    except FileNotFoundError as error:
        raise sqlite3.OperationalError("missing booking database") from error
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise sqlite3.OperationalError("unexpected booking database file type")
    query = "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name"
    with closing(sqlite3.connect(":memory:")) as baseline:
        baseline.executescript(Path(__file__).with_name("seed.sql").read_text(encoding="utf-8"))
        expected_schema = list(baseline.execute(query))
    with closing(sqlite3.connect(database.absolute().as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("PRAGMA trusted_schema = OFF")
        if list(connection.execute(query)) != expected_schema:
            raise sqlite3.OperationalError("booking database schema differs from the frozen seed")
        return {
            "booking": tuple(connection.execute("SELECT id, member, slot FROM booking ORDER BY id")),
            "seat": tuple(connection.execute("SELECT booking_id FROM seat ORDER BY booking_id")),
            "allocation": tuple(connection.execute("SELECT booking_id FROM allocation ORDER BY booking_id")),
            "hold": tuple(connection.execute("SELECT booking_id FROM hold ORDER BY booking_id")),
        }


def compare_scenario(observations: list[dict]) -> dict:
    if [step["phase"] for step in observations] != list(PHASES):
        raise ValueError("expected one observation for each booking phase in order")
    steps = []
    for observation in observations:
        phase = observation["phase"]
        fields = {"phase", "returned_id", "rows"}
        if phase == "after_drop":
            fields.add("http_status")
        if observation.keys() != fields or observation["rows"].keys() != set(TABLES):
            raise ValueError(f"invalid evidence fields for {phase}")
        returned_id = observation["returned_id"]
        if returned_id is not None and type(returned_id) is not int:
            raise ValueError(f"invalid returned booking ID for {phase}")
        rows = {table: tuple(tuple(row) for row in observation["rows"][table]) for table in TABLES}
        if any(len(row) != 3 or type(row[0]) is not int or not all(isinstance(cell, str) for cell in row[1:])
               for row in rows["booking"]):
            raise ValueError(f"invalid booking rows for {phase}")
        if any(len(row) != 1 or type(row[0]) is not int for table in TABLES[1:] for row in rows[table]):
            raise ValueError(f"invalid linked rows for {phase}")
        steps.append(dict(observation, rows=rows))

    first = steps[0]
    initial_rows = first["rows"]
    original_id = initial_rows["booking"][0][0] if len(initial_rows["booking"]) == 1 else None
    initial_mismatches = []
    if first["http_status"] != 503 or first["returned_id"] is not None:
        initial_mismatches.append("committed response loss")
    if original_id is None or initial_rows["booking"] != ((original_id, "member-1", "slot-1"),):
        initial_mismatches.append("booking")
    initial_mismatches.extend(
        table for table in TABLES[1:] if original_id is None or initial_rows[table] != ((original_id,),)
    )
    first["mismatches"] = tuple(initial_mismatches)
    for step in steps[1:]:
        step["mismatches"] = (
            booking_mismatches(original_id, initial_rows, step["returned_id"], step["rows"])
            if original_id is not None
            else ("missing original booking ID",)
        )
    return {
        "result": "failed" if any(step["mismatches"] for step in steps) else "verified",
        "original_id": original_id,
        "observations": steps,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    command = parser.add_mutually_exclusive_group(required=True)
    command.add_argument("--checkout", type=Path)
    command.add_argument("--observe", type=Path)
    args = parser.parse_args()
    if args.observe is not None:
        print(json.dumps(observe(args.observe), sort_keys=True))
        return 0
    if not args.checkout.is_dir():
        parser.error("detached checkout mount is missing")
    try:
        result = compare_scenario(json.load(sys.stdin))
    except (KeyError, TypeError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(result, sort_keys=True))
    return int(result["result"] != "verified")


if __name__ == "__main__":
    sys.exit(main())
