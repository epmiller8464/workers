"""Invoke one real member-flow step with a fresh process and connection."""

import argparse
import json
from pathlib import Path

from .member import recover_member_booking
from .seed import reserve, seed

MEMBER = "member-1"
SLOT = "slot-1"
DUPLICATE_ON_RETRY_2 = False
PHASES = ("after_drop", "reload", "retry_1", "retry_2")


class MemberFlow:
    def __init__(self, database: Path, member: str, slot: str):
        self.database = database
        self.member = member
        self.slot = slot

    def reload(self) -> int | None:
        return recover_member_booking(self.database, self.member, self.slot)

    def retry(self, ordinal: int) -> int | None:
        booking_id = recover_member_booking(self.database, self.member, self.slot)
        if ordinal == 2 and DUPLICATE_ON_RETRY_2:
            reserve(self.database, self.member, self.slot)
        return booking_id


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=PHASES)
    parser.add_argument("database", type=Path)
    args = parser.parse_args()
    if args.phase == "after_drop":
        seed(args.database)
        status, booking_id = reserve(args.database, MEMBER, SLOT, drop_response=True)
        observation = {"phase": args.phase, "http_status": status, "returned_id": booking_id}
    else:
        session = MemberFlow(args.database, MEMBER, SLOT)
        booking_id = session.reload() if args.phase == "reload" else session.retry(int(args.phase[-1]))
        observation = {"phase": args.phase, "returned_id": booking_id}
    print(json.dumps(observation, sort_keys=True))


if __name__ == "__main__":
    main()
