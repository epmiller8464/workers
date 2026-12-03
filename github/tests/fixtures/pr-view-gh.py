#!/usr/bin/python3
import json
import sys

args = sys.argv[1:]
if args == ["--version"]:
    print("Scooter PR #1998 gh fixture")
    sys.exit(0)

if len(args) != 7 or args[:6] != ["pr", "view", "1998", "-R", "iii-hq/workers", "--json"]:
    sys.exit("unexpected gh command")

# Read-only PR #1998 snapshot. Simulate gh by returning only requested fields.
response = {
    "number": 1998,
    "headRefName": "andersonleal/mot-6005-workflow-a-run-cannot-give-its-nodes",
    "baseRefName": "main",
    "isDraft": False,
    "headRefOid": "4686bb42715d90b80319700979a10ac9ad7e8df4",
}
print(json.dumps({field: response[field] for field in args[6].split(",") if field in response}))
