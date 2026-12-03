"""Value checks for Bike's approved native graph and its scoped edits."""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from pathlib import PurePosixPath

from scooter_core import canonical_bytes, digest

AUTHOR_TOOLS = ("coder::read-file", "coder::update-file")
CALLER_TOOLS = ("workflow::start",)
NODES = ("task1", "proof", "task2")
FIXTURE = "kits/deep-research-workflow/tests/bike_fixture"
EDIT_PATHS = {"task1": f"{FIXTURE}/booking.py", "task2": f"{FIXTURE}/member.py"}
GRAPH_KEYS = {"nodes", "output", "required_checkpoint", "max_concurrency", "default_functions"}


def check(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def is_hex(value: object, length: int) -> bool:
    return isinstance(value, str) and re.fullmatch(rf"[0-9a-f]{{{length}}}", value) is not None


def is_uuid(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def is_path(value: object, *, absolute: bool) -> bool:
    if not isinstance(value, str) or not value or "\\" in value or any(ord(char) < 32 for char in value):
        return False
    path = PurePosixPath(value)
    return (
        path.as_posix() == value
        and path.is_absolute() == absolute
        and not value.startswith("//")
        and value not in {".", "/"}
        and all(part.casefold() not in {"..", ".git"} for part in path.parts)
    )


def graph_projection(request: Mapping[str, object]) -> dict[str, object]:
    return {field: request[field] for field in GRAPH_KEYS if field in request}


def build_bike_start(
    approval: Mapping[str, object],
    checkout: Mapping[str, object],
    caller_policy: Mapping[str, object],
) -> dict[str, object]:
    """Build the approved three-node Workflow request from supplied facts."""
    approval_id = approval.get("approval_id")
    check(approval.get("version") == 1 and is_uuid(approval_id), "invalid Bike approval ID or version")
    repo_id = approval.get("repo_id")
    check(isinstance(repo_id, str) and bool(repo_id.strip()), "approved repository is required")
    baseline = approval.get("baseline_sha")
    check(is_hex(baseline, 40) and checkout.get("baseline_sha") == baseline, "approved baseline differs")
    check(checkout.get("repo_id") == repo_id and checkout.get("clean") is True, "Bike checkouts are unqualified")
    check(approval.get("edit_paths") == EDIT_PATHS, "approval must bind the two Bike edit paths")
    for field in ("caller_root", "task1_checkout", "task2_checkout"):
        check(
            is_path(approval.get(field), absolute=True) and approval[field] == checkout.get(field), f"invalid {field}"
        )
    roots = [PurePosixPath(approval[field]) for field in ("caller_root", "task1_checkout", "task2_checkout")]
    caller, task1, task2 = roots
    check(
        task1 != caller
        and task2 != caller
        and task1.is_relative_to(caller)
        and task2.is_relative_to(caller)
        and not task1.is_relative_to(task2)
        and not task2.is_relative_to(task1),
        "Bike checkouts must be disjoint children of the caller root",
    )
    model, provider = caller_policy.get("model"), caller_policy.get("provider")
    check(isinstance(model, str) and bool(model.strip()), "an explicit Bike model is required")
    check(isinstance(provider, str) and bool(provider.strip()), "an explicit Bike provider is required")
    check(caller_policy.get("allow") == list(CALLER_TOOLS), "unexpected Bike caller capabilities")
    key = approval.get("idempotency_key")
    check(is_hex(key, 64), "a frozen idempotency key is required")

    def author(uid: str, root: PurePosixPath, goal: str) -> dict[str, object]:
        relative_path = EDIT_PATHS[uid]
        args = canonical_bytes({"path": relative_path, "numbered": True}).decode()
        return {
            "task": (
                f"{goal} First call coder::read-file with exactly {args}. "
                "Read your own checkout. Use one coder::update-file call with a files array containing one item "
                "with path and ops. Send one update_lines operation with from_line and to_line both equal to "
                "the one-based line number of the return None stub. Supply its replacement body as content. "
                "Preserve every other line. Stop on failure. Summarize what changed and exit."
            ),
            "model": model,
            "provider": provider,
            "filesystem_root": str(root),
            "functions": list(AUTHOR_TOOLS),
            "on_error": "fail",
            "read_only": False,
            "retries": 0,
            "timeout_ms": 720000,
        }

    first = author(
        "task1",
        task1,
        "Recover one committed booking ID for the supplied member and slot on a fresh SQLite connection. "
        "Read the id column of booking(id, member, slot) with bound member and slot parameters. "
        "Import dependencies inside the function body. Close the connection, return None for absence, "
        "and raise ValueError for ambiguous matches.",
    )
    second = author(
        "task2",
        task2,
        "Inside the function body, import recover_booking from bike_fixture.booking. Call it with the "
        "same database, member, and slot for member reload and retry. Return its ID or None and propagate "
        "ambiguous matches. Recovery must leave booking, seat, allocation and hold rows untouched.",
    )
    second["reads"] = ["task1", "proof"]
    request = {
        "title": "Bike booking recovery",
        "input": {"approval_id": approval_id, "repo_id": repo_id, "baseline_sha": baseline},
        "idempotency_key": key,
        "max_concurrency": 1,
        "output": "task2",
        "required_checkpoint": {
            "version": 1,
            "approval_id": approval_id,
            "source": "task1",
            "proof": "proof",
            "consumer": "task2",
        },
        "nodes": {
            "task1": first,
            "proof": {
                "task": "Acknowledge the received Task 1 text. The operator performs independent verification.",
                "reads": "task1",
                "model": model,
                "provider": provider,
                "functions": [],
                "on_error": "fail",
                "read_only": False,
                "retries": 0,
                "timeout_ms": 120000,
            },
            "task2": second,
        },
    }
    # An existing approval binds the exact graph, including the author instructions.
    if approval.get("graph_sha256") != digest(graph_projection(request)):
        second["task"] += (
            " Use these two indented lines as the entire replacement body:\n"
            "    from bike_fixture.booking import recover_booking\n"
            "    return recover_booking(database, member, slot)"
        )
    return request


def freeze_approval(
    draft: Mapping[str, object],
    checkout: Mapping[str, object],
    caller_policy: Mapping[str, object],
) -> dict[str, object]:
    """Freeze the graph and caller idempotency before any launch effects."""
    approval = dict(draft)
    approval_id = approval.get("approval_id")
    check(is_uuid(approval_id), "approval ID must be a canonical UUID")
    check(is_hex(approval.get("base_sha"), 40), "local Scooter base SHA is required")
    for field in (
        "plan_sha256",
        "workflow_binary_sha256",
        "runtime_manifest_sha256",
        "task1_recipe_sha256",
        "integrated_recipe_sha256",
    ):
        check(is_hex(approval.get(field), 64), f"invalid frozen {field}")
    anchors = approval.get("edit_anchors")
    check(
        isinstance(anchors, dict)
        and set(anchors) == set(EDIT_PATHS)
        and all(isinstance(line, str) and line and "\n" not in line and "\r" not in line for line in anchors.values()),
        "each author must have one approved anchor line",
    )
    blobs = approval.get("protected_blobs")
    check(
        isinstance(blobs, dict)
        and bool(blobs)
        and not set(blobs).intersection(EDIT_PATHS.values())
        and all(
            is_path(path, absolute=False)
            and isinstance(row, dict)
            and set(row) == {"mode", "oid"}
            and row["mode"] in {"100644", "100755"}
            and is_hex(row["oid"], 40)
            for path, row in blobs.items()
        ),
        "invalid approved protected blobs",
    )
    cases = approval.get("task1_case_ids")
    check(
        isinstance(cases, list)
        and bool(cases)
        and all(isinstance(case, str) and case for case in cases)
        and len(set(cases)) == len(cases),
        "invalid frozen Task 1 case IDs",
    )
    expected_caller = f"bike-{approval_id}"
    key = digest([approval_id, approval.get("repo_id"), approval["base_sha"], approval["plan_sha256"]])
    check(approval.get("caller_session_id", expected_caller) == expected_caller, "unexpected frozen caller session")
    check(approval.get("idempotency_key", key) == key, "unexpected frozen idempotency key")
    approval.update(caller_session_id=expected_caller, idempotency_key=key)
    graph = graph_projection(build_bike_start(approval, checkout, caller_policy))
    check(
        approval.get("graph", graph) == graph and approval.get("graph_sha256", digest(graph)) == digest(graph),
        "approval graph differs",
    )
    return approval | {"graph": graph, "graph_sha256": digest(graph)}


def bound_run(approval: Mapping[str, object], approval_sha256: str, run_id: str) -> dict[str, object]:
    check(isinstance(run_id, str) and re.fullmatch(r"r_[0-9a-f]{32}", run_id) is not None, "invalid native run ID")
    check(is_hex(approval_sha256, 64), "invalid approval digest")
    return {
        "version": 1,
        "approval_id": approval["approval_id"],
        "approval_sha256": approval_sha256,
        "repo_id": approval["repo_id"],
        "run_id": run_id,
        "caller_session_id": approval["caller_session_id"],
        "idempotency_key": approval["idempotency_key"],
        "sessions": {uid: f"wf_{run_id}_{uid}@r0" for uid in NODES},
    }


def proposed_edit(source: bytes, args: object, path: str, anchor: str) -> bytes:
    """Apply IDE's single line replacement to the reviewed stub as a value."""
    check(isinstance(args, dict) and set(args) == {"files"}, "expected one scoped IDE edit")
    files = args["files"]
    check(isinstance(files, list) and len(files) == 1 and isinstance(files[0], dict), "expected one approved file")
    spec = files[0]
    check(set(spec) == {"path", "ops"} and spec["path"] == path, "edit targets an unapproved file")
    ops = spec["ops"]
    check(isinstance(ops, list) and len(ops) == 1 and isinstance(ops[0], dict), "expected one IDE operation")
    op = ops[0]
    check(
        set(op) == {"op", "from_line", "to_line", "content"} and op["op"] == "update_lines",
        "edit must replace only the approved stub line",
    )
    text = source.decode("utf-8")
    check(text.endswith("\n") and "\r" not in text, "approved stub must be UTF-8 with LF endings")
    lines = text[:-1].split("\n")
    row = op["from_line"]
    check(
        type(row) is int
        and type(op["to_line"]) is int
        and row == op["to_line"]
        and 0 < row <= len(lines)
        and lines[row - 1] == anchor
        and lines.count(anchor) == 1,
        "edit does not select the frozen anchor",
    )
    replacement = op["content"]
    check(
        isinstance(replacement, str)
        and "\r" not in replacement
        and "\0" not in replacement
        and 0 < len(replacement) <= 4096
        and replacement != anchor,
        "invalid stub replacement",
    )
    replacement = replacement.removesuffix("\n")
    check(
        all(not line or line.startswith("    ") for line in replacement.split("\n")),
        "replacement must stay inside the approved function body",
    )
    lines[row - 1] = replacement
    updated = ("\n".join(lines) + "\n").encode("utf-8")
    check(updated != source, "the scoped edit did not change the stub")
    return updated
