"""Pure approval, launch, and publication decisions for Scooter."""

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from pathlib import PurePosixPath
from typing import Literal

CALLER_ALLOW = (
    "workflow::start",
    "kanban::ticket::get",
    "coder::read-file",
    "coder::update-file",
)
DRAFT_FIELDS = (
    "status",
    "base_sha",
    "work_files",
    "protected_files",
    "acceptance",
    "verification",
    "evidence",
    "open_questions",
    "material_comments",
)
RUN_IDENTITY = ("caller_session_id", "approval_digest", "root", "base_sha")
PUBLICATION_IDENTITY = ("repo_id", "base_ref", "base_sha", "head_owner", "head_ref")


def canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def digest(value: object) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _hex(value: object, length: int) -> bool:
    return isinstance(value, str) and re.fullmatch(rf"[0-9a-f]{{{length}}}", value) is not None


def _path(value: object, *, absolute: bool) -> bool:
    if not isinstance(value, str) or not value or "\\" in value or any(ord(c) < 32 for c in value):
        return False
    path = PurePosixPath(value)
    return (
        path.is_absolute() == absolute
        and path.as_posix() == value
        and value not in {".", "/"}
        and not value.startswith("//")
        and not any(part == ".." or part.casefold() == ".git" for part in path.parts)
    )


def _scope(value: object, label: str) -> list[str]:
    if (
        not isinstance(value, list)
        or not value
        or not all(_path(path, absolute=False) for path in value)
        or len(set(value)) != len(value)
    ):
        raise ValueError(f"{label} must contain unique, normalized repository-relative paths")
    return value


def _indexed_rows(value: object, label: str) -> dict[str, Mapping[str, object]]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{label} must contain at least one item")
    rows = {}
    for row in value:
        if not isinstance(row, Mapping) or not _text(row.get("id")) or row["id"] in rows:
            raise ValueError(f"{label} must contain unique non-empty IDs")
        rows[row["id"]] = row
    return rows


def _validate_proof_references(snapshot: Mapping[str, object]) -> None:
    checks = _indexed_rows(snapshot["verification"], "verification")
    for check_id, check in checks.items():
        arguments = check.get("arguments")
        if check.get("function_id") != "shell::exec" or not isinstance(arguments, Mapping):
            raise ValueError(f"{check_id} must contain literal shell::exec arguments")
        if set(arguments) != {"command", "args", "timeout_ms"}:
            raise ValueError(f"{check_id} contains unsupported shell::exec arguments")
        if (
            not _text(arguments["command"])
            or "\0" in arguments["command"]
            or not isinstance(arguments["args"], list)
            or not all(isinstance(arg, str) and "\0" not in arg for arg in arguments["args"])
            or type(arguments["timeout_ms"]) is not int
            or arguments["timeout_ms"] <= 0
        ):
            raise ValueError(f"{check_id} contains invalid shell::exec arguments")

    acceptance = _indexed_rows(snapshot["acceptance"], "acceptance")
    for criterion_id, criterion in acceptance.items():
        refs = criterion.get("verification_ids")
        if (
            not _text(criterion.get("text"))
            or not isinstance(refs, list)
            or not refs
            or not all(isinstance(ref, str) and ref in checks for ref in refs)
            or len(set(refs)) != len(refs)
        ):
            raise ValueError(f"acceptance {criterion_id} must reference unique, known verification IDs")


def build_start(
    snapshot: Mapping[str, object],
    approval_digest: str,
    checkout: Mapping[str, object],
    caller_policy: Mapping[str, object],
) -> dict[str, object]:
    """Build one native node from a frozen preparation-kit snapshot."""
    if digest(snapshot) != approval_digest:
        raise ValueError("approved snapshot digest mismatch")
    if any(field not in snapshot for field in DRAFT_FIELDS):
        raise ValueError("approved snapshot is missing reviewed draft fields")
    if digest({field: snapshot[field] for field in DRAFT_FIELDS}) != snapshot.get("draft_sha256"):
        raise ValueError("reviewed draft digest mismatch")
    if snapshot["status"] != "ready" or snapshot["open_questions"] != []:
        raise ValueError("approved draft must be ready with no open questions")
    if not _hex(snapshot.get("description_sha256"), 64):
        raise ValueError("approved card description digest is missing or invalid")
    if snapshot.get("approved_card") != checkout.get("task_key"):
        raise ValueError("approved card does not match the logical task key")
    if snapshot["base_sha"] != checkout.get("base_sha"):
        raise ValueError("checked-out base does not match the approved base")
    root = checkout.get("root")
    if not _path(root, absolute=True):
        raise ValueError("checkout root must be canonical and absolute")
    if checkout.get("clean") is not True:
        raise ValueError("checkout must be clean")

    work_files = _scope(snapshot["work_files"], "work_files")
    protected_files = _scope(snapshot["protected_files"], "protected_files")
    for write_path in map(PurePosixPath, work_files):
        for protected_path in map(PurePosixPath, protected_files):
            if write_path.is_relative_to(protected_path) or protected_path.is_relative_to(write_path):
                raise ValueError("write and protected paths must be disjoint")
    _validate_proof_references(snapshot)

    model = caller_policy.get("model")
    provider = caller_policy.get("provider")
    allow = caller_policy.get("allow")
    if (
        not _text(model)
        or not _text(provider)
        or not isinstance(allow, (list, tuple))
        or not all(isinstance(name, str) for name in allow)
        or sorted(allow) != sorted(CALLER_ALLOW)
    ):
        raise ValueError("caller policy must provide the exact Scooter allowlist, model and provider")

    claim = launch_claim_key(checkout.get("repo_id"), checkout.get("task_key"), snapshot["base_sha"], approval_digest)
    card_args = canonical_bytes({"id": snapshot["approved_card"]}).decode()
    read_args = canonical_bytes({"path": work_files[0], "numbered": True}).decode()
    task = (
        "Implement the approved task in workflow_input from your own read of the source. "
        "Make one tool call at a time and wait for its successful result. "
        f"First call kanban::ticket::get with exactly {card_args}. "
        f"Then call coder::read-file with exactly {read_args}. "
        "Author the update from the numbered read. Use coder::update-file with a files array "
        "containing one object with path and ops. Use one operation. For a literal substring "
        "replacement, use op replace, a literal pattern unique to the intended source, "
        "replacement, and expect_matches set to 1. For replacing a full line, use op update_lines, "
        "the same 1-based line number for from_line and to_line, and your replacement line as content. "
        "Preserve protected files. Stop on failure. Summarize and exit without running other commands."
    )
    return {
        "input": snapshot,
        "idempotency_key": claim,
        "max_concurrency": 1,
        "output": "repair",
        "nodes": {
            "repair": {
                "task": task,
                "phase": "implement",
                "model": model,
                "provider": provider,
                "filesystem_root": root,
                "retries": 0,
                "timeout_ms": 720000,
                "functions": {"allow": list(CALLER_ALLOW[1:])},
            }
        },
    }


def launch_claim_key(repo_id: str, task_key: str, base_sha: str, approval_digest: str) -> str:
    """The per-approval key excludes runtime facts such as caller or worktree."""
    if not _text(repo_id) or not _text(task_key):
        raise ValueError("repository ID and logical task key are required")
    if not _hex(base_sha, 40) or not _hex(approval_digest, 64):
        raise ValueError("invalid approved base SHA or snapshot digest")
    return digest([repo_id, task_key, base_sha, approval_digest])


def scoped_source_operation(operation: object, source: bytes) -> bool:
    """Recognize one line change or an unambiguous literal substring edit."""
    if not isinstance(operation, dict):
        return False
    if operation.get("op") == "update_lines":
        return (
            set(operation) == {"op", "from_line", "to_line", "content"}
            and type(operation["from_line"]) is int
            and 0 < operation["from_line"] == operation["to_line"] <= len(source.splitlines())
            and isinstance(operation["content"], str)
            and len(operation["content"].splitlines()) == 1
        )
    literal = r"[A-Za-z0-9_, =-]+"
    if operation.get("op") != "replace" or set(operation) != {"op", "pattern", "replacement", "expect_matches"}:
        return False
    pattern, replacement = operation["pattern"], operation["replacement"]
    return (
        type(operation["expect_matches"]) is int
        and operation["expect_matches"] == 1
        and isinstance(pattern, str)
        and isinstance(replacement, str)
        and re.fullmatch(literal, pattern) is not None
        and re.fullmatch(literal, replacement) is not None
        and pattern != replacement
        and source.count(pattern.encode("ascii")) == 1
    )


def next_launch_action(
    record: Mapping[str, object],
    observation: Mapping[str, object],
) -> Literal["send", "release", "reconcile", "blocked"]:
    """Permit a new effect only for the live winner with current durable evidence."""
    if (
        not _path(record.get("root"), absolute=True)
        or not _hex(record.get("approval_digest"), 64)
        or any(record[key] != observation.get(key) for key in ("root", "approval_digest"))
    ):
        return "blocked"

    phase = record.get("phase")
    if not isinstance(phase, str):
        return "blocked"
    if phase in {"send_attempted", "release_attempted", "running", "terminal"}:
        return "reconcile"
    if phase not in {"claimed", "bound"}:
        return "blocked"
    if observation.get("won_claim") is not True or observation.get("owns_lock") is not True:
        return "reconcile"
    if observation.get("checkpoint_matches") is not True or observation.get("prior_revision_clear") is not True:
        return "blocked"
    if phase == "claimed":
        return "send"
    if (
        observation.get("held_call_matches") is not True
        or not _text(record.get("caller_session_id"))
        or not _text(record.get("held_call_id"))
        or not _hex(record.get("request_digest"), 64)
    ):
        return "blocked"
    return "release"


def match_run(locator: Mapping[str, str], observations: Sequence[Mapping[str, str]]) -> str:
    """Select no more than one run for the original caller and approved identity."""
    if any(not _text(locator.get(key)) for key in RUN_IDENTITY):
        raise ValueError("run locator is incomplete")
    matches = [row.get("run_id") for row in observations if all(row.get(key) == locator[key] for key in RUN_IDENTITY)]
    if len(matches) > 1:
        raise ValueError("ambiguous native run identity")
    if not matches or not _text(matches[0]):
        raise ValueError("no matching native run")
    original = locator.get("run_id")
    if original is not None and matches[0] != original:
        raise ValueError("no matching run for the original native run ID")
    return matches[0]


def _branch_ref(value: object) -> bool:
    return (
        isinstance(value, str)
        and value.startswith("refs/heads/")
        and re.fullmatch(r"[A-Za-z0-9/._-]+", value) is not None
        and ".." not in value
        and _path(value, absolute=False)
    )


def publication_blocker(
    stage: Literal["ref", "draft", "readback"],
    target: Mapping[str, str],
    proof: Mapping[str, object],
    observed_target: Mapping[str, object],
) -> str | None:
    """Compare selected proof and independent destination evidence at an effect boundary."""
    if stage not in {"ref", "draft", "readback"}:
        return "unsupported publication stage"
    if proof.get("status") != "verified":
        return "selected proof attempt has not verified the candidate"
    for field in ("attempt_id", "candidate_sha", "approval_digest", "proof_digest"):
        if not _text(target.get(field)) or proof.get(field) != target[field]:
            return f"selected proof {field} differs from the approval"
    if "repo_id" in proof and proof["repo_id"] != target.get("repo_id"):
        return "selected proof repo_id differs from the approval"

    candidate = target["candidate_sha"]
    head_ref = target.get("head_ref")
    if (
        not _hex(candidate, 40)
        or not _hex(target.get("base_sha"), 40)
        or not _hex(target.get("approval_digest"), 64)
        or not _hex(target.get("proof_digest"), 64)
        or not _branch_ref(target.get("base_ref"))
        or not _branch_ref(head_ref)
        or not head_ref.endswith("/" + candidate)
    ):
        return "publication target lacks a valid exact base, candidate, or commit-specific branch"
    if proof.get("verified_start_sha") != candidate or proof.get("verified_end_sha") != candidate:
        return "candidate changed during verification"
    try:
        verified_checks = _indexed_rows(proof.get("checks"), "verified checks")
    except ValueError as error:
        return str(error)
    if any(check.get("status") != "passed" for check in verified_checks.values()):
        return "selected attempt has an incomplete or failed check"

    for field in PUBLICATION_IDENTITY:
        if not _text(target.get(field)) or observed_target.get(field) != target[field]:
            return f"observed publication {field} differs from the approval"
    if observed_target.get("authorization_confirmed") is not True:
        return "publication authorization is unconfirmed"
    if observed_target.get("receipt_matches") is not True:
        return "receipt custody or frozen proof does not match"
    bundle = proof.get("bundle_sha256")
    if (
        not _hex(bundle, 64)
        or target.get("bundle_sha256", bundle) != bundle
        or observed_target.get("bundle_sha256") != bundle
        or observed_target.get("imported_sha") != candidate
    ):
        return "candidate bundle or imported commit does not match"
    if (
        observed_target.get("update_protected") is not True
        or observed_target.get("deletion_protected") is not True
        or observed_target.get("publisher_bypass") is not False
    ):
        return "head must disallow both updates and deletion without publisher bypass"

    expected_ref = None if stage == "ref" else candidate
    if "ref_sha" not in observed_target or observed_target["ref_sha"] != expected_ref:
        return "observed ref does not match the required publication phase"
    draft = observed_target.get("draft")
    if stage in {"ref", "draft"}:
        return None if "draft" in observed_target and draft is None else "draft absence is unconfirmed"
    if not isinstance(draft, Mapping):
        return "draft readback is unavailable"
    if any(draft.get(field) != target[field] for field in PUBLICATION_IDENTITY):
        return "draft readback does not match the approved repository and branches"
    if draft.get("head_sha") != candidate or draft.get("is_draft") is not True or draft.get("state") != "open":
        return "draft readback does not show an open draft at the verified commit"
    return None
