"""Trusted local Scooter controller. iii owns run execution."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from hashlib import file_digest, sha256
from pathlib import Path
from urllib.parse import urlsplit

import scooter_github
from scooter_core import (
    build_start,
    canonical_bytes,
    digest,
    launch_claim_key,
    match_run,
    next_launch_action,
    publication_blocker,
    scoped_source_operation,
)
from scooter_github import GitHubDraftSink

APPROVALS = "scooter_approvals"
LAUNCHES = "scooter_launches"
CHILD_FUNCTIONS = {"kanban::ticket::get", "coder::read-file", "coder::update-file"}
CALLER_FUNCTIONS = CHILD_FUNCTIONS | {"workflow::start"}
TERMINAL = {"completed", "failed", "cancelled"}


class Blocked(RuntimeError):
    """The observable evidence does not authorize the next effect."""


def require(condition, detail):
    if not condition:
        raise Blocked(detail)


def git(root, *args):
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    result = subprocess.run(
        ["git", "-C", str(root), *args],
        env=env,
        text=True,
        capture_output=True,
        check=True,
        timeout=30,
    )
    return result.stdout


def private_dir(path):
    path = Path(path)
    require(path.is_absolute() and path == path.resolve(), "expected a canonical private directory")
    info = path.stat()
    require(
        stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700,
        f"operator directory must be owned by this user with mode 0700: {path}",
    )
    return path


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_private(path):
    path = Path(path)
    private_dir(path.parent)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1
            and stat.S_IMODE(info.st_mode) == 0o600,
            f"operator file must be owned by this user with mode 0600: {path.name}",
        )
        return json.load(stream)


def write_private(path, value):
    path = Path(path)
    private_dir(path.parent)
    fd, temp = tempfile.mkstemp(prefix=".scooter-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(canonical_bytes(value))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        sync_dir(path.parent)
    finally:
        Path(temp).unlink(missing_ok=True)


@contextmanager
def operator_lock(root, name):
    fd = os.open(root / name, os.O_NOFOLLOW | os.O_CREAT | os.O_RDWR | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        require(
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1,
            "invalid dispatch lock",
        )
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


class Native:
    """Call the pinned runner using the operator connection."""

    def __init__(self, binary, engine):
        parsed = urlsplit(engine)
        require(
            parsed.scheme == "ws"
            and parsed.hostname == "127.0.0.1"
            and parsed.port
            and not (parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment),
            "the offline iii engine must use an exact loopback address",
        )
        require(Path(binary).is_absolute(), "the pinned iii executable must be absolute")
        self.binary = binary
        self.engine = engine

    def call(self, function, payload):
        done = subprocess.run(
            [
                self.binary,
                "call",
                "--engine",
                self.engine,
                "--timeout-ms",
                "10000",
                function,
                "--json",
                canonical_bytes(payload).decode(),
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        require(done.returncode == 0, f"{function}: {done.stderr.strip()}")
        return json.loads(done.stdout) if done.stdout.strip() else None

    def get(self, scope, key):
        return self.call("state::get", {"scope": scope, "key": key})

    def swap(self, scope, key, value, expected=None):
        args = {"scope": scope, "key": key, "value": value}
        if expected is not None:
            args["expected"] = expected
        result = self.call("state::compare-and-set", args)
        require(result.get("swapped") is True, f"lost atomic update for {scope}/{key}")

    def message_rows(self, session):
        cursor = None
        seen = set()
        while True:
            args = {"session_id": session, "content": "full"}
            if cursor:
                args["cursor"] = cursor
            page = self.call("session::messages", args)
            yield from (row for row in page["messages"] if row.get("message") is not None)
            cursor = page.get("next_cursor")
            if not cursor:
                return
            require(cursor not in seen, "native transcript cursor repeated")
            seen.add(cursor)

    def transcript(self, session):
        yield from (row["message"] for row in self.message_rows(session))

    def pending(self, session):
        holds = self.call("approval::list-pending", {"session_id": session})["pending"]
        require(len(holds) <= 1, "more than one native call is held")
        if not holds:
            return None
        hold = holds[0]
        require(
            hold.get("session_id") == session
            and hold.get("namespace") == "default"
            and hold.get("kind", "function") == "function",
            "native hold identity or namespace mismatch",
        )
        return hold

    def arguments(self, session, hold):
        matches = []
        for row in self.message_rows(session):
            message = row["message"]
            for block in message.get("content", []):
                if block.get("type") == "function_call" and block.get("id") == hold["function_call_id"]:
                    args = block["arguments"]
                    require(
                        args.get("function", block.get("function_id")) == hold["function_id"],
                        "native transcript and hold function disagree",
                    )
                    turn = (row.get("origin") or {}).get("turn_id")
                    require(turn is None or turn == hold["turn_id"], "transcript call belongs to another turn")
                    matches.append(args.get("payload", args))
        require(len(matches) == 1, "held call has no unique full native transcript")
        require(isinstance(matches[0], dict), "native tool arguments must be an object")
        return matches[0]

    def resolve(self, session, hold, decision, reason=None):
        args = {
            "session_id": session,
            "function_call_id": hold["function_call_id"],
            "namespace": hold["namespace"],
            "decision": decision,
        }
        if reason:
            args["reason"] = reason
        result = self.call("approval::resolve", args)
        require(result.get("resolved") is True, "native approval outcome is unresolved")

    def require_manual_gate(self, capabilities, session=None):
        # A fresh session observes the defaults used when Harness allocates the caller or child.
        probe = session or uuid.uuid4().hex
        response = self.call("approval::get-settings", {"session_id": probe})
        require(session is not None or response["source"] == "defaults", "expected fresh gate settings")
        settings = response["settings"]
        require(
            settings["mode"] == "manual" and not settings["always_allow"] and not settings["approved_always"],
            "native approval settings are broader than reviewed",
        )
        identity = self.call("approval-gate::configuration-id", {})
        config = self.call("configuration::get", {"id": identity["id"]})["value"]
        # evaluate uses concrete arguments. A conditional allow can match a later
        # model proposal even when evaluation of an empty payload requires a hold.
        rules = config.get("rules", []) if config is not None else []
        require(isinstance(rules, list), "invalid Approval Gate rules")
        for rule in rules:
            if not isinstance(rule, dict) or rule.get("action") != "allow" or not rule.get("args"):
                continue
            modes = rule.get("modes")
            if isinstance(modes, list) and "manual" not in modes:
                continue
            pattern = rule["function"]
            if "/" in pattern:
                namespace, pattern = pattern.split("/", 1)
                if namespace != "default":
                    continue
            matcher = re.escape(pattern).replace(r"\*", ".*")
            require(
                not any(re.fullmatch(matcher, function) for function in capabilities),
                "conditional Approval Gate allow can release a Scooter call",
            )
        for function in sorted(capabilities):
            verdict = self.call(
                "approval::evaluate",
                {
                    "session_id": probe,
                    "namespace": "default",
                    "implicit_namespace": "default",
                    "function_id": function,
                },
            )
            require(verdict["verdict"] == "needs_approval", f"Approval Gate must hold {function}")

    def policy(self, session, capabilities):
        self.require_manual_gate(capabilities, session)
        turn = self.get("harness_turn", session)
        policy = turn["options"]["functions"]
        allow = policy if isinstance(policy, list) else policy["allow"]
        require(set(allow) == capabilities, "native session capabilities differ from reviewed policy")
        return policy


def file_generation(info):
    return info.st_ino, info.st_mtime_ns, info.st_size


def saved_scope(data):
    # Pinned State writes an rkyv KeyStorage(String) with a long JSON string.
    # Linux arm64 uses its default little-endian 32-bit length and relative offset.
    if len(data) < 12 or data[-8] & 0xC0 != 0x80:
        raise Blocked("unsupported saved State encoding")
    length, offset = struct.unpack("<Ii", data[-8:])
    length = (length & 0x3F) | ((length & ~0xFF) >> 2)
    end = len(data) - 8
    require(
        offset == -end and 8 < length <= end and end - length < 4,
        "saved State archive does not match the pinned layout",
    )
    require(data[length:end] == bytes(end - length), "saved State archive has invalid alignment")
    value = json.loads(data[:length])
    require(isinstance(value, dict), "saved State scope is not a map")
    return value


class StateCheckpoint:
    def __init__(self, native, directory, qualification=None):
        self.native = native
        self.directory = private_dir(directory)
        self.qualification = qualification

    def generations(self, scopes):
        results = {}
        for scope in scopes:
            path = self.directory / f"{scope}.bin"
            try:
                info = path.lstat()
            except FileNotFoundError:
                results[scope] = None
            else:
                require(stat.S_ISREG(info.st_mode), "State generation must be a regular file")
                results[scope] = file_generation(info)
        return results

    def assert_saved(self, scope, values, previous, deadline):
        path = self.directory / f"{scope}.bin"
        while time.monotonic() < deadline:
            try:
                with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
                    info = os.fstat(stream.fileno())
                    current = file_generation(info)
                    if current != previous and stat.S_ISREG(info.st_mode):
                        persisted = saved_scope(stream.read())
                        if all(persisted.get(key) == value for key, value in values.items()):
                            os.fsync(stream.fileno())
                            sync_dir(self.directory)
                            if current == file_generation(path.lstat()):
                                return
            except FileNotFoundError:
                pass
            time.sleep(0.25)
        raise Blocked(f"durable checkpoint timed out for {scope}")

    def confirm(self, boundary, previous, expected):
        deadline = time.monotonic() + 15
        for scope, values in expected.items():
            self.assert_saved(scope, values, previous.get(scope), deadline)
        if self.qualification:
            self.qualification(boundary)
        for scope, values in expected.items():
            for key, value in values.items():
                require(self.native.get(scope, key) == value, f"durable readback mismatch for {scope}/{key}")


def text_of(message):
    return "".join(block["text"] for block in message.get("content", []) if block.get("type") == "text")


def opening_snapshot(messages):
    for message in messages:
        if message.get("role") == "user":
            match = re.search(r"<workflow_input[^>]*>\s*(.+?)\s*</workflow_input>", text_of(message), re.S)
            require(match is not None, "native child opening has no approved Workflow input")
            return json.loads(match[1])
    raise Blocked("native child opening has not been observed")


def original_result(messages, call_id):
    result = [
        record
        for record in messages
        if record.get("role") == "function_result" and record.get("function_call_id") == call_id
    ]
    require(len(result) <= 1, "ambiguous original native tool result")
    return result[0] if result else None


def wait_until(lookup, description, seconds=180):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = lookup()
        if result is not None:
            return result
        time.sleep(1)
    raise Blocked(f"timed out observing {description}; native outcome is unresolved")


class LaunchController:
    def __init__(self, native, checkpoint, config, approval):
        self.native = native
        self.checkpoint = checkpoint
        self.config = config
        self.approval = approval
        self.snapshot = approval["snapshot"]
        self.digest = approval["snapshot_sha256"]
        self.control = private_dir(config["control_dir"])
        self.root = Path(config["worktree"])
        self.policy = config["caller_policy"]
        self.approval_key = f"revision:{self.digest}"
        self.current_key = "current:" + digest([approval["repo_id"], approval["task_key"]])
        self.claim_key = self.key_for(approval)
        require(self.root.is_absolute() and self.root == self.root.resolve(), "worktree must be canonical")
        require(not self.control.is_relative_to(self.root), "control directory must be outside child checkout")
        require(not self.checkpoint.directory.is_relative_to(self.root), "State files must be outside child checkout")
        require(self.digest == digest(self.snapshot), "approval snapshot digest mismatch")

    @staticmethod
    def key_for(approval):
        return launch_claim_key(
            approval["repo_id"], approval["task_key"], approval["snapshot"]["base_sha"], approval["snapshot_sha256"]
        )

    def check_checkout(self, clean=True):
        base = self.snapshot["base_sha"]
        require(
            git(self.root, "rev-parse", "--show-toplevel").strip() == str(self.root),
            "effective Git worktree does not match the approved containment root",
        )
        require(git(self.root, "rev-parse", "HEAD").strip() == base, "task base moved")
        require(
            git(self.root, "symbolic-ref", "--short", "HEAD").strip() == self.config["feature_branch"],
            "task branch moved",
        )
        git(self.root, "merge-base", "--is-ancestor", self.approval["plan_base_sha"], base)
        for path in [*self.snapshot["work_files"], *self.snapshot["protected_files"]]:
            self.checked_file(path)
        if clean:
            require(
                not git(self.root, "status", "--porcelain=v1", "-z", "--untracked-files=all"),
                "approved checkout is dirty",
            )

    def checked_file(self, relative):
        path = self.root / relative
        require(
            path.is_relative_to(self.root)
            and path == path.resolve()
            and path.is_file()
            and re.fullmatch(r"[^\0\n]+", relative),
            "approved file is missing, escapes the worktree, or traverses a symlink",
        )
        return path

    def check_card(self):
        card = self.native.call("kanban::ticket::get", {"id": self.snapshot["approved_card"]})
        material = self.snapshot["material_comments"]
        material_ids = {row["id"] for row in material}
        comments = sorted(
            ({"id": row["id"], "body": row["body"]} for row in card["comments"] if row["id"] in material_ids),
            key=lambda row: row["id"],
        )
        require(
            card["key"] == self.snapshot["approved_card"]
            and hashlib.sha256(card["description"].encode()).hexdigest() == self.snapshot["description_sha256"]
            and comments == material,
            "approved card or its material comments drifted",
        )
        if "reviewed_comment_ids" in self.snapshot:
            require(
                sorted(row["id"] for row in card["comments"]) == sorted(self.snapshot["reviewed_comment_ids"]),
                "card comments have been added or removed since review",
            )

    def observations(self, record):
        caller = record.get("caller_session_id")
        require(caller, "prior caller is unknown; reconcile the existing claim before proceeding")
        rows = self.native.call("workflow::list", {"caller_session_id": caller})["runs"]
        observations = []
        for row in rows:
            run = self.native.get("workflow_run", row["run_id"])
            if run is None:
                continue
            snapshot = run["input"]
            observations.append(
                {
                    "run_id": row["run_id"],
                    "caller_session_id": run.get("caller_session_id"),
                    "root": run.get("caller_fs_root"),
                    "approval_digest": digest(snapshot),
                    "base_sha": snapshot.get("base_sha"),
                    "status": run["status"],
                }
            )
        return observations

    def check_prior(self, current):
        seen = set()
        while current:
            require(current not in seen, "approval revision history contains a cycle")
            seen.add(current)
            approval = self.native.get(APPROVALS, f"revision:{current}")
            require(
                approval is not None
                and approval["repo_id"] == self.approval["repo_id"]
                and approval["task_key"] == self.approval["task_key"]
                and approval["snapshot_sha256"] == current
                and digest(approval["snapshot"]) == current,
                "approval revision history is incomplete or mismatched",
            )
            prior_key = self.key_for(approval)
            prior = self.native.get(LAUNCHES, prior_key)
            if prior is not None:
                self.require_prior_terminal(prior_key, prior)
            current = approval.get("previous_digest")

    def require_prior_terminal(self, key, prior):
        stop = self.control / f"{key}.before-send.json"
        if prior["phase"] == "claimed" and stop.exists():
            require(read_private(stop)["claim"] == prior, "pre-send failure record does not match prior claim")
            return
        try:
            observations = self.observations(prior)
            resolved = match_run(prior, observations)
        except ValueError as error:
            raise Blocked(f"prior outcome remains unknown: {error}") from error
        require(
            any(row["run_id"] == resolved and row["status"] in TERMINAL for row in observations),
            "prior approved run is still active",
        )

    def register_approval(self):
        current = self.native.get(APPROVALS, self.current_key)
        previous = self.approval.get("previous_digest")
        if current == self.digest:
            require(
                self.native.get(APPROVALS, self.approval_key) == self.approval, "existing approval bytes have changed"
            )
        else:
            require(current == previous, "reapproval does not refer to the current approved revision")
        self.check_prior(previous)
        registered = self.native.get(APPROVALS, self.approval_key)
        if registered is None:
            self.native.swap(APPROVALS, self.approval_key, self.approval)
        else:
            require(registered == self.approval, "approval revision metadata has changed")
        if current != self.digest:
            self.native.swap(APPROVALS, self.current_key, self.digest, current)
        return registered is None or current != self.digest

    def locate(self, record):
        return match_run(record, self.observations(record))

    def dispatch(self):
        with operator_lock(self.checkpoint.directory, "scooter-dispatch.lock"):
            graph = build_start(
                self.snapshot,
                self.digest,
                {
                    "repo_id": self.approval["repo_id"],
                    "task_key": self.approval["task_key"],
                    "base_sha": self.snapshot["base_sha"],
                    "root": str(self.root),
                    "clean": True,
                },
                self.policy,
            )
            existing = self.native.get(LAUNCHES, self.claim_key)
            if existing:
                require(existing["root"] == str(self.root), "claimed worktree differs")
                require(
                    self.native.get(APPROVALS, self.approval_key) == self.approval,
                    "existing launch has a different approval record",
                )
                return {"status": "reconciled", "run_id": self.locate(existing)}
            self.check_checkout()
            self.check_card()
            self.native.require_manual_gate(CALLER_FUNCTIONS)
            previous = self.checkpoint.generations((APPROVALS, LAUNCHES))
            if not self.register_approval():
                previous[APPROVALS] = None
            claim = {
                "phase": "claimed",
                "approval_digest": self.digest,
                "root": str(self.root),
                "base_sha": self.snapshot["base_sha"],
                "request_digest": digest(graph),
            }
            self.native.swap(LAUNCHES, self.claim_key, claim)
            expected = {self.approval_key: self.approval, self.current_key: self.digest}
            try:
                self.checkpoint.confirm(
                    "before-send", previous, {APPROVALS: expected, LAUNCHES: {self.claim_key: claim}}
                )
                self.native.require_manual_gate(CALLER_FUNCTIONS)
            except (Blocked, OSError, ValueError, subprocess.SubprocessError) as error:
                write_private(
                    self.control / f"{self.claim_key}.before-send.json", {"claim": claim, "reason": str(error)}
                )
                raise
            conditions = {
                "won_claim": True,
                "owns_lock": True,
                "checkpoint_matches": True,
                "prior_revision_clear": True,
                "approval_digest": self.digest,
                "root": str(self.root),
            }
            require(next_launch_action(claim, conditions) == "send", "core withheld caller allocation")
            sent = self.native.call(
                "harness::send",
                {
                    "model": self.policy["model"],
                    "provider": self.policy["provider"],
                    "message": "Call workflow::start exactly once with this JSON. Keep all fields.\n"
                    + canonical_bytes(graph).decode(),
                    "options": {
                        "metadata": {"fs_scope": {"root": str(self.root)}},
                        "functions": {"allow": sorted(CALLER_FUNCTIONS)},
                        "system_prompt_strategy": "override",
                        "system_prompt": "Use the requested tool with exactly the supplied JSON. "
                        "If the operator denies a malformed proposal, use the corrected JSON.",
                        "max_turns": 5,
                        "max_output_tokens": 4500,
                    },
                },
            )
            caller = sent["session_id"]
            opened = claim | {"phase": "caller", "caller_session_id": caller, "turn_id": sent["turn_id"]}
            self.native.swap(LAUNCHES, self.claim_key, opened, claim)
            caller_policy = self.native.policy(caller, CALLER_FUNCTIONS)
            hold = self.match_start_hold(caller, sent["turn_id"], graph)
            before_binding = self.checkpoint.generations((LAUNCHES,))
            bound = opened | {"phase": "bound", "held_call_id": hold["function_call_id"]}
            self.native.swap(LAUNCHES, self.claim_key, bound, opened)
            self.checkpoint.confirm(
                "before-release", before_binding, {APPROVALS: expected, LAUNCHES: {self.claim_key: bound}}
            )
            self.check_checkout()
            self.check_card()
            require(
                self.native.pending(caller) == hold
                and self.native.arguments(caller, hold) == graph
                and not self.native.call("workflow::list", {"caller_session_id": caller})["runs"],
                "bound hold changed or a Workflow run already exists",
            )
            require(
                next_launch_action(bound, conditions | {"held_call_matches": True}) == "release",
                "core withheld Workflow release",
            )
            self.native.require_manual_gate(CHILD_FUNCTIONS)
            self.native.resolve(caller, hold, "allow")
            run_id = wait_until(lambda: self.observed_run(bound), "original Workflow run", seconds=30)
            launched = bound | {"phase": "running", "run_id": run_id}
            self.native.swap(LAUNCHES, self.claim_key, launched, bound)
            receipt = launched | {"status": "started", "graph": graph, "caller_policy": caller_policy}
            write_private(self.control / f"{self.claim_key}.launch.json", receipt)
            return receipt

    def observed_run(self, record):
        rows = self.observations(record)
        return match_run(record, rows) if rows else None

    def match_start_hold(self, caller, turn, graph):
        hold = wait_until(lambda: self.native.pending(caller), "held Workflow start")
        require(
            hold["function_id"] == "workflow::start" and hold["turn_id"] == turn,
            "unexpected dispatcher capability or turn",
        )
        if self.native.arguments(caller, hold) != graph:
            self.native.resolve(
                caller,
                hold,
                "deny",
                "Use exactly this corrected workflow::start argument JSON: " + canonical_bytes(graph).decode(),
            )
            denied = hold["function_call_id"]

            def next_proposal():
                proposed = self.native.pending(caller)
                return proposed if proposed and proposed["function_call_id"] != denied else None

            hold = wait_until(next_proposal, "corrected Workflow start")
        require(
            hold["function_id"] == "workflow::start"
            and hold["turn_id"] == turn
            and self.native.arguments(caller, hold) == graph,
            "complete proposed graph differs from the approved Workflow graph",
        )
        return hold

    def resume(self, advance=None):
        with operator_lock(self.checkpoint.directory, "scooter-dispatch.lock"):
            require(
                self.native.get(APPROVALS, self.approval_key) == self.approval,
                "recorded approval does not match approved bytes",
            )
            record = self.native.get(LAUNCHES, self.claim_key)
            require(record and record["root"] == str(self.root), "original launch locator is unavailable")
            run_id = self.locate(record)
            status = self.native.call("workflow::status", {"run_id": run_id, "details": True})
            child = status.get("node_details", {}).get("repair", {}).get("session_id")
            if not child:
                require(advance is None, "inspected child call is no longer pending")
                return {"status": status["status"], "run_id": run_id}
            messages = list(self.native.transcript(child))
            require(digest(opening_snapshot(messages)) == self.digest, "child received a different snapshot")
            policy = self.native.policy(child, CHILD_FUNCTIONS)
            nodes = self.native.get("workflow_def", run_id)["nodes"]
            require(
                set(nodes) == {"repair"}
                and nodes["repair"]["agent"]["filesystem_root"] == str(self.root)
                and set(nodes["repair"]["agent"]["functions"]["allow"]) == CHILD_FUNCTIONS,
                "persisted Workflow node scope or capabilities differ from approval",
            )
            hold = self.native.pending(child)
            node = self.native.get("workflow_run", run_id)["nodes"]["repair"]
            turn = node.get("turn_id")
            if hold:
                require(hold["turn_id"] == turn, "held call differs from the original child turn")
            receipt = {
                "status": status["status"],
                "workflow_status": status["status"],
                "run_id": run_id,
                "child_session_id": child,
                "child_policy": policy,
                "approval_digest": self.digest,
                "hold": hold,
            }
            edit_path = self.control / f"{self.claim_key}.edit.json"
            if edit_path.exists():
                return receipt | self.reconcile_edit(edit_path, messages, run_id, child, turn)
            if not hold:
                require(advance is None, "inspected child call is no longer pending")
                return receipt
            args = self.native.arguments(child, hold)
            token = digest([run_id, child, turn, hold["function_call_id"], hold["function_id"], args])
            if advance is None:
                return receipt | {"arguments": args, "advance_token": token}
            require(advance == token, "pending child call differs from the inspected call")
            require(
                self.native.get(APPROVALS, self.current_key) == self.digest,
                "only the current approval may advance a native effect",
            )
            self.check_checkout()
            self.check_card()
            function = hold["function_id"]
            if function == "kanban::ticket::get":
                require(args == {"id": self.snapshot["approved_card"]}, "held card read differs")
            elif function == "coder::read-file":
                self.stamped_worktree(hold)
                require(
                    args.get("path") in self.snapshot["work_files"] and "paths" not in args,
                    "held source read differs from the approved files",
                )
            elif function == "coder::update-file":
                self.stamped_worktree(hold)
                self.prepare_edit(edit_path, messages, run_id, child, hold, args)
            else:
                raise Blocked("child attempted a function outside the selected delivery scope")
            self.native.resolve(child, hold, "allow")
            return receipt | {"resolved_call": hold["function_call_id"], "function": function}

    def stamped_worktree(self, hold):
        require(
            hold["arguments_excerpt"].get("fs_scope", {}).get("root") == str(self.root),
            "held child tool is stamped with a different worktree",
        )

    def prepare_edit(self, path, messages, run_id, child, hold, args):
        require("files" not in args or "path" not in args, "ambiguous file edit request")
        files = args.get("files", [args])
        require(
            isinstance(files, list) and len(files) == 1 and isinstance(files[0], dict),
            "expected a single approved edit",
        )
        relative = files[0].get("path")
        require(relative in self.snapshot["work_files"], "held write targets an unapproved file")
        ops = files[0].get("ops")
        require(
            set(files[0]) == {"path", "ops"} and isinstance(ops, list) and len(ops) == 1,
            "held write must supply one explicit scoped line operation",
        )
        source = self.checked_file(relative)
        info = source.stat()
        source_bytes = source.read_bytes()
        require(
            scoped_source_operation(ops[0], source_bytes),
            "held write must be one numbered line or a unique literal replacement",
        )
        before = hashlib.sha256(source_bytes).hexdigest()
        reads = [
            (row["function_id"], json.loads(text_of(row)))
            for row in messages
            if row.get("role") == "function_result"
            and row.get("is_error") is False
            and row.get("function_id") in {"kanban::ticket::get", "coder::read-file"}
        ]
        require(
            any(
                function == "kanban::ticket::get"
                and result.get("key") == self.snapshot["approved_card"]
                and hashlib.sha256(result["description"].encode()).hexdigest() == self.snapshot["description_sha256"]
                for function, result in reads
            ),
            "child has no successful read of the approved card",
        )
        require(
            any(
                function == "coder::read-file"
                and result.get("path") == str(source)
                and result.get("revision") == f"sha256:{before}"
                for function, result in reads
            ),
            "child did not read the exact source revision before proposing the edit",
        )
        write_private(
            path,
            {
                "status": "attempted",
                "child_session_id": child,
                "run_id": run_id,
                "turn_id": hold["turn_id"],
                "call_id": hold["function_call_id"],
                "request_digest": digest(args),
                "path": relative,
                "base_sha": self.snapshot["base_sha"],
                "before_sha256": before,
                "before_mode": stat.S_IMODE(info.st_mode),
                "request": args,
            },
        )

    def reconcile_edit(self, path, messages, run_id, child, turn):
        edit = read_private(path)
        require(
            edit["child_session_id"] == child and edit["run_id"] == run_id and edit["turn_id"] == turn,
            "attempt journal belongs to another native child or turn",
        )
        held_identity = {
            "function_call_id": edit["call_id"],
            "function_id": "coder::update-file",
            "turn_id": edit["turn_id"],
        }
        require(
            digest(self.native.arguments(child, held_identity)) == edit["request_digest"],
            "original edit request differs from its journal",
        )
        self.check_checkout(clean=False)
        current = self.checked_file(edit["path"])
        changed = hashlib.sha256(current.read_bytes()).hexdigest()
        if edit["status"] == "edit_observed" and changed != edit["after_sha256"]:
            return {"status": "edit_quarantined", "edit": edit, "after_sha256": changed}
        observed = original_result(messages, edit["call_id"])
        if observed is None:
            status = "edit_pending" if changed == edit["before_sha256"] else "edit_quarantined"
            return {"status": status, "edit": edit, "after_sha256": changed}
        if (
            observed.get("is_error") is not False
            or observed.get("function_id") != "coder::update-file"
            or changed == edit["before_sha256"]
        ):
            return {"status": "edit_quarantined", "edit": edit, "after_sha256": changed}
        edits = json.loads(text_of(observed)).get("results", [])
        if (
            len(edits) != 1
            or edits[0].get("path") != str(current)
            or edits[0].get("success") is not True
            or edits[0].get("applied", 0) < 1
        ):
            return {"status": "edit_quarantined", "edit": edit, "after_sha256": changed}
        require(
            git(self.root, "status", "--porcelain=v1", "-z", "--untracked-files=all") == f" M {edit['path']}\0",
            "child diff touches unapproved paths",
        )
        require(stat.S_IMODE(current.stat().st_mode) == edit["before_mode"], "child changed file mode")
        applied = edit | {"status": "edit_observed", "after_sha256": changed}
        if edit != applied:
            write_private(path, applied)
        return {"status": "edit_observed", "edit": applied}


VERIFIER_IMAGE = "rust@sha256:a8b3be0cba14987d983042a971ef8cd5b4c28a09d7da2f123715aac9dac6e0a6"
VERIFIER_HASHES = {
    "engine": "2c140cd38c87636cc008ef296b7dc7e132ecd9b90997a34682758c75f61e4b9a",
    "ui_page": "5a48c6db215c957b5e83f99798785a101c8fd13f0cd4a2f29e84d162cc01759e",
    "ui_styles": "c896c9eceecfbad437df47bd4ea86618f42bad9b755b571dac1e037908adda55",
}
VIEW_TARGET = "github/src/functions/pr.rs"
GH_FIXTURE = "github/tests/fixtures/pr-view-gh.py"
PROTECTED_PROOF_PATHS = {
    "github/tests/contract.rs",
    "github/tests/pr_view.rs",
    GH_FIXTURE,
    "kits/deep-research-workflow/tests/scooter-verifier.md",
}
PROOF_ENV = {
    "CARGO_HOME": "/cargo",
    "CARGO_TARGET_DIR": "/target",
    "CARGO_PROFILE_TEST_DEBUG": "0",
    "RUSTUP_TOOLCHAIN": "1.97.1-aarch64-unknown-linux-gnu",
    "SKIP_UI_BUILD": "1",
    "III_ENGINE_BIN": "/proof-bin/iii",
    "SCOOTER_PR_VIEW_GH": "/proof-bin/pr-view-gh",
}
PROOF_TIMEOUT_MS = 300_000
LOCK_HASH = "6459d5a398d133b71e1372624824f86f8d55201846e58e8a2ef519c89345e2de"
CARGO_CACHE_HASH = "cf42ac1d3adaa15d6446b7dcad180299c847b3bc6a60988eb85a3fba1224ede7"
UI_TREE_INPUTS = {
    "github/ui": "f121e45b17052e257c5fb818740ce52688157e3e",
    "packages/console-ui": "3a7026cb79c4f8534eca8b2a5ed7ab2082053f97",
}
UI_FILE_INPUTS = {
    "package.json": "8ca83882bd900d25269b2c70b5592d95a8028451bfc75cca9432df3c5880b833",
    "pnpm-lock.yaml": "3019bdc0093f986700cf650e1f7bbfb2ec8f9dd8aa843c905935dd6aa14fd024",
    "pnpm-workspace.yaml": "8c89395c3501ae227e1decd873c9489db60c8fa38258db7ab86d346491e79eeb",
    "github/Cargo.lock": LOCK_HASH,
}
PR_RESPONSE = {
    "number": 1998,
    "headRefName": "andersonleal/mot-6005-workflow-a-run-cannot-give-its-nodes",
    "baseRefName": "main",
    "isDraft": False,
    "headRefOid": "4686bb42715d90b80319700979a10ac9ad7e8df4",
}
PROOF_COMMANDS = (
    ("contract", "pr_view_requests_head_ref_oid", "SCOOTER_CONTRACT_OK", ("--exact", "--nocapture")),
    ("pr_view", "typed_pr_view_returns_exact_head", "SCOOTER_NATIVE_OK", ("--ignored", "--exact", "--nocapture")),
)
HEAD_NAMESPACE = "refs/heads/ericmiller/drw-scooter-task-to-pr/publish/"
GIT_ENV = {
    "PATH": os.defpath,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": "/dev/null",
    "GIT_ALLOW_PROTOCOL": "file",
    "GIT_NO_REPLACE_OBJECTS": "1",
    "GIT_TERMINAL_PROMPT": "0",
    "LC_ALL": "C",
}
LOCAL_PROTECTED_HOOK = f"""#!/bin/sh
set -eu
while read -r old new ref; do
    case "$ref" in
        {HEAD_NAMESPACE}*)
            case "$old" in
                0000000000000000000000000000000000000000) ;;
                *) exit 1 ;;
            esac
            test "$new" = "${{ref##*/}}" || exit 1
            ;;
    esac
done
"""


def _artifact_digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def _proof_require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _proof_git(path, *args, check=True, binary=False):
    result = subprocess.run(
        ["git", "-C", str(path), *args],
        capture_output=True,
        text=not binary,
        env=GIT_ENV,
        timeout=300,
        check=False,
    )
    if check and result.returncode:
        raise ValueError(f"Git {args[0]} failed: {result.stderr.strip()}")
    return result


def _proof_git_out(path, *args):
    return _proof_git(path, *args).stdout.strip()


def _sha40(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value) is not None


def _artifact_dir(path, *, create=False):
    path = Path(path).absolute()
    _proof_require(path.resolve() == path, f"artifact directory has a symlink: {path}")
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    info = path.stat()
    _proof_require(
        stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700 and info.st_uid == os.getuid(),
        f"artifact directory must be owner-only: {path}",
    )
    return path


@contextmanager
def _artifact_open(path):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as handle:
        info = os.fstat(handle.fileno())
        _proof_require(
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.getuid()
            and info.st_nlink == 1,
            f"invalid private artifact: {path.name}",
        )
        yield handle


def _artifact_read(path):
    with _artifact_open(path) as handle:
        return handle.read()


def _artifact_sync_dir(directory):
    handle = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def _artifact_write(path, value):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        try:
            handle.write(canonical_bytes(value))
            handle.flush()
            os.fsync(handle.fileno())
            temporary.replace(path)
            _artifact_sync_dir(path.parent)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def _artifact_lock(path):
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags, 0o600), "rb+") as handle:
        info = os.fstat(handle.fileno())
        _proof_require(
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.getuid()
            and info.st_nlink == 1,
            "invalid local publication lock",
        )
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield


def _proof_definition(row, expected):
    target, test, marker, test_args = expected
    args = [
        "test",
        "--offline",
        "--locked",
        "--manifest-path",
        "github/Cargo.toml",
        "--test",
        target,
        test,
        "--",
        *test_args,
    ]
    _proof_require(
        isinstance(row, dict)
        and set(row) == {"id", "function_id", "arguments"}
        and isinstance(row["id"], str)
        and row["id"]
        and row["function_id"] == "shell::exec"
        and row["arguments"] == {"command": "cargo", "args": args, "timeout_ms": PROOF_TIMEOUT_MS},
        f"frozen proof does not match the named {test} check",
    )
    return test, marker


def _proof_definitions(rows):
    _proof_require(isinstance(rows, list) and len(rows) == 2, "both frozen proofs are required")
    definitions = [_proof_definition(row, expected) for row, expected in zip(rows, PROOF_COMMANDS, strict=True)]
    _proof_require(rows[0]["id"] != rows[1]["id"], "frozen proof IDs must differ")
    return definitions


def _proof_passed(outcome, test, marker, native):
    if outcome["exit_code"] != 0:
        return False
    lines = outcome["stdout"].splitlines()
    if lines.count("running 1 test") != 1 or lines.count(f"test {test} ... ok") != 1:
        return False
    if re.search(r"(?m)^test result: ok\. 1 passed; 0 failed; 0 ignored;", outcome["stdout"]) is None:
        return False
    if not native:
        return lines.count(marker) == 1
    evidence = [line.removeprefix(marker + " ") for line in lines if line.startswith(marker + " ")]
    if len(evidence) != 1:
        return False
    try:
        return canonical_bytes(json.loads(evidence[0])) == canonical_bytes(PR_RESPONSE)
    except ValueError:
        return False


def _proof_source_stage(source, checkout, task_base, candidate_sha, snapshot):
    _proof_require(
        _sha40(task_base) and _sha40(candidate_sha) and _proof_git_out(source, "rev-parse", "HEAD") == candidate_sha,
        "candidate HEAD does not match the selected commit",
    )
    _proof_git(checkout, "init", "--quiet", "--template=")
    _proof_git(
        checkout,
        "-c",
        "fetch.fsckObjects=true",
        "fetch",
        "--quiet",
        "--no-tags",
        "--no-write-fetch-head",
        "--no-recurse-submodules",
        str(source),
        candidate_sha,
    )
    _proof_require(
        _proof_git(checkout, "merge-base", "--is-ancestor", task_base, candidate_sha, check=False).returncode == 0,
        "imported candidate does not descend from the approved task base",
    )
    _proof_git(checkout, "checkout", "--quiet", "--detach", candidate_sha)
    changed = (
        _proof_git(
            checkout, "diff", "--name-only", "--no-renames", "--no-ext-diff", "-z", task_base, candidate_sha, "--"
        )
        .stdout.rstrip("\0")
        .split("\0")
    )
    _proof_require(
        changed == snapshot["work_files"] == [VIEW_TARGET], "candidate diff does not match the one approved write path"
    )
    before_view = _proof_git(checkout, "cat-file", "blob", f"{task_base}:{VIEW_TARGET}", binary=True).stdout
    after_view = _proof_git(checkout, "cat-file", "blob", f"{candidate_sha}:{VIEW_TARGET}", binary=True).stdout
    view_line = next((line for line in before_view.splitlines() if line.startswith(b"pub const VIEW_JSON: ")), None)
    _proof_require(
        view_line is not None
        and view_line.count(b"headRefName,baseRefName") == 1
        and after_view
        == before_view.replace(
            view_line, view_line.replace(b"headRefName,baseRefName", b"headRefName,headRefOid,baseRefName"), 1
        )
        and _proof_git_out(checkout, "ls-tree", task_base, "--", VIEW_TARGET).startswith("100644 blob ")
        and _proof_git_out(checkout, "ls-tree", candidate_sha, "--", VIEW_TARGET).startswith("100644 blob ")
        and (checkout / VIEW_TARGET).resolve() == checkout / VIEW_TARGET,
        "candidate does not contain exactly the approved PR view field change",
    )
    protected = snapshot["protected_files"]
    _proof_require(
        isinstance(protected, list) and PROTECTED_PROOF_PATHS <= set(protected),
        "the frozen verifier sources and recipe must be protected",
    )
    blobs = {}
    for path in protected:
        _proof_require(
            isinstance(path, str)
            and path
            and not Path(path).is_absolute()
            and ".." not in Path(path).parts
            and ".git" not in Path(path).parts,
            "invalid protected path",
        )
        _proof_require(
            (checkout / path).is_file() and (checkout / path).resolve() == checkout / path,
            f"protected path is missing or traverses a symlink: {path}",
        )
        before = _proof_git_out(checkout, "ls-tree", task_base, "--", path)
        after = _proof_git_out(checkout, "ls-tree", candidate_sha, "--", path)
        _proof_require(
            before and before == after and before.startswith(("100644 blob ", "100755 blob ")),
            f"protected blob or mode changed: {path}",
        )
        blobs[path] = before.split()[2]
    _proof_require(_proof_git_out(checkout, "status", "--porcelain=v1") == "", "staged verifier checkout is dirty")
    return changed, blobs


def _proof_stage_inputs(root, checkout, inputs):
    for path, tree in UI_TREE_INPUTS.items():
        _proof_require(
            _proof_git_out(checkout, "rev-parse", f"HEAD:{path}") == tree, f"verifier tree input differs at {path}"
        )
    for path, expected_hash in UI_FILE_INPUTS.items():
        _proof_require(_artifact_digest(checkout / path) == expected_hash, f"verifier file input differs at {path}")
    scope = root / "proof-bin"
    scope.mkdir()
    verified_inputs = {}
    for name, guest in (
        ("engine", scope / "iii"),
        ("ui_page", checkout / "github/ui/dist/page.js"),
        ("ui_styles", checkout / "github/ui/dist/styles.css"),
    ):
        source = Path(inputs[name])
        _proof_require(
            source.is_absolute() and source.is_file() and _artifact_digest(source) == VERIFIER_HASHES[name],
            f"{name} failed the verifier pin",
        )
        guest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, guest)
        verified_inputs[name] = _artifact_digest(guest)
        _proof_require(verified_inputs[name] == VERIFIER_HASHES[name], f"{name} changed during staging")
    (scope / "iii").chmod(0o555)
    if not inputs.get("omit_fixture", False):
        fixture = scope / "pr-view-gh"
        shutil.copyfile(checkout / GH_FIXTURE, fixture)
        fixture.chmod(0o555)
        verified_inputs["fixture"] = _artifact_digest(fixture)

    seed = Path(inputs["cargo_seed"])
    cache = seed / "registry" / "cache"
    _proof_require(seed.is_absolute() and cache.is_dir(), "staged Cargo cache is missing")
    archives = sorted(path.relative_to(cache) for path in cache.glob("*/*.crate"))
    cache_identity = "".join(f"{_artifact_digest(cache / path)}  {path.as_posix()}\n" for path in archives)
    _proof_require(sha256(cache_identity.encode()).hexdigest() == CARGO_CACHE_HASH, "staged Cargo cache differs")
    verified_inputs["cargo_cache"] = CARGO_CACHE_HASH
    for directory in ("index", "cache"):
        shutil.copytree(seed / "registry" / directory, root / "cargo" / "registry" / directory)
    omit_env = set(inputs.get("omit_env", []))
    _proof_require(omit_env <= {"III_ENGINE_BIN", "SCOOTER_PR_VIEW_GH"}, "invalid diagnostic environment change")
    return {key: value for key, value in PROOF_ENV.items() if key not in omit_env}, verified_inputs


def _proof_run(root, checkout, row, env, definition):
    docker = shutil.which("docker")
    _proof_require(docker is not None, "pinned Docker verifier is unavailable")
    args = [
        docker,
        "run",
        "--rm",
        "--pull",
        "never",
        "--platform",
        "linux/arm64",
        "--network",
        "none",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--read-only",
        "--tmpfs",
        "/tmp:exec",
        "--tmpfs",
        "/target:exec,size=2g",
        "--workdir",
        "/source",
    ]
    for directory, target, readonly in (
        (checkout, "/source", True),
        (root / "proof-bin", "/proof-bin", True),
        (root / "cargo", "/cargo", False),
    ):
        mount = f"type=bind,src={directory},dst={target}"
        args.extend(["--mount", mount + (",readonly" if readonly else "")])
    for key, value in env.items():
        args.extend(["--env", f"{key}={value}"])
    request = row["arguments"]
    seconds = request["timeout_ms"] // 1000
    args.extend([VERIFIER_IMAGE, "timeout", str(seconds), request["command"], *request["args"]])
    result = subprocess.run(args, capture_output=True, text=True, timeout=seconds + 30, check=False)
    outcome = {
        "id": row["id"],
        "request": row,
        "environment": env,
        "exit_code": result.returncode,
        "stdout": result.stdout,
        "stderr": result.stderr,
    }
    test, marker = definition
    if _proof_passed(outcome, test, marker, test == PROOF_COMMANDS[1][1]):
        outcome["status"] = "passed"
    elif "running 1 test" not in result.stdout or "SCOOTER_NATIVE_UNAVAILABLE" in result.stderr + result.stdout:
        outcome["status"] = "unavailable"
    else:
        outcome["status"] = "failed"
    return outcome


def _proof_bundle(source, attempt, candidate_sha):
    _proof_require(_proof_git_out(source, "rev-parse", "HEAD") == candidate_sha, "candidate moved before bundle")
    bundle_path = attempt / "candidate.bundle"
    _proof_git(source, "bundle", "create", str(bundle_path), "HEAD")
    bundle_path.chmod(0o600)
    _proof_require(
        _proof_git_out(source, "bundle", "list-heads", str(bundle_path)) == f"{candidate_sha} HEAD"
        and _proof_git_out(source, "rev-parse", "HEAD") == candidate_sha,
        "bundle or source HEAD disagrees with the verified candidate",
    )
    with bundle_path.open("rb") as handle:
        os.fsync(handle.fileno())
        return file_digest(handle, "sha256").hexdigest()


BIKE_NAMESPACE = "refs/heads/ericmiller/drw-bike-feature-to-pr/publish/"
BIKE_TESTS = "kits/deep-research-workflow/tests"
BIKE_FIXTURE = f"{BIKE_TESTS}/bike_fixture"
BIKE_BOOKING = f"{BIKE_FIXTURE}/booking.py"
BIKE_MEMBER = f"{BIKE_FIXTURE}/member.py"
BIKE_FLOW = f"{BIKE_FIXTURE}/member_flow.py"
BIKE_PROTECTED = {
    f"{BIKE_TESTS}/test_bike_booking.py",
    *(f"{BIKE_FIXTURE}/{path}" for path in (
        "seed.sql", "seed.py", "member_flow.py", "verifier.py", "verifier-manifest.json", "broken_handoff.patch"
    )),
}
BIKE_PROBE = """import _sqlite3, hashlib, json, pathlib, sqlite3, sys
paths = [pathlib.Path(p).resolve() for p in (sys.executable, _sqlite3.__file__)]
print(json.dumps({
    "python": sys.version.split()[0],
    "sqlite": sqlite3.sqlite_version,
    "files": {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths},
}, sort_keys=True))
"""
BIKE_CASE = re.compile(r"^(test_\w+) \(test_bike_booking\.\w+\.\1\) \.\.\. (ok|FAIL|ERROR)$")
BIKE_PHASES = ("after_drop", "reload", "retry_1", "retry_2")


def bike_recipe(manifest, stage):
    return {
        "stage": stage,
        "runtime": {name: manifest[name] for name in (
            "image", "image_id", "platform", "python", "sqlite", "runtime_files"
        )},
        "checks": [
            {"id": check_id, **manifest["checks"][check_id]}
            for check_id in manifest["recipes"][stage]
        ],
        **({"scenario": manifest["scenario"]} if stage == "integrated" else {}),
    }


def _bike_git_facts(checkout, revision, paths):
    facts = {}
    for path in paths:
        normalized = Path(path)
        _proof_require(
            isinstance(path, str) and not normalized.is_absolute()
            and normalized.as_posix() == path and not {".git", ".."} & set(normalized.parts),
            "invalid Bike protected path",
        )
        tree_row = _proof_git_out(checkout, "ls-tree", revision, "--", path)
        metadata, separator, observed_path = tree_row.partition("\t")
        _proof_require(separator and path == observed_path, f"missing Bike protected path {path}")
        mode, kind, oid = metadata.split()
        _proof_require(kind == "blob" and mode in {"100644", "100755"} and _sha40(oid), f"invalid Git blob at {path}")
        facts[path] = {"mode": mode, "oid": oid}
    return facts


def _bike_changed_paths(source, before, after):
    raw = _proof_git(source, "diff", "--name-only", "--no-renames", "-z", before, after, "--").stdout
    return set(filter(None, raw.split("\0")))


def _bike_stage_checkout(source, checkout, candidate, approval, stage, selected, control):
    baseline = approval["baseline_sha"]
    _proof_require(_sha40(baseline) and _sha40(candidate), "invalid Bike Git pins")
    _proof_require(
        _proof_git_out(source, "rev-parse", "HEAD^{commit}") == candidate
        and _proof_git_out(source, "status", "--porcelain=v1", "-z", "--untracked-files=all") == "",
        "Bike source HEAD is dirty or differs from the candidate",
    )
    _proof_require(
        _proof_git_out(source, "merge-base", baseline, approval["base_sha"]) == approval["base_sha"],
        "reviewed Bike baseline differs from the approved upstream base",
    )
    _proof_require(
        stage == "task1" and not control or stage == "integrated" and isinstance(selected, dict),
        "integrated verification requires the selected Task 1 receipt",
    )
    first = candidate if stage == "task1" else selected["task1_commit"]
    healthy = candidate
    if control:
        healthy = _proof_git_out(source, "rev-parse", f"{candidate}^1")
        _proof_require(_bike_changed_paths(source, healthy, candidate) == {BIKE_FLOW}, "invalid Bike control delta")
        previous = _proof_git(source, "show", f"{healthy}:{BIKE_FLOW}").stdout
        observed = _proof_git(source, "show", f"{candidate}:{BIKE_FLOW}").stdout
        anchor = "DUPLICATE_ON_RETRY_2 = False"
        _proof_require(
            previous.count(anchor) == 1 and observed == previous.replace(anchor, "DUPLICATE_ON_RETRY_2 = True", 1),
            "Bike control must change only the protected retry flag",
        )
    _proof_require(
        _sha40(first) and _proof_git_out(source, "rev-list", "--parents", "-n", "1", first) == f"{first} {baseline}"
        and _bike_changed_paths(source, baseline, first) == {BIKE_BOOKING},
        "Task 1 commit does not contain the exact approved scope",
    )
    if stage == "integrated":
        _proof_require(
            _proof_git_out(source, "rev-list", "--parents", "-n", "1", healthy) == f"{healthy} {first}"
            and _bike_changed_paths(source, first, healthy) == {BIKE_MEMBER},
            "Task 2 commit does not extend the selected Task 1 commit within scope",
        )
    protected = approval["protected_blobs"]
    _proof_require(isinstance(protected, dict) and BIKE_PROTECTED <= set(protected), "missing protected Bike files")
    baseline_facts = _bike_git_facts(source, baseline, protected)
    _proof_require(baseline_facts == protected, "Bike approval does not match the frozen baseline")
    _proof_require(_bike_git_facts(source, healthy, protected) == protected, "protected Bike files changed")
    for path in (BIKE_BOOKING, BIKE_MEMBER):
        mode = _bike_git_facts(source, candidate, [path])[path]["mode"]
        baseline_mode = _bike_git_facts(source, baseline, [path])[path]["mode"]
        _proof_require(mode == baseline_mode, "Bike edit changed the file mode")
    _proof_git(checkout, "init", "--quiet", "--template=")
    _proof_git(checkout, "fetch", "--quiet", "--no-tags", "--depth=1", "--no-write-fetch-head",
               "--no-recurse-submodules", str(source), candidate)
    _proof_git(checkout, "checkout", "--quiet", "--detach", candidate)
    facts = _bike_git_facts(checkout, "HEAD", protected)
    if control:
        _proof_require(facts[BIKE_FLOW]["mode"] == protected[BIKE_FLOW]["mode"], "Bike control changed file mode")
        _proof_require(
            all(facts[path] == expected for path, expected in protected.items() if path != BIKE_FLOW),
            "unapproved Bike control changes",
        )
    else:
        _proof_require(facts == protected, "detached Bike checkout differs from reviewed protected files")
    return facts


def _bike_container(image, argv, cwd="/", *, checkout=None, proof_bin=None, data=None, data_readonly=False,
                    input_text=None, timeout=30):
    container = f"bike-proof-{uuid.uuid4().hex}"
    args = [
        "docker", "run", "--rm", "--name", container, "--pull", "never", "--platform", "linux/arm64",
        "--network", "none", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
        "--user", f"{os.getuid()}:{os.getgid()}", "--workdir", cwd,
    ]
    for host, guest, readonly in ((checkout, "/source", True), (proof_bin, "/proof-bin", True),
                                  (data, "/data", data_readonly)):
        if host is not None:
            mount = f"type=bind,src={host},dst={guest}" + (",readonly" if readonly else "")
            args.extend(("--mount", mount))
    if data is not None and not data_readonly:
        args.extend(("--env", "TMPDIR=/data"))
    if input_text is not None:
        args.append("--interactive")
    try:
        return subprocess.run(
            [*args, image, *argv], input=input_text, text=True, capture_output=True, check=False, timeout=timeout
        )
    except subprocess.TimeoutExpired:
        subprocess.run(["docker", "rm", "-f", container], capture_output=True, check=False, timeout=10)
        raise


def _bike_runtime(recipe):
    expected = recipe["runtime"]
    image = expected["image"]
    _proof_require(re.fullmatch(r"python@sha256:[0-9a-f]{64}", image), "Bike verifier image must be digest-pinned")
    inspected = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{.Id}} {{.Os}}/{{.Architecture}}", image],
        capture_output=True, text=True, check=False, timeout=15,
    )
    _proof_require(
        inspected.returncode == 0 and inspected.stdout.strip() == f"{expected['image_id']} {expected['platform']}"
        and expected["platform"] == "linux/arm64",
        "cached Bike verifier image identity differs",
    )
    probe = _bike_container(image, ["python3", "-B", "-c", BIKE_PROBE])
    _proof_require(probe.returncode == 0, "pinned Bike interpreter probe failed")
    observed = json.loads(probe.stdout)
    _proof_require(
        observed == {"python": expected["python"], "sqlite": expected["sqlite"], "files": expected["runtime_files"]},
        "pinned Bike interpreter or SQLite identity differs",
    )
    return observed


def _bike_suite_status(check, stderr, returncode):
    cases = check["cases"]
    lines = stderr.splitlines()
    observed = [match.groups() for line in lines if (match := BIKE_CASE.fullmatch(line))]
    summaries = [line for line in lines if re.fullmatch(r"Ran \d+ tests? in [0-9.]+s", line)]
    if (
        sorted(name for name, _ in observed) != sorted(cases)
        or len(summaries) != 1
        or int(summaries[0].split()[1]) != len(cases)
    ):
        return "unavailable", observed
    outcomes = {result for _, result in observed}
    if returncode == 0 and outcomes == {"ok"} and lines.count("OK") == 1:
        return "passed", observed
    if returncode == 1 and "FAIL" in outcomes and "ERROR" not in outcomes:
        return "failed", observed
    return "unavailable", observed


def _bike_check_result(check, result):
    status, cases = _bike_suite_status(check, result.stderr, result.returncode)
    return {"id": check["id"], "request": check, "status": status, "cases": cases,
            "exit_code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}


def _bike_scenario(recipe, check, checkout, proof_bin, data):
    scenario = recipe["scenario"]
    image = recipe["runtime"]["image"]
    phases = scenario["phases"]
    _proof_require(tuple(phases) == BIKE_PHASES and phases == check["cases"], "Bike scenario phases differ")
    deadline = time.monotonic() + check["timeout"]

    def remaining():
        delay = deadline - time.monotonic()
        _proof_require(delay > 0, "Bike booking scenario timed out")
        return delay

    observations = []
    for phase in phases:
        candidate = _bike_container(
            image, [*scenario["candidate_argv"], phase, scenario["database"]],
            scenario["candidate_cwd"], checkout=checkout, data=data, timeout=remaining(),
        )
        _proof_require(candidate.returncode == 0, f"candidate booking action {phase} did not execute successfully")
        action = json.loads(candidate.stdout)
        fields = {"phase", "returned_id", "http_status"} if phase == "after_drop" else {"phase", "returned_id"}
        _proof_require(
            isinstance(action, dict) and action.keys() == fields and action["phase"] == phase,
            f"unexpected booking action for {phase}",
        )
        observed = _bike_container(
            image, [*scenario["observer_argv"], scenario["database"]],
            proof_bin=proof_bin, data=data, data_readonly=True, timeout=remaining(),
        )
        _proof_require(observed.returncode == 0, f"independent SQLite readback failed at {phase}")
        observations.append({**action, "rows": json.loads(observed.stdout)})
    result = _bike_container(
        image, check["argv"], check["cwd"], checkout=checkout, proof_bin=proof_bin,
        input_text=canonical_bytes(observations).decode("utf-8"), timeout=remaining(),
    )
    report = json.loads(result.stdout)
    _proof_require(
        isinstance(report, dict) and [row["phase"] for row in report["observations"]] == phases
        and (result.returncode, report["result"]) in {(0, "verified"), (1, "failed")},
        "independent booking proof did not produce the required results",
    )
    return {"id": check["id"], "request": check, "status": "passed" if result.returncode == 0 else "failed",
            "exit_code": result.returncode, "report": report}


def _bike_verify(approval, approval_digest, source, candidate, spool, inputs):
    stage = inputs["stage"]
    control = inputs.get("control", False)
    binding = inputs["binding"]
    selected = inputs.get("selected_task1")
    spool = _artifact_dir(spool, create=True)
    source = Path(source).resolve(strict=True)
    _proof_require(not spool.is_relative_to(source), "verification spool must be outside the Bike candidate")
    attempt_id = uuid.uuid4().hex
    attempt = spool / attempt_id
    attempt.mkdir(mode=0o700)
    _artifact_sync_dir(spool)
    receipt = {
        "attempt_id": attempt_id, "candidate_sha": candidate, "approval_digest": approval_digest,
        "repo_id": approval["repo_id"], "stage": "control" if control else stage, "binding": binding,
        "selected_task1": selected, "checks": [], "status": "unavailable", "outcome": "unavailable",
    }
    try:
        _proof_require(digest(approval) == approval_digest, "Bike frozen approval digest differs")
        if "hosted_publication" in approval:
            receipt["hosted_publication"] = approval["hosted_publication"]
        _proof_require(
            binding.get("approval_sha256") == approval_digest and binding.get("approval_id") == approval["approval_id"]
            and binding.get("repo_id") == approval["repo_id"] and bool(binding.get("run_id")),
            "Bike proof requires the native run bound to this approval",
        )
        if stage == "task1":
            output_digest = inputs["task1_output_sha256"]
            _proof_require(re.fullmatch(r"[0-9a-f]{64}", output_digest), "invalid native Task 1 output digest")
            receipt["task1_output_sha256"] = output_digest
        if stage == "integrated":
            original_data = inputs["task1_receipt_bytes"]
            if isinstance(original_data, str):
                original_data = original_data.encode("utf-8")
            original = json.loads(original_data)
            _proof_require(
                selected == {
                    "attempt_id": original["attempt_id"], "receipt_sha256": sha256(original_data).hexdigest(),
                    "task1_commit": original["task1_commit"],
                } and original["binding"] == binding and original["stage"] == "task1"
                and original["outcome"] == "verified" and original["recipe_sha256"] == approval["task1_recipe_sha256"]
                and original["case_ids"] == approval["task1_case_ids"]
                and original["parent_sha"] == approval["baseline_sha"]
                and original["head_before"] == original["head_after"] == original["task1_commit"]
                and original["protected_blobs"] == approval["protected_blobs"]
                and re.fullmatch(r"[0-9a-f]{64}", original["task1_output_sha256"]),
                "Bike integrated proof is detached from the selected Task 1 receipt",
            )
        with tempfile.TemporaryDirectory(dir=inputs.get("staging_parent")) as temporary:
            root = Path(temporary).resolve()
            checkout, proof_bin, data = (root / name for name in ("source", "proof-bin", "data"))
            for directory in (checkout, proof_bin, data):
                directory.mkdir()
            receipt["protected_blobs"] = _bike_stage_checkout(
                source, checkout, candidate, approval, stage, selected, control,
            )
            receipt["head_before"] = receipt["verified_start_sha"] = _proof_git_out(checkout, "rev-parse", "HEAD")
            for name in ("verifier.py", "seed.sql"):
                trusted_input = _proof_git(source, "show", f"{approval['baseline_sha']}:{BIKE_FIXTURE}/{name}").stdout
                (proof_bin / name).write_text(trusted_input, encoding="utf-8")
            manifest = json.loads(_proof_git(
                source, "show", f"{approval['baseline_sha']}:{BIKE_FIXTURE}/verifier-manifest.json"
            ).stdout)
            recipe = bike_recipe(manifest, stage)
            receipt["recipe_sha256"] = receipt["proof_digest"] = digest(recipe)
            _proof_require(
                receipt["recipe_sha256"] == approval[f"{stage}_recipe_sha256"], "Bike verification recipe drifted",
            )
            receipt["recipe"] = recipe
            receipt["runtime"] = _bike_runtime(recipe)
            receipt["case_ids"] = [case for check in recipe["checks"] for case in check["cases"]]
            if stage == "task1":
                _proof_require(receipt["case_ids"] == approval["task1_case_ids"], "Task 1 case list differs")
            for check in recipe["checks"]:
                if check["id"] == "feature-reload-retries":
                    outcome = _bike_scenario(recipe, check, checkout, proof_bin, data)
                else:
                    result = _bike_container(
                        recipe["runtime"]["image"], check["argv"], check["cwd"], checkout=checkout,
                        data=data, timeout=check["timeout"],
                    )
                    outcome = _bike_check_result(check, result)
                receipt["checks"].append(outcome)
            receipt["head_after"] = receipt["verified_end_sha"] = _proof_git_out(checkout, "rev-parse", "HEAD")
            _proof_require(
                receipt["head_before"] == receipt["head_after"] == candidate
                and _proof_git_out(checkout, "status", "--porcelain=v1", "-z", "--untracked-files=all") == "",
                "detached Bike verifier checkout changed",
            )
        statuses = {check["status"] for check in receipt["checks"]}
        if statuses == {"passed"} and not control:
            if stage == "integrated":
                receipt["bundle_sha256"] = _proof_bundle(source, attempt, candidate)
            receipt["status"] = receipt["outcome"] = "verified"
        elif "unavailable" not in statuses and "failed" in statuses:
            receipt["status"] = receipt["outcome"] = "failed"
    except (OSError, KeyError, TypeError, ValueError, subprocess.TimeoutExpired) as error:
        receipt["reason"] = str(error)
        (attempt / "candidate.bundle").unlink(missing_ok=True)
    _artifact_write(attempt / "receipt.json", receipt)
    return receipt


def verify(snapshot, approval_digest, source, candidate_sha, spool, verifier_inputs):
    """Verify one exact commit. An unavailable attempt still gets its own receipt."""
    if "stage" in verifier_inputs and "task1_recipe_sha256" in snapshot:
        return _bike_verify(snapshot, approval_digest, source, candidate_sha, spool, verifier_inputs)
    spool = _artifact_dir(spool, create=True)
    source = Path(source).resolve(strict=True)
    _proof_require(not spool.is_relative_to(source), "verification spool must be outside the candidate")
    attempt_id = uuid.uuid4().hex
    attempt = spool / attempt_id
    attempt.mkdir(mode=0o700)
    _artifact_sync_dir(spool)
    rows = snapshot.get("verification")
    task_base = snapshot.get("base_sha")
    receipt = {
        "attempt_id": attempt_id,
        "candidate_sha": candidate_sha,
        "approval_digest": approval_digest,
        "proof_digest": digest(rows),
        "task_base_sha": task_base,
        "checks": [],
        "status": "unavailable",
        "verified_start_sha": None,
        "verified_end_sha": None,
        "verifier_image": VERIFIER_IMAGE,
    }
    try:
        _proof_require(digest(snapshot) == approval_digest, "approved snapshot digest differs")
        definitions = _proof_definitions(rows)
        with tempfile.TemporaryDirectory(dir=verifier_inputs.get("staging_parent")) as temporary:
            root = Path(temporary).resolve()
            checkout = root / "source"
            checkout.mkdir()
            changed, blobs = _proof_source_stage(source, checkout, task_base, candidate_sha, snapshot)
            receipt.update(
                changed_paths=changed,
                protected_blobs=blobs,
                verified_start_sha=_proof_git_out(checkout, "rev-parse", "HEAD"),
            )
            environment, inputs = _proof_stage_inputs(root, checkout, verifier_inputs)
            receipt["verifier_inputs"] = inputs
            for row, definition in zip(rows, definitions, strict=True):
                receipt["checks"].append(_proof_run(root, checkout, row, environment, definition))
            receipt["verified_end_sha"] = _proof_git_out(checkout, "rev-parse", "HEAD")
            _proof_require(
                receipt["verified_start_sha"] == receipt["verified_end_sha"] == candidate_sha
                and _proof_git_out(checkout, "status", "--porcelain=v1") == "",
                "detached verifier checkout changed during proof",
            )
            unsuccessful = next((row for row in receipt["checks"] if row["status"] != "passed"), None)
            if unsuccessful is not None:
                receipt.update(
                    status=unsuccessful["status"],
                    criterion_id=unsuccessful["request"]["id"],
                    reason=f"frozen proof {unsuccessful['request']['id']} was {unsuccessful['status']}",
                )
            else:
                _proof_require(_proof_git_out(source, "rev-parse", "HEAD") == candidate_sha, "candidate HEAD moved")
                receipt["bundle_sha256"] = _proof_bundle(checkout, attempt, candidate_sha)
                receipt["status"] = "verified"
    except (OSError, KeyError, ValueError, subprocess.TimeoutExpired) as exc:
        receipt["reason"] = str(exc)
        (attempt / "candidate.bundle").unlink(missing_ok=True)
    _artifact_write(attempt / "receipt.json", receipt)
    return receipt


class LocalDraftSink:
    """A credential-free file-only test remote and persistent draft API stand-in."""

    def __init__(self, remote, drafts, repo_id, head_owner, *, head_namespace=HEAD_NAMESPACE):
        _proof_require(head_namespace in {HEAD_NAMESPACE, BIKE_NAMESPACE}, "unsupported local head namespace")
        self.remote = _artifact_dir(remote)
        self.drafts = _artifact_dir(drafts, create=True)
        self.repo_id = repo_id
        self.head_owner = head_owner
        self.head_namespace = head_namespace

    def lookup_ref(self, full_ref):
        response = _proof_git_out(self.remote, "ls-remote", "--refs", str(self.remote), full_ref)
        if not response:
            return None
        rows = response.splitlines()
        _proof_require(
            len(rows) == 1 and rows[0].split("\t")[1:] == [full_ref], "ambiguous or conflicting remote ref observation"
        )
        sha = rows[0].split("\t")[0]
        _proof_require(_sha40(sha), "remote ref did not return a valid SHA")
        return sha

    def protection(self):
        hook = self.remote / "hooks/pre-receive"
        alternate_hooks = _proof_git(self.remote, "config", "--local", "--get", "core.hooksPath", check=False)
        return (
            alternate_hooks.returncode == 1
            and hook.resolve() == hook
            and hook.is_file()
            and hook.read_text() == LOCAL_PROTECTED_HOOK.replace(HEAD_NAMESPACE, self.head_namespace)
            and os.access(hook, os.X_OK)
        )

    def push_ref(self, publisher, target):
        head = target["head_ref"]
        _proof_git(
            publisher,
            "push",
            "--quiet",
            f"--force-with-lease={head}:",
            str(self.remote),
            f"{target['candidate_sha']}:{head}",
        )

    def lookup_draft(self, target):
        draft_identity_fields = ("repo_id", "head_owner", "head_ref", "base_ref")
        matches = []
        for path in self.drafts.glob("draft-*.json"):
            row = json.loads(_artifact_read(path))
            if all(row.get(field) == target[field] for field in draft_identity_fields):
                number = row["number"]
                _proof_require(type(number) is int and number > 0, "invalid local draft number")
                matches.append(number)
        _proof_require(len(matches) <= 1, "ambiguous local drafts for authorized head and base")
        return json.loads(_artifact_read(self.drafts / f"draft-{matches[0]}.json")) if matches else None

    def create_draft(self, target):
        with _artifact_lock(self.drafts / ".next-number.lock"):
            _proof_require(self.lookup_draft(target) is None, "draft already exists")
            numbers = [int(path.stem.removeprefix("draft-")) for path in self.drafts.glob("draft-*.json")]
            number = max(numbers, default=0) + 1
            draft = {key: target[key] for key in ("repo_id", "head_owner", "head_ref", "base_ref", "base_sha")}
            draft.update(
                number=number,
                url=f"local://{self.repo_id}/pull/{number}",
                head_sha=self.lookup_ref(target["head_ref"]),
                is_draft=True,
                state="open",
            )
            _artifact_write(self.drafts / f"draft-{number}.json", draft)


def bike_hosted_destination(target):
    """Bind the upstream transport implementation and GitHub base before native launch."""
    with Path(scooter_github.__file__).open("rb") as source:
        adapter_sha256 = file_digest(source, "sha256").hexdigest()
    return {
        **{key: target[key] for key in ("repository", "repo_id", "head_owner", "base_ref", "base_sha")},
        "head_namespace": BIKE_NAMESPACE,
        "command": "bike.py publish",
        "adapter_sha256": adapter_sha256,
    }


def _bike_selected_integrated(target, receipt):
    if "repository" in target:
        _proof_require(
            receipt.get("hosted_publication") == bike_hosted_destination(target),
            "selected Bike proof does not authorize this hosted destination or adapter",
        )
    _proof_require(
        receipt["stage"] == "integrated"
        and receipt["repo_id"] == target["repo_id"]
        and receipt["binding"]["run_id"] == target["run_id"]
        and receipt["binding"]["approval_sha256"] == target["approval_digest"]
        and receipt["selected_task1"]["receipt_sha256"] == target["task1_receipt_sha256"]
        and receipt["head_before"] == receipt["head_after"] == target["candidate_sha"]
        and digest(receipt["recipe"]) == receipt["recipe_sha256"] == target["proof_digest"]
        and receipt["protected_blobs"] == target["protected_blobs"],
        "selected Bike receipt does not match the final integrated run authorization",
    )
    recipe = receipt["recipe"]
    outcomes = receipt["checks"]
    _proof_require(
        [check["id"] for check in recipe["checks"]] == ["task1-recovery", "task2-member", "feature-reload-retries"]
        and [outcome["request"] for outcome in outcomes] == recipe["checks"]
        and all(outcome["status"] == "passed" for outcome in outcomes)
        and receipt["runtime"] == {
            "python": recipe["runtime"]["python"], "sqlite": recipe["runtime"]["sqlite"],
            "files": recipe["runtime"]["runtime_files"],
        },
        "selected Bike proof is incomplete or differs from the approved runtime",
    )
    for outcome in outcomes[:2]:
        status, _ = _bike_suite_status(outcome["request"], outcome["stderr"], outcome["exit_code"])
        _proof_require(status == "passed", "selected Bike task did not pass its exact suite")
    report = outcomes[2]["report"]
    original = report["original_id"]
    first, *steps = report["observations"]
    _proof_require(
        report["result"] == "verified" and outcomes[2]["exit_code"] == 0
        and type(original) is int
        and [row["phase"] for row in report["observations"]] == list(BIKE_PHASES)
        and first["http_status"] == 503 and first["returned_id"] is None and not first["mismatches"]
        and first["rows"] == {"booking": [[original, "member-1", "slot-1"]], "seat": [[original]],
                             "allocation": [[original]], "hold": [[original]]}
        and all(step["returned_id"] == original and step["rows"] == first["rows"] and not step["mismatches"]
                for step in steps),
        "selected Bike receipt lacks the exact booking observations",
    )


def _publish_proof(target, spool, publisher, *, reconcile):
    attempt_id = target["attempt_id"]
    _proof_require(re.fullmatch(r"[0-9a-f]{32}", attempt_id) is not None, "invalid selected attempt ID")
    attempt = _artifact_dir(spool / attempt_id)
    receipt_data = _artifact_read(attempt / "receipt.json")
    receipt = json.loads(receipt_data)
    _proof_require(sha256(receipt_data).hexdigest() == target["receipt_sha256"], "selected receipt changed")
    _proof_require(
        receipt["attempt_id"] == attempt_id and receipt["status"] == "verified", "selected attempt lacks verified proof"
    )
    _proof_require(
        all(
            receipt.get(key) == target[key]
            for key in ("approval_digest", "proof_digest", "candidate_sha", "bundle_sha256")
        ),
        "selected attempt does not match approval",
    )
    if target["head_ref"].startswith(BIKE_NAMESPACE):
        _bike_selected_integrated(target, receipt)
    else:
        rows = [outcome["request"] for outcome in receipt["checks"]]
        definitions = _proof_definitions(rows)
        _proof_require(digest(rows) == target["proof_digest"], "selected frozen proof changed")
        for outcome, (test, marker) in zip(receipt["checks"], definitions, strict=True):
            _proof_require(
                outcome["status"] == "passed"
                and outcome["environment"] == PROOF_ENV
                and _proof_passed(outcome, test, marker, test == PROOF_COMMANDS[1][1]),
                f"invalid selected check evidence for {test}",
            )
    bundle_path = attempt / "candidate.bundle"
    with _artifact_open(bundle_path) as bundle:
        _proof_require(file_digest(bundle, "sha256").hexdigest() == target["bundle_sha256"], "selected bundle changed")
    _proof_require(
        _proof_git_out(publisher, "bundle", "list-heads", str(bundle_path)) == f"{target['candidate_sha']} HEAD",
        "bundle advertises a different commit",
    )
    _proof_git(publisher, "bundle", "verify", str(bundle_path))
    local_ref = f"refs/scooter/verified/{attempt_id}"
    if not reconcile:
        _proof_git(publisher, "fetch", "--quiet", "--no-tags", str(bundle_path), f"HEAD:{local_ref}")
    return receipt, _proof_git_out(publisher, "rev-parse", local_ref + "^{commit}")


def _publish_gate(stage, target, receipt, observed):
    reason = publication_blocker(stage, target, receipt, observed)
    _proof_require(reason is None, reason)


def _require_local_destination(target, remote, drafts):
    _proof_require(
        target.get("local_remote") == str(Path(remote).absolute())
        and target.get("local_drafts") == str(Path(drafts).absolute()),
        "local publication paths differ from the authorized destination",
    )


def publish_local(target, spool, publisher, sink, *, reconcile=False):
    """Publish to a local test remote. Observe uncertain effects before proceeding."""
    _proof_require(isinstance(sink, LocalDraftSink), "expected local draft sink")
    _require_local_destination(target, sink.remote, sink.drafts)
    _proof_require(
        _proof_git_out(sink.remote, "rev-parse", "--is-bare-repository") == "true",
        "local sink must be a bare repository",
    )
    return publish_verified(target, spool, publisher, sink, head_namespace=sink.head_namespace, reconcile=reconcile)


def publish_verified(target, spool, publisher, sink, *, head_namespace=HEAD_NAMESPACE, reconcile=False):
    """Publish the selected proof bundle under the same journal for either transport."""
    spool = _artifact_dir(spool)
    publisher = _artifact_dir(publisher)
    _proof_require(
        _proof_git_out(publisher, "rev-parse", "--is-bare-repository") == "true",
        "publisher must be a bare repository",
    )
    _proof_require(
        target["authorization_confirmed"] is True
        and _sha40(target["candidate_sha"])
        and _sha40(target["base_sha"])
        and target["base_ref"].startswith("refs/heads/")
        and head_namespace in (HEAD_NAMESPACE, BIKE_NAMESPACE)
        and target["head_ref"] == head_namespace + target["candidate_sha"],
        "publication requires explicit authorization and a commit-specific head",
    )
    _proof_git(publisher, "check-ref-format", target["base_ref"])
    _proof_git(publisher, "check-ref-format", target["head_ref"])
    key = digest([target[key] for key in ("repo_id", "base_ref", "head_ref")])
    journal_path = spool / f"publication-{key}.json"
    with _artifact_lock(spool / f"publication-{key}.lock"):
        return _publish_locked(target, spool, publisher, sink, journal_path, reconcile)


def _publish_locked(target, spool, publisher, sink, journal_path, reconcile):
    if reconcile and not os.path.lexists(journal_path):
        return {"status": "no_attempt", "ref_phase": "unattempted", "draft_phase": "unattempted"}
    receipt, imported_sha = _publish_proof(target, spool, publisher, reconcile=reconcile)
    binding = {**target, "remote": str(sink.remote), "draft_sink": str(sink.drafts)}
    if os.path.lexists(journal_path):
        journal = json.loads(_artifact_read(journal_path))
        if isinstance(sink, LocalDraftSink):
            # Older local journals already recorded both paths at the first attempt.
            recorded = journal["binding"]
            recorded.setdefault("local_remote", recorded["remote"])
            recorded.setdefault("local_drafts", recorded["draft_sink"])
        _proof_require(journal["binding"] == binding, "publication journal is bound to a different attempt")
    else:
        journal = {"binding": binding, "ref_phase": "unattempted", "draft_phase": "unattempted"}

    candidate_sha = target["candidate_sha"]
    observed = _observe_publish_target(target, sink, receipt, imported_sha)
    if journal["ref_phase"] == "unattempted":
        _proof_require(
            observed["ref_sha"] is None and observed["draft"] is None, "unrecorded head or draft already exists"
        )
        _publish_gate("ref", target, receipt, observed)
        if reconcile:
            return journal | {"status": "pending_ref"}
        journal["ref_phase"] = "attempted"
        _artifact_write(journal_path, journal)
        sink.push_ref(publisher, target)
        observed = _observe_publish_target(target, sink, receipt, imported_sha)
    _proof_require(observed["ref_sha"] == candidate_sha, "attempted ref outcome is unknown or conflicting")
    journal.update(ref_phase="observed", ref_sha=observed["ref_sha"])
    _artifact_write(journal_path, journal)

    if journal["draft_phase"] == "unattempted":
        _proof_require(observed["draft"] is None, "unrecorded draft already exists")
        _publish_gate("draft", target, receipt, observed)
        if reconcile:
            return journal | {"status": "pending_draft"}
        journal["draft_phase"] = "attempted"
        _artifact_write(journal_path, journal)
        sink.create_draft(target)
        observed = _observe_publish_target(target, sink, receipt, imported_sha)
    _proof_require(observed["draft"] is not None, "attempted draft outcome is unknown")
    _publish_gate("readback", target, receipt, observed)
    journal.update(draft_phase="observed", draft=observed["draft"], status="published")
    _artifact_write(journal_path, journal)
    return journal


def _observe_publish_target(target, sink, receipt, imported_sha):
    protected = sink.protection()
    return {
        "authorization_confirmed": True,
        "update_protected": protected,
        "deletion_protected": protected,
        "publisher_bypass": False,
        "repo_id": sink.repo_id,
        "head_owner": sink.head_owner,
        "base_ref": target["base_ref"],
        "base_sha": sink.lookup_ref(target["base_ref"]),
        "head_ref": target["head_ref"],
        "receipt_matches": True,
        "bundle_sha256": receipt["bundle_sha256"],
        "imported_sha": imported_sha,
        "ref_sha": sink.lookup_ref(target["head_ref"]),
        "draft": sink.lookup_draft(target),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for phase in ("dispatch", "resume"):
        command = commands.add_parser(phase)
        command.add_argument("--config", type=Path, required=True)
        command.add_argument("--approval", type=Path, required=True)
        if phase == "resume":
            command.add_argument(
                "--advance", metavar="TOKEN", help="release the call identified by resume's advance_token"
            )
    verify_command = commands.add_parser("verify")
    verify_command.add_argument("--approval", type=Path, required=True)
    verify_command.add_argument("--source", type=Path, required=True)
    verify_command.add_argument("--candidate", required=True)
    verify_command.add_argument("--spool", type=Path, required=True)
    verify_command.add_argument("--inputs", type=Path, required=True)
    publish_command = commands.add_parser("publish")
    publish_command.add_argument("--authorization", type=Path, required=True)
    publish_command.add_argument("--spool", type=Path, required=True)
    publish_command.add_argument("--publisher", type=Path, required=True)
    publish_command.add_argument("--local-remote", type=Path)
    publish_command.add_argument("--local-drafts", type=Path)
    publish_command.add_argument("--github", action="store_true", help="publish to the authorized GitHub repository")
    publish_command.add_argument("--reconcile", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command in {"dispatch", "resume"}:
            approval = read_private(args.approval)
            config = read_private(args.config)
            native = Native(config["iii"], config["engine"])
            checkpoint = StateCheckpoint(native, config["state_dir"])
            controller = LaunchController(native, checkpoint, config, approval)
            result = controller.dispatch() if args.command == "dispatch" else controller.resume(args.advance)
        elif args.command == "verify":
            approval = read_private(args.approval)
            result = verify(
                approval["snapshot"],
                approval["snapshot_sha256"],
                args.source,
                args.candidate,
                args.spool,
                read_private(args.inputs),
            )
        else:
            target = read_private(args.authorization)
            if args.github:
                require(not (args.local_remote or args.local_drafts), "choose one publication destination")
                sink = GitHubDraftSink(target, args.publisher)
                result = publish_verified(target, args.spool, args.publisher, sink, reconcile=args.reconcile)
            else:
                require(args.local_remote and args.local_drafts, "specify the local sink or explicitly select --github")
                _require_local_destination(target, args.local_remote, args.local_drafts)
                sink = LocalDraftSink(args.local_remote, args.local_drafts, target["repo_id"], target["head_owner"])
                result = publish_local(target, args.spool, args.publisher, sink, reconcile=args.reconcile)
    except (KeyError, TypeError, ValueError, OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "blocked", "reason": str(error)}))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 1 if result.get("status") in {"blocked", "unavailable", "failed", "edit_quarantined"} else 0


if __name__ == "__main__":
    sys.exit(main())
