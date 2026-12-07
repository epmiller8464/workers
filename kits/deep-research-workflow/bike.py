"""Trusted Bike operator. Native Workflow owns scheduling and dispatch."""

from __future__ import annotations

import argparse
import ctypes
import fcntl
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping
from contextlib import contextmanager
from hashlib import file_digest, sha256
from pathlib import Path

from bike_core import (
    AUTHOR_TOOLS,
    CALLER_TOOLS,
    EDIT_PATHS,
    bound_run,
    build_bike_start,
    freeze_approval,
    is_hex,
    is_uuid,
    proposed_edit,
)
from scooter import (
    BIKE_NAMESPACE,
    Blocked,
    Native,
    bike_hosted_destination,
    opening_snapshot,
    original_result,
    private_dir,
    publish_verified,
    read_private,
    require,
    sync_dir,
    text_of,
    wait_until,
)
from scooter_core import canonical_bytes
from scooter_github import GitHubDraftSink

STORE_MOUNT = "/run/iii/booking-proof"
RECORD_LIMIT = 64 * 1024


def _digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def _file_sha(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def _publish_once(source: Path, target: Path) -> None:
    if sys.platform != "linux":
        os.link(source, target, follow_symlinks=False)
        source.unlink()
        return
    libc = ctypes.CDLL(None, use_errno=True)
    rename = libc.renameat2
    rename.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    rename.restype = ctypes.c_int
    at_fdcwd = -100
    rename_noreplace = 1
    if rename(at_fdcwd, os.fsencode(source), at_fdcwd, os.fsencode(target), rename_noreplace) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(target))


class ProtectedStore:
    def __init__(self, root: Path):
        self.root = private_dir(root)

    def _path(self, relative: str, *, create_parents: bool = False) -> Path:
        parts = relative.split("/")
        require(all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", part) for part in parts), "invalid store record path")
        current = private_dir(self.root)
        for part in parts[:-1]:
            parent = current
            current = current / part
            if create_parents:
                try:
                    current.mkdir(mode=0o700)
                except FileExistsError:
                    pass
                else:
                    sync_dir(parent)
            private_dir(current)
        return current / parts[-1]

    @staticmethod
    def _require_file(fd: int) -> None:
        info = os.fstat(fd)
        require(
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1,
            "invalid protected record file",
        )

    def observe(self, relative: str) -> tuple[dict, str] | None:
        try:
            path = self._path(relative)
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            self._require_file(stream.fileno())
            raw = stream.read(RECORD_LIMIT + 1)
        require(len(raw) <= RECORD_LIMIT, "protected record exceeds the size limit")
        value = json.loads(raw)
        require(isinstance(value, dict) and canonical_bytes(value) == raw, "protected record is not canonical JSON")
        return value, _digest(raw)

    def seal(self, relative: str, value: Mapping[str, object]) -> str:
        path = self._path(relative, create_parents=True)
        data = canonical_bytes(value)
        require(len(data) <= RECORD_LIMIT, "protected record exceeds the size limit")
        expected_hash = _digest(data)
        fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".bike-")
        temporary = Path(temporary)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                _publish_once(temporary, path)
            except FileExistsError:
                require(self.observe(relative) == (value, expected_hash), "sealed Bike record differs")
            sync_dir(path.parent)
        finally:
            temporary.unlink(missing_ok=True)
        return expected_hash

    def install_approval(self, approval: Mapping[str, object]) -> str:
        approval_id = approval["approval_id"]
        require(is_uuid(approval_id), "invalid Bike approval ID")
        for directory in ("approvals", "claims", "leases", "runs"):
            self._path(f"{directory}/record.json", create_parents=True)
        with self.lock(f"leases/{approval_id}.lock"):
            info = self._path(f"leases/{approval_id}.lock").stat(follow_symlinks=False)
            return self.seal(
                f"approvals/{approval_id}.json",
                dict(approval)
                | {
                    "lease_device": info.st_dev,
                    "lease_inode": info.st_ino,
                },
            )

    @contextmanager
    def lock(self, relative: str):
        path = self._path(relative, create_parents=True)
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            self._require_file(fd)
            os.fsync(fd)
            sync_dir(path.parent)
            fcntl.flock(fd, fcntl.LOCK_EX)
            require(os.path.samestat(os.fstat(fd), path.stat(follow_symlinks=False)), "Bike lease was replaced")
            yield
        finally:
            os.close(fd)


def _check_mount(workflow_pid: int, store: ProtectedStore, approval: Mapping[str, object]) -> None:
    require(
        sys.platform == "linux" and type(workflow_pid) is int and workflow_pid > 0,
        "Bike requires a live Linux Workflow process",
    )
    process = Path(f"/proc/{workflow_pid}")
    require(_file_sha(process / "exe") == approval["workflow_binary_sha256"], "running Workflow does not match its pin")
    require(
        b"WORKFLOW_REQUIRED_CHECKPOINT=1" in (process / "environ").read_bytes().split(b"\0"),
        "running Workflow is missing the guarded startup setting",
    )
    mounts = [row.split() for row in (process / "mountinfo").read_text().splitlines()]
    entries = [row for row in mounts if row[4] == STORE_MOUNT]
    require(len(entries) == 1 and "ro" in entries[0][5].split(","), "Workflow proof store is not read-only")
    filesystem = entries[0][entries[0].index("-") + 1]
    require(filesystem not in {"tmpfs", "ramfs", "overlay"}, "Workflow proof store must survive a process restart")
    guest_path = process / "root" / STORE_MOUNT.lstrip("/")
    require(
        os.path.samestat(store.root.stat(), guest_path.stat()), "Workflow and operator stores are different volumes"
    )
    lock = f"leases/{approval['approval_id']}.lock"
    info = (store.root / lock).stat(follow_symlinks=False)
    require(
        os.path.samestat(info, (guest_path / lock).stat(follow_symlinks=False))
        and (info.st_dev, info.st_ino) == (approval["lease_device"], approval["lease_inode"]),
        "Workflow and operator leases differ from the approved inode",
    )


def _root(value: str) -> Path:
    path = Path(value)
    require(path.is_absolute() and path == path.resolve() and path.is_dir(), "checkout must be a canonical directory")
    require(git(path, "rev-parse", "--show-toplevel").strip() == str(path), "checkout scope is not a Git worktree root")
    return path


def _git_call(
    root: Path, *args: str, index: Path | None = None, input: bytes | None = None, check: bool = True
) -> subprocess.CompletedProcess:
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_NO_REPLACE_OBJECTS="1")
    if index is not None:
        env["GIT_INDEX_FILE"] = str(index)
    binary = "/usr/bin/git" if sys.platform == "linux" else shutil.which("git")
    require(binary is not None, "Git is unavailable")
    command = [
        binary,
        "-C",
        str(root),
        "-c",
        f"safe.directory={root}",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
        *args,
    ]
    return subprocess.run(command, env=env, input=input, capture_output=True, timeout=30, check=check)


def git(root: Path, *args: str) -> str:
    return _git_call(root, *args).stdout.decode("utf-8")


def _detached(root: Path) -> bool:
    return _git_call(root, "symbolic-ref", "-q", "HEAD", check=False).returncode == 1


def _clean(root: Path) -> bool:
    return git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all") == ""


def _head(root: Path) -> str:
    return git(root, "rev-parse", "--verify", "HEAD^{commit}").strip()


def _blob(root: Path, revision: str, relative: str) -> dict[str, str]:
    entry = git(root, "ls-tree", "-z", revision, "--", relative).split("\0")
    require(len(entry) == 2 and entry[1] == "", f"expected one protected Git entry for {relative}")
    info, name = entry[0].split("\t", 1)
    mode, kind, oid = info.split(" ")
    require(
        name == relative and mode in {"100644", "100755"} and kind == "blob" and is_hex(oid, 40),
        f"unexpected Git entry for {relative}",
    )
    return {"mode": mode, "oid": oid}


def prepare_approval(
    draft: Mapping[str, object],
    caller_policy: Mapping[str, object],
    runtime_manifest: Path,
) -> dict[str, object]:
    """Observe the reviewed baseline before freezing the operator's approval."""
    first, second = (_root(draft[f"{uid}_checkout"]) for uid in ("task1", "task2"))
    require(
        git(first, "rev-parse", "--path-format=absolute", "--git-common-dir")
        == git(second, "rev-parse", "--path-format=absolute", "--git-common-dir"),
        "Bike checkouts do not share the approved Git repository",
    )
    baseline = draft["baseline_sha"]
    base = draft["base_sha"]
    require(is_hex(baseline, 40) and is_hex(base, 40), "invalid local baseline commit")
    git(first, "merge-base", "--is-ancestor", base, baseline)
    runtime_bytes = runtime_manifest.read_bytes()
    digest = _digest(runtime_bytes)
    require(draft.get("runtime_manifest_sha256", digest) == digest, "runtime manifest differs from the approved bytes")
    approved_draft = dict(draft) | {"runtime_manifest_sha256": digest}
    hosted = json.loads(runtime_bytes).get("hosted_publication")
    if hosted is not None:
        require(
            hosted == bike_hosted_destination(hosted)
            and hosted["repo_id"] == draft["repo_id"]
            and hosted["base_sha"] == base
            and draft.get("hosted_publication", hosted) == hosted,
            "hosted publication differs from the approved repository, base or adapter",
        )
        approved_draft["hosted_publication"] = hosted
    else:
        require("hosted_publication" not in draft, "hosted publication must be pinned in the runtime manifest")
    observed = {
        "repo_id": draft["repo_id"],
        "baseline_sha": baseline,
        "caller_root": draft["caller_root"],
        "task1_checkout": str(first),
        "task2_checkout": str(second),
        "clean": _detached(second) and all(_clean(root) and _head(root) == baseline for root in (first, second)),
    }
    approval = freeze_approval(approved_draft, observed, caller_policy)
    _check_scope(first, approval)
    _check_scope(second, approval)
    return approval


def _check_scope(root: Path, approval: Mapping[str, object], commit: str | None = None) -> None:
    revision = _head(root) if commit is None else commit
    for relative, expected in approval["protected_blobs"].items():
        path = root / relative
        require(
            _blob(root, revision, relative) == expected and path.is_file() and path.resolve() == path,
            f"protected source changed: {relative}",
        )


def _git_index(root: Path, *args: str, index: Path | None = None, input: bytes | None = None) -> str:
    return _git_call(root, *args, index=index, input=input).stdout.decode().strip()


def _expected_tree(root: Path, parent: str, relative: str, replacement: bytes, store: ProtectedStore) -> str:
    mode = _blob(root, parent, relative)["mode"]
    oid = _git_index(root, "hash-object", "-w", "--stdin", input=replacement)
    with tempfile.TemporaryDirectory(prefix=".bike-index-", dir=store.root) as tmp:
        index = Path(tmp) / "index"
        _git_index(root, "read-tree", parent, index=index)
        _git_index(root, "update-index", "--cacheinfo", f"{mode},{oid},{relative}", index=index)
        return _git_index(root, "write-tree", index=index)


class BikeController:
    def __init__(self, native: Native, store: ProtectedStore, approval_id: str, runtime_manifest: Path):
        require(is_uuid(approval_id), "invalid Bike approval ID")
        self.native = native
        self.store = store
        self.approval_id = approval_id
        observed = store.observe(f"approvals/{approval_id}.json")
        require(observed is not None, "Bike approval is missing")
        self.approval, self.approval_sha = observed
        require(self.approval["approval_id"] == approval_id, "Bike approval identity differs")
        self.runtime_manifest = runtime_manifest
        require(_file_sha(runtime_manifest) == self.approval["runtime_manifest_sha256"], "runtime manifest changed")
        paths = {uid: _root(self.approval[f"{uid}_checkout"]) for uid in EDIT_PATHS}
        require(
            all(not store.root.is_relative_to(path) and not path.is_relative_to(store.root) for path in paths.values()),
            "store and author checkouts must be disjoint",
        )
        self.paths = paths
        caller = Path(self.approval["caller_root"])
        require(caller == caller.resolve() and caller.is_dir(), "caller root is not canonical")
        require(not store.root.is_relative_to(caller), "protected store must stay outside the caller workspace")
        task1 = self.approval["graph"]["nodes"]["task1"]
        model = {key: task1[key] for key in ("model", "provider")}
        self.policy = model | {"allow": list(CALLER_TOOLS)}
        checkouts = {
            key: self.approval[key]
            for key in ("repo_id", "baseline_sha", "caller_root", "task1_checkout", "task2_checkout")
        }
        checkouts["clean"] = True
        require(freeze_approval(self.approval, checkouts, self.policy) == self.approval, "frozen approval drifted")
        self.start = build_bike_start(self.approval, checkouts, self.policy)
        self.caller = self.approval["caller_session_id"]
        self.key = self.approval["idempotency_key"]

    def _pre_release(self, workflow_pid: int) -> None:
        require(
            _file_sha(self.runtime_manifest) == self.approval["runtime_manifest_sha256"], "runtime manifest changed"
        )
        with self.store.lock(f"leases/{self.approval_id}.lock"):
            _check_mount(workflow_pid, self.store, self.approval)
            for root in self.paths.values():
                require(
                    _clean(root) and _head(root) == self.approval["baseline_sha"], "approved baseline moved or is dirty"
                )
                _check_scope(root, self.approval)

    def _run_record(self, run_id: str) -> dict:
        record = self.native.get("workflow_run", run_id)
        require(
            isinstance(record, dict)
            and record.get("run_id") == run_id
            and record.get("caller_session_id") == self.caller
            and record.get("caller_fs_root") == self.approval["caller_root"]
            and record.get("idem_key") == f"{self.caller}|{self.key}"
            and record.get("input") == self.start["input"],
            "native run differs from the original approved launch",
        )
        definition = self.native.get("workflow_def", run_id)
        require(
            isinstance(definition, dict) and definition.get("required_checkpoint") == self.start["required_checkpoint"],
            "stored Workflow marker differs",
        )
        return record

    def _find_run(self) -> str | None:
        scope = f"{self.caller}|{self.key}"
        indexed = self.native.get("workflow_idem", scope)
        if indexed is None:
            return None
        bound_run(self.approval, self.approval_sha, indexed)
        record = self.native.get("workflow_run", indexed)
        if record is None:
            return None
        self._run_record(indexed)
        listing = self.native.call("workflow::list", {"caller_session_id": self.caller})["runs"]
        matching = [
            row["run_id"]
            for row in listing
            if (self.native.get("workflow_run", row["run_id"]) or {}).get("idem_key") == scope
        ]
        require(matching == [indexed], "native launch readback is ambiguous")
        return indexed

    def _send_caller(self) -> None:
        payload = {
            "session_id": self.caller,
            "idempotency_key": self.key,
            "model": self.policy["model"],
            "provider": self.policy["provider"],
            "message": "Call workflow::start once with exactly this JSON.\n" + canonical_bytes(self.start).decode(),
            "options": {
                "metadata": {"fs_scope": {"root": self.approval["caller_root"]}},
                "functions": {"allow": list(CALLER_TOOLS)},
                "system_prompt_strategy": "override",
                "system_prompt": "Call the requested function with exactly the supplied JSON, preserving every field. "
                "If the operator denies a malformed request, use the corrected JSON.",
                "max_turns": 5,
                "max_output_tokens": 4500,
            },
        }
        reply = self.native.call("harness::send", payload)
        require(
            reply["session_id"] == self.caller and isinstance(reply.get("turn_id"), str),
            "native caller allocation differs from the frozen identity",
        )

    def _match_start_hold(self, hold: dict, turn_id: str, *, correcting: bool) -> dict:
        require(
            hold["function_id"] == "workflow::start" and hold["turn_id"] == turn_id,
            "held start belongs to another caller turn or function",
        )
        if self.native.arguments(self.caller, hold) == self.start:
            return hold
        require(correcting, "recorded held start differs from the approved Bike graph")
        self.native.resolve(
            self.caller,
            hold,
            "deny",
            "Use these exact arguments for workflow::start: " + canonical_bytes(self.start).decode(),
        )

        def next_hold():
            current = self.native.pending(self.caller)
            if current and current["function_call_id"] != hold["function_call_id"]:
                return current
            return None

        correction = wait_until(next_hold, "corrected held Bike start", seconds=45)
        require(
            correction["function_id"] == "workflow::start"
            and correction["turn_id"] == turn_id
            and self.native.arguments(self.caller, correction) == self.start,
            "corrected held start differs from the approved Bike graph",
        )
        return correction

    def launch(self, workflow_pid: int) -> dict:
        """Release the matching native hold or recover its original run by readback."""
        intent_path = f"launches/{self.approval_id}.json"
        held_path = f"launches/{self.approval_id}.hold.json"
        with self.store.lock(f"launches/{self.approval_id}.lock"):
            intent = {
                "approval_sha256": self.approval_sha,
                "caller_session_id": self.caller,
                "idempotency_key": self.key,
                "request_sha256": _digest(canonical_bytes(self.start)),
            }
            self.store.seal(intent_path, intent)
            run_id = self._find_run()
            if run_id is None:
                self._pre_release(workflow_pid)
                caller_status = self.native.call("harness::status", {"session_id": self.caller})
                stored_hold = self.store.observe(held_path)
                if caller_status is None:
                    require(stored_hold is None, "original caller disappeared after the hold was recorded")
                    self._send_caller()
                    caller_status = self.native.call("harness::status", {"session_id": self.caller})
                require(
                    isinstance(caller_status, dict) and isinstance(caller_status.get("turn_id"), str),
                    "native caller readback is ambiguous",
                )
                hold = self.native.pending(self.caller)
                if hold is None and stored_hold is None:
                    hold = wait_until(lambda: self.native.pending(self.caller), "original held Bike start", seconds=30)
                if hold is not None:
                    hold = self._match_start_hold(hold, caller_status["turn_id"], correcting=stored_hold is None)
                    self.native.policy(self.caller, set(CALLER_TOOLS))
                    self.store.seal(
                        held_path, intent | {"turn_id": hold["turn_id"], "call_id": hold["function_call_id"]}
                    )
                    self._pre_release(workflow_pid)
                    require(self.native.pending(self.caller) == hold, "held Bike start changed before release")
                    self.native.resolve(self.caller, hold, "allow")
                run_id = wait_until(self._find_run, "original Bike Workflow run", seconds=30)
            require(self.store.observe(held_path) is not None, "the original approving hold was never recorded")
            binding = bound_run(self.approval, self.approval_sha, run_id)
            if self.store.observe(f"runs/{run_id}/binding.json") is None:
                self._pre_release(workflow_pid)
                for uid in EDIT_PATHS:
                    self.native.require_manual_gate(AUTHOR_TOOLS, binding["sessions"][uid])
            self.store.seal(f"claims/{self.approval_id}.json", binding)
            self.store.seal(f"runs/{run_id}/binding.json", binding)
            return binding

    def binding(self, run_id: str) -> dict:
        expected = bound_run(self.approval, self.approval_sha, run_id)
        for path in (f"claims/{self.approval_id}.json", f"runs/{run_id}/binding.json"):
            observed = self.store.observe(path)
            require(observed is not None and observed[0] == expected, "native Bike run binding differs")
        return expected

    def native_result(self, run_id: str, uid: str):
        return self.native.call("workflow::node-result", {"run_id": run_id, "node_uid": uid})["result"]

    def _selected(self, run_id: str) -> tuple[dict, dict]:
        found = self.store.observe(f"runs/{run_id}/selected-task1.json")
        require(found is not None, "selected Task 1 receipt is missing")
        selected = found[0]
        require(
            set(selected) == {"attempt_id", "receipt_sha256"}
            and is_hex(selected["attempt_id"], 32)
            and is_hex(selected["receipt_sha256"], 64),
            "invalid selected Task 1 receipt",
        )
        receipt = self.store.observe(f"runs/{run_id}/attempts/{selected['attempt_id']}.json")
        require(receipt is not None and receipt[1] == selected["receipt_sha256"], "selected Task 1 receipt changed")
        return selected | {"task1_commit": receipt[0]["task1_commit"]}, receipt[0]

    def _author(self, run_id: str, uid: str) -> tuple[dict, dict, str, Path, str]:
        require(uid in EDIT_PATHS, "invalid author role")
        binding = self.binding(run_id)
        node = self._run_record(run_id)["nodes"].get(uid, {})
        sid = binding["sessions"][uid]
        root = self.paths[uid]
        parent = self.approval["baseline_sha"]
        if uid == "task2":
            reference, receipt = self._selected(run_id)
            expected = {
                "run_id": run_id,
                "node": "task2",
                "session_id": sid,
                "approval_sha256": self.approval_sha,
                "proof": reference,
                "checkout": str(root),
            }
            source = self.native_result(run_id, "task1")
            require(
                node.get("dispatch_witness") == expected
                and receipt["binding"] == binding
                and receipt["outcome"] == "verified"
                and isinstance(source, str)
                and receipt["task1_output_sha256"] == _digest(source.encode("utf-8"))
                and self.native_result(run_id, "proof") == reference,
                "Task 2 lacks its authoritative dispatch witness",
            )
            parent = reference["task1_commit"]
        require(node.get("session_id") == sid and node.get("turn_id"), "approved native author has not started")
        return binding, node, sid, root, parent

    def _read_source(self, root: Path, relative: str, parent: str) -> tuple[Path, bytes]:
        source = root / relative
        require(
            source.resolve() == source and source.is_file(), "approved stub must be a regular file inside its checkout"
        )
        body = source.read_bytes()
        actual = _git_index(root, "hash-object", "--stdin", input=body)
        require(actual == _blob(root, parent, relative)["oid"], "approved stub preimage changed")
        return source, body

    def advance_author(self, run_id: str, uid: str) -> dict:
        """Authorize at most the native scoped source read and one journaled edit."""
        require(uid in EDIT_PATHS, "invalid author role")
        with self.store.lock(f"leases/{self.approval_id}.lock"):
            self.binding(run_id)
            record = self._run_record(run_id)
            waiting = record["nodes"].get(uid, {})
            if waiting.get("turn_id") is None:
                return {"status": waiting.get("state", "pending"), "workflow_status": record["status"]}
            binding, node, sid, root, parent = self._author(run_id, uid)
            hold = self.native.pending(sid)
            if not hold:
                return {"status": node["state"], "session_id": sid, "turn_id": node["turn_id"]}
            require(hold["turn_id"] == node["turn_id"], "held author turn identity differs")
            require(
                hold["arguments_excerpt"].get("fs_scope", {}).get("root") == str(root),
                "held tool is stamped with another worktree",
            )
            policy = self.native.policy(sid, set(AUTHOR_TOOLS))
            require(
                isinstance(policy, dict) and set(policy.get("deny") or []) == {"router::chat", "router::complete"},
                "author policy differs from the approved graph",
            )
            messages = list(self.native.transcript(sid))
            expected_input = self.start["input"]
            if uid == "task2":
                reference, _ = self._selected(run_id)
                expected_input = {"task1": self.native_result(run_id, "task1"), "proof": reference}
            require(opening_snapshot(messages) == expected_input, "author received a different native input")
            relative = EDIT_PATHS[uid]
            args = self.native.arguments(sid, hold)
            journal_path = f"runs/{run_id}/edits/{uid}.json"
            previous = self.store.observe(journal_path)
            require(_head(root) == parent and _clean(root), "author checkout moved or an edit is already applied")
            _check_scope(root, self.approval)
            source, body = self._read_source(root, relative, parent)
            if hold["function_id"] == "coder::read-file":
                require(previous is None and args == {"path": relative, "numbered": True}, "held source read differs")
            else:
                require(hold["function_id"] == "coder::update-file", "unexpected operation in scoped author turn")
                before_hash = _digest(body)
                reads = [
                    json.loads(text_of(message))
                    for message in messages
                    if message.get("role") == "function_result"
                    and message.get("function_id") == "coder::read-file"
                    and message.get("is_error") is False
                ]
                require(
                    any(
                        result.get("path") == str(source) and result.get("revision") == f"sha256:{before_hash}"
                        for result in reads
                    ),
                    "author did not read the exact source revision",
                )
                replacement = proposed_edit(body, args, relative, self.approval["edit_anchors"][uid])
                journal = {
                    "binding": binding,
                    "node": uid,
                    "session_id": sid,
                    "turn_id": hold["turn_id"],
                    "call_id": hold["function_call_id"],
                    "request_sha256": _digest(canonical_bytes(args)),
                    "path": relative,
                    "parent_sha": parent,
                    "before_sha256": before_hash,
                    "after_sha256": _digest(replacement),
                    "mode": _blob(root, parent, relative)["mode"],
                    "tree": _expected_tree(root, parent, relative, replacement, self.store),
                }
                self.store.seal(journal_path, journal)
            require(self.native.pending(sid) == hold, "scoped author hold changed before release")
            self.native.resolve(sid, hold, "allow")
            return {
                "status": "approved",
                "function": hold["function_id"],
                "session_id": sid,
                "call_id": hold["function_call_id"],
            }

    def commit_author(self, run_id: str, uid: str) -> str:
        """Commit the exact journaled tree or adopt its already committed HEAD."""
        with self.store.lock(f"leases/{self.approval_id}.lock"):
            binding, node, sid, root, parent = self._author(run_id, uid)
            require(
                node["state"] == "done" and isinstance(self.native_result(run_id, uid), str),
                "the original native author did not complete successfully",
            )
            observed = self.store.observe(f"runs/{run_id}/edits/{uid}.json")
            require(observed is not None, "author edit journal is missing")
            journal = observed[0]
            relative = EDIT_PATHS[uid]
            require(
                journal["binding"] == binding
                and journal["node"] == uid
                and journal["session_id"] == sid
                and journal["turn_id"] == node["turn_id"]
                and journal["parent_sha"] == parent
                and journal["path"] == relative,
                "journal belongs to another native author turn",
            )
            identity = {
                "function_id": "coder::update-file",
                "function_call_id": journal["call_id"],
                "turn_id": journal["turn_id"],
            }
            require(
                _digest(canonical_bytes(self.native.arguments(sid, identity))) == journal["request_sha256"],
                "original native edit arguments differ from their journal",
            )
            source = root / relative
            require(
                source.is_file() and source.resolve() == source and _file_sha(source) == journal["after_sha256"],
                "author's exact journaled edit is not present",
            )
            outcome = original_result(self.native.transcript(sid), journal["call_id"])
            if outcome is not None:
                edits = json.loads(text_of(outcome)).get("results", [])
                require(
                    outcome.get("function_id") == identity["function_id"]
                    and outcome.get("is_error") is False
                    and len(edits) == 1
                    and edits[0].get("path") == str(source)
                    and edits[0].get("success") is True
                    and edits[0].get("applied") == 1,
                    "original author edit result differs",
                )
            candidate = _head(root)
            if candidate == parent:
                status = git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all")
                require(status in {f" M {relative}\0", f"M  {relative}\0"}, "author checkout has unrelated changes")
                _git_index(root, "add", "--", relative)
                require(_git_index(root, "write-tree") == journal["tree"], "staged tree differs from the approved edit")
                _git_index(
                    root,
                    "-c",
                    "user.name=Bike Operator",
                    "-c",
                    "user.email=bike-operator@example.invalid",
                    "-c",
                    "commit.gpgSign=false",
                    "commit",
                    "-m",
                    f"Implement Bike booking recovery ({uid})",
                )
                candidate = _head(root)
            require(
                _clean(root)
                and git(root, "show", "-s", "--format=%P", candidate).strip() == parent
                and git(root, "rev-parse", f"{candidate}^{{tree}}").strip() == journal["tree"]
                and _blob(root, candidate, relative)["mode"] == journal["mode"],
                "committed author tree or parent differs from the journal",
            )
            _check_scope(root, self.approval, candidate)
            self.store.seal(
                f"runs/{run_id}/edits/{uid}.commit.json",
                {"commit": candidate, "tree": journal["tree"], "journal_sha256": observed[1]},
            )
            return candidate

    def select_task1(self, run_id: str, task1_commit: str, verification: Mapping[str, object]) -> dict:
        """Move the pre-created consumer checkout and seal trusted proof once."""
        with self.store.lock(f"leases/{self.approval_id}.lock"):
            binding, node, _, first, parent = self._author(run_id, "task1")
            result = self.native_result(run_id, "task1")
            commit_record = self.store.observe(f"runs/{run_id}/edits/task1.commit.json")
            require(
                node["state"] == "done"
                and isinstance(result, str)
                and commit_record is not None
                and commit_record[0]["commit"] == task1_commit
                and _head(first) == task1_commit
                and _clean(first),
                "Task 1 checkout or native source result differs from the reconciled commit",
            )
            attempt = verification.get("attempt_id")
            require(is_hex(attempt, 32) and is_hex(task1_commit, 40), "invalid verifier attempt or commit")
            output_hash = _digest(result.encode("utf-8"))
            expected = {
                "binding": binding,
                "task1_output_sha256": output_hash,
                "candidate_sha": task1_commit,
                "head_before": task1_commit,
                "head_after": task1_commit,
                "recipe_sha256": self.approval["task1_recipe_sha256"],
                "case_ids": self.approval["task1_case_ids"],
                "protected_blobs": self.approval["protected_blobs"],
                "outcome": "verified",
            }
            require(
                verification.get("stage") == "task1"
                and verification.get("approval_digest") == self.approval_sha
                and all(verification.get(key) == value for key, value in expected.items()),
                "trusted verifier result differs from the frozen Task 1 proof recipe",
            )
            second = self.paths["task2"]
            selected_path = f"runs/{run_id}/selected-task1.json"
            old = self.store.observe(selected_path)
            require(old is None or old[0]["attempt_id"] == attempt, "another Task 1 receipt is already selected")
            if old is None:
                self.native.require_manual_gate(AUTHOR_TOOLS, binding["sessions"]["task2"])
                require(
                    _clean(second) and _head(second) in {parent, task1_commit}, "consumer checkout moved or is dirty"
                )
                ref = f"refs/bike/{self.approval_id}/task1"
                retained = _git_call(second, "rev-parse", "--verify", ref, check=False)
                if retained.returncode == 0:
                    require(retained.stdout.decode().strip() == task1_commit, "retained Task 1 object differs")
                else:
                    _git_index(second, "update-ref", ref, task1_commit, "0" * 40)
                _git_index(second, "checkout", "--detach", "--quiet", task1_commit)
                require(
                    _head(second) == task1_commit and _clean(second), "consumer checkout is not clean at Task 1 commit"
                )
                _check_scope(second, self.approval, task1_commit)
            receipt = {key: item for key, item in expected.items() if key != "candidate_sha"}
            receipt |= {"stage": "task1", "attempt_id": attempt, "parent_sha": parent, "task1_commit": task1_commit}
            receipt_sha = self.store.seal(f"runs/{run_id}/attempts/{attempt}.json", receipt)
            self.store.seal(selected_path, {"attempt_id": attempt, "receipt_sha256": receipt_sha})
            return {"attempt_id": attempt, "receipt_sha256": receipt_sha, "task1_commit": task1_commit}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--store", type=Path)
    parser.add_argument("--runtime-manifest", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    publish = commands.add_parser("publish")
    publish.add_argument("--authorization", required=True, type=Path)
    publish.add_argument("--spool", required=True, type=Path)
    publish.add_argument("--publisher", required=True, type=Path)
    publish.add_argument("--reconcile", action="store_true")
    freeze = commands.add_parser("freeze")
    freeze.add_argument("--draft", required=True, type=Path)
    freeze.add_argument("--caller-policy", required=True, type=Path)
    for command in ("launch", "advance", "commit", "author-result", "select-task1"):
        sub = commands.add_parser(command)
        sub.add_argument("--iii", required=True)
        sub.add_argument("--engine", required=True)
        sub.add_argument("--approval-id", required=True)
        if command == "launch":
            sub.add_argument("--workflow-pid", required=True, type=int)
        else:
            sub.add_argument("--run-id", required=True)
        if command in {"advance", "commit", "author-result"}:
            sub.add_argument("--node", choices=tuple(EDIT_PATHS), required=True)
        if command == "select-task1":
            sub.add_argument("--commit", required=True, dest="candidate")
            sub.add_argument("--receipt", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "publish":
            target = read_private(args.authorization)
            sink = GitHubDraftSink(target, args.publisher)
            result = publish_verified(
                target, args.spool, args.publisher, sink, head_namespace=BIKE_NAMESPACE, reconcile=args.reconcile,
            )
            print(canonical_bytes(result).decode())
            return 0
        if args.store is None or args.runtime_manifest is None:
            parser.error("--store and --runtime-manifest are required for native operator commands")
        store = ProtectedStore(args.store)
        if args.command == "freeze":
            draft = read_private(args.draft)
            policy = read_private(args.caller_policy)
            approval = prepare_approval(draft, policy, args.runtime_manifest)
            result = {"approval_id": approval["approval_id"], "approval_sha256": store.install_approval(approval)}
        else:
            controller = BikeController(Native(args.iii, args.engine), store, args.approval_id, args.runtime_manifest)
            if args.command == "launch":
                result = controller.launch(args.workflow_pid)
            elif args.command == "advance":
                result = controller.advance_author(args.run_id, args.node)
            elif args.command == "commit":
                result = {"commit": controller.commit_author(args.run_id, args.node)}
            elif args.command == "author-result":
                binding, node, _, _, _ = controller._author(args.run_id, args.node)
                value = controller.native_result(args.run_id, args.node)
                require(node["state"] == "done" and isinstance(value, str), "original native result is unavailable")
                result = {
                    "binding": binding,
                    "node": args.node,
                    "result": value,
                    "output_sha256": _digest(value.encode("utf-8")),
                }
            else:
                receipt = args.receipt.resolve(strict=True)
                require(
                    receipt == args.receipt
                    and all(not receipt.is_relative_to(path) for path in controller.paths.values()),
                    "verification receipt must come from a trusted spool outside author checkouts",
                )
                result = controller.select_task1(args.run_id, args.candidate, read_private(receipt))
        print(canonical_bytes(result).decode())
    except (Blocked, OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(f"Bike blocked: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
