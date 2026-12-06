"""Real local Git effects and the controlled draft boundary for Scooter."""

import argparse
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scooter import (  # noqa: E402
    APPROVALS,
    CALLER_FUNCTIONS,
    HEAD_NAMESPACE,
    LAUNCHES,
    LOCAL_PROTECTED_HOOK,
    PR_RESPONSE,
    PROOF_COMMANDS,
    PROOF_ENV,
    PROOF_TIMEOUT_MS,
    PROTECTED_PROOF_PATHS,
    TERMINAL,
    VIEW_TARGET,
    Blocked,
    LaunchController,
    LocalDraftSink,
    Native,
    StateCheckpoint,
    _artifact_digest,
    _artifact_lock,
    _artifact_write,
    _proof_bundle,
    _proof_git,
    _proof_git_out,
    _proof_passed,
    _proof_source_stage,
    git,
    main,
    original_result,
    publish_local,
    publish_verified,
    require,
    text_of,
    wait_until,
)
from scooter_core import digest  # noqa: E402


class LostResponse(RuntimeError):
    pass


class VerifierCheckoutTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        self.source = root / "source"
        self.checkout = root / "verifier"
        self.source.mkdir()
        self.checkout.mkdir()
        _proof_git(self.source, "init", "--quiet", "--template=")
        _proof_git(self.source, "config", "user.name", "Fixture")
        _proof_git(self.source, "config", "user.email", "fixture@example.invalid")
        for relative in PROTECTED_PROOF_PATHS:
            path = self.source / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"protected")
        self.view = self.source / VIEW_TARGET
        self.view.parent.mkdir(parents=True)
        self.original = b'// fields\npub const VIEW_JSON: &str = "headRefName,baseRefName";\n'
        self.expected = self.original.replace(b"headRefName,", b"headRefName,headRefOid,")
        self.base = self.commit(self.original)
        self.snapshot = {"work_files": [VIEW_TARGET], "protected_files": sorted(PROTECTED_PROOF_PATHS)}

    def commit(self, content):
        self.view.write_bytes(content)
        _proof_git(self.source, "add", ".")
        _proof_git(self.source, "commit", "--quiet", "-m", "fixture")
        return _proof_git_out(self.source, "rev-parse", "HEAD")

    def test_exact_change_imports_a_verifiable_ancestry_chain(self):
        _proof_git(self.source, "commit", "--quiet", "--allow-empty", "-m", "intermediate")
        candidate = self.commit(self.expected)
        changed, _ = _proof_source_stage(self.source, self.checkout, self.base, candidate, self.snapshot)
        self.assertEqual(changed, [VIEW_TARGET])
        self.assertEqual(_proof_git_out(self.checkout, "rev-parse", "HEAD~2"), self.base)
        self.assertEqual((self.checkout / VIEW_TARGET).read_bytes(), self.expected)

    def test_unrelated_candidate_rejected_by_imported_history(self):
        # Start a second root with the same protected files and the expected end tree.
        _proof_git(self.source, "checkout", "--quiet", "--orphan", "unrelated")
        candidate = self.commit(self.expected)
        with self.assertRaisesRegex(ValueError, "does not descend"):
            _proof_source_stage(self.source, self.checkout, self.base, candidate, self.snapshot)
        self.assertEqual(_proof_git_out(self.checkout, "cat-file", "-t", candidate), "commit")

    def test_line_ending_rewrite_is_outside_the_approved_change(self):
        candidate = self.commit(self.expected.replace(b"\n", b"\r\n"))
        with self.assertRaisesRegex(ValueError, "exactly the approved"):
            _proof_source_stage(self.source, self.checkout, self.base, candidate, self.snapshot)


class InterruptedDraftSink(LocalDraftSink):
    """Drop a response after the real local Git or test draft effect."""

    def __init__(self, remote, drafts, repo_id, head_owner, effect):
        super().__init__(remote, drafts, repo_id, head_owner)
        self.effect = effect

    def push_ref(self, publisher, target):
        super().push_ref(publisher, target)
        if self.effect == "ref":
            raise LostResponse("lost ref response")

    def create_draft(self, target):
        super().create_draft(target)
        if self.effect == "draft":
            raise LostResponse("lost draft response")


class PublicationIntegration(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.spool = self.root / "spool"
        self.publisher = self.root / "publisher.git"
        self.remote = self.root / "remote.git"
        self.source = self.root / "source"
        self.drafts = self.root / "drafts"
        for directory in (self.spool, self.publisher, self.remote, self.source, self.drafts):
            directory.mkdir(mode=0o700)
        _proof_git(self.publisher, "init", "--quiet", "--bare", "--template=")
        _proof_git(self.remote, "init", "--quiet", "--bare", "--template=")
        _proof_git(self.source, "init", "--quiet", "--initial-branch=main", "--template=")
        self.hook = self.remote / "hooks/pre-receive"
        self.hook.parent.mkdir(exist_ok=True)
        self.hook.write_text(LOCAL_PROTECTED_HOOK)
        self.hook.chmod(0o700)

        self.base = self.commit("baseline")
        _proof_git(self.source, "push", "--quiet", str(self.remote), f"{self.base}:refs/heads/main")
        self.sha = self.commit("candidate")
        self.sink = LocalDraftSink(self.remote, self.drafts, "local/workers", "local")
        self.approval_digest = "e" * 64
        self.proof = self.make_receipt("1" * 32, "verified")
        self.target = self.select(self.proof)

    def commit(self, message):
        _proof_git(
            self.source,
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--quiet",
            "--allow-empty",
            "-m",
            message,
        )
        return _proof_git_out(self.source, "rev-parse", "HEAD")

    def make_receipt(self, attempt_id, status):
        attempt = self.spool / attempt_id
        attempt.mkdir(mode=0o700)
        requests = []
        checks = []
        for target, test, marker, test_args in PROOF_COMMANDS:
            request = {
                "id": target,
                "function_id": "shell::exec",
                "arguments": {
                    "command": "cargo",
                    "args": [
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
                    ],
                    "timeout_ms": PROOF_TIMEOUT_MS,
                },
            }
            requests.append(request)
            evidence = marker + (" " + json.dumps(PR_RESPONSE) if target == "pr_view" else "")
            checks.append(
                {
                    "id": target,
                    "request": request,
                    "environment": PROOF_ENV,
                    "exit_code": 0,
                    "stdout": (
                        f"running 1 test\n{evidence}\ntest {test} ... ok\n"
                        "test result: ok. 1 passed; 0 failed; 0 ignored;\n"
                    ),
                    "status": "passed",
                }
            )
        receipt = {
            "attempt_id": attempt_id,
            "status": status,
            "candidate_sha": self.sha,
            "approval_digest": self.approval_digest,
            "task_base_sha": self.base,
            "proof_digest": digest(requests),
            "verified_start_sha": self.sha,
            "verified_end_sha": self.sha,
            "checks": checks,
        }
        if status == "verified":
            receipt["bundle_sha256"] = _proof_bundle(self.source, attempt, self.sha)
        else:
            checks[-1].update(status="unavailable", exit_code=101, stdout="SCOOTER_NATIVE_UNAVAILABLE")
            receipt["criterion_id"] = checks[-1]["id"]
        _artifact_write(attempt / "receipt.json", receipt)
        return receipt

    def select(self, receipt):
        return {
            "local_remote": str(self.remote),
            "local_drafts": str(self.drafts),
            "repo_id": self.sink.repo_id,
            "head_owner": self.sink.head_owner,
            "base_ref": "refs/heads/main",
            "base_sha": self.base,
            "head_ref": HEAD_NAMESPACE + self.sha,
            "candidate_sha": self.sha,
            "attempt_id": receipt["attempt_id"],
            "proof_digest": receipt["proof_digest"],
            "approval_digest": receipt["approval_digest"],
            "authorization_confirmed": True,
            "bundle_sha256": receipt.get("bundle_sha256"),
            "receipt_sha256": _artifact_digest(self.spool / receipt["attempt_id"] / "receipt.json"),
        }

    def publish(self, target=None, sink=None, *, reconcile=False):
        return publish_local(target or self.target, self.spool, self.publisher, sink or self.sink, reconcile=reconcile)

    def assert_no_publication(self):
        self.assertIsNone(self.sink.lookup_ref(self.target["head_ref"]))
        self.assertEqual(list(self.drafts.glob("draft-*.json")), [])

    def test_selected_unavailable_cannot_borrow_same_sha_green_proof(self):
        blocked = self.make_receipt("2" * 32, "unavailable")
        self.assertEqual(blocked["candidate_sha"], self.proof["candidate_sha"])
        with self.assertRaisesRegex(ValueError, "selected attempt lacks verified proof"):
            self.publish(self.select(blocked))
        self.assert_no_publication()
        self.assertEqual(_proof_git_out(self.publisher, "for-each-ref", "refs/scooter"), "")

    def test_publication_requires_both_authorized_local_paths(self):
        for field in ("local_remote", "local_drafts"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "authorized destination"):
                self.publish(self.target | {field: str(self.root / "other")})
        target = self.target.copy()
        del target["local_remote"]
        with self.assertRaisesRegex(ValueError, "authorized destination"):
            self.publish(target)
        self.assert_no_publication()
        self.assertEqual(_proof_git_out(self.publisher, "for-each-ref", "refs/scooter"), "")

    def test_cli_checks_authorized_paths_before_creating_draft_directory(self):
        authorization = self.root / "authorization.json"
        _artifact_write(authorization, self.target)
        other_drafts = self.root / "other-drafts"
        output = io.StringIO()
        with redirect_stdout(output):
            result = main(
                [
                    "publish",
                    "--authorization",
                    str(authorization),
                    "--spool",
                    str(self.spool),
                    "--publisher",
                    str(self.publisher),
                    "--local-remote",
                    str(self.remote),
                    "--local-drafts",
                    str(other_drafts),
                ]
            )
        self.assertEqual(result, 1)
        self.assertIn("authorized destination", json.loads(output.getvalue())["reason"])
        self.assertFalse(other_drafts.exists())
        self.assert_no_publication()

    def test_reconcile_existing_journal_with_newly_authorized_paths(self):
        published = self.publish()
        (journal_path,) = self.spool.glob("publication-*.json")
        journal = json.loads(journal_path.read_bytes())
        for key in ("local_remote", "local_drafts"):
            del journal["binding"][key]
        _artifact_write(journal_path, journal)
        self.assertEqual(self.publish(reconcile=True), published)

    def test_reconcile_hosted_journal_without_local_paths(self):
        target = {k: v for k, v in self.target.items() if k not in ("local_remote", "local_drafts")}
        # Use the fixture's Git and draft operations behind a hosted destination.
        sink = Mock(wraps=self.sink, repo_id=target["repo_id"], head_owner=target["head_owner"],
                    remote="https://github.com/example/workers.git",
                    drafts="https://api.github.com/repos/example/workers/pulls")
        published = publish_verified(target, self.spool, self.publisher, sink)
        self.assertEqual(publish_verified(target, self.spool, self.publisher, sink, reconcile=True), published)
        sink.push_ref.assert_called_once()
        sink.create_draft.assert_called_once()

    def test_competing_draft_creations_share_the_identity_check_and_number_lock(self):
        rendezvous = Barrier(2)

        @contextmanager
        def concurrent_lock(path):
            rendezvous.wait(timeout=5)
            with _artifact_lock(path):
                yield

        self.sink.push_ref(self.source, self.target)
        with patch("scooter._artifact_lock", concurrent_lock), ThreadPoolExecutor(max_workers=2) as threads:
            attempts = [threads.submit(self.sink.create_draft, self.target) for _ in range(2)]
            errors = [attempt.exception(timeout=10) for attempt in attempts]
        self.assertEqual(errors.count(None), 1)
        self.assertEqual([str(error) for error in errors if error], ["draft already exists"])
        self.assertEqual(self.sink.lookup_draft(self.target)["number"], 1)

    def test_tampered_bundle_or_receipt_blocks_before_external_effect(self):
        attempt = self.spool / self.proof["attempt_id"]
        bundle = attempt / "candidate.bundle"
        retained = bundle.read_bytes()
        bundle.write_bytes(retained + b"replaced")
        with self.assertRaisesRegex(ValueError, "selected bundle changed"):
            self.publish()
        self.assert_no_publication()
        bundle.write_bytes(retained)
        _artifact_write(attempt / "receipt.json", self.proof | {"verified_end_sha": "f" * 40})
        with self.assertRaisesRegex(ValueError, "selected receipt changed"):
            self.publish()
        self.assert_no_publication()

    def test_lost_ref_response_reconciles_without_draft_effect(self):
        sink = InterruptedDraftSink(self.remote, self.drafts, self.sink.repo_id, self.sink.head_owner, "ref")
        with self.assertRaisesRegex(LostResponse, "lost ref"):
            self.publish(sink=sink)
        pending = self.publish(reconcile=True)
        self.assertEqual((pending["status"], pending["ref_sha"]), ("pending_draft", self.sha))
        self.assertEqual(list(self.drafts.glob("draft-*.json")), [])
        result = self.publish(sink=sink)
        self.assertEqual(result["draft"]["head_sha"], self.sha)
        self.assertEqual(result["draft"]["number"], 1)

    def test_lost_draft_response_reconciles_without_repeat_create(self):
        sink = InterruptedDraftSink(self.remote, self.drafts, self.sink.repo_id, self.sink.head_owner, "draft")
        with self.assertRaisesRegex(LostResponse, "lost draft"):
            self.publish(sink=sink)
        observed = self.publish(reconcile=True)
        self.assertEqual((observed["status"], observed["draft"]["head_sha"]), ("published", self.sha))
        self.assertEqual(self.publish(sink=sink), observed)
        self.assertEqual([path.stem for path in self.drafts.glob("draft-*.json")], ["draft-1"])

    def test_local_protection_rejects_head_movement_and_deletion(self):
        self.assertEqual(self.publish()["status"], "published")
        head = self.target["head_ref"]
        for refspec in (f"{self.base}:{head}", f":{head}"):
            result = _proof_git(self.source, "push", "--force", str(self.remote), refspec, check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(self.sink.lookup_ref(head), self.sha)

    def test_missing_protection_or_wrong_base_blocks_external_effects(self):
        with self.assertRaisesRegex(ValueError, "base_sha"):
            self.publish(self.target | {"base_sha": "f" * 40})
        self.assert_no_publication()
        self.hook.unlink()
        with self.assertRaisesRegex(ValueError, "disallow both updates and deletion"):
            self.publish()
        self.assert_no_publication()

    def test_successful_exit_from_unmatched_filter_does_not_pass_proof(self):
        outcome = {"exit_code": 0, "stdout": "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored;"}
        self.assertFalse(_proof_passed(outcome, "typed_pr_view_returns_exact_head", "SCOOTER_NATIVE_OK", True))


# Explicit qualification cases use actual pinned iii, State and temporary Git.
# Native subclasses observe or drop replies at the external iii CLI boundary.
SCRATCH = Path("/scratch")
STATE = SCRATCH / "retained-state"
ENGINE = "ws://127.0.0.1:49134"
MODEL = "drvr-qwen35-9b"
PROVIDER = "llamacpp"
INITIAL_SOURCE = b"VALUE = 1\n"
EXPECTED_SOURCE = b"VALUE = 2\n"


class ObservedNative(Native):
    """Count actual calls at the native effect boundary and inject lost results."""

    def __init__(self, lost=None):
        super().__init__("/assets/iii", ENGINE)
        self.lost = lost
        self.counts = Counter()
        self.callers = []
        self.released = []
        self.hidden_edit = None

    def call(self, function, payload):
        result = super().call(function, payload)
        if function == "harness::send":
            self.counts["send"] += 1
            self.callers.append(result["session_id"])
            if self.lost == "send":
                self.lost = None
                raise Blocked("injected lost send result after native allocation")
        return result

    def resolve(self, session, hold, decision, reason=None):
        super().resolve(session, hold, decision, reason)
        if decision != "allow":
            self.counts["denied_proposal"] += 1
            return
        function = hold["function_id"]
        self.counts[function] += 1
        self.released.append((session, hold["function_call_id"], function))
        injected = {"workflow::start": "release", "coder::update-file": "edit"}.get(function)
        if injected is not None and self.lost == injected:
            self.lost = None
            raise Blocked(f"injected lost {injected} result after native approval")

    def transcript(self, session):
        for message in super().transcript(session):
            if self.hidden_edit and message.get("role") == "function_result":
                if message.get("function_call_id") == self.hidden_edit:
                    continue
            yield message


class DelayedRuns(Native):
    """Withhold one observation while native run creation remains uncertain."""

    def call(self, function, payload):
        if function == "workflow::list":
            return {"runs": []}
        return super().call(function, payload)


def assert_blocked(action, contains):
    try:
        action()
    except (Blocked, ValueError) as error:
        require(contains in str(error), f"wrong blocked outcome: {error}")
        return str(error)
    raise Blocked(f"operation unexpectedly passed despite {contains}")


def status(native, run_id):
    return native.call("workflow::status", {"run_id": run_id, "details": True})


def node_run(native, run_id):
    return wait_until(
        lambda: status(native, run_id).get("node_details", {}).get("repair", {}).get("session_id"),
        "qualification child",
        seconds=60,
    )


def file_digest(data):
    return hashlib.sha256(data).hexdigest()


def restart(mode, marker, native):
    request = SCRATCH / f"restart-{marker}.request"
    temporary = request.with_suffix(".tmp")
    temporary.write_text(mode)
    temporary.replace(request)
    receipt = request.with_suffix(".receipt")

    def read_receipt():
        try:
            return json.loads(receipt.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return None

    result = wait_until(read_receipt, f"{mode} PID receipt", seconds=60)
    expected = {"state"} if mode == "state" else {"state", "workflow", "harness"}
    require(set(result["before"]) == set(result["after"]) == expected, "wrong workers restarted")
    require(
        all(result["before"][name] != result["after"][name] for name in expected),
        "a restarted worker kept its previous PID",
    )

    def state_ready():
        try:
            native.get(APPROVALS, "readiness")
        except Blocked:
            return None
        return True

    wait_until(state_ready, "retained State after restart", seconds=30)
    return result


def fixture(case, native):
    directory = SCRATCH / f"qualification-{case}-{uuid.uuid4().hex[:8]}"
    directory.mkdir(mode=0o700)
    root = directory / "checkout"
    root.mkdir()
    control = directory / "control"
    control.mkdir(mode=0o700)
    (root / "fixture.py").write_bytes(INITIAL_SOURCE)
    (root / "test_fixture.py").write_text(
        "import unittest\nfrom fixture import VALUE\n\n"
        "class FixtureTest(unittest.TestCase):\n"
        "    def test_value(self):\n"
        "        self.assertEqual(VALUE, 2)\n"
    )
    git(root, "init", "-q", "-b", "qualification")
    git(root, "add", "fixture.py", "test_fixture.py")
    git(
        root,
        "-c",
        "user.name=Scooter Qualification",
        "-c",
        "user.email=scooter@example.invalid",
        "commit",
        "-qm",
        "Seed synthetic proof fixture",
    )
    require(not git(root, "remote"), "qualification fixture must be remote-free")
    base = git(root, "rev-parse", "HEAD").strip()
    description = (
        "Synthetic Scooter qualification. In fixture.py change the existing VALUE integer "
        "from one to two. Read the file before editing. Preserve test_fixture.py. "
        "After one edit, summarize and stop without running other tools."
    )
    title = f"Scooter synthetic {case} {directory.name.rsplit('-', 1)[1]}"
    card = native.call(
        "kanban::ticket::create",
        {
            "title": title,
            "description": description,
            "status": "backlog",
        },
    )
    saved = native.call("kanban::ticket::get", {"id": card["id"]})
    require(saved["description"] == description and not saved["comments"], "synthetic card drift")
    verification = [
        {
            "id": "synthetic-value",
            "function_id": "shell::exec",
            "arguments": {
                "command": "python3",
                "args": ["-B", "-m", "unittest", "test_fixture"],
                "timeout_ms": 10000,
            },
        }
    ]
    draft = {
        "status": "ready",
        "base_sha": base,
        "work_files": ["fixture.py"],
        "protected_files": ["test_fixture.py"],
        "acceptance": [
            {
                "id": "value",
                "text": "VALUE is 2 after one scoped change.",
                "verification_ids": ["synthetic-value"],
            }
        ],
        "verification": verification,
        "evidence": [],
        "open_questions": [],
        "material_comments": [],
    }
    snapshot = draft | {
        "draft_sha256": digest(draft),
        "approved_card": saved["key"],
        "description_sha256": file_digest(description.encode()),
        "proof_value": directory.name,
    }
    approval = {
        "repo_id": f"local:{directory.name}",
        "task_key": saved["key"],
        "plan_base_sha": base,
        "snapshot": snapshot,
        "snapshot_sha256": digest(snapshot),
        "previous_digest": None,
    }
    config = {
        "control_dir": str(control),
        "worktree": str(root),
        "feature_branch": "qualification",
        "caller_policy": {
            "model": MODEL,
            "provider": PROVIDER,
            "allow": sorted(CALLER_FUNCTIONS),
        },
    }
    return directory, approval, config


def newer(approval):
    snapshot = approval["snapshot"] | {"proof_value": approval["snapshot"]["proof_value"] + "-reapproved"}
    return approval | {
        "snapshot": snapshot,
        "snapshot_sha256": digest(snapshot),
        "previous_digest": approval["snapshot_sha256"],
    }


def next_hold(native, child, previous, description):
    def changed():
        hold = native.pending(child)
        return hold if hold and hold["function_call_id"] != previous else None

    return wait_until(changed, description, seconds=160)


def observed_edit_evidence(native, child, read_id, edit_id, source, before_sha256):
    messages = list(native.transcript(child))
    read = original_result(messages, read_id)
    edit = original_result(messages, edit_id)
    require(read is not None and read["is_error"] is False, "original read outcome missing")
    require(edit is not None and edit["is_error"] is False, "original edit outcome missing")
    read_data = json.loads(text_of(read))
    edit_data = json.loads(text_of(edit))["results"]
    require(
        read_data["path"] == str(source) and read_data["revision"] == f"sha256:{before_sha256}",
        "native source revision did not match the captured preimage",
    )
    require(
        len(edit_data) == 1
        and edit_data[0]["path"] == str(source)
        and edit_data[0]["applied"] == 1
        and edit_data[0]["success"] is True,
        "native IDE did not confirm exactly one applied operation on the approved file",
    )
    return {
        "read_revision": read_data["revision"],
        "ide_result": {key: edit_data[0][key] for key in ("path", "success", "applied")},
    }


def same_effects(native, snapshot):
    require(native.counts == snapshot, f"observation repeated effects: {native.counts} != {snapshot}")


def evaluate_recovery(native, controller, revised, directory, restarts, evidence):
    with ThreadPoolExecutor(max_workers=2) as threads:
        results = list(threads.map(lambda _: controller.dispatch(), range(2)))
    started = next(row for row in results if row["status"] == "started")
    require(
        sorted(row["status"] for row in results) == ["reconciled", "started"],
        "concurrent attempts did not yield one launch and one reconciliation",
    )
    run_id = started["run_id"]
    require({row["run_id"] for row in results} == {run_id}, "concurrent attempts found different runs")
    require(native.counts["send"] == native.counts["workflow::start"] == 1, "launch effect repeated")
    require(
        {row["boundary"] for row in restarts} == {"before-send", "before-release"} and len(restarts) == 2,
        "expected two State durability restarts",
    )
    evidence["launch"] = {
        key: started[key]
        for key in ("run_id", "caller_session_id", "held_call_id", "base_sha", "approval_digest", "request_digest")
    }
    child = node_run(native, run_id)
    first = wait_until(lambda: native.pending(child), "first held native child read", seconds=120)
    require(first["function_id"] == "kanban::ticket::get", "first child action was not the approved card read")
    held_id = first["function_call_id"]
    before = controller.resume()
    require(before["hold"] == first, "operator observed a different first read")
    effects = native.counts.copy()
    evidence["active_reapproval"] = assert_blocked(revised.dispatch, "still active")
    same_effects(native, effects)
    require(native.get(LAUNCHES, revised.claim_key) is None, "active reapproval allocated a claim")
    print(f"one launch, parked read {held_id}, active reapproval blocked", flush=True)
    time.sleep(6)
    restarts.append({"boundary": "held-read", **restart("workers", directory.name + "-held", native)})
    after = controller.resume()
    require(
        all(after[key] == before[key] for key in ("run_id", "child_session_id", "approval_digest", "hold")),
        "restart changed the run, child, digest or held call",
    )
    same_effects(native, effects)
    evidence["recovered"] = {
        "child_session_id": child,
        "held_call_id": held_id,
        "run_id": after["run_id"],
        "approval_digest": after["approval_digest"],
    }
    first_release = controller.resume(advance=after["advance_token"])
    require(first_release["resolved_call"] == held_id, "the original read did not resume")
    read = wait_until(
        lambda: next((hold for hold in [native.pending(child)] if hold and hold["function_call_id"] != held_id), None),
        "held synthetic source read",
        seconds=120,
    )
    require(read["function_id"] == "coder::read-file", "expected source read before update")
    source_result = controller.resume(advance=controller.resume()["advance_token"])
    require(source_result["resolved_call"] == read["function_call_id"], "held source read not resumed")
    edit = wait_until(
        lambda: next(
            (hold for hold in [native.pending(child)] if hold and hold["function_call_id"] != read["function_call_id"]),
            None,
        ),
        "held single-file synthetic update",
        seconds=120,
    )
    require(edit["function_id"] == "coder::update-file", "expected one scoped synthetic write")
    native.lost = "edit"
    edit_token = controller.resume()["advance_token"]
    evidence["injected_lost_edit"] = assert_blocked(
        lambda: controller.resume(advance=edit_token),
        "injected lost edit result",
    )
    source = controller.root / "fixture.py"
    wait_until(
        lambda: source.read_bytes() if source.read_bytes() != INITIAL_SOURCE else None,
        "single-file changed preimage",
        seconds=45,
    )
    require(source.read_bytes() == EXPECTED_SOURCE, "unexpected synthetic child diff")
    native.hidden_edit = edit["function_call_id"]
    edits_before = native.counts.copy()
    unknown = controller.resume()
    require(unknown["status"] == "edit_quarantined", "missing transcript proof did not quarantine the diff")
    same_effects(native, edits_before)
    native.hidden_edit = None
    observed = wait_until(
        lambda: next((row for row in [controller.resume()] if row["status"] == "edit_observed"), None),
        "the original edit receipt",
        seconds=45,
    )
    same_effects(native, edits_before)
    require(observed["edit"]["call_id"] == edit["function_call_id"], "edit receipt belongs to another call")
    evidence["edit"] = {
        "call_id": observed["edit"]["call_id"],
        "before_sha256": observed["edit"]["before_sha256"],
        "after_sha256": observed["edit"]["after_sha256"],
        "quarantined_without_result": True,
    } | observed_edit_evidence(
        native, child, read["function_call_id"], edit["function_call_id"], source, observed["edit"]["before_sha256"]
    )
    result = subprocess.run(
        ["python3", "-B", "-m", "unittest", "test_fixture"],
        cwd=controller.root,
        check=True,
        capture_output=True,
        text=True,
    )
    evidence["offline_proof"] = result.stderr.strip()
    evidence["terminal"] = wait_until(
        lambda: next((row["status"] for row in [status(native, run_id)] if row["status"] in TERMINAL), None),
        "terminal original native run",
        seconds=30,
    )
    require(evidence["terminal"] == "completed", "synthetic child did not complete")
    revised.check_prior(approval_digest := controller.approval["snapshot_sha256"])
    require(revised.approval["previous_digest"] == approval_digest, "wrong reapproval lineage")
    evidence["terminal_reapproval_check"] = "prior gate cleared after terminal observation"


def run_native(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("case", choices=("recovery", "checkpoint", "lost-send", "lost-release"))
    args = parser.parse_args(argv)
    native = ObservedNative({"lost-send": "send", "lost-release": "release"}.get(args.case))
    directory, approval, config = fixture(args.case, native)
    restarts = []
    evidence = {"case": args.case, "synthetic_scope": directory.name, "restarts": restarts}

    def qualification(boundary):
        if args.case == "checkpoint" and boundary == "before-release":
            raise Blocked("injected failure confirming bound checkpoint")
        if args.case == "recovery":
            record = restart("state", f"{directory.name}-{boundary}", native)
            restarts.append({"boundary": boundary, **record})
            print(f"State checkpoint {boundary}: {record}", flush=True)

    controller = LaunchController(native, StateCheckpoint(native, STATE, qualification), config, approval)
    revised = LaunchController(native, StateCheckpoint(native, STATE), config, newer(approval))
    try:
        if args.case == "recovery":
            evaluate_recovery(native, controller, revised, directory, restarts, evidence)
        elif args.case == "checkpoint":
            evidence["blocked"] = assert_blocked(controller.dispatch, "injected failure confirming bound")
            require(
                native.counts["send"] == 1 and native.counts["workflow::start"] == 0,
                "failed bound checkpoint released a start",
            )
        elif args.case == "lost-send":
            evidence["blocked"] = assert_blocked(controller.dispatch, "injected lost send result")
            assert_blocked(controller.dispatch, "prior caller is unknown")
            evidence["unknown_reapproval"] = assert_blocked(revised.dispatch, "prior caller is unknown")
            require(
                native.counts["send"] == 1 and native.counts["workflow::start"] == 0,
                "unbound send issued a duplicate native effect",
            )
        else:
            evidence["blocked"] = assert_blocked(controller.dispatch, "injected lost release result")
            observer = DelayedRuns("/assets/iii", ENGINE)
            lookup = LaunchController(observer, StateCheckpoint(observer, STATE), config, approval)
            evidence["delayed_lookup"] = assert_blocked(lookup.dispatch, "matching native run")
            recovered = wait_until(
                lambda: controller.observed_run(native.get(LAUNCHES, controller.claim_key)),
                "one run following lost release response",
                seconds=60,
            )
            require(
                controller.dispatch() == {"status": "reconciled", "run_id": recovered},
                "repeat dispatch did not reconcile the same run",
            )
            require(
                native.counts["send"] == native.counts["workflow::start"] == 1,
                "lost release issued a duplicate native effect",
            )
            evidence["reconciled_run"] = recovered
            native.call("workflow::stop", {"run_id": recovered})
        if args.case in {"checkpoint", "lost-send"}:
            evidence["synthetic_caller_stops"] = [
                native.call("harness::stop", {"session_id": caller, "quiet_deadlines": True})
                for caller in native.callers
            ]
        evidence["result"] = "passed"
    except Exception as error:
        evidence.update(result="blocked", error=str(error))
        raise
    finally:
        evidence["effect_counts"] = dict(native.counts)
        evidence["callers"] = native.callers
        evidence["released"] = native.released
        (directory / "qualification.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
        print(json.dumps(evidence, indent=2, sort_keys=True), flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--native-case"]:
        run_native(sys.argv[2:])
    else:
        unittest.main()
