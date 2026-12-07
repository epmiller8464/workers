import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bike import (  # noqa: E402
    BikeController,
    ProtectedStore,
    _clean,
    _expected_tree,
    _git_index,
    _head,
    prepare_approval,
)
from bike_core import AUTHOR_TOOLS, EDIT_PATHS, bound_run  # noqa: E402
from scooter import (  # noqa: E402
    Blocked,
    Native,
    _bike_selected_integrated,
    _bike_suite_status,
    bike_hosted_destination,
    main as scooter_cli,
    write_private,
)
from scooter_core import digest  # noqa: E402


class ProtectedStoreTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.store = ProtectedStore(self.root)

    def test_sealed_records_are_exclusive_and_idempotent(self):
        value = {"outcome": "verified", "record": "exact"}
        relative = "runs/one/selected-task1.json"
        checksum = self.store.seal(relative, value)
        self.assertEqual(self.store.observe(relative), (value, checksum))
        path = self.root / relative
        original_inode = path.stat().st_ino
        self.assertEqual(self.store.seal(relative, value), checksum)
        with self.assertRaisesRegex(Blocked, "sealed Bike record differs"):
            self.store.seal(relative, value | {"record": "new"})
        self.assertEqual(path.stat().st_ino, original_inode)
        self.assertEqual(self.store.observe(relative), (value, checksum))

    def test_guard_reopens_the_same_lease_inode(self):
        approval_id = "f8210129-e8c1-4e48-8911-d53b9a0a4dac"
        self.store.install_approval({"approval_id": approval_id})
        approval, _ = self.store.observe(f"approvals/{approval_id}.json")
        relative = f"leases/{approval_id}.lock"
        reopened = ProtectedStore(self.root)
        with reopened.lock(relative):
            info = (self.root / relative).stat()
            self.assertEqual((approval["lease_device"], approval["lease_inode"]), (info.st_dev, info.st_ino))

    def test_rejects_symlinks_shared_links_and_path_escapes(self):
        self.store.seal("runs/original.json", {"outcome": "verified"})
        original = self.root / "runs/original.json"
        (self.root / "runs/alias.json").symlink_to(original)
        with self.assertRaises(OSError):
            self.store.observe("runs/alias.json")
        os.link(original, self.root / "runs/hardlink.json")
        with self.assertRaisesRegex(Blocked, "invalid protected record"):
            self.store.observe("runs/original.json")
        with self.assertRaisesRegex(Blocked, "invalid store record path"):
            self.store.seal("runs/../outside.json", {})


class ScopedGitTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.caller = self.root / "caller"
        self.caller.mkdir()
        self.first, self.second = (self.caller / name for name in ("task1", "task2"))
        self.first.mkdir()
        _git_index(self.first, "init", "--quiet", "--template=")
        for relative in EDIT_PATHS.values():
            target = self.first / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("def recover():\n    return None\n")
        (self.first / "proof.py").write_text("pass\n")
        _git_index(self.first, "add", ".")
        _git_index(
            self.first,
            "-c",
            "user.name=Operator",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "Fixture baseline",
        )
        self.baseline = _head(self.first)
        _git_index(self.first, "worktree", "add", "-q", "--detach", str(self.second), self.baseline)
        proof_store = self.root / "store"
        proof_store.mkdir(mode=0o700)
        self.store = ProtectedStore(proof_store)

    def test_intended_edit_tree_is_known_before_candidate_writes(self):
        relative = EDIT_PATHS["task1"]
        body = b"def recover():\n    booking = 1\n    return booking\n"
        before = _git_index(self.first, "write-tree")
        expected = _expected_tree(self.first, self.baseline, relative, body, self.store)
        self.assertEqual(_git_index(self.first, "write-tree"), before)
        self.assertTrue(_clean(self.first))
        self.assertNotEqual(expected, before)
        (self.first / relative).write_bytes(body)
        _git_index(self.first, "add", "--", relative)
        self.assertEqual(_git_index(self.first, "write-tree"), expected)
        self.assertTrue(_clean(self.second))
        self.assertEqual(_head(self.second), self.baseline)

    def approval_draft(self):
        return {
            "version": 1,
            "approval_id": "f8210129-e8c1-4e48-8911-d53b9a0a4dac",
            "repo_id": "test:workers",
            "base_sha": self.baseline,
            "baseline_sha": self.baseline,
            "caller_root": str(self.caller),
            "task1_checkout": str(self.first),
            "task2_checkout": str(self.second),
            "workflow_binary_sha256": "3" * 64,
            "plan_sha256": "4" * 64,
            "task1_recipe_sha256": "5" * 64,
            "integrated_recipe_sha256": "6" * 64,
            "task1_case_ids": ["test_recovers"],
            "protected_blobs": {
                "proof.py": {"mode": "100644", "oid": _git_index(self.first, "rev-parse", "HEAD:proof.py")},
            },
            "edit_paths": EDIT_PATHS,
            "edit_anchors": {"task1": "    return None", "task2": "    return None"},
        }

    def test_approval_pins_git_modes_and_exact_clean_worktrees(self):
        manifest = self.root / "runtime.json"
        manifest.write_bytes(b"{}")
        draft = self.approval_draft()
        policy = {"allow": ["workflow::start"], "model": "bike-local", "provider": "scripted"}
        approval = prepare_approval(draft, policy, manifest)
        self.assertEqual(approval["baseline_sha"], self.baseline)
        self.assertEqual(approval["task2_checkout"], str(self.second))
        hosted = bike_hosted_destination({
            "repository": "example/workers", "repo_id": draft["repo_id"], "head_owner": "example",
            "base_ref": "refs/heads/scooter", "base_sha": self.baseline,
        })
        manifest.write_text(json.dumps({"hosted_publication": hosted}))
        self.assertEqual(prepare_approval(draft, policy, manifest)["hosted_publication"], hosted)
        manifest.write_text(json.dumps({"hosted_publication": hosted | {"repo_id": "different"}}))
        with self.assertRaisesRegex(Blocked, "hosted publication differs"):
            prepare_approval(draft, policy, manifest)
        manifest.write_bytes(b"{}")
        (self.second / "unexpected").write_text("untracked")
        with self.assertRaisesRegex(ValueError, "unqualified"):
            prepare_approval(draft, policy, manifest)

    def test_launch_checks_each_author_gate_before_installing_the_binding(self):
        manifest = self.root / "runtime.json"
        manifest.write_bytes(b"{}")
        draft = self.approval_draft()
        approval_id = draft["approval_id"]
        policy = {"allow": ["workflow::start"], "model": "bike-local", "provider": "scripted"}
        approval = prepare_approval(draft, policy, manifest)
        approval_sha = self.store.install_approval(approval)
        native = Native("/iii", "ws://127.0.0.1:49134")
        controller = BikeController(native, self.store, approval_id, manifest)
        run_id = "r_" + "a" * 32
        binding = bound_run(controller.approval, approval_sha, run_id)
        self.store.seal(f"launches/{approval_id}.hold.json", {"turn_id": "opening"})

        claim_path = f"claims/{approval_id}.json"
        binding_path = f"runs/{run_id}/binding.json"

        def check_gate(tools, session):
            self.assertEqual(tools, AUTHOR_TOOLS)
            self.assertIsNone(self.store.observe(claim_path))
            self.assertIsNone(self.store.observe(binding_path))
            if session == binding["sessions"]["task2"]:
                raise Blocked("Approval Gate must hold coder::update-file")

        with (
            patch.object(controller, "_find_run", return_value=run_id),
            patch("bike._check_mount"),
            patch.object(native, "require_manual_gate", side_effect=check_gate) as gate,
        ):
            with self.assertRaisesRegex(Blocked, "Approval Gate must hold coder::update-file"):
                controller.launch(123)
            self.assertIsNone(self.store.observe(claim_path))
            self.assertIsNone(self.store.observe(binding_path))
            self.assertEqual(
                [call.args for call in gate.call_args_list],
                [(AUTHOR_TOOLS, binding["sessions"][uid]) for uid in EDIT_PATHS],
            )
            gate.side_effect = None
            self.assertEqual(controller.launch(123), binding)
            self.assertEqual(self.store.observe(binding_path)[0], binding)


class BikeSuiteEvidenceTests(unittest.TestCase):
    def test_integrated_verify_cli_uses_exact_utf8_receipt_bytes(self):
        approval = {
            "approval_id": "approval", "repo_id": "réservations", "baseline_sha": "a" * 40,
            "protected_blobs": {}, "task1_case_ids": ["recovery"], "task1_recipe_sha256": "b" * 64,
        }
        binding = {key: approval[key] for key in ("approval_id", "repo_id")}
        binding.update(approval_sha256=digest(approval), run_id="run")
        commit = "c" * 40
        receipt = {
            "attempt_id": "d" * 32, "task1_commit": commit, "head_before": commit, "head_after": commit,
            "binding": binding, "stage": "task1", "outcome": "verified", "parent_sha": approval["baseline_sha"],
            "case_ids": approval["task1_case_ids"], "recipe_sha256": approval["task1_recipe_sha256"],
            "protected_blobs": {}, "task1_output_sha256": "e" * 64,
        }
        original = json.dumps(receipt, ensure_ascii=False, indent=2) + "\n"
        selected = {
            "attempt_id": receipt["attempt_id"],
            "task1_commit": commit,
            "receipt_sha256": sha256(original.encode("utf-8")).hexdigest(),
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            source = root / "source"
            source.mkdir()
            write_private(root / "approval", {"snapshot": approval, "snapshot_sha256": digest(approval)})
            # An invalid candidate stops checkout staging immediately after the receipt gate.
            args = [
                "verify", "--approval", str(root / "approval"), "--inputs", str(root / "inputs"),
                "--source", str(source), "--spool", str(root / "spool"), "--candidate", "invalid",
            ]
            for text, expected in [
                (original, "invalid Bike Git pins"),
                (original.rstrip(), "detached from the selected Task 1 receipt"),
            ]:
                with self.subTest(expected=expected):
                    write_private(root / "inputs", {
                        "stage": "integrated", "binding": binding,
                        "selected_task1": selected, "task1_receipt_bytes": text,
                    })
                    with redirect_stdout(StringIO()) as output:
                        self.assertEqual(scooter_cli(args), 1)
                    self.assertIn(expected, json.loads(output.getvalue())["reason"])

    def test_hosted_publication_requires_the_frozen_destination_and_adapter(self):
        target = {
            "repository": "example/workers", "repo_id": "1234", "head_owner": "example",
            "base_ref": "refs/heads/scooter", "base_sha": "a" * 40,
        }
        frozen = bike_hosted_destination(target)
        for pin in ({}, *(frozen | {key: "changed"} for key in frozen)):
            with self.subTest(pin=pin), self.assertRaisesRegex(ValueError, "hosted destination or adapter"):
                _bike_selected_integrated(target, {"hosted_publication": pin})

    def test_only_each_named_executed_case_can_authorize_proof(self):
        check = {"cases": ["test_original", "test_absent"]}
        original = "test_original (test_bike_booking.BookingRecoveryTests.test_original) ... ok"
        absent = "test_absent (test_bike_booking.BookingRecoveryTests.test_absent) ... ok"
        summary = "Ran 2 tests in 0.003s"
        failure = absent.replace("... ok", "... FAIL")
        skipped = absent.replace("... ok", "... skipped 'fixture unavailable'")
        scenarios = (
            ([original, absent, summary, "OK"], 0, "passed"),
            ([original, failure, summary, "FAILED (failures=1)"], 1, "failed"),
            ([original, skipped, summary, "OK (skipped=1)"], 0, "unavailable"),
            ([original, original, summary, "OK"], 0, "unavailable"),
            (["Ran 0 tests in 0.003s", "OK"], 0, "unavailable"),
            ([original, absent, summary, "OK"], 124, "unavailable"),
        )
        for lines, code, expected in scenarios:
            with self.subTest(lines=lines, code=code):
                status, _ = _bike_suite_status(check, "\n".join(lines), code)
                self.assertEqual(status, expected)


if __name__ == "__main__":
    unittest.main()
