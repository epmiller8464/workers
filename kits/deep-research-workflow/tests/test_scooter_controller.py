import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scooter import (
    APPROVALS,
    CALLER_FUNCTIONS,
    CHILD_FUNCTIONS,
    LAUNCHES,
    Blocked,
    LaunchController,
    Native,
    read_private,
    write_private,
)
from scooter_core import digest


class GateTests(unittest.TestCase):
    def setUp(self):
        self.native = Native("/iii", "ws://127.0.0.1:49134")
        self.rules = []
        self.verdicts = {}
        self.settings = {"mode": "manual", "always_allow": [], "approved_always": []}
        self.native.call = Mock(side_effect=self.reply)

    def reply(self, function, args):
        if function == "approval::get-settings":
            return {"source": "defaults", "settings": self.settings}
        if function == "approval-gate::configuration-id":
            return {"id": "runner-gate"}
        if function == "configuration::get":
            self.assertEqual(args, {"id": "runner-gate"})
            return {"value": {"rules": self.rules}}
        self.assertEqual(function, "approval::evaluate")
        self.assertEqual(args["namespace"], "default")
        return {"verdict": self.verdicts.get(args["function_id"], "needs_approval")}

    def test_requires_live_hold_for_every_caller_capability(self):
        for capability in CALLER_FUNCTIONS:
            with self.subTest(capability=capability):
                self.verdicts = {capability: "allow"}
                with self.assertRaisesRegex(Blocked, capability):
                    self.native.require_manual_gate(CALLER_FUNCTIONS)
        self.verdicts.clear()
        self.native.require_manual_gate(CALLER_FUNCTIONS)

    def test_conditional_allow_cannot_be_qualified_by_an_empty_payload_probe(self):
        rule = {"action": "allow", "function": "default/coder::*", "args": {"path": {"equals": "notes"}}}
        self.rules = [rule]
        with self.assertRaisesRegex(Blocked, "conditional"):
            self.native.require_manual_gate(CHILD_FUNCTIONS)
        self.rules = [rule | {"modes": ["auto"]}, rule | {"function": "other/coder::*"}]
        self.native.require_manual_gate(CHILD_FUNCTIONS)

    def test_dispatch_checks_gate_before_creating_a_claim_or_sending(self):
        with tempfile.TemporaryDirectory() as temporary:
            controller = Mock(spec=LaunchController)
            controller.checkpoint = Mock(directory=Path(temporary))
            controller.snapshot = {"base_sha": "base"}
            controller.digest = "approval"
            controller.claim_key = "claim"
            controller.approval = {"repo_id": "repo", "task_key": "task"}
            controller.root = Path(temporary)
            controller.policy = {}
            controller.native = self.native
            self.native.get = Mock(return_value=None)
            self.verdicts = {"coder::update-file": "allow"}
            with patch("scooter.build_start"), self.assertRaisesRegex(Blocked, "must hold"):
                LaunchController.dispatch(controller)
            controller.register_approval.assert_not_called()
            self.assertNotIn("harness::send", [call.args[0] for call in self.native.call.call_args_list])


class ControllerTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.control = self.root / "control"
        self.control.mkdir(mode=0o700)
        state = self.root / "state"
        state.mkdir(mode=0o700)
        checkout = self.root / "checkout"
        checkout.mkdir()
        self.native = Mock(spec=Native)
        self.snapshot = {
            "base_sha": "1" * 40,
            "approved_card": "A-1",
            "work_files": ["file"],
            "material_comments": [],
            "description_sha256": hashlib.sha256(b"description").hexdigest(),
        }
        self.approval = {
            "repo_id": "repo",
            "task_key": "A-1",
            "snapshot": self.snapshot,
            "snapshot_sha256": digest(self.snapshot),
        }
        self.controller = LaunchController(
            self.native,
            Mock(directory=state),
            {"control_dir": str(self.control), "worktree": str(checkout), "caller_policy": {}},
            self.approval,
        )
        records = {
            (APPROVALS, self.controller.approval_key): self.approval,
            (APPROVALS, self.controller.current_key): self.controller.digest,
            (LAUNCHES, self.controller.claim_key): {"root": str(checkout)},
            ("workflow_run", "run"): {"nodes": {"repair": {"turn_id": "turn"}}},
            ("workflow_def", "run"): {
                "nodes": {
                    "repair": {
                        "agent": {
                            "filesystem_root": str(checkout),
                            "functions": {"allow": sorted(CHILD_FUNCTIONS)},
                        }
                    }
                }
            },
        }
        self.native.get.side_effect = lambda scope, key: records[(scope, key)]
        self.native.transcript.return_value = [
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "<workflow_input>" + json.dumps(self.snapshot) + "</workflow_input>",
                    }
                ],
            }
        ]
        self.card = {"key": "A-1", "description": "description", "comments": []}
        self.native.call.side_effect = lambda function, _: {
            "workflow::status": {"status": "running", "node_details": {"repair": {"session_id": "child"}}},
            "kanban::ticket::get": self.card,
        }[function]
        self.native.pending.return_value = {
            "function_call_id": "first",
            "function_id": "kanban::ticket::get",
            "turn_id": "turn",
        }
        self.native.arguments.return_value = {"id": "A-1"}
        self.controller.locate = Mock(return_value="run")
        self.controller.check_checkout = Mock()

    def test_advance_releases_only_the_inspected_call(self):
        observation = self.controller.resume()
        self.assertEqual(observation["arguments"], {"id": "A-1"})
        self.native.resolve.assert_not_called()
        token = observation["advance_token"]
        result = self.controller.resume(token)
        self.assertEqual(result["resolved_call"], "first")
        self.native.resolve.reset_mock()
        self.native.pending.return_value = self.native.pending.return_value | {
            "function_call_id": "second",
            "function_id": "coder::update-file",
        }
        with self.assertRaisesRegex(Blocked, "inspected call"):
            self.controller.resume(token)
        self.native.resolve.assert_not_called()
        self.assertEqual(list(self.control.iterdir()), [])

    def test_changed_arguments_or_disappeared_hold_invalidate_inspection(self):
        token = self.controller.resume()["advance_token"]
        self.native.arguments.return_value = {"id": "A-2"}
        with self.assertRaisesRegex(Blocked, "inspected call"):
            self.controller.resume(token)
        self.native.pending.return_value = None
        with self.assertRaisesRegex(Blocked, "no longer pending"):
            self.controller.resume(token)
        self.native.resolve.assert_not_called()

    def test_material_comment_contents_and_reviewed_comment_inventory(self):
        material = {"id": "1", "body": "requirement"}
        self.snapshot["material_comments"] = [material]
        self.card["comments"] = [{"id": "2", "body": "acknowledged"}, material]
        self.controller.check_card()
        self.snapshot["reviewed_comment_ids"] = ["1", "2"]
        self.controller.check_card()
        self.card["comments"].append({"id": "3", "body": "new feedback"})
        with self.assertRaisesRegex(Blocked, "added or removed"):
            self.controller.check_card()
        self.card["comments"] = [material | {"body": "changed"}]
        with self.assertRaisesRegex(Blocked, "material comments drifted"):
            self.controller.check_card()
        self.card["comments"] = []
        with self.assertRaisesRegex(Blocked, "material comments drifted"):
            self.controller.check_card()

    def test_reconciliation_preserves_first_observed_edit_digest(self):
        source = self.controller.root / "file"
        source.write_bytes(b"child edit")
        path = self.control / "edit.json"
        request = {"path": "file"}
        self.native.arguments.return_value = request
        edit = {
            "status": "attempted",
            "child_session_id": "child",
            "run_id": "run",
            "turn_id": "turn",
            "call_id": "edit",
            "request_digest": digest(request),
            "path": "file",
            "before_sha256": hashlib.sha256(b"base").hexdigest(),
            "before_mode": source.stat().st_mode & 0o777,
        }
        write_private(path, edit)
        result = {"results": [{"path": str(source), "applied": 1, "success": True}]}
        messages = [
            {
                "role": "function_result",
                "function_call_id": "edit",
                "function_id": "coder::update-file",
                "is_error": False,
                "content": [{"type": "text", "text": json.dumps(result)}],
            }
        ]
        with patch("scooter.git", return_value=" M file\0"):

            def reconcile():
                return self.controller.reconcile_edit(path, messages, "run", "child", "turn")

            self.assertEqual(reconcile()["status"], "edit_observed")
            receipt = read_private(path)
            self.assertEqual(receipt["after_sha256"], hashlib.sha256(b"child edit").hexdigest())
            self.assertEqual(reconcile()["edit"], receipt)
            for different in (b"manual edit", b"base"):
                source.write_bytes(different)
                self.assertEqual(reconcile()["status"], "edit_quarantined")
                self.assertEqual(read_private(path), receipt)
