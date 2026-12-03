import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bike_core import (  # noqa: E402
    AUTHOR_TOOLS,
    EDIT_PATHS,
    bound_run,
    build_bike_start,
    freeze_approval,
    graph_projection,
    proposed_edit,
)
from scooter_core import digest  # noqa: E402


class BikeGraphTests(unittest.TestCase):
    def setUp(self):
        self.policy = {"allow": ["workflow::start"], "model": "bike-local", "provider": "scripted"}
        self.approval = {
            "version": 1,
            "approval_id": "f8210129-e8c1-4e48-8911-d53b9a0a4dac",
            "repo_id": "test:workers",
            "base_sha": "1" * 40,
            "baseline_sha": "2" * 40,
            "caller_root": "/caller",
            "task1_checkout": "/caller/task1",
            "task2_checkout": "/caller/task2",
            "workflow_binary_sha256": "3" * 64,
            "plan_sha256": "4" * 64,
            "runtime_manifest_sha256": "5" * 64,
            "task1_recipe_sha256": "6" * 64,
            "integrated_recipe_sha256": "7" * 64,
            "task1_case_ids": ["test_recovers"],
            "protected_blobs": {"test.py": {"mode": "100644", "oid": "8" * 40}},
            "edit_paths": EDIT_PATHS,
            "edit_anchors": {"task1": "    return None", "task2": "    return None"},
        }
        fields = ("repo_id", "baseline_sha", "caller_root", "task1_checkout", "task2_checkout")
        self.checkout = {field: self.approval[field] for field in fields} | {"clean": True}

    def test_freezes_the_exact_native_graph_and_inputs(self):
        approval = freeze_approval(self.approval, self.checkout, self.policy)
        request = build_bike_start(approval, self.checkout, self.policy)
        self.assertEqual(graph_projection(request), approval["graph"])
        self.assertEqual(digest(approval["graph"]), approval["graph_sha256"])
        self.assertEqual(freeze_approval(approval, self.checkout, self.policy), approval)
        self.assertEqual(
            request["required_checkpoint"],
            {
                "version": 1,
                "approval_id": approval["approval_id"],
                "source": "task1",
                "proof": "proof",
                "consumer": "task2",
            },
        )
        self.assertEqual(request["nodes"]["proof"]["reads"], "task1")
        self.assertEqual(request["nodes"]["task2"]["reads"], ["task1", "proof"])
        self.assertIn("return recover_booking(database, member, slot)", request["nodes"]["task2"]["task"])
        self.assertEqual(request["nodes"]["proof"]["functions"], [])
        for uid in ("task1", "task2"):
            self.assertEqual(request["nodes"][uid]["functions"], list(AUTHOR_TOOLS))

    def test_preserves_previously_frozen_member_instructions(self):
        approval = freeze_approval(self.approval, self.checkout, self.policy)
        graph = approval["graph"]
        task = graph["nodes"]["task2"]
        task["task"] = task["task"].split(" Use these two indented lines", 1)[0]
        approval["graph_sha256"] = digest(graph)
        self.assertEqual(freeze_approval(approval, self.checkout, self.policy), approval)

    def test_detects_graph_changes_and_broadened_permissions(self):
        frozen = freeze_approval(self.approval, self.checkout, self.policy)
        for approval, policy in (
            (frozen | {"graph": frozen["graph"] | {"output": "task1"}}, self.policy),
            (frozen, self.policy | {"allow": ["workflow::start", "workflow-result::submit"]}),
        ):
            with self.subTest(approval=approval, policy=policy), self.assertRaises(ValueError):
                freeze_approval(approval, self.checkout, policy)

    def test_refuses_an_unqualified_or_overlapping_checkout(self):
        with self.assertRaisesRegex(ValueError, "unqualified"):
            freeze_approval(self.approval, self.checkout | {"clean": False}, self.policy)
        changed = {"task2_checkout": "/caller/task1/nested"}
        with self.assertRaisesRegex(ValueError, "disjoint"):
            freeze_approval(self.approval | changed, self.checkout | changed, self.policy)

    def test_binding_matches_deterministic_native_identities(self):
        approval = freeze_approval(self.approval, self.checkout, self.policy)
        run_id = "r_" + "a" * 32
        binding = bound_run(approval, "b" * 64, run_id)
        self.assertEqual(binding["caller_session_id"], f"bike-{approval['approval_id']}")
        self.assertEqual(binding["idempotency_key"], approval["idempotency_key"])
        self.assertEqual(binding["sessions"], {uid: f"wf_{run_id}_{uid}@r0" for uid in ("task1", "proof", "task2")})
        with self.assertRaisesRegex(ValueError, "invalid native run"):
            bound_run(approval, "b" * 64, "../other-run")


class BikeEditTests(unittest.TestCase):
    def test_replacement_expands_one_frozen_stub_line(self):
        source = b"def read_booking():\n    return None\n\n# preserve\n"
        relative = EDIT_PATHS["task1"]
        op = {"op": "update_lines", "from_line": 2, "to_line": 2, "content": "    booking = 1\n    return booking\n"}
        args = {"files": [{"path": relative, "ops": [op]}]}
        self.assertEqual(
            proposed_edit(source, args, relative, "    return None"),
            b"def read_booking():\n    booking = 1\n    return booking\n\n# preserve\n",
        )

    def test_rejects_foreign_paths_multiple_lines_and_wrong_anchor(self):
        source = b"def read_booking():\n    return None\n"
        relative = EDIT_PATHS["task1"]
        operation = {"op": "update_lines", "from_line": 2, "to_line": 2, "content": "    return 1"}
        for current, target, op in (
            (source, EDIT_PATHS["task2"], operation),
            (source, relative, operation | {"from_line": 1}),
            (source, relative, operation | {"content": "    return 1\nimport os"}),
            (source + b"    return None\n", relative, operation),
        ):
            with self.subTest(target=target, op=op), self.assertRaises(ValueError):
                proposed_edit(current, {"files": [{"path": target, "ops": [op]}]}, relative, "    return None")


if __name__ == "__main__":
    unittest.main()
