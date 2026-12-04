import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scooter_core import (  # noqa: E402
    build_start,
    canonical_bytes,
    digest,
    launch_claim_key,
    match_run,
    next_launch_action,
    publication_blocker,
    scoped_source_operation,
)

BASE = "a" * 40
HEAD = "b" * 40
OTHER = "c" * 40
APPROVAL = "d" * 64
PROOF = "e" * 64
BUNDLE = "f" * 64
ROOT = "/scratch/approved-checkout"
POLICY = {
    "model": "drvr-qwen35-9b",
    "provider": "llamacpp",
    "allow": ["workflow::start", "kanban::ticket::get", "coder::read-file", "coder::update-file"],
}
CHECKOUT = {
    "repo_id": "124",
    "task_key": "CHECK-8",
    "base_sha": BASE,
    "root": ROOT,
    "clean": True,
}


def snapshot(**changes):
    draft = {
        "status": "ready",
        "base_sha": BASE,
        "work_files": ["src/pr.rs"],
        "protected_files": ["tests/pr.rs"],
        "acceptance": [
            {"id": "exact", "text": "Report the exact head SHA.", "verification_ids": ["pr-view"]},
        ],
        "verification": [
            {
                "id": "pr-view",
                "function_id": "shell::exec",
                "arguments": {"command": "cargo", "args": ["test"], "timeout_ms": 5000},
            },
        ],
        "evidence": [
            {"path": "src/pr.rs", "line_from": 1, "line_to": 2, "claim": "PR handler"},
        ],
        "open_questions": [],
        "material_comments": [{"id": "a", "body": "Keep café Unicode."}],
    }
    draft.update(changes)
    return {
        **draft,
        "approved_card": "CHECK-8",
        "description_sha256": "1" * 64,
        "draft_sha256": digest(draft),
    }


class StartRequestTests(unittest.TestCase):
    def test_keeps_original_canonical_input_and_builds_one_restricted_node(self):
        approved = snapshot()
        graph = build_start(approved, digest(approved), CHECKOUT, POLICY)
        self.assertEqual(canonical_bytes(graph["input"]), canonical_bytes(approved))
        self.assertIn("café".encode(), canonical_bytes(graph["input"]))
        self.assertEqual(graph["output"], "repair")
        self.assertEqual(graph["max_concurrency"], 1)
        self.assertEqual(list(graph["nodes"]), ["repair"])
        node = graph["nodes"]["repair"]
        self.assertEqual(node["filesystem_root"], ROOT)
        self.assertEqual(node["retries"], 0)
        self.assertEqual(node["phase"], "implement")
        self.assertEqual(node["model"], POLICY["model"])
        self.assertEqual(node["functions"]["allow"], POLICY["allow"][1:])
        self.assertLess(node["task"].index("kanban::ticket::get"), node["task"].index("coder::read-file"))
        self.assertLess(node["task"].index("coder::read-file"), node["task"].index("coder::update-file"))
        self.assertNotIn("shell::exec", node["task"])
        self.assertEqual(
            graph["idempotency_key"],
            launch_claim_key("124", "CHECK-8", BASE, digest(approved)),
        )

    def test_rejects_drift_in_snapshot_checkout_or_policy(self):
        approved = snapshot()
        server_added_proof = {**approved, "acceptance": []}
        for bad, supplied_digest, checkout, policy, message in (
            (approved, APPROVAL, CHECKOUT, POLICY, "snapshot digest"),
            (server_added_proof, digest(server_added_proof), CHECKOUT, POLICY, "draft digest"),
            (approved, digest(approved), {**CHECKOUT, "clean": False}, POLICY, "clean"),
            (approved, digest(approved), {**CHECKOUT, "base_sha": HEAD}, POLICY, "base"),
            (approved, digest(approved), {**CHECKOUT, "task_key": "OTHER-8"}, POLICY, "card"),
            (approved, digest(approved), {**CHECKOUT, "root": "/scratch/../wrong"}, POLICY, "root"),
            (approved, digest(approved), CHECKOUT, {**POLICY, "allow": ["shell::exec"]}, "policy"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                build_start(bad, supplied_digest, checkout, policy)

    def test_rejects_unready_draft_scopes_and_proof_reference_drift(self):
        invalid = [
            ({"status": "needs_input"}, "ready"),
            ({"open_questions": ["Which file?"]}, "ready"),
            ({"work_files": ["../pr.rs"]}, "path"),
            ({"work_files": [".git/config"]}, "path"),
            ({"work_files": ["src/../pr.rs"]}, "path"),
            ({"protected_files": ["src/pr.rs"]}, "disjoint"),
            ({"protected_files": ["src"]}, "disjoint"),
            ({"acceptance": [{"id": "wrong", "text": "wrong", "verification_ids": ["none"]}]}, "verification"),
            (
                {
                    "verification": [
                        {
                            "id": "pr-view",
                            "function_id": "shell::exec",
                            "arguments": {
                                "command": "cargo",
                                "args": ["test"],
                                "timeout_ms": 5000,
                                "cwd": "/wrong",
                            },
                        }
                    ]
                },
                "arguments",
            ),
        ]
        for changes, message in invalid:
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, message):
                bad = snapshot(**changes)
                build_start(bad, digest(bad), CHECKOUT, POLICY)


class LaunchDecisionTests(unittest.TestCase):
    def setUp(self):
        self.claim = {"phase": "claimed", "root": ROOT, "approval_digest": APPROVAL}
        self.bound = {
            **self.claim,
            "phase": "bound",
            "caller_session_id": "observed-caller",
            "held_call_id": "observed-hold",
            "request_digest": PROOF,
        }
        self.observed = {
            "root": ROOT,
            "approval_digest": APPROVAL,
            "won_claim": True,
            "owns_lock": True,
            "checkpoint_matches": True,
            "prior_revision_clear": True,
            "held_call_matches": True,
        }

    def test_claim_key_excludes_observed_identity_and_differs_on_reapproval(self):
        source = ("124", "CHECK-8", BASE, APPROVAL)
        key_for_caller = {
            (caller, root): launch_claim_key(*source) for caller, root in (("a", ROOT), ("b", "/scratch/other"))
        }
        self.assertEqual(len(set(key_for_caller.values())), 1)
        self.assertNotEqual(launch_claim_key(*source), launch_claim_key(*source[:-1], PROOF))
        self.assertNotEqual(launch_claim_key(*source), launch_claim_key(*source[:2], HEAD, APPROVAL))

    def test_only_live_owner_can_send_or_release_after_durability_and_revision_gate(self):
        self.assertEqual(next_launch_action(self.claim, self.observed), "send")
        self.assertEqual(next_launch_action(self.bound, self.observed), "release")
        for field in ("won_claim", "owns_lock"):
            with self.subTest(field=field):
                self.assertEqual(next_launch_action(self.claim, {**self.observed, field: False}), "reconcile")
                self.assertEqual(next_launch_action(self.bound, {**self.observed, field: False}), "reconcile")
        for field in ("checkpoint_matches", "prior_revision_clear"):
            with self.subTest(field=field):
                self.assertEqual(next_launch_action(self.claim, {**self.observed, field: False}), "blocked")
                self.assertEqual(next_launch_action(self.bound, {**self.observed, field: False}), "blocked")
        self.assertEqual(next_launch_action(self.bound, {**self.observed, "held_call_matches": False}), "blocked")

    def test_unknown_release_is_reconciliation_only_and_identity_drift_blocks(self):
        attempted = {**self.bound, "phase": "release_attempted"}
        self.assertEqual(next_launch_action(attempted, self.observed), "reconcile")
        self.assertEqual(next_launch_action(self.bound, {**self.observed, "approval_digest": PROOF}), "blocked")
        self.assertEqual(next_launch_action(self.bound, {**self.observed, "root": "/scratch/other"}), "blocked")

    def test_reapproval_cannot_launch_until_prior_revision_is_reconciled(self):
        revised_claim = {**self.claim, "approval_digest": PROOF}
        revised = {**self.observed, "approval_digest": PROOF, "prior_revision_clear": False}
        self.assertEqual(next_launch_action(revised_claim, revised), "blocked")
        self.assertEqual(next_launch_action(revised_claim, {**revised, "prior_revision_clear": True}), "send")

    def test_run_lookup_requires_unique_exact_original_identity(self):
        locator = {
            "caller_session_id": "observed-caller",
            "approval_digest": APPROVAL,
            "root": ROOT,
            "base_sha": BASE,
        }
        expected = {**locator, "run_id": "wf-original"}
        different_digest = {**expected, "approval_digest": PROOF}
        different_caller = {**expected, "caller_session_id": "different"}
        self.assertEqual(match_run(locator, [different_digest, different_caller, expected]), "wf-original")
        with self.assertRaisesRegex(ValueError, "no matching"):
            match_run(locator, [different_digest, different_caller])
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            match_run(locator, [expected, {**expected, "run_id": "wf-second"}])
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            match_run({**locator, "run_id": "wf-original"}, [expected, {**expected, "run_id": "wf-second"}])
        with self.assertRaisesRegex(ValueError, "no matching"):
            match_run({**locator, "run_id": "wf-other"}, [expected])


class SourceOperationTests(unittest.TestCase):
    def test_bounded_literal_edit_preserves_the_existing_declaration(self):
        source = b'pub const FIELDS: &str = "first,next";\n'
        operation = {"op": "replace", "pattern": "first,next", "replacement": "first,added,next", "expect_matches": 1}
        self.assertTrue(scoped_source_operation(operation, source))
        self.assertFalse(scoped_source_operation(operation, source + source))
        self.assertFalse(scoped_source_operation(operation | {"pattern": "first.*"}, source))
        self.assertFalse(scoped_source_operation(operation | {"expect_matches": 2}, source))


class PublicationDecisionTests(unittest.TestCase):
    def setUp(self):
        self.target = {
            "attempt_id": "attempt-selected",
            "repo_id": "124",
            "base_ref": "refs/heads/main",
            "base_sha": BASE,
            "candidate_sha": HEAD,
            "head_owner": "operator",
            "head_ref": f"refs/heads/scooter/publish/{HEAD}",
            "approval_digest": APPROVAL,
            "proof_digest": PROOF,
        }
        self.proof = {
            "attempt_id": self.target["attempt_id"],
            "repo_id": self.target["repo_id"],
            "candidate_sha": HEAD,
            "approval_digest": APPROVAL,
            "proof_digest": PROOF,
            "status": "verified",
            "verified_start_sha": HEAD,
            "verified_end_sha": HEAD,
            "bundle_sha256": BUNDLE,
            "checks": [{"id": "pr-view", "status": "passed"}],
        }
        self.observed = {
            "repo_id": "124",
            "base_ref": "refs/heads/main",
            "base_sha": BASE,
            "head_owner": "operator",
            "head_ref": self.target["head_ref"],
            "authorization_confirmed": True,
            "update_protected": True,
            "deletion_protected": True,
            "publisher_bypass": False,
            "receipt_matches": True,
            "bundle_sha256": BUNDLE,
            "imported_sha": HEAD,
            "ref_sha": None,
            "draft": None,
        }

    def test_selected_blocked_attempt_and_same_sha_prior_green_both_block(self):
        blocked = {**self.proof, "status": "unavailable", "checks": []}
        prior = {**self.proof, "attempt_id": "attempt-prior"}
        for stage in ("ref", "draft", "readback"):
            with self.subTest(stage=stage):
                self.assertIn("verified", publication_blocker(stage, self.target, blocked, self.observed))
                self.assertIn("attempt_id", publication_blocker(stage, self.target, prior, self.observed))

    def test_rejects_unproven_authenticity_protection_and_candidate(self):
        for field, wrong in (
            ("authorization_confirmed", False),
            ("receipt_matches", False),
            ("update_protected", False),
            ("deletion_protected", False),
            ("publisher_bypass", True),
            ("bundle_sha256", PROOF),
            ("imported_sha", OTHER),
            ("base_sha", OTHER),
            ("repo_id", "991"),
        ):
            with self.subTest(field=field):
                self.assertIsNotNone(
                    publication_blocker(
                        "ref",
                        self.target,
                        self.proof,
                        {
                            **self.observed,
                            field: wrong,
                        },
                    )
                )
        for field, wrong in (("verified_end_sha", OTHER), ("checks", []), ("proof_digest", APPROVAL)):
            with self.subTest(field=field):
                self.assertIsNotNone(
                    publication_blocker("ref", self.target, {**self.proof, field: wrong}, self.observed)
                )

    def test_each_stage_requires_the_observed_exact_ref_and_draft_identity(self):
        self.assertIsNone(publication_blocker("ref", self.target, self.proof, self.observed))
        self.assertIsNotNone(publication_blocker("draft", self.target, self.proof, self.observed))
        unknown_ref = {field: value for field, value in self.observed.items() if field != "ref_sha"}
        self.assertIsNotNone(publication_blocker("ref", self.target, self.proof, unknown_ref))
        unknown_draft = {field: value for field, value in self.observed.items() if field != "draft"}
        self.assertIsNotNone(publication_blocker("ref", self.target, self.proof, unknown_draft))
        installed = {**self.observed, "ref_sha": HEAD}
        self.assertIsNone(publication_blocker("draft", self.target, self.proof, installed))
        self.assertIsNotNone(publication_blocker("ref", self.target, self.proof, installed))
        draft = {
            "repo_id": "124",
            "base_ref": "refs/heads/main",
            "base_sha": BASE,
            "head_owner": "operator",
            "head_ref": self.target["head_ref"],
            "head_sha": HEAD,
            "is_draft": True,
            "state": "open",
        }
        self.assertIsNone(publication_blocker("readback", self.target, self.proof, {**installed, "draft": draft}))
        for field, wrong in (("head_sha", OTHER), ("state", "closed"), ("is_draft", False)):
            with self.subTest(field=field):
                self.assertIsNotNone(
                    publication_blocker(
                        "readback",
                        self.target,
                        self.proof,
                        {
                            **installed,
                            "draft": {**draft, field: wrong},
                        },
                    )
                )


if __name__ == "__main__":
    unittest.main()
