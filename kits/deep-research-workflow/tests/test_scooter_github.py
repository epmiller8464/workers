"""Exercise the GitHub REST boundary used for an exact-head draft."""

import sys
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scooter import _artifact_dir  # noqa: E402
from scooter_github import GitHubDraftSink  # noqa: E402


class HostedDraftTests(unittest.TestCase):
    def setUp(self):
        self.repo = {"id": 1234, "full_name": "example/workers", "owner": {"login": "example"}}
        self.target = {
            "repository": "example/workers",
            "repo_id": "1234",
            "head_owner": "example",
            "head_ref": "refs/heads/publish/test",
            "base_ref": "refs/heads/prep",
            "ruleset_id": 42,
            "title": "Test draft",
            "body": "Reviewed body",
        }
        boundary = patch("scooter_github.github_api", return_value=self.repo)
        self.api = boundary.start()
        self.addCleanup(boundary.stop)
        self.sink = GitHubDraftSink(self.target, Path("/tmp"))
        self.rule = {
            "id": 42,
            "target": "branch",
            "enforcement": "active",
            "source": "example/workers",
            "bypass_actors": [],
            "conditions": {"ref_name": {"include": [self.target["head_ref"]], "exclude": []}},
        }
        self.active = [{"type": kind, "ruleset_id": 42} for kind in ("update", "deletion")]
        self.pr = {
            "number": 5,
            "html_url": "https://github.com/example/workers/pull/5",
            "state": "open",
            "draft": True,
            "head": {"repo": self.repo, "ref": "publish/test", "sha": "b" * 40},
            "base": {"repo": self.repo, "ref": "prep", "sha": "a" * 40},
        }

    def test_only_matching_enforced_rules_without_bypass_allow_publication(self):
        for active, rule, expected in (
            (self.active, self.rule, True),
            (self.active[:1], self.rule, False),
            (self.active, self.rule | {"bypass_actors": [{"actor_type": "RepositoryRole"}]}, False),
            (self.active, self.rule | {"enforcement": "disabled"}, False),
        ):
            with self.subTest(active=active, rule=rule):
                self.api.side_effect = [active, rule]
                self.assertIs(self.sink.protection(), expected)

    def test_matches_across_all_pages_then_reads_exact_pr(self):
        self.api.side_effect = [[[], [{"number": 5}]], self.pr]
        draft = self.sink.lookup_draft(self.target)
        self.assertEqual(draft["head_sha"], "b" * 40)
        self.assertEqual(draft["base_sha"], "a" * 40)
        self.assertTrue(draft["is_draft"])
        calls = self.api.call_args_list
        self.assertIn("state=all", calls[-2].args[0])
        self.assertTrue(calls[-2].kwargs["paginate"])
        self.assertEqual(calls[-1].args, ("repos/example/workers/pulls/5",))

    def test_ambiguous_matches_and_cross_fork_pr_are_rejected(self):
        self.api.side_effect = [[[{"number": 5}], [{"number": 9}]]]
        with self.assertRaisesRegex(ValueError, "conflicting pull requests"):
            self.sink.lookup_draft(self.target)
        other = self.pr["head"] | {"repo": self.repo | {"id": 7890}}
        self.api.side_effect = [[[{"number": 5}]], self.pr | {"head": other}]
        with self.assertRaisesRegex(ValueError, "repository or branch differs"):
            self.sink.lookup_draft(self.target)

    def test_create_requests_authorized_draft_in_fork(self):
        self.sink.create_draft(self.target)
        self.api.assert_called_with(
            "repos/example/workers/pulls",
            payload={
                "title": "Test draft",
                "body": "Reviewed body",
                "draft": True,
                "base": "prep",
                "head": "publish/test",
            },
        )

    def test_relative_publisher_reaches_the_authorized_push(self):
        with tempfile.TemporaryDirectory() as tmp, chdir(Path(tmp).resolve()):
            publisher = Path("publisher.git")
            publisher.mkdir(mode=0o700)
            target = self.target | {"candidate_sha": "b" * 40}
            sink = GitHubDraftSink(target, publisher)
            with patch.object(sink, "git") as git:
                sink.push_ref(_artifact_dir(publisher), target)
                git.assert_called_once_with(
                    "push", "--no-follow-tags", f"--force-with-lease={sink.head_ref}:",
                    sink.remote, f"{target['candidate_sha']}:{sink.head_ref}",
                )
                with self.assertRaisesRegex(ValueError, "publisher or publication branch changed"):
                    sink.push_ref(Path("other.git").absolute(), target)
                self.assertEqual(git.call_count, 1)
