"""GitHub transport for the trusted Scooter publisher."""

import json
import os
import re
import subprocess
from pathlib import Path
from urllib.parse import quote, urlencode


def github_api(endpoint, *, payload=None, paginate=False):
    args = ["gh", "api", "--hostname", "github.com", "--method", "GET" if payload is None else "POST"]
    if paginate:
        args.extend(["--paginate", "--slurp"])
    if payload is not None:
        args.extend(["--input", "-"])
    result = subprocess.run(
        [*args, endpoint],
        input=None if payload is None else json.dumps(payload),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if result.returncode:
        raise ValueError(f"GitHub API request failed: {result.stderr.strip()}")
    return json.loads(result.stdout)


class GitHubDraftSink:
    """Create a single branch and draft, with independent Git and REST observations."""

    def __init__(self, target, publisher):
        self.repository = target["repository"]
        if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+", self.repository):
            raise ValueError("expected a GitHub owner/repository name")
        owner, name = self.repository.split("/")
        if name in {".", ".."} or owner != target["head_owner"]:
            raise ValueError("repository must belong to the authorized head owner")
        self.ruleset_id = target["ruleset_id"]
        if type(self.ruleset_id) is not int or self.ruleset_id <= 0:
            raise ValueError("invalid GitHub ruleset ID")
        if not all(isinstance(target[k], str) and target[k].strip() for k in ("title", "body")):
            raise ValueError("authorized draft title and body are required")
        self.publisher = Path(publisher).absolute()
        self.api = f"repos/{self.repository}"
        self.remote = f"https://github.com/{self.repository}.git"
        self.drafts = f"https://api.github.com/{self.api}/pulls"
        self.head_ref = target["head_ref"]
        repo = github_api(self.api)
        self.repo_id = str(repo["id"])
        self.head_owner = repo["owner"]["login"]
        if (repo["full_name"], self.repo_id, self.head_owner) != (
            self.repository,
            target["repo_id"],
            target["head_owner"],
        ):
            raise ValueError("hosted repository identity differs from the authorization")

    def protection(self):
        branch = quote(self.head_ref.removeprefix("refs/heads/"), safe="")
        effective = github_api(f"{self.api}/rules/branches/{branch}")
        enforced = {r["type"] for r in effective if r["ruleset_id"] == self.ruleset_id}
        rule = github_api(f"{self.api}/rulesets/{self.ruleset_id}")
        return (
            {"update", "deletion"} <= enforced
            and rule["id"] == self.ruleset_id
            and rule["source"] == self.repository
            and rule["target"] == "branch"
            and rule["enforcement"] == "active"
            and rule.get("bypass_actors") == []
            and rule["conditions"]["ref_name"] == {"include": [self.head_ref], "exclude": []}
        )

    def git(self, *args):
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env.update(
            GIT_CONFIG_NOSYSTEM="1",
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_ALLOW_PROTOCOL="https",
            GIT_TERMINAL_PROMPT="0",
            GIT_NO_REPLACE_OBJECTS="1",
        )
        result = subprocess.run(
            [
                "git",
                "-C",
                str(self.publisher),
                "-c",
                "credential.helper=",
                "-c",
                "credential.helper=!gh auth git-credential",
                "-c",
                "http.followRedirects=false",
                "-c",
                "core.hooksPath=/dev/null",
                *args,
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
        if result.returncode:
            raise ValueError(f"GitHub Git operation failed: {result.stderr.strip()}")
        return result.stdout.strip()

    def lookup_ref(self, full_ref):
        response = self.git("ls-remote", "--refs", self.remote, full_ref)
        if not response:
            return None
        sha, _, ref = response.partition("\t")
        if ref != full_ref or not re.fullmatch(r"[0-9a-f]{40}", sha):
            raise ValueError("ambiguous or conflicting GitHub ref observation")
        return sha

    def push_ref(self, publisher, target):
        if publisher != self.publisher or self.head_ref != target["head_ref"]:
            raise ValueError("publisher or publication branch changed")
        self.git(
            "push",
            "--no-follow-tags",
            f"--force-with-lease={self.head_ref}:",
            self.remote,
            f"{target['candidate_sha']}:{self.head_ref}",
        )

    def lookup_draft(self, target):
        head = self.head_ref.removeprefix("refs/heads/")
        base = target["base_ref"].removeprefix("refs/heads/")
        query = urlencode({"state": "all", "head": f"{self.head_owner}:{head}", "base": base, "per_page": 100})
        pages = github_api(f"{self.api}/pulls?{query}", paginate=True)
        numbers = [pr["number"] for page in pages for pr in page]
        if not numbers:
            return None
        if len(numbers) != 1 or type(numbers[0]) is not int or numbers[0] < 1:
            raise ValueError("conflicting pull requests for the authorized head and base")
        number = numbers[0]
        pr = github_api(f"{self.api}/pulls/{number}")
        for side, ref in (("head", head), ("base", base)):
            repo = pr[side]["repo"]
            if (str(repo["id"]), repo["full_name"], pr[side]["ref"]) != (self.repo_id, self.repository, ref):
                raise ValueError("pull request repository or branch differs from the authorization")
        url = f"https://github.com/{self.repository}/pull/{number}"
        if pr["number"] != number or pr["html_url"] != url:
            raise ValueError("unexpected pull request identity")
        return {
            "number": number,
            "url": url,
            "repo_id": self.repo_id,
            "head_owner": self.head_owner,
            "head_ref": "refs/heads/" + pr["head"]["ref"],
            "base_ref": "refs/heads/" + pr["base"]["ref"],
            "head_sha": pr["head"]["sha"],
            "base_sha": pr["base"]["sha"],
            "is_draft": pr["draft"],
            "state": pr["state"],
        }

    def create_draft(self, target):
        github_api(
            f"{self.api}/pulls",
            payload={
                "title": target["title"],
                "body": target["body"],
                "draft": True,
                "base": target["base_ref"].removeprefix("refs/heads/"),
                "head": self.head_ref.removeprefix("refs/heads/"),
            },
        )
