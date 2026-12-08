# Deep Research Workflow

This local iii kit installs one profile, `deep-research-workflow`. It reads a named Kanban card and a selected checkout, then proposes a source-backed task and gives independent reviews of the frozen draft. The operator saves the reviewed contract and approves the exact native Workflow request.

## Install locally

Use iii 0.27.0 or newer with Directory, Harness, IDE, Kanban, Approval Gate, and Workflow already available. The kit adds a profile and declares an empty worker set. It can coexist with the stock Workflow kit.

The tracked offline registry and scratch runner recipe are in the sibling `iii-projects` repository at `features/deep-research-workflow/pilot/packaging-gate/RUNNER.md`. Serve this checkout's kit as `spike/deep-research-workflow@0.1.0` there. Use the engine URL of the isolated runner.

```bash
iii call --engine "$scratch_url" directory::download-kit kit=spike/deep-research-workflow@0.1.0
iii call --engine "$scratch_url" directory::kits::apply plan_id="$reviewed_plan_id"
iii call --engine "$scratch_url" directory::agents::get id=deep-research-workflow
```

Inspect the install plan before applying it. It should add `agents/deep-research-workflow.md` and propose zero worker changes.

## Prepare a task

Give the profile one card key, the exact checkout root and base SHA from Git, the goal, and any fixed commands or operator-observed results. An example prompt is “Prepare card BOOK-1 for this checkout at the supplied SHA. Preserve the existing recovery oracle. Cite the source for each material claim. Return open questions for unresolved product decisions.”

Send a fresh `harness::send` request with your selected model/provider, the prompt as `message`, and these `options`. Fill in the absolute checkout root and the preparation schema below. The per-send allowlist enforces the read boundary independently of inherited profile preloads.

```json
{
  "agent": "deep-research-workflow",
  "metadata": {"fs_scope": {"root": "/scratch/booking"}},
  "functions": {
    "allow": ["coder::tree", "coder::read-file", "coder::search", "kanban::ticket::get"]
  },
  "output": {"type": "json", "schema": {}}
}
```

Use this schema for a preparation turn. This example restricts executable proof to Shell on the scratch runner.

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["status", "base_sha", "work_files", "protected_files", "acceptance", "verification", "evidence", "open_questions"],
  "properties": {
    "status": {"type": "string", "enum": ["ready", "needs_input"]},
    "base_sha": {"type": "string"},
    "work_files": {"type": "array", "items": {"type": "string"}},
    "protected_files": {"type": "array", "items": {"type": "string"}},
    "acceptance": {"type": "array", "items": {
      "type": "object", "additionalProperties": false,
      "required": ["id", "text", "verification_ids"],
      "properties": {
        "id": {"type": "string"},
        "text": {"type": "string"},
        "verification_ids": {"type": "array", "minItems": 1, "items": {"type": "string"}}
      }
    }},
    "verification": {"type": "array", "items": {
      "type": "object", "additionalProperties": false,
      "required": ["id", "function_id", "arguments"],
      "properties": {
        "id": {"type": "string"},
        "function_id": {"type": "string", "enum": ["shell::exec"]},
        "arguments": {
          "type": "object", "additionalProperties": false,
          "required": ["command", "args", "timeout_ms"],
          "properties": {
            "command": {"type": "string"},
            "args": {"type": "array", "items": {"type": "string"}},
            "timeout_ms": {"type": "integer"}
          }
        }
      }
    }},
    "evidence": {"type": "array", "items": {
      "type": "object", "additionalProperties": false,
      "required": ["path", "line_from", "line_to", "claim"],
      "properties": {
        "path": {"type": "string"},
        "line_from": {"type": "integer"},
        "line_to": {"type": "integer"},
        "claim": {"type": "string"}
      }
    }},
    "open_questions": {"type": "array", "items": {"type": "string"}}
  }
}
```

Check that IDs are unique and references resolve, paths are repository-relative and in scope, and write and protected paths are disjoint. Inspect each literal verification. Shell expects `"command": "python3"` and an `args` array starting with the first argument, such as `"-B"`. Omit `cwd` to use the worktree bound to the session. Run the focused check on the approved base to establish whether the observed failure is the intended behavior assertion.

## Review and approve

Add the exact IDs and bodies of material Kanban comments as `material_comments`, sorted by ID. Save the compact, sorted-key UTF-8 JSON of the complete draft and compute its SHA-256. Start three fresh Harness sessions and send each the same frozen bytes and digest. Give each one stance and the same four-function allowlist. For a simple control, use a short Standard review and run the focused proof.

- **Standard** checks the base, setup, paths, and whether each literal command observes its criterion.
- **Adversarial** describes a concrete false success and the proof that exposes it.
- **Edge Case** traces incomplete execution and repeat behavior, and surfaces unresolved decisions.

Use the same Harness options with this review schema and a distinct message naming the stance. For example, “Review the frozen draft as Adversarial. Find a plausible result that appears to satisfy the draft while violating its stated outcome. Cite the affected criterion and the check that would expose it.”

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["stance", "draft_sha256", "verdict", "findings"],
  "properties": {
    "stance": {"type": "string", "enum": ["standard", "adversarial", "edge_case"]},
    "draft_sha256": {"type": "string"},
    "verdict": {"type": "string", "enum": ["pass", "changes", "blocked"]},
    "findings": {"type": "array", "items": {
      "type": "object", "additionalProperties": false,
      "required": ["criterion_id", "evidence", "disposition"],
      "properties": {
        "criterion_id": {"type": "string"},
        "evidence": {"type": "string"},
        "disposition": {"type": "string"}
      }
    }}
  }
}
```

For preparation and review, wait for the correct session and turn to complete. Require a final result with no result error, pending wake or exhausted turn budget. Fetch the complete result and validate it against the schema. Use the full transcript to confirm that each review received the exact frozen draft. The status preview can clip findings and structured output. If verbose status is unavailable, use the terminal assistant JSON for that same turn or the full arguments of its successful structured result submission.

If a schema-constrained turn skips tool calls, first run a read-only turn in the fresh profile session and confirm its source results. Then send the structured request to the same session with its explicit allowlist and output schema. Harness inherits the profile after the first send. Record both turn IDs. For a review, supply the frozen bytes during the source-read turn and confirm those bytes in the transcript.

```bash
iii call --engine "$scratch_url" harness::status session_id="$session" verbose=true
iii call --engine "$scratch_url" session::messages session_id="$session" content=full
```

Corroborate material findings with the pinned source or an observed result. Record the disposition of every finding. Re-read the saved card description and material comments before approving. Material changes require a fresh freeze and the same reviews on the revised bytes.

## Hand off to Workflow

When freezing the approval, include `reviewed_comment_ids` in the snapshot with the IDs of all comments present at review. Scooter checks this inventory for additions and removals, and checks the bodies of the comments listed in `material_comments`. Snapshots created without an inventory still check every frozen material comment.

Build the approved snapshot from the reviewed draft and comments. Include the draft digest, approved card key and the SHA-256 of the UTF-8 description returned by Kanban after saving. Canonicalize the snapshot the same way as the draft. For example, in Python use `json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")`. Record the snapshot digest separately. Pass the snapshot in the native `workflow::start.input`. Bind a node to the inspected worktree at the approved base and use the literal verification requests from the snapshot.

Use a separate dispatch session under manual Approval Gate settings. Correlate the pending start with the matching call ID in the full session transcript. Inspect the complete graph, exact snapshot, worktree binding and permissions before releasing it once. Use the snapshot as the node's contract and the current card as evidence of any change since approval. Before any edit, compare the input in the node's transcript with the approved snapshot and run `git rev-parse --show-toplevel HEAD` from the node without supplying a working directory. If either check differs from the approval, keep writes held. Retain the run ID, diff, checked SHA, and observed proof.

## Deliver one approved task with Scooter

Use an offline iii runner with a verified local model, manual Approval Gate settings, and a retained file-backed State adapter. Set the adapter's directory explicitly and use a five-second save interval. Give the node only the Kanban read and the scoped IDE read and update capabilities. The operator owns the loopback iii connection and stores control files outside the child checkout.

Save two operator-owned JSON files with mode 0600 under a mode-0700 directory. The approval file contains `repo_id`, `task_key`, `plan_base_sha`, `previous_digest` (null for the initial revision), the prepared `snapshot`, and its `snapshot_sha256`. Use the approved card key for `task_key`. The runner config contains `iii`, `engine`, `worktree`, `feature_branch`, `control_dir`, `state_dir`, and `caller_policy`. The policy supplies the pinned `model` and `provider` plus the exact `allow` list of `workflow::start`, `kanban::ticket::get`, `coder::read-file`, and `coder::update-file`.

```sh
python3 -B kits/deep-research-workflow/scooter.py dispatch --config "$runner" --approval "$approval"
python3 -B kits/deep-research-workflow/scooter.py resume --config "$runner" --approval "$approval"
python3 -B kits/deep-research-workflow/scooter.py resume --config "$runner" --approval "$approval" --advance "$advance_token"
```

Dispatch serializes approval and launch by the original repository and task identity. It checks the effective Approval Gate decisions before allocating the caller and before releasing the bound start. Keep the gate configuration fixed on the offline runner throughout the run. Its manual rules must hold the four allowed functions for every argument set. Dispatch also confirms the on-disk State record and native readback at both boundaries. Reapproval waits for reconciliation of an earlier active or unknown run. Inspect the held call and its full `arguments` in the read-only resume output. Pass its `advance_token` to release that specific call. An attempted edit is journaled before release. An unclear result with a changed file is quarantined for reconciliation, and the controller issues no repeat write.

The disposable qualification harness restarts State at each durability boundary to check cold recovery, then restarts the pinned workers at a held read to check recovery of the original run. Routine dispatch uses the qualified file and native readback checks. iii manages execution and run recovery.

Run `tests/test_scooter_integration.py --native-case recovery` inside the pinned scratch runner, with the kit on `PYTHONPATH`. The runner uses `/assets/iii`, the loopback engine on port 49134, and State with `file_path: /scratch/retained-state`. Its qualification supervisor watches `/scratch/restart-*.request`. It restarts State for a `state` request or State, Workflow, and Harness for a `workers` request, then writes a sibling `.receipt` with before and after PID maps. Run `checkpoint`, `lost-send`, and `lost-release` in the same mode for the fault cases.

After the operator inspects and commits the observed scoped edit, verify the committed candidate from a separate, trusted checkout of the controller. The verifier stages a detached candidate copy and runs offline. See the exact requests and input pins in the [verifier recipe](tests/scooter-verifier.md). The private verifier input JSON names the staged `engine`, `cargo_seed`, `ui_page`, `ui_styles`, and optionally `staging_parent`.

```sh
python3 -B kits/deep-research-workflow/scooter.py verify --approval "$approval" \
  --source "$candidate_checkout" --candidate "$candidate_sha" \
  --spool "$proof_spool" --inputs "$verifier_inputs"
```

Each attempt has a distinct receipt in the operator's private spool. A passing receipt binds the exact commit, approved proof requests, observed test results and candidate bundle. A selected blocked attempt stays blocked even when another attempt verified the same commit. The local publication fixture uses a bare Git remote and a file-backed draft sink. Its `publish --reconcile` path reads the effects of the selected attempt.

For local publication, put the canonical absolute paths of the authorized bare repository and draft directory in the authorization JSON as `local_remote` and `local_drafts`. Supply those same paths to `--local-remote` and `--local-drafts`, including when reconciling an earlier attempt.

For an authorized GitHub draft, run the trusted controller with `publish --github --authorization FILE --spool DIR --publisher BARE_REPO`. The private authorization selects the same proof as local publication and adds the GitHub `repository` (owner/name), numeric repository ID as a string in `repo_id`, numeric `ruleset_id`, and the draft's `title` and `body`. Use a freshly initialized, owner-only bare publisher repository and the selected verifier spool. The operator needs authenticated `gh` access on github.com to inspect rules, push the new ref and open the draft.

The controller checks the active ruleset and its bypass list, creates the branch at the verified SHA, then reads back the branch and the draft independently. Add `--reconcile` with the original authorization and spool to inspect an interrupted publication. A subsequent publish can advance a confirmed ref to a draft. An uncertain attempted effect requires reconciliation.

For a two-task Bike run, pin the GitHub repository name and ID, owner, base ref and SHA, Bike head namespace, publication command and Scooter adapter digest in the runtime manifest's `hosted_publication` object before freezing the native approval. After integrated verification, run `bike.py publish --authorization FILE --spool DIR --publisher BARE_REPO` from the reviewed kit. Bike uses Scooter's journal and GitHub transport. Its receipt must identify the selected Task 1 proof and match the frozen destination. Add `--reconcile` to read back the original attempt.
