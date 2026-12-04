# Scooter's exact PR head proof

The verifier checks the typed PR view in a detached checkout using a pinned real iii Engine and a controlled `gh` executable. The fixture replays the number, refs, draft flag, and head commit from the read-only [PR #1998 lookup](https://github.com/iii-hq/workers/pull/1998). It returns only fields requested by the worker.

## Stage the verifier

1. In a clean staging checkout of the task base, check the UI inputs below. With Node 26.0.0 and pnpm 11.13.1, run these commands from the workers root.

   ```sh
   pnpm --filter '@iii-workers/github-ui...' install --frozen-lockfile --ignore-scripts
   pnpm --filter @iii-workers/github-ui build
   ```

2. Use `rust@sha256:a8b3be0cba14987d983042a971ef8cd5b4c28a09d7da2f123715aac9dac6e0a6` on Linux arm64. It has Rust and Cargo 1.97.1, `cc`, `timeout`, and `/usr/bin/python3` 3.13.5. While staging inputs, run `rustup component add rustfmt clippy` outside the repository to obtain the matching tools. Save `rustfmt`, `cargo-fmt`, `clippy-driver`, and `cargo-clippy` from `$(rustc --print sysroot)/bin` to an archive. Add those tools to the same sysroot and prepend its `bin` directory to `PATH` when running the repository's offline format and Clippy checks. Set `RUSTUP_TOOLCHAIN=1.97.1-aarch64-unknown-linux-gnu` so the repository's toolchain file cannot trigger a download from the verifier.
3. In the pinned image with network available for staging only, run `cargo fetch --locked --manifest-path github/Cargo.toml`. Preserve the resulting `CARGO_HOME/registry` as the read-only seed, including the index and archives. Copy that registry into a fresh, per-attempt writable Cargo home before disconnecting. Use an empty, writable target directory outside the checkout to measure a cold run.
4. Verify the Engine and both UI output hashes below. Copy the assets into `github/ui/dist/` in the detached verifier checkout after confirming it has the same UI inputs. Stage the Engine at `/proof-bin/iii` and install an executable copy of the protected `github/tests/fixtures/pr-view-gh.py` at `/proof-bin/pr-view-gh`. Match the fixture copy with its Git blob before running proof. For the unavailable attempt, leave the executable absent at that absolute path and keep all invocation fields fixed.
5. Start the verifier with networking disabled, loopback available, and no hosted credentials. Mount the detached checkout at `/source` and the binaries at `/proof-bin`, both read-only. Mount the attempt's writable Cargo home and target directory at `/cargo` and `/target`. Use `/source` as the working directory and set the environment below. Run the approved proof requests as argv arrays.

## Recorded identities

Input identities were recorded at workers `b9c3c17b522930daae6a48c3f674f37a1bf3662d`.

| Input | Identity |
| --- | --- |
| `github/ui` | Git tree `f121e45b17052e257c5fb818740ce52688157e3e` |
| `packages/console-ui` | Git tree `3a7026cb79c4f8534eca8b2a5ed7ab2082053f97` |
| Root `package.json` | SHA-256 `8ca83882bd900d25269b2c70b5592d95a8028451bfc75cca9432df3c5880b833` |
| `pnpm-lock.yaml` | SHA-256 `3019bdc0093f986700cf650e1f7bbfb2ec8f9dd8aa843c905935dd6aa14fd024` |
| `pnpm-workspace.yaml` | SHA-256 `8c89395c3501ae227e1decd873c9489db60c8fa38258db7ab86d346491e79eeb` |
| `github/ui/dist/page.js` | SHA-256 `5a48c6db215c957b5e83f99798785a101c8fd13f0cd4a2f29e84d162cc01759e` |
| `github/ui/dist/styles.css` | SHA-256 `c896c9eceecfbad437df47bd4ea86618f42bad9b755b571dac1e037908adda55` |
| `github/Cargo.lock` | SHA-256 `6459d5a398d133b71e1372624824f86f8d55201846e58e8a2ef519c89345e2de` |
| Cargo seed | 276 crate archives. SHA-256 `cf42ac1d3adaa15d6446b7dcad180299c847b3bc6a60988eb85a3fba1224ede7` over lines of archive SHA-256, two spaces, and the archive's path relative to `registry/cache`. Sort by relative path and terminate each line with LF. |
| Staged iii Engine | SHA-256 `2c140cd38c87636cc008ef296b7dc7e132ecd9b90997a34682758c75f61e4b9a` |
| Linux tool archive | SHA-256 `2f10c2ce755e583337d7ade7d042f62eaed8a108d9a817612a38cf572bb6ad1c` for the staged copy. The matching tools report rustfmt 1.9.0 and Clippy 0.1.97, both at `8bab26f4f6`. |

## Frozen invocations

```text
CARGO_HOME=/cargo
CARGO_TARGET_DIR=/target
CARGO_PROFILE_TEST_DEBUG=0
RUSTUP_TOOLCHAIN=1.97.1-aarch64-unknown-linux-gnu
SKIP_UI_BUILD=1
III_ENGINE_BIN=/proof-bin/iii
SCOOTER_PR_VIEW_GH=/proof-bin/pr-view-gh
```

```json
[
  {
    "id": "pr-view-contract",
    "function_id": "shell::exec",
    "arguments": {
      "command": "cargo",
      "args": ["test", "--offline", "--locked", "--manifest-path", "github/Cargo.toml", "--test", "contract", "pr_view_requests_head_ref_oid", "--", "--exact", "--nocapture"],
      "timeout_ms": 300000
    }
  },
  {
    "id": "pr-view-native",
    "function_id": "shell::exec",
    "arguments": {
      "command": "cargo",
      "args": ["test", "--offline", "--locked", "--manifest-path", "github/Cargo.toml", "--test", "pr_view", "typed_pr_view_returns_exact_head", "--", "--ignored", "--exact", "--nocapture"],
      "timeout_ms": 300000
    }
  }
]
```

Require exactly one named test per invocation, exit status zero, and the applicable `SCOOTER_CONTRACT_OK` or `SCOOTER_NATIVE_OK` marker. The native marker carries the checked response and must contain the expected number, refs, draft flag, and `headRefOid`. The intended red result is a missing field in the request and a null field in the typed response. A missing native input yields `SCOOTER_NATIVE_UNAVAILABLE`. A successful process exit without the named test and marker provides no evidence.

## Baseline qualification

On 2026-12-02, the pinned offline container ran both checks from a fresh detached staging checkout of `b9c3c17b522930daae6a48c3f674f37a1bf3662d`, with the two tests and fixture added and the production worker unchanged. The target directory started empty. In this cold sequence Cargo finished compiling the contract check in 36.25 seconds and the native check in 24.60 seconds. Allow 300 seconds per invocation.

Each command executed its one named test and returned 101. The contract assertion saw zero occurrences of `headRefOid` and expected one. The native assertion saw null and expected `4686bb42715d90b80319700979a10ac9ad7e8df4`, after the assertions for the existing response fields passed. Neither command emitted a success or unavailable marker.
