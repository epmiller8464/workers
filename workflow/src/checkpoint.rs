//! A required, independently verified handoff on the guarded Booking Workflow.
//! Keep receipt decisions separate from filesystem, native State and Git observations.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, Metadata},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
};

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    config::checkpoint_only,
    functions::start::StartRequest,
    ids::attempt_session_id,
    types::{InputFrom, NodeState, OnError, OutputFrom, WorkflowDef, WorkflowRunRecord},
};

const STORE: &str = "/run/iii/booking-proof";
const MAX_RECORD_BYTES: u64 = 64 * 1024;
const NODE_IDS: [&str; 3] = ["task1", "proof", "task2"];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RequiredCheckpoint {
    pub version: u8,
    pub approval_id: String,
    pub source: String,
    pub proof: String,
    pub consumer: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReceiptReference {
    pub attempt_id: String,
    pub receipt_sha256: String,
    pub task1_commit: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DispatchWitness {
    pub run_id: String,
    pub node: String,
    pub session_id: String,
    pub approval_sha256: String,
    pub proof: Option<ReceiptReference>,
    pub checkout: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    version: u8,
    approval_id: String,
    approval_sha256: String,
    repo_id: String,
    run_id: String,
    caller_session_id: String,
    idempotency_key: String,
    sessions: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProtectedBlob {
    mode: String,
    oid: String,
}

#[cfg_attr(test, derive(Default))]
#[derive(Debug, Deserialize)]
struct Approval {
    version: u8,
    approval_id: String,
    repo_id: String,
    plan_sha256: String,
    base_sha: String,
    baseline_sha: String,
    caller_session_id: String,
    idempotency_key: String,
    caller_root: PathBuf,
    task1_checkout: PathBuf,
    task2_checkout: PathBuf,
    workflow_binary_sha256: String,
    runtime_manifest_sha256: String,
    lease_device: u64,
    lease_inode: u64,
    graph: Value,
    graph_sha256: String,
    task1_recipe_sha256: String,
    integrated_recipe_sha256: String,
    task1_case_ids: Vec<String>,
    protected_blobs: BTreeMap<String, ProtectedBlob>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    binding: Binding,
    stage: String,
    attempt_id: String,
    task1_output_sha256: String,
    parent_sha: String,
    task1_commit: String,
    head_before: String,
    head_after: String,
    recipe_sha256: String,
    case_ids: Vec<String>,
    protected_blobs: BTreeMap<String, ProtectedBlob>,
    outcome: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectedAttempt {
    attempt_id: String,
    receipt_sha256: String,
}

pub struct ExpectedCheckpoint<'a> {
    pub binding: &'a Binding,
    pub parent_sha: &'a str,
    pub recipe_sha256: &'a str,
    pub case_ids: &'a [String],
    pub protected_blobs: &'a BTreeMap<String, ProtectedBlob>,
}

pub struct GitObservation {
    pub commit: String,
    pub parents: Vec<String>,
    pub protected_blobs: BTreeMap<String, ProtectedBlob>,
    pub clean_detached: bool,
}

pub struct CheckpointObservation<'a> {
    pub task1_output_sha256: &'a str,
    // A reconciled accepted send may already have changed the checkout.
    pub checkout: Option<&'a GitObservation>,
}

pub struct VerifiedSelection {
    selected: SelectedAttempt,
    receipt_sha256: String,
    receipt: Receipt,
}

#[derive(Debug, PartialEq)]
pub enum CheckpointDecision {
    Wait,
    Failed(String),
    Verified(ReceiptReference),
}

/// Compare the sealed proof and observed facts, without filesystem, native calls or clocks.
pub fn check_checkpoint(
    expected: &ExpectedCheckpoint<'_>,
    observed: &CheckpointObservation<'_>,
    selected: Option<&VerifiedSelection>,
) -> CheckpointDecision {
    let Some(selection) = selected else {
        return CheckpointDecision::Wait;
    };
    let receipt = &selection.receipt;
    let matches_live_checkout = observed.checkout.is_none_or(|checkout| {
        checkout.clean_detached
            && checkout.commit == receipt.task1_commit
            && checkout.parents == [expected.parent_sha]
            && &checkout.protected_blobs == expected.protected_blobs
    });
    if !hex(&selection.selected.attempt_id, 32)
        || selection.selected.attempt_id != receipt.attempt_id
        || !hex(&selection.selected.receipt_sha256, 64)
        || selection.selected.receipt_sha256 != selection.receipt_sha256
        || &receipt.binding != expected.binding
        || receipt.stage != "task1"
        || receipt.outcome != "verified"
        || !hex(&receipt.task1_output_sha256, 64)
        || receipt.task1_output_sha256 != observed.task1_output_sha256
        || receipt.parent_sha != expected.parent_sha
        || !hex(&receipt.task1_commit, 40)
        || receipt.task1_commit == receipt.parent_sha
        || receipt.head_before != receipt.task1_commit
        || receipt.head_after != receipt.task1_commit
        || receipt.recipe_sha256 != expected.recipe_sha256
        || receipt.case_ids != expected.case_ids
        || &receipt.protected_blobs != expected.protected_blobs
        || !matches_live_checkout
    {
        return CheckpointDecision::Failed(
            "selected receipt does not verify this native checkpoint and checkout".into(),
        );
    }
    CheckpointDecision::Verified(ReceiptReference {
        attempt_id: receipt.attempt_id.clone(),
        receipt_sha256: selection.receipt_sha256.clone(),
        task1_commit: receipt.task1_commit.clone(),
    })
}

fn hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.hyphenated().to_string() == value)
}

fn safe_relative(path: &str) -> bool {
    let path = Path::new(path);
    !path.as_os_str().is_empty()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(name) if name != ".git"))
}

/// Shape independent of trusted approval contents; also checked on persisted runs.
pub(crate) fn validate_graph(def: &WorkflowDef) -> Result<(), String> {
    let marker = def
        .required_checkpoint
        .as_ref()
        .ok_or("required checkpoint marker missing")?;
    if marker.version != 1
        || !uuid(&marker.approval_id)
        || [
            marker.source.as_str(),
            marker.proof.as_str(),
            marker.consumer.as_str(),
        ] != NODE_IDS
        || !matches!(&def.output.from, OutputFrom::One(out) if out == "node:task2")
        || def.version != 1
        || def.nodes.len() != NODE_IDS.len()
    {
        return Err("invalid required checkpoint graph or marker".into());
    }
    for (uid, deps, input) in [
        ("task1", &[][..], InputFrom::One("run_input".into())),
        ("proof", &["task1"][..], InputFrom::One("node:task1".into())),
        (
            "task2",
            &["task1", "proof"][..],
            InputFrom::Many(vec!["node:task1".into(), "node:proof".into()]),
        ),
    ] {
        let node = def
            .nodes
            .get(uid)
            .ok_or("required checkpoint node missing")?;
        if node.depends_on != deps
            || node.input.from != input
            || node.retries != Some(0)
            || node.read_only
            || node.on_error != OnError::Fail
            || node.fanout.is_some()
            || node.loop_spec.is_some()
            || node.agent.output.is_some()
            || node.agent.model.is_empty()
            || node.agent.profile.is_some()
        {
            return Err(format!("invalid required checkpoint policy for {uid}"));
        }
        let functions = node.agent.functions.as_ref().and_then(Value::as_array);
        if uid == "proof" {
            if !functions.is_some_and(Vec::is_empty) || node.agent.filesystem_root.is_some() {
                return Err(
                    "required checkpoint proof node must have no tools or folder override".into(),
                );
            }
        } else if node.agent.filesystem_root.is_none()
            || !functions.is_some_and(|functions| {
                functions.iter().all(|id| {
                    matches!(
                        id.as_str(),
                        Some("coder::read-file" | "coder::update-file" | "kanban::ticket::get")
                    )
                })
            })
        {
            return Err(format!(
                "required checkpoint author policy for {uid} is not scoped"
            ));
        }
    }
    Ok(())
}

// The proof filesystem is operator-controlled and separate from both author
// worktrees. Check the actual Linux mount instead of accepting a directory of
// the same name in the container's writable layer.
fn store() -> Result<&'static Path, String> {
    if std::env::var("WORKFLOW_REQUIRED_CHECKPOINT").as_deref() != Ok("1") {
        return Err("required checkpoint worker is not enabled".into());
    }
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(|e| e.to_string())?;
    let present = mountinfo.lines().any(|line| {
        let Some((mount, fs)) = line.split_once(" - ") else {
            return false;
        };
        let mut fields = mount.split_ascii_whitespace().skip(4);
        fields.next() == Some(STORE)
            && fields
                .next()
                .is_some_and(|opts| opts.split(',').any(|opt| opt == "ro"))
            && fs
                .split_ascii_whitespace()
                .next()
                .is_some_and(|kind| !matches!(kind, "overlay" | "tmpfs" | "ramfs" | "rootfs"))
    });
    let path = Path::new(STORE);
    if !present || !canonical_dir(path) {
        return Err("required checkpoint proof store mount is unavailable".into());
    }
    for directory in ["approvals", "claims", "leases", "runs"] {
        if !canonical_dir(&path.join(directory)) {
            return Err(format!("required checkpoint store is missing {directory}"));
        }
    }
    Ok(path)
}

fn canonical_dir(path: &Path) -> bool {
    path.is_dir() && path.canonicalize().is_ok_and(|canonical| canonical == path)
}

fn private_file(path: &Path) -> Result<Option<File>, String> {
    let parent = path.parent().ok_or("invalid protected record path")?;
    match parent.canonicalize() {
        Ok(canonical) if canonical == parent => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        _ => return Err("invalid protected record directory".into()),
    }
    let before = match path.symlink_metadata() {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    // Reject links and special file types before open. The directory is a
    // read-only view of a trusted operator's protected write path.
    if !regular_private(&before) {
        return Err("invalid protected record file".into());
    }
    let file = File::open(path).map_err(|e| e.to_string())?;
    let after = file.metadata().map_err(|e| e.to_string())?;
    if file_identity(&before) != file_identity(&after) || !regular_private(&after) {
        return Err("protected record identity changed".into());
    }
    Ok(Some(file))
}

#[cfg(unix)]
fn file_identity(meta: &Metadata) -> Option<(u64, u64)> {
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn file_identity(_meta: &Metadata) -> Option<(u64, u64)> {
    None
}

#[cfg(unix)]
fn regular_private(meta: &Metadata) -> bool {
    meta.is_file() && meta.nlink() == 1 && meta.mode() & 0o777 == 0o600
}

#[cfg(not(unix))]
fn regular_private(_meta: &Metadata) -> bool {
    false
}

fn read_record<T: serde::de::DeserializeOwned>(
    path: &Path,
) -> Result<Option<(T, Vec<u8>)>, String> {
    let Some(file) = private_file(path)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err("protected checkpoint record is too large".into());
    }
    let value =
        serde_json::from_slice(&bytes).map_err(|e| format!("invalid protected record: {e}"))?;
    Ok(Some((value, bytes)))
}

fn required_record<T: serde::de::DeserializeOwned>(path: &Path) -> Result<(T, Vec<u8>), String> {
    read_record(path)?.ok_or_else(|| format!("protected record missing: {}", path.display()))
}

fn sha256_reader(stream: impl Into<Stdio>) -> Result<String, String> {
    let result = Command::new("/usr/bin/sha256sum")
        .env_clear()
        .stdin(stream)
        .output()
        .map_err(|e| e.to_string())?;
    parse_digest(result)
}

fn parse_digest(result: std::process::Output) -> Result<String, String> {
    let output = String::from_utf8(result.stdout).map_err(|e| e.to_string())?;
    let digest = output
        .split_ascii_whitespace()
        .next()
        .ok_or("missing SHA-256")?;
    if !result.status.success() || !hex(digest, 64) {
        return Err("SHA-256 observation failed".into());
    }
    Ok(digest.into())
}

fn sha256(bytes: &[u8]) -> Result<String, String> {
    let mut child = Command::new("/usr/bin/sha256sum")
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut input = child.stdin.take().expect("sha256sum stdin is piped");
    let written = input.write_all(bytes);
    drop(input);
    let output = child.wait_with_output().map_err(|e| e.to_string())?;
    written.map_err(|e| e.to_string())?;
    parse_digest(output)
}

fn binary_sha256() -> Result<&'static str, String> {
    static SHA: OnceLock<Result<String, String>> = OnceLock::new();
    SHA.get_or_init(|| {
        let binary =
            File::open(format!("/proc/{}/exe", std::process::id())).map_err(|e| e.to_string())?;
        sha256_reader(binary)
    })
    .as_deref()
    .map_err(Clone::clone)
}

// serde_json's map ordering can vary with feature unification. Sort explicitly
// recursively, compactly serializing keys and scalar values as UTF-8 JSON.
fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(fields) => {
            let sorted: BTreeMap<_, _> = fields.iter().collect();
            let pairs: Vec<_> = sorted
                .into_iter()
                .map(|(key, value)| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(key).expect("JSON key serializes"),
                        canonical_json(value)
                    )
                })
                .collect();
            format!("{{{}}}", pairs.join(","))
        }
        Value::Array(values) => {
            let values: Vec<_> = values.iter().map(canonical_json).collect();
            format!("[{}]", values.join(","))
        }
        other => other.to_string(),
    }
}

fn read_approval(
    root: &Path,
    def: &WorkflowDef,
    input: &Value,
    caller: Option<&str>,
    caller_root: Option<&str>,
) -> Result<(Approval, String), String> {
    validate_graph(def)?;
    let marker = def.required_checkpoint.as_ref().expect("validated marker");
    let (approval, bytes): (Approval, _) = required_record(
        &root
            .join("approvals")
            .join(format!("{}.json", marker.approval_id)),
    )?;
    approval.validate(root, marker, def, input, caller, caller_root)?;
    Ok((approval, sha256(&bytes)?))
}

impl Approval {
    fn validate(
        &self,
        root: &Path,
        marker: &RequiredCheckpoint,
        def: &WorkflowDef,
        input: &Value,
        caller: Option<&str>,
        caller_root: Option<&str>,
    ) -> Result<(), String> {
        let approved_input = json!({
            "approval_id": self.approval_id,
            "repo_id": self.repo_id,
            "baseline_sha": self.baseline_sha,
        });
        if self.version != 1
            || self.approval_id != marker.approval_id
            || self.repo_id.trim().is_empty()
            || self.idempotency_key.trim().is_empty()
            || self.caller_session_id.trim().is_empty()
            || self.caller_session_id.contains('|')
            || caller != Some(&self.caller_session_id)
            || caller_root.map(Path::new) != Some(&self.caller_root)
            || input != &approved_input
            || !hex(&self.base_sha, 40)
            || !hex(&self.baseline_sha, 40)
            || [
                &self.plan_sha256,
                &self.graph_sha256,
                &self.runtime_manifest_sha256,
                &self.task1_recipe_sha256,
                &self.integrated_recipe_sha256,
                &self.workflow_binary_sha256,
            ]
            .iter()
            .any(|digest| !hex(digest, 64))
        {
            return Err("required checkpoint approval or launch identity is invalid".into());
        }
        if self.workflow_binary_sha256 != binary_sha256()? {
            return Err("Workflow executable does not match required checkpoint approval".into());
        }
        self.validate_roots(root, def)?;
        self.open_lease(root)?;
        if self.task1_case_ids.is_empty()
            || self.task1_case_ids.iter().any(|id| id.trim().is_empty())
            || self.task1_case_ids.iter().collect::<BTreeSet<_>>().len()
                != self.task1_case_ids.len()
            || self.protected_blobs.is_empty()
            || self.protected_blobs.iter().any(|(path, blob)| {
                !safe_relative(path)
                    || !matches!(blob.mode.as_str(), "100644" | "100755")
                    || !hex(&blob.oid, 40)
            })
        {
            return Err("required checkpoint approval proof inputs are invalid".into());
        }
        if !self.graph.as_object().is_some_and(|graph| {
            graph.keys().all(|key| {
                matches!(
                    key.as_str(),
                    "nodes"
                        | "output"
                        | "required_checkpoint"
                        | "max_concurrency"
                        | "default_functions"
                )
            })
        }) || self.graph["output"] != "task2"
            || self.graph_sha256 != sha256(canonical_json(&self.graph).as_bytes())?
        {
            return Err("required checkpoint approval graph digest does not match".into());
        }
        let approved: StartRequest = serde_json::from_value(self.graph.clone())
            .map_err(|err| format!("approved checkpoint graph is invalid: {err}"))?;
        if &approved.definition != def {
            return Err(
                "stored Workflow definition differs from required checkpoint approval".into(),
            );
        }
        Ok(())
    }

    fn open_lease(&self, root: &Path) -> Result<File, String> {
        let lock_path = root
            .join("leases")
            .join(format!("{}.lock", self.approval_id));
        let lease = private_file(&lock_path)?.ok_or("required checkpoint lease is missing")?;
        let lease_id = file_identity(&lease.metadata().map_err(|e| e.to_string())?);
        let store_device =
            file_identity(&root.metadata().map_err(|e| e.to_string())?).map(|(dev, _)| dev);
        if self.lease_inode == 0
            || lease_id != Some((self.lease_device, self.lease_inode))
            || store_device != Some(self.lease_device)
        {
            return Err("required checkpoint lease device or inode differs from approval".into());
        }
        Ok(lease)
    }

    fn validate_roots(&self, root: &Path, def: &WorkflowDef) -> Result<(), String> {
        let within = |path: &Path| {
            path != self.caller_root && path.starts_with(&self.caller_root) && canonical_dir(path)
        };
        let approved_path = |uid: &str| {
            def.nodes[uid]
                .agent
                .filesystem_root
                .as_deref()
                .map(Path::new)
        };
        if !canonical_dir(&self.caller_root)
            || self.caller_root.starts_with(root)
            || root.starts_with(&self.caller_root)
            || !within(&self.task1_checkout)
            || !within(&self.task2_checkout)
            || self.task1_checkout.starts_with(&self.task2_checkout)
            || self.task2_checkout.starts_with(&self.task1_checkout)
            || approved_path("task1") != Some(self.task1_checkout.as_path())
            || approved_path("task2") != Some(self.task2_checkout.as_path())
        {
            return Err(
                "required checkpoint author roots must be canonical, confined and distinct".into(),
            );
        }
        Ok(())
    }
}

/// Fail before creating State records when guard mode or the frozen start differs.
pub(crate) fn authorize_start(req: &StartRequest) -> Result<(), String> {
    if req.definition.required_checkpoint.is_none() && !checkpoint_only() {
        return Ok(());
    }
    if req.definition.required_checkpoint.is_none() {
        return Err("required checkpoint marker missing".into());
    }
    if req.notify.is_some() || req.idempotency_key.as_deref().is_none_or(str::is_empty) {
        return Err("required checkpoint start needs an idempotency key and no callback".into());
    }
    read_approval(
        store()?,
        &req.definition,
        &req.input,
        req.caller_session_id.as_deref(),
        req.caller_fs_root.as_deref(),
    )?;
    Ok(())
}

pub(crate) struct BoundRun {
    root: &'static Path,
    approval: Approval,
    binding: Binding,
}

pub(crate) fn bound_run(
    def: &WorkflowDef,
    run: &WorkflowRunRecord,
) -> Result<Option<BoundRun>, String> {
    let root = store()?;
    let (approval, approval_sha256) = read_approval(
        root,
        def,
        &run.input,
        run.caller_session_id.as_deref(),
        run.caller_fs_root.as_deref(),
    )?;
    if !run.run_id.strip_prefix("r_").is_some_and(|id| hex(id, 32)) || run.def_ref != run.run_id {
        return Err("invalid required checkpoint native run id".into());
    }
    let expected = Binding {
        version: 1,
        approval_id: approval.approval_id.clone(),
        approval_sha256,
        repo_id: approval.repo_id.clone(),
        run_id: run.run_id.clone(),
        caller_session_id: approval.caller_session_id.clone(),
        idempotency_key: approval.idempotency_key.clone(),
        sessions: NODE_IDS
            .into_iter()
            .map(|uid| (uid.into(), attempt_session_id(&run.run_id, uid, 0)))
            .collect(),
    };
    let Some((claim, _)) = read_record::<Binding>(
        &root
            .join("claims")
            .join(format!("{}.json", approval.approval_id)),
    )?
    else {
        return Ok(None);
    };
    let key = format!(
        "{}|{}",
        approval.caller_session_id, approval.idempotency_key
    );
    if claim != expected || run.idem_key.as_deref() != Some(key.as_str()) {
        return Err("run does not own required checkpoint launch claim".into());
    }
    let Some((binding, _)) =
        read_record::<Binding>(&root.join("runs").join(&run.run_id).join("binding.json"))?
    else {
        return Ok(None);
    };
    if binding != expected
        || run.nodes.iter().any(|(uid, node)| {
            node.retries != 0
                || node
                    .session_id
                    .as_ref()
                    .is_some_and(|sid| expected.sessions.get(uid) != Some(sid))
        })
    {
        return Err("required checkpoint launch binding differs from native run".into());
    }
    Ok(Some(BoundRun {
        root,
        approval,
        binding,
    }))
}

fn git(cwd: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    Command::new("/usr/bin/git")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .current_dir(cwd)
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.untrackedCache=false",
        ])
        .arg("-c")
        .arg(format!("safe.directory={}", cwd.display()))
        .args(args)
        .output()
        .map_err(|e| format!("checkpoint Git observation failed: {e}"))
}

fn git_output(cwd: &Path, args: &[&str]) -> Result<String, String> {
    let result = git(cwd, args)?;
    if !result.status.success() {
        return Err(format!("checkpoint Git command failed: {}", args[0]));
    }
    String::from_utf8(result.stdout).map_err(|e| e.to_string())
}

fn checkout_facts(approval: &Approval) -> Result<GitObservation, String> {
    let cwd = &approval.task2_checkout;
    let head = git_output(cwd, &["rev-parse", "--verify", "HEAD^{commit}"])?;
    let head = head.trim_end();
    let reply = git_output(cwd, &["rev-list", "--parents", "-n", "1", head])?;
    let mut lineage = reply.split_ascii_whitespace();
    if lineage.next() != Some(head) {
        return Err("consumer candidate lineage differs from HEAD".into());
    }
    let mut protected = BTreeMap::new();
    for path in approval.protected_blobs.keys() {
        let entry = git_output(
            cwd,
            &["--literal-pathspecs", "ls-tree", "-z", head, "--", path],
        )?;
        let Some((meta, actual_path)) = entry
            .strip_suffix('\0')
            .and_then(|row| row.split_once('\t'))
        else {
            return Err("invalid protected checkout blob".into());
        };
        let mut meta = meta.split_ascii_whitespace();
        let (Some(mode), Some("blob"), Some(oid), None) =
            (meta.next(), meta.next(), meta.next(), meta.next())
        else {
            return Err("invalid protected checkout blob facts".into());
        };
        if actual_path != path {
            return Err("protected checkout blob path mismatch".into());
        }
        protected.insert(
            path.clone(),
            ProtectedBlob {
                mode: mode.into(),
                oid: oid.into(),
            },
        );
    }
    let detached = git(cwd, &["symbolic-ref", "-q", "HEAD"])?.status.code() == Some(1);
    let clean = git_output(
        cwd,
        &["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )?;
    Ok(GitObservation {
        commit: head.into(),
        parents: lineage.map(str::to_string).collect(),
        protected_blobs: protected,
        clean_detached: detached && clean.is_empty(),
    })
}

pub(crate) enum ReceiptCheck {
    Waiting,
    Busy,
    Verified(ReceiptReference, File),
}

fn lock_receipt(lease: &File, expired: impl FnOnce() -> bool) -> Result<bool, String> {
    let lock = lease.try_lock_shared();
    // The operator selects receipts under an exclusive lock. Observe the clock
    // after taking the shared lock so the selection can't cross the deadline.
    if expired() {
        return Err("required checkpoint timed out".into());
    }
    match lock {
        Ok(()) => Ok(true),
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(e) => Err(format!("required checkpoint lease unavailable: {e}")),
    }
}

impl BoundRun {
    #[cfg(test)]
    pub(crate) fn for_dispatch_test(run: &WorkflowRunRecord, uid: &str) -> Self {
        Self {
            root: Path::new("/test-proof"),
            approval: Approval {
                task1_checkout: PathBuf::from("/test-checkout"),
                ..Default::default()
            },
            binding: Binding {
                version: 1,
                approval_id: "approved".into(),
                approval_sha256: "a".repeat(64),
                repo_id: "repo".into(),
                run_id: run.run_id.clone(),
                caller_session_id: "caller".into(),
                idempotency_key: "launch".into(),
                sessions: [(uid.into(), attempt_session_id(&run.run_id, uid, 0))].into(),
            },
        }
    }

    pub(crate) fn witness(&self, uid: &str, proof: Option<ReceiptReference>) -> DispatchWitness {
        let checkout = match uid {
            "task1" => &self.approval.task1_checkout,
            "task2" => &self.approval.task2_checkout,
            _ => &self.approval.caller_root,
        };
        DispatchWitness {
            run_id: self.binding.run_id.clone(),
            node: uid.into(),
            session_id: self.binding.sessions[uid].clone(),
            approval_sha256: self.binding.approval_sha256.clone(),
            proof,
            checkout: checkout.clone(),
        }
    }

    /// A successful comparison returns the held lock. The caller keeps it through
    /// native dispatch so approved mutators cannot change the live checkout.
    pub(crate) fn receipt(
        &self,
        run: &WorkflowRunRecord,
        source: &Value,
        expired: impl FnOnce() -> bool,
        check_checkout: bool,
    ) -> Result<ReceiptCheck, String> {
        let source = source
            .as_str()
            .ok_or("guarded Task 1 result must be native text")?;
        if !run.nodes.get("task1").is_some_and(|cp| {
            cp.state == NodeState::Done
                && !cp.submitted
                && cp.turn_id.is_some()
                && cp.result_error.is_none()
                && cp.dispatch_witness.as_ref() == Some(&self.witness("task1", None))
        }) || !run.nodes.get("proof").is_some_and(|cp| {
            matches!(cp.state, NodeState::Running | NodeState::Done)
                && !cp.submitted
                && cp.turn_id.is_some()
                && cp.result_error.is_none()
                && cp.dispatch_witness.as_ref() == Some(&self.witness("proof", None))
        }) {
            return Err(
                "required checkpoint has no successful native source and proof attempt".into(),
            );
        }
        let lease = self.approval.open_lease(self.root)?;
        if !lock_receipt(&lease, expired)? {
            return Ok(ReceiptCheck::Busy);
        }
        let run_dir = self.root.join("runs").join(&self.binding.run_id);
        let selection = match read_record::<SelectedAttempt>(&run_dir.join("selected-task1.json"))?
        {
            None => None,
            Some((selected, _)) => {
                if !hex(&selected.attempt_id, 32) {
                    return Err("invalid selected checkpoint attempt id".into());
                }
                let path = run_dir
                    .join("attempts")
                    .join(format!("{}.json", selected.attempt_id));
                let (receipt, bytes) = required_record(&path)?;
                Some(VerifiedSelection {
                    selected,
                    receipt,
                    receipt_sha256: sha256(&bytes)?,
                })
            }
        };
        let checkout = (check_checkout && selection.is_some())
            .then(|| checkout_facts(&self.approval))
            .transpose()?;
        let expected = ExpectedCheckpoint {
            binding: &self.binding,
            parent_sha: &self.approval.baseline_sha,
            recipe_sha256: &self.approval.task1_recipe_sha256,
            case_ids: &self.approval.task1_case_ids,
            protected_blobs: &self.approval.protected_blobs,
        };
        let observed = CheckpointObservation {
            task1_output_sha256: &sha256(source.as_bytes())?,
            checkout: checkout.as_ref(),
        };
        match check_checkpoint(&expected, &observed, selection.as_ref()) {
            CheckpointDecision::Wait => Ok(ReceiptCheck::Waiting),
            CheckpointDecision::Failed(reason) => Err(reason),
            CheckpointDecision::Verified(reference) => Ok(ReceiptCheck::Verified(reference, lease)),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn graph() -> Value {
        json!({
            "required_checkpoint": {
                "version": 1, "approval_id": "4ca9b022-7d23-420d-a4fd-12c9934510b3",
                "source": "task1", "proof": "proof", "consumer": "task2"
            },
            "nodes": {
                "task1": {"task":"Recover", "model":"scripted", "functions":["coder::update-file"],
                    "filesystem_root":"/work/task1", "retries":0},
                "proof": {"task":"Wait", "model":"scripted", "functions":[], "reads":"task1",
                    "timeout_ms":120000, "retries":0},
                "task2": {"task":"Wire", "model":"scripted", "functions":["coder::update-file"],
                    "filesystem_root":"/work/task2", "reads":["task1","proof"], "retries":0}
            },
            "output":"task2"
        })
    }

    #[test]
    fn marked_flat_request_lowers_and_round_trips() {
        let req: StartRequest = serde_json::from_value(graph()).unwrap();
        assert!(validate_graph(&req.definition).is_ok());
        let stored = serde_json::to_value(&req.definition).unwrap();
        assert_eq!(
            stored["required_checkpoint"],
            graph()["required_checkpoint"]
        );
        let read_back: WorkflowDef = serde_json::from_value(stored).unwrap();
        assert_eq!(req.definition, read_back);
    }

    #[test]
    fn incompatible_marked_edges_and_node_policies_are_refused() {
        for (path, value) in [
            ("/required_checkpoint/version", json!(2)),
            ("/required_checkpoint/approval_id", json!("../unexpected")),
            ("/nodes/task2/reads", json!(["proof", "task1"])),
            ("/nodes/proof/reads", json!(["task1"])),
            ("/nodes/proof/functions", json!(["coder::read-file"])),
            ("/nodes/task1/functions", json!(["workflow-result::submit"])),
            ("/nodes/task1/functions", json!(["coder::*"])),
            ("/nodes/task1/retries", json!(1)),
            ("/nodes/proof/read_only", json!(true)),
            ("/nodes/task1/on_error", json!("continue")),
            ("/nodes/task1/schema", json!({"type":"string"})),
            ("/output", json!(["task2"])),
        ] {
            let mut graph = graph();
            let (parent, key) = path.rsplit_once('/').unwrap();
            graph.pointer_mut(parent).unwrap()[key] = value;
            let req: StartRequest = serde_json::from_value(graph).unwrap();
            assert!(validate_graph(&req.definition).is_err(), "{path}");
        }
    }

    fn evidence() -> (Binding, GitObservation, Vec<String>, Value) {
        let parents = vec!["1".repeat(40)];
        let binding = Binding {
            version: 1,
            approval_id: "4ca9b022-7d23-420d-a4fd-12c9934510b3".into(),
            approval_sha256: "a".repeat(64),
            repo_id: "workers-local".into(),
            run_id: format!("r_{}", "a".repeat(32)),
            caller_session_id: "call-1".into(),
            idempotency_key: "idem-1".into(),
            sessions: [("task1".into(), "source-1".into())].into(),
        };
        let protected_blobs = [(
            "pinned.py".into(),
            ProtectedBlob {
                mode: "100644".into(),
                oid: "2".repeat(40),
            },
        )]
        .into();
        let checkout = GitObservation {
            commit: "3".repeat(40),
            parents,
            protected_blobs,
            clean_detached: true,
        };
        let cases = vec!["one".into(), "two".into()];
        let receipt = json!({
            "binding": binding, "stage": "task1", "attempt_id": "b".repeat(32),
            "task1_output_sha256": "c".repeat(64), "parent_sha": checkout.parents[0],
            "task1_commit": checkout.commit, "head_before": checkout.commit,
            "head_after": checkout.commit, "recipe_sha256": "d".repeat(64),
            "case_ids": cases, "protected_blobs": checkout.protected_blobs,
            "outcome": "verified",
        });
        (binding, checkout, cases, receipt)
    }

    fn selected(receipt: Value) -> VerifiedSelection {
        let sha256 = "e".repeat(64);
        VerifiedSelection {
            selected: SelectedAttempt {
                attempt_id: "b".repeat(32),
                receipt_sha256: sha256.clone(),
            },
            receipt_sha256: sha256,
            receipt: serde_json::from_value(receipt).unwrap(),
        }
    }

    #[test]
    fn exact_native_receipt_and_clean_checkout_release_the_checkpoint() {
        let (binding, checkout, cases, receipt) = evidence();
        let expected = ExpectedCheckpoint {
            binding: &binding,
            parent_sha: &checkout.parents[0],
            recipe_sha256: &"d".repeat(64),
            case_ids: &cases,
            protected_blobs: &checkout.protected_blobs,
        };
        let observed = CheckpointObservation {
            task1_output_sha256: &"c".repeat(64),
            checkout: Some(&checkout),
        };
        assert_eq!(
            check_checkpoint(&expected, &observed, None),
            CheckpointDecision::Wait
        );
        assert_eq!(
            check_checkpoint(&expected, &observed, Some(&selected(receipt))),
            CheckpointDecision::Verified(ReceiptReference {
                attempt_id: "b".repeat(32),
                receipt_sha256: "e".repeat(64),
                task1_commit: checkout.commit.clone(),
            }),
        );
    }

    #[test]
    fn receipt_deadline_is_observed_under_the_shared_lease() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let reader = file.reopen().unwrap();
        let writer = file.reopen().unwrap();
        let start = 1_000;
        let timeout_ms = 120_000;
        let deadline = start + timeout_ms as i64;
        assert!(!crate::timeout::deadline_reached(
            start,
            timeout_ms,
            deadline - 1
        ));

        let result = lock_receipt(&reader, || {
            assert!(matches!(
                writer.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            crate::timeout::deadline_reached(start, timeout_ms, deadline)
        });
        assert_eq!(result, Err("required checkpoint timed out".into()));
    }

    #[test]
    fn receipt_for_another_observation_cannot_release_the_checkpoint() {
        let (binding, mut checkout, cases, receipt) = evidence();
        let protected = checkout.protected_blobs.clone();
        let parent = checkout.parents[0].clone();
        let expected = ExpectedCheckpoint {
            binding: &binding,
            parent_sha: &parent,
            recipe_sha256: &"d".repeat(64),
            case_ids: &cases,
            protected_blobs: &protected,
        };
        let observed = CheckpointObservation {
            task1_output_sha256: &"c".repeat(64),
            checkout: Some(&checkout),
        };
        for (path, value) in [
            ("/binding/approval_id", json!("another")),
            ("/binding/approval_sha256", json!("f".repeat(64))),
            ("/binding/run_id", json!("another")),
            ("/binding/sessions/task1", json!("another")),
            ("/stage", json!("integrated")),
            ("/attempt_id", json!("f".repeat(32))),
            ("/task1_output_sha256", json!("f".repeat(64))),
            ("/parent_sha", json!("f".repeat(40))),
            ("/task1_commit", json!("f".repeat(40))),
            ("/head_after", json!("f".repeat(40))),
            ("/recipe_sha256", json!("f".repeat(64))),
            ("/case_ids", json!(["one", "one"])),
            ("/protected_blobs/pinned.py/mode", json!("100755")),
            ("/outcome", json!("failed")),
        ] {
            let mut wrong = receipt.clone();
            *wrong.pointer_mut(path).unwrap() = value;
            assert!(
                matches!(
                    check_checkpoint(&expected, &observed, Some(&selected(wrong))),
                    CheckpointDecision::Failed(_)
                ),
                "{path}"
            );
        }
        let mut wrong_hash = selected(receipt.clone());
        wrong_hash.receipt_sha256 = "a".repeat(64);
        assert!(matches!(
            check_checkpoint(&expected, &observed, Some(&wrong_hash)),
            CheckpointDecision::Failed(_)
        ));
        checkout.clean_detached = false;
        let observed = CheckpointObservation {
            task1_output_sha256: &"c".repeat(64),
            checkout: Some(&checkout),
        };
        assert!(matches!(
            check_checkpoint(&expected, &observed, Some(&selected(receipt))),
            CheckpointDecision::Failed(_)
        ));
    }
}
