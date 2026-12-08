use iii_sdk::{
    CallRequest, Error, IIIClient, InitOptions, OutputStream, RegisterFunction, register_worker,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};
use tokio::time::sleep;
use workflow::{ids::attempt_session_id, state};

async fn call(client: &IIIClient, id: &str, payload: Value) -> Result<Value, Error> {
    client
        .call(CallRequest {
            function_id: id.to_owned(),
            payload,
            action: None,
            timeout_ms: Some(9000),
        })
        .await
}

async fn wait_for<F, Fut>(what: &str, check: F) -> Value
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<Value>>,
{
    wait_until(what, Duration::from_secs(40), check).await
}

async fn wait_until<F, Fut>(what: &str, timeout: Duration, mut check: F) -> Value
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<Value>>,
{
    let end = Instant::now() + timeout;
    loop {
        if let Some(value) = check().await {
            return value;
        }
        assert!(Instant::now() < end, "timed out waiting for {what}");
        sleep(Duration::from_millis(40)).await;
    }
}

const ORIGINAL_CALLER: &str = "fixture-operator";
const POSITIVE: &str = "01ab0000-1234-4321-8888-000000000001";
const ATTEMPT: &str = "01ab0000123443218888000000000011";
const ROOT: &str = "/persist/caller";
const PRODUCER: &str = "/persist/caller/task1";
const CONSUMER: &str = "/persist/caller/task2";
const STORE: &str = "/persist/booking-proof";
const STORE_ALIAS: &str = "/run/iii/booking-proof";
const WORKFLOW: &str = env!("CARGO_BIN_EXE_workflow");
const REPO_ID: &str = "local:bike-qualification";
const CASE_IDS: [&str; 4] = [
    "test_returns_unique_committed_booking",
    "test_missing_booking",
    "test_wrong_member_or_slot",
    "test_ambiguous_rows",
];

fn digest(bytes: &[u8]) -> String {
    let mut child = Command::new("/usr/bin/sha256sum")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(bytes).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .into()
}

fn git(checkout: &str, args: &[&str]) -> String {
    let output = Command::new("/usr/bin/git")
        .args(["-C", checkout])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().into()
}

fn create_fixture() -> String {
    fs::create_dir_all(PRODUCER).unwrap();
    git(PRODUCER, &["init", "-q"]);
    fs::write(Path::new(PRODUCER).join("fixture.txt"), "seed\n").unwrap();
    fs::write(
        Path::new(PRODUCER).join("protected.txt"),
        "trusted fixture input\n",
    )
    .unwrap();
    git(PRODUCER, &["add", "fixture.txt", "protected.txt"]);
    git(PRODUCER, &["commit", "-qm", "qualification baseline"]);
    git(PRODUCER, &["worktree", "add", "--detach", CONSUMER, "HEAD"]);
    git(PRODUCER, &["rev-parse", "HEAD"])
}

struct Native(Child);

impl Native {
    async fn boot(client: &IIIClient, binary: &str, log: &str, guarded: bool, proxy: &str) -> Self {
        let logfile = File::create(file(&format!("{log}.log"))).unwrap();
        let child = Self(
            Command::new(binary)
                .env_remove("WORKFLOW_REQUIRED_CHECKPOINT")
                .envs(guarded.then_some(("WORKFLOW_REQUIRED_CHECKPOINT", "1")))
                .args(["--url", proxy])
                .stdout(logfile.try_clone().unwrap())
                .stderr(logfile)
                .stdin(Stdio::null())
                .spawn()
                .unwrap(),
        );
        wait_for("Workflow ready", || async {
            call(
                client,
                "workflow::list",
                json!({"caller_session_id": ORIGINAL_CALLER}),
            )
            .await
            .ok()
        })
        .await;
        child
    }

    async fn stop(mut self, client: &IIIClient) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
        wait_for("Workflow disconnected", || async {
            call(
                client,
                "workflow::list",
                json!({"caller_session_id": ORIGINAL_CALLER}),
            )
            .await
            .is_err()
            .then_some(json!(true))
        })
        .await;
    }
}

impl Drop for Native {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn sync_directory(path: &Path) {
    File::open(path).unwrap().sync_all().unwrap();
}

fn private_directory(path: &Path) {
    DirBuilder::new().mode(0o700).create(path).unwrap();
    sync_directory(path.parent().unwrap());
}

fn put(directory: &Path, name: &str, data: &Value) -> Vec<u8> {
    let bytes = serde_json::to_vec(data).unwrap();
    let tmp = directory.join(format!(".{name}.temp"));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&tmp)
        .unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();
    let destination = directory.join(name);
    assert!(!destination.exists(), "fixture has only one store writer");
    fs::rename(tmp, destination).unwrap();
    sync_directory(directory);
    bytes
}

fn open_lease(approval: &str) -> File {
    let path = Path::new(STORE)
        .join("leases")
        .join(format!("{approval}.lock"));
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap()
}

struct Approval {
    id: String,
    digest: String,
    payload: Value,
    request: Value,
}

impl Approval {
    fn freeze(id: &str, key: &str, caller: &str, baseline: &str, task: &str) -> Self {
        let mut request = request(id, task);
        let graph = request.clone();
        let graph_sha256 = digest(&serde_json::to_vec(&graph).unwrap());
        let input = json!({"approval_id":id,"repo_id":REPO_ID,"baseline_sha":baseline});
        request["input"] = input;
        request["idempotency_key"] = json!(key);
        let protected_sha = git(
            PRODUCER,
            &["rev-parse", &format!("{baseline}:protected.txt")],
        );
        let store = Path::new(STORE);
        let lease = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(store.join("leases").join(format!("{id}.lock")))
            .unwrap();
        lease.sync_all().unwrap();
        sync_directory(&store.join("leases"));
        let lease_stat = lease.metadata().unwrap();
        let payload = json!({
            "version":1, "approval_id":id,"repo_id":REPO_ID, "plan_sha256":digest(b"plan"),
            "base_sha":baseline,"baseline_sha":baseline,"caller_session_id":caller,
            "idempotency_key":key, "caller_root":ROOT, "task1_checkout":PRODUCER,
            "task2_checkout":CONSUMER,
            "workflow_binary_sha256":digest(&fs::read(WORKFLOW).unwrap()),
            "runtime_manifest_sha256":digest(&fs::read(file("runtime-manifest.txt")).unwrap()),
            "lease_device":lease_stat.dev(),"lease_inode":lease_stat.ino(),
            "graph":graph,"graph_sha256":graph_sha256,
            "task1_recipe_sha256":digest(b"inert edit"),
            "integrated_recipe_sha256":digest(b"inert integrated control"),
            "task1_case_ids":CASE_IDS,
            "protected_blobs":{"protected.txt":{"mode":"100644","oid":protected_sha}}
        });
        let bytes = put(&store.join("approvals"), &format!("{id}.json"), &payload);
        Self {
            id: id.into(),
            digest: digest(&bytes),
            request,
            payload,
        }
    }

    fn direct_request(&self) -> Value {
        let mut wire = self.request.clone();
        wire["caller_session_id"] = self.payload["caller_session_id"].clone();
        wire["caller_fs_root"] = json!(ROOT);
        wire
    }

    fn claim(&self, run: &str) -> Value {
        let value = json!({
            "version":1, "approval_id":self.id, "approval_sha256":self.digest,
            "repo_id":REPO_ID, "run_id":run, "caller_session_id":self.payload["caller_session_id"],
            "idempotency_key":self.payload["idempotency_key"],
            "sessions":{
                "task1":attempt_session_id(run,"task1",0),
                "proof":attempt_session_id(run,"proof",0),
                "task2":attempt_session_id(run,"task2",0)
            }
        });
        put(
            &Path::new(STORE).join("claims"),
            &format!("{}.json", self.id),
            &value,
        );
        value
    }

    fn bind(&self, run: &str, claim: &Value) -> PathBuf {
        let dir = Path::new(STORE).join("runs").join(run);
        private_directory(&dir);
        private_directory(&dir.join("attempts"));
        put(&dir, "binding.json", claim);
        dir
    }

    fn receipt(&self, binding: &Value, output: &str, head: &str) -> Value {
        json!({
            "binding":binding, "stage":"task1", "attempt_id":ATTEMPT,
            "task1_output_sha256":digest(output.as_bytes()), "parent_sha":self.payload["baseline_sha"],
            "task1_commit":head, "head_before":head, "head_after":head,
            "recipe_sha256":self.payload["task1_recipe_sha256"],"case_ids":CASE_IDS,
            "protected_blobs":self.payload["protected_blobs"], "outcome":"verified"
        })
    }
}

fn select(dir: &Path, receipt: &Value) -> Value {
    let bytes = put(&dir.join("attempts"), &format!("{ATTEMPT}.json"), receipt);
    let hash = digest(&bytes);
    put(
        dir,
        "selected-task1.json",
        &json!({"attempt_id":ATTEMPT,"receipt_sha256":hash}),
    );
    json!({"attempt_id":ATTEMPT,"receipt_sha256":hash,"task1_commit":receipt["task1_commit"]})
}

async fn sweep(client: &IIIClient) {
    call(client, "workflow::sweep", json!({})).await.unwrap();
}

async fn status(client: &IIIClient, run: &str) -> Value {
    call(client, "workflow::status", json!({"run_id":run}))
        .await
        .unwrap()
}

async fn terminal(client: &IIIClient, run: &str, desired: &str) -> Value {
    wait_for(desired, || async {
        sweep(client).await;
        let s = status(client, run).await;
        (s["status"] == desired).then_some(s)
    })
    .await
}

async fn start(client: &IIIClient, req: Value) -> String {
    let reply = call(client, "workflow::start", req).await.unwrap();
    reply["run_id"].as_str().unwrap().into()
}

const MODEL: &str = "bike-scripted";
const PROVIDER: &str = "local-fixture";

const TASK1_TEXT: &str = "exact committed fixture contract";
const EDIT: &str = "coder::update-file";
const SUBMIT: &str = "workflow-result::submit";
const STATE_DIR: &str = "/persist/runtime";

fn request(approval: &str, task: &str) -> Value {
    json!({
        "required_checkpoint":{"version":1,"approval_id":approval,"source":"task1","proof":"proof","consumer":"task2"},
        "nodes":{
            "task1":{"task":format!("BIKE_TASK1:{task}"),"model":MODEL,"provider":PROVIDER,"retries":0,
                "filesystem_root":PRODUCER,"functions":if task=="edit" { vec![EDIT] } else { vec![] }},
            "proof":{"task":"BIKE_PROOF","model":MODEL,"provider":PROVIDER,"reads":"task1",
                "retries":0,"functions":[],"timeout_ms":120000},
            "task2":{"task":"BIKE_TASK2","model":MODEL,"provider":PROVIDER,"reads":["task1","proof"],
                "retries":0,"filesystem_root":CONSUMER,"functions":[]}
        },
        "output":"task2"
    })
}

fn fixture_edit() -> Value {
    json!({"path":"fixture.txt","ops":[{"op":"update_lines","from_line":1,"to_line":1,
        "content":"committed trivial fixture"}]})
}

fn approved_fixture_edit() -> Value {
    let mut edit = fixture_edit();
    edit["fs_scope"] = json!({"boundary":"workspace", "grants":[], "root":PRODUCER});
    edit
}

fn text_reply(text: &str) -> (Value, &'static str) {
    (json!({"type":"text","text":text}), "end")
}

fn tool_reply(function_id: &str, arguments: Value, id: &str) -> (Value, &'static str) {
    (
        json!({"type":"function_call","id":id,"function_id":function_id,"arguments":arguments}),
        "function_call",
    )
}

#[derive(Default)]
struct Observed {
    calls: HashMap<String, Vec<Value>>,
    orchestrator_graph: Option<Value>,
    edits: usize,
}

fn register_model(client: &IIIClient) -> Arc<Mutex<Observed>> {
    let observed = Arc::new(Mutex::new(Observed::default()));
    let model = json!({"id":MODEL,"provider":PROVIDER,"context_window":65536,"max_output_tokens":2048,"supports_tools":true});
    let m = model.clone();
    client.register_function(
        "router::models::list",
        RegisterFunction::new(move |_: Value| Ok::<_, Error>(json!({"models":[m]}))),
    );
    client.register_function(
        "router::models::get",
        RegisterFunction::new(move |_: Value| Ok::<_, Error>(json!({"model":model}))),
    );
    client.register_function(
        "router::models::supports",
        RegisterFunction::new(|_: Value| Ok::<_, Error>(json!({"supported":false}))),
    );
    client.register_function(
        "router::abort",
        RegisterFunction::new(|_: Value| Ok::<_, Error>(json!({"aborted":true}))),
    );
    let observed_chat = observed.clone();
    client.register_function("router::chat",RegisterFunction::new_async(move |input: Value| {
        let observed=observed_chat.clone();
        async move {
            let sid=input["session_id"].as_str().unwrap().to_owned();
            let (index, graph) = {
                let mut observed=observed.lock().unwrap();
                let calls=observed.calls.entry(sid.clone()).or_default();
                let index=calls.len();
                calls.push(input.clone());
                (index,observed.orchestrator_graph.clone())
            };
            let messages = input["messages"].as_array().unwrap();
            let opening = messages.iter().filter(|m|m["role"]=="user").flat_map(|m|m["content"].as_array().unwrap()).filter_map(|m|m["text"].as_str()).find(|t|t.starts_with("BIKE_")).unwrap_or("");
            let (content, stop) = if opening.starts_with("BIKE_CALLER") && index==0 {
                tool_reply("workflow::start",graph.expect("approved graph"),"launch-1")
            } else if opening.starts_with("BIKE_CALLER") {
                text_reply("launch recorded")
            } else if opening.starts_with("BIKE_TASK1:edit") && index==0 {
                tool_reply(EDIT,fixture_edit(),"edit-1")
            } else if opening.starts_with("BIKE_TASK1:early-submit") && index == 0 {
                tool_reply(SUBMIT,json!({"result":{"verified":true}}),"forged-result-1")
            } else if opening.starts_with("BIKE_TASK1:failed") || opening.starts_with("BIKE_TASK1:early-submit") {
                (json!({"type":"text","text":"controlled producer failure"}),"error")
            } else if opening.starts_with("BIKE_TASK1:") {
                text_reply(TASK1_TEXT)
            } else if opening.starts_with("BIKE_ORDINARY") {
                text_reply("ordinary unrestricted Workflow completed")
            } else if opening.starts_with("BIKE_PROOF") {
                text_reply("Agent claims verified")
            } else if opening.starts_with("BIKE_TASK2") {
                while !Path::new("/persist/runtime/finish-consumer").exists() { sleep(Duration::from_millis(40)).await; }
                text_reply("fixture consumer completed")
            } else {
                return Err(Error::Handler(format!("unexpected fixture generation {sid} {opening:?}")));
            };
            let writer: OutputStream=serde_json::from_value(input["writer_ref"].clone()).map_err(|e|Error::Serde(e.to_string()))?;
            let mut message=json!({"role":"assistant","content":[content],"stop_reason":stop,
                "model":MODEL,"provider":PROVIDER,"timestamp":1796300000000_i64});
            let frame = if stop=="error" {
                message["error_message"]=json!("controlled producer failure");
                message["error_kind"]=json!("permanent");
                json!({"type":"error","error":message})
            } else { json!({"type":"done","message":message}) };
            writer.send_text(&frame.to_string()).await?;
            writer.close().await?;
            Ok::<_,Error>(json!({"ok":stop!="error","model":MODEL,"provider":PROVIDER,"stop_reason":stop}))
        }
    }).metadata(json!({"internal":true})));

    let edits = observed.clone();
    client.register_function(
        EDIT,
        RegisterFunction::new(move |arguments: Value| {
            if arguments.get("path") != fixture_edit().get("path")
                || arguments.get("ops") != fixture_edit().get("ops")
                || arguments.get("fs_scope") != approved_fixture_edit().get("fs_scope")
            {
                return Err(Error::Handler("unapproved fixture edit".into()));
            }
            let mut observed = edits.lock().unwrap();
            if observed.edits != 0 {
                return Err(Error::Handler("repeated fixture edit".into()));
            }
            observed.edits += 1;
            fs::write(
                Path::new(PRODUCER).join("fixture.txt"),
                "committed trivial fixture\n",
            )
            .unwrap();
            git(PRODUCER, &["add", "fixture.txt"]);
            git(PRODUCER, &["commit", "-qm", "fixture edit"]);
            Ok::<_, Error>(json!({"applied":true}))
        })
        .description("Commit the approved inert fixture edit.")
        .args_format_value(
            json!({"type":"object","properties":{"path":{"type":"string"},"ops":{"type":"array"}},
            "required":["path","ops"],"additionalProperties":false}),
        ),
    );
    observed
}

async fn hold(client: &IIIClient, sid: &str, function: &str) -> Value {
    wait_for(function, || async {
        let pending = call(client, "approval::list-pending", json!({"session_id":sid}))
            .await
            .unwrap();
        pending["pending"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["function_id"] == function)
            .cloned()
    })
    .await
}

async fn resolve(client: &IIIClient, hold: &Value) -> Result<Value, Error> {
    call(client,"approval::resolve",json!({
        "session_id":hold["session_id"],"function_call_id":hold["function_call_id"],"decision":"allow"
    })).await
}

fn file(name: &str) -> PathBuf {
    Path::new(STATE_DIR).join(name)
}

async fn harness_status(client: &IIIClient, sid: &str) -> Value {
    call(
        client,
        "harness::status",
        json!({"session_id":sid,"verbose":true}),
    )
    .await
    .unwrap()
}

async fn node_result(client: &IIIClient, run: &str, node: &str) -> Value {
    call(
        client,
        "workflow::node-result",
        json!({"run_id":run,"node_uid":node}),
    )
    .await
    .unwrap()["result"]
        .clone()
}

// Only Workflow is connected through this loopback proxy. The operator, engine,
// Harness, Queue, and State remain real and keep their ordinary connections.
// A dropped send reply therefore means Harness really accepted the same request.
#[derive(Default)]
struct Wire {
    sends: Vec<Value>,
    lose_start_reply: bool,
    dropped_start_reply: bool,
    hold_send_for: Option<String>,
    accepted_unacknowledged: Option<Value>,
    ambiguous_status_for: Option<String>,
    ambiguous_probes: usize,
}

#[derive(Clone)]
struct WorkflowWire {
    url: String,
    observed: Arc<Mutex<Wire>>,
}

impl WorkflowWire {
    fn watch(engine_url: &str) -> Self {
        let engine = engine_url.strip_prefix("ws://").unwrap().to_owned();
        assert!(engine.starts_with("127.0.0.1:"));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let observed = Arc::new(Mutex::new(Wire::default()));
        let traces = observed.clone();
        thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                let engine = engine.clone();
                let traces = traces.clone();
                thread::spawn(move || {
                    let _ = bridge(client, TcpStream::connect(engine).unwrap(), traces);
                });
            }
        });
        Self { url, observed }
    }

    fn count(&self, run: &str, node: &str) -> usize {
        let sid = attempt_session_id(run, node, 0);
        self.observed
            .lock()
            .unwrap()
            .sends
            .iter()
            .filter(|message| message["session_id"] == sid)
            .count()
    }
}

#[derive(Clone, Copy)]
enum ReplyFault {
    LoseAcceptedSend,
    AmbiguousStatus,
}

fn proxy_handshake(reader: &mut BufReader<TcpStream>, writer: &mut TcpStream) -> io::Result<()> {
    loop {
        let mut line = Vec::new();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        writer.write_all(&line)?;
        if line == b"\r\n" {
            return Ok(());
        }
    }
}

fn read_frame(reader: &mut impl Read) -> io::Result<(Vec<u8>, Option<Value>)> {
    let mut header = [0u8; 2];
    reader.read_exact(&mut header)?;
    let mut frame = header.to_vec();
    let mut size = u64::from(header[1] & 0x7f);
    match size {
        126 => {
            let mut extended = [0; 2];
            reader.read_exact(&mut extended)?;
            frame.extend(extended);
            size = u64::from(u16::from_be_bytes(extended));
        }
        127 => {
            let mut extended = [0; 8];
            reader.read_exact(&mut extended)?;
            frame.extend(extended);
            size = u64::from_be_bytes(extended);
        }
        _ => {}
    }
    if size > 32 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "oversized qualification frame",
        ));
    }
    let mut mask = [0; 4];
    if header[1] & 0x80 != 0 {
        reader.read_exact(&mut mask)?;
        frame.extend(mask);
    }
    let mut payload = vec![0; size as usize];
    reader.read_exact(&mut payload)?;
    frame.extend(&payload);
    let message = if header[0] == 0x81 {
        for (at, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[at % 4];
        }
        serde_json::from_slice(&payload).ok()
    } else {
        None
    };
    Ok((frame, message))
}

fn error_frame(invocation: &Value) -> Vec<u8> {
    let payload = serde_json::to_vec(&json!({
        "type":"invocationresult", "invocation_id":invocation["invocation_id"],
        "function_id":"harness::status",
        "error":{"code":"qualification/transport_interrupted","message":"indeterminate readback"}
    }))
    .unwrap();
    let mut frame = vec![0x81, 126];
    frame.extend(u16::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend(payload);
    frame
}

fn bridge(client: TcpStream, engine: TcpStream, observed: Arc<Mutex<Wire>>) -> io::Result<()> {
    let mut from_worker = BufReader::new(client.try_clone()?);
    let mut from_engine = BufReader::new(engine.try_clone()?);
    let mut to_engine = engine;
    let mut to_worker = client;
    proxy_handshake(&mut from_worker, &mut to_engine)?;
    proxy_handshake(&mut from_engine, &mut to_worker)?;

    let pending = Arc::new(Mutex::new(HashMap::<String, ReplyFault>::new()));
    let outgoing = observed.clone();
    let requested_faults = pending.clone();
    thread::spawn(move || {
        while let Ok((frame, message)) = read_frame(&mut from_worker) {
            if message.as_ref().is_some_and(|message| {
                message["type"] == "invocationresult"
                    && message["function_id"] == "workflow::start"
                    && message["result"]["run_id"].is_string()
            }) {
                let mut observed = outgoing.lock().unwrap();
                if observed.lose_start_reply {
                    observed.lose_start_reply = false;
                    observed.dropped_start_reply = true;
                    continue;
                }
            }
            if let Some(message) = message
                && let Some(id) = message["invocation_id"].as_str()
                && let Some(session) = message["data"]["session_id"].as_str()
                && message["type"] == "invokefunction"
            {
                let mut observed = outgoing.lock().unwrap();
                let fault = match message["function_id"].as_str() {
                    Some("harness::send") => {
                        observed.sends.push(message["data"].clone());
                        (observed.hold_send_for.as_deref() == Some(session))
                            .then_some(ReplyFault::LoseAcceptedSend)
                    }
                    Some("harness::status")
                        if observed.ambiguous_status_for.as_deref() == Some(session) =>
                    {
                        observed.ambiguous_probes += 1;
                        Some(ReplyFault::AmbiguousStatus)
                    }
                    _ => None,
                };
                if let Some(fault) = fault {
                    requested_faults
                        .lock()
                        .unwrap()
                        .insert(id.to_owned(), fault);
                }
            }
            if to_engine.write_all(&frame).is_err() {
                break;
            }
        }
        let _ = to_engine.shutdown(Shutdown::Both);
    });
    while let Ok((frame, message)) = read_frame(&mut from_engine) {
        if let Some(ref message) = message
            && message["type"] == "invocationresult"
            && let Some(id) = message["invocation_id"].as_str()
        {
            let fault = pending.lock().unwrap().remove(id);
            match fault {
                Some(ReplyFault::LoseAcceptedSend) => {
                    observed.lock().unwrap().accepted_unacknowledged = Some(message.clone());
                    continue;
                }
                Some(ReplyFault::AmbiguousStatus) => {
                    to_worker.write_all(&error_frame(message))?;
                    continue;
                }
                None => {}
            }
        }
        to_worker.write_all(&frame)?;
    }
    to_worker.shutdown(Shutdown::Both)
}

async fn proof_completed(client: &IIIClient, run: &str) {
    let proof = attempt_session_id(run, "proof", 0);
    wait_for("untrusted proof turn completed", || async {
        let state = harness_status(client, &proof).await;
        (state["status"] == "completed").then_some(state)
    })
    .await;
}

async fn no_consumer(client: &IIIClient, wire: &WorkflowWire, run: &str) {
    assert_eq!(wire.count(run, "task2"), 0);
    assert!(
        harness_status(client, &attempt_session_id(run, "task2", 0))
            .await
            .is_null()
    );
}

async fn qualification_config(client: &IIIClient) {
    call(client, "configuration::set", json!({
        "id":"workflow",
        "value":{"sweep_expression":"*/5 * * * * *","max_node_retries":0,"dispatch_timeout_ms":15000}
    })).await.unwrap();
}

async fn denied_receipts(
    client: &IIIClient,
    wire: &WorkflowWire,
    observed: &Mutex<Observed>,
    baseline: &str,
    valid_candidate: &str,
) {
    for (index, scenario) in [
        "failed-task1",
        "early-submit",
        "lost-selection",
        "stale-receipt",
        "wrong-commit",
        "failed-receipt",
        "moved-checkout",
        "dirty-checkout",
        "replaced-lease",
        "lost-store",
        "missing-and-late",
    ]
    .into_iter()
    .enumerate()
    {
        git(
            CONSUMER,
            &["checkout", "--quiet", "--detach", valid_candidate],
        );
        let approval_id = format!("01ab0000-1234-4321-8888-{:012}", index + 101);
        let task = match scenario {
            "failed-task1" => "failed",
            "early-submit" => "early-submit",
            _ => "text",
        };
        let approval = Approval::freeze(&approval_id, scenario, ORIGINAL_CALLER, baseline, task);
        let run = start(client, approval.direct_request()).await;
        let claim = approval.claim(&run);
        let dir = approval.bind(&run, &claim);
        let mut receipt = approval.receipt(&claim, TASK1_TEXT, valid_candidate);
        if matches!(scenario, "failed-task1" | "early-submit") {
            terminal(client, &run, "failed").await;
            if scenario == "early-submit" {
                let producer = attempt_session_id(&run, "task1", 0);
                let record = state::get_run(client, &run).await.unwrap().unwrap();
                assert!(!record.nodes["task1"].submitted);
                assert!(
                    observed.lock().unwrap().calls[&producer]
                        .iter()
                        .any(|call| {
                            call["messages"].as_array().unwrap().iter().any(|message| {
                                message["content"].as_array().is_some_and(|parts| {
                                    parts.iter().any(|part| part["id"] == "forged-result-1")
                                })
                            })
                        })
                );
            }
            assert_eq!(wire.count(&run, "proof"), 0);
            no_consumer(client, wire, &run).await;
            println!(
                "BIKE_LOCAL_DENIED {}",
                json!({"case":scenario,"task2_sends":0})
            );
            continue;
        }

        proof_completed(client, &run).await;
        assert_eq!(node_result(client, &run, "task1").await, TASK1_TEXT);
        assert!(node_result(client, &run, "proof").await.is_null());
        no_consumer(client, wire, &run).await;

        let lease = open_lease(&approval.id);
        lease.lock().unwrap();
        let approvals = Path::new(STORE).join("approvals");
        let unavailable = Path::new(STORE).join("unavailable-approvals");
        let dirty_path = Path::new(CONSUMER).join("untracked.txt");
        let lease_directory = Path::new(STORE).join("leases");
        let lease_path = lease_directory.join(format!("{}.lock", approval.id));
        let old_lease_path = lease_directory.join(format!("{}.old", approval.id));
        match scenario {
            "missing-and-late" => {} // Withhold all receipt writes through the real deadline.
            "lost-store" => {
                fs::rename(&approvals, &unavailable).unwrap();
                sync_directory(Path::new(STORE));
            }
            _ => {
                match scenario {
                    "stale-receipt" => {
                        receipt["task1_output_sha256"] = json!(digest(b"old output"))
                    }
                    "wrong-commit" => receipt["task1_commit"] = json!(baseline),
                    "failed-receipt" => receipt["outcome"] = json!("failed"),
                    "moved-checkout" => {
                        git(CONSUMER, &["checkout", "--quiet", "--detach", baseline]);
                    }
                    "dirty-checkout" => fs::write(&dirty_path, b"dirty").unwrap(),
                    _ => {}
                }
                select(&dir, &receipt);
                if scenario == "lost-selection" {
                    fs::remove_file(dir.join("attempts").join(format!("{ATTEMPT}.json"))).unwrap();
                    sync_directory(&dir.join("attempts"));
                } else if scenario == "replaced-lease" {
                    fs::rename(&lease_path, &old_lease_path).unwrap();
                    OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .mode(0o600)
                        .open(&lease_path)
                        .unwrap()
                        .sync_all()
                        .unwrap();
                    sync_directory(&lease_directory);
                }
            }
        }
        lease.unlock().unwrap();

        if scenario == "missing-and-late" {
            // Leave State untouched. The real five-second Cron sweeps must
            // expire the run after the full approved 120-second proof window.
            let failure = wait_until(
                "five-second Cron sweep expired the proof",
                Duration::from_secs(145),
                || async {
                    let state = status(client, &run).await;
                    (state["status"] == "failed").then_some(state)
                },
            )
            .await;
            let reason = failure["node_errors"]["proof"].as_str().unwrap();
            assert!(reason.contains("timed out") || reason.contains("timeout"));
            let proof = &state::get_run(client, &run).await.unwrap().unwrap().nodes["proof"];
            assert!(proof.finished_at.unwrap() - proof.pending_at.unwrap() >= 120_000);
            select(&dir, &receipt);
            sweep(client).await;
            assert_eq!(status(client, &run).await["status"], "failed");
        } else {
            terminal(client, &run, "failed").await;
        }
        if scenario == "lost-store" {
            fs::rename(&unavailable, &approvals).unwrap();
            sync_directory(Path::new(STORE));
        }
        if scenario == "dirty-checkout" {
            fs::remove_file(dirty_path).unwrap();
        }
        if scenario == "replaced-lease" {
            fs::rename(old_lease_path, lease_path).unwrap();
            sync_directory(&lease_directory);
        }
        no_consumer(client, wire, &run).await;
        println!(
            "BIKE_LOCAL_DENIED {}",
            json!({"case":scenario,"task2_sends":0})
        );
    }
}

// The isolated runner mounts STORE and its read-only alias on one persistent
// host volume, starts iii + the native workers, and sets BIKE_ENGINE_URL.
#[tokio::test]
#[ignore = "requires the pinned isolated iii, Harness, State, Queue, Cron, and Approval Gate runtime"]
async fn real_harness_approval_checkpoint() {
    let engine = std::env::var("BIKE_ENGINE_URL").unwrap();
    let client = register_worker(&engine, InitOptions::default());
    let wire = WorkflowWire::watch(&engine);
    let observed = register_model(&client);
    for child in ["approvals", "claims", "leases", "runs"] {
        private_directory(&Path::new(STORE).join(child));
    }
    let baseline = create_fixture();
    wait_for("real workers", || async {
        let approval = call(&client, "approval::list-pending", json!({}))
            .await
            .ok()?;
        call(
            &client,
            "harness::status",
            json!({"session_id":"nonexistent"}),
        )
        .await
        .ok()?;
        Some(approval)
    })
    .await;

    let caller = "bike-real-orchestrator";
    let approval = Approval::freeze(POSITIVE, "frozen-real-key", caller, &baseline, "edit");

    let old_binary = std::env::var("BIKE_UNGUARDED_WORKFLOW").unwrap();
    let previous = Native::boot(&client, &old_binary, "workflow-old", false, &wire.url).await;
    let old_result = call(&client, "workflow::start", approval.direct_request())
        .await
        .unwrap_err();
    assert!(old_result.to_string().contains("required_checkpoint"));
    assert!(state::list_runs(&client).await.unwrap().is_empty());
    qualification_config(&client).await;
    previous.stop(&client).await;

    let default = Native::boot(&client, WORKFLOW, "workflow-default", false, &wire.url).await;
    let ordinary = start(&client, json!({
        "nodes":{"ordinary":{"task":"BIKE_ORDINARY","model":MODEL,"provider":PROVIDER,"functions":[]}},
        "output":"ordinary"
    })).await;
    terminal(&client, &ordinary, "completed").await;
    assert_eq!(wire.count(&ordinary, "ordinary"), 1);
    assert_eq!(
        node_result(&client, &ordinary, "ordinary").await,
        "ordinary unrestricted Workflow completed"
    );
    default.stop(&client).await;

    let mut native = Native::boot(&client, WORKFLOW, "workflow-guarded", true, &wire.url).await;
    let mut stripped = approval.direct_request();
    stripped
        .as_object_mut()
        .unwrap()
        .remove("required_checkpoint");
    let stripped_error = call(&client, "workflow::start", stripped)
        .await
        .unwrap_err();
    assert!(stripped_error.to_string().contains("marker"));
    let approvals = Path::new(STORE).join("approvals");
    let unavailable = Path::new(STORE).join("unavailable-approvals");
    fs::rename(&approvals, &unavailable).unwrap();
    let invalid_store = call(&client, "workflow::start", approval.direct_request()).await;
    fs::rename(&unavailable, &approvals).unwrap();
    assert!(invalid_store.unwrap_err().to_string().contains("store"));
    assert_eq!(state::list_runs(&client).await.unwrap().len(), 1);
    println!(
        "BIKE_LOCAL_ADMISSION {}",
        json!({
        "old_binary_rejected":true,"stripped_marker_rejected":true,"invalid_store_rejected":true,
        "ordinary_workflow_completed":true
        })
    );

    observed.lock().unwrap().orchestrator_graph = Some(approval.request.clone());
    let response = call(&client, "harness::send", json!({
        "session_id":caller,"model":MODEL,"provider":PROVIDER,"message":"BIKE_CALLER",
        "options":{"functions":{"allow":["workflow::start"]},"metadata":{"fs_scope":{"root":ROOT}},"max_turns":5}
    })).await.unwrap();
    assert_eq!(response["session_id"], caller);
    let launch = hold(&client, caller, "workflow::start").await;
    assert!(
        state::list_runs(&client)
            .await
            .unwrap()
            .into_iter()
            .all(|run| run.caller_session_id.as_deref() != Some(caller))
    );
    assert_eq!(launch["arguments_excerpt"], approval.request);
    fs::write(
        file("held-start.json"),
        serde_json::to_vec(&launch).unwrap(),
    )
    .unwrap();
    wire.observed.lock().unwrap().lose_start_reply = true;
    let launcher = client.clone();
    let lost_launch = tokio::spawn(async move { resolve(&launcher, &launch).await });

    let persisted = wait_for("run persisted after the held start release", || async {
        state::list_runs(&client)
            .await
            .unwrap()
            .into_iter()
            .find(|run| run.caller_session_id.as_deref() == Some(caller))
            .map(|run| json!(run.run_id))
    })
    .await;
    wait_for("original start reply lost on the transport", || async {
        wire.observed
            .lock()
            .unwrap()
            .dropped_start_reply
            .then_some(json!(true))
    })
    .await;
    let mut request = approval.direct_request();
    let run = start(&client, request.clone()).await;
    assert_eq!(persisted, run);
    request["idempotency_key"] = json!("competing-real-key");
    let loser = start(&client, request).await;
    assert_ne!(run, loser);
    sweep(&client).await;
    assert_eq!(wire.count(&run, "task1") + wire.count(&loser, "task1"), 0);
    let task1_id = attempt_session_id(&run, "task1", 0);
    assert!(harness_status(&client, &task1_id).await.is_null());

    let claim = approval.claim(&run);
    sweep(&client).await;
    assert_eq!(wire.count(&run, "task1") + wire.count(&loser, "task1"), 0);
    let dir = approval.bind(&run, &claim);
    sweep(&client).await;
    let edit = hold(&client, &task1_id, EDIT).await;
    assert_eq!(observed.lock().unwrap().edits, 0);
    assert_eq!(edit["arguments_excerpt"], approved_fixture_edit());
    assert_eq!(wire.count(&run, "task1"), 1);
    no_consumer(&client, &wire, &run).await;
    fs::write(file("held-edit.json"), serde_json::to_vec(&edit).unwrap()).unwrap();
    assert_eq!(resolve(&client, &edit).await.unwrap()["resolved"], true);
    terminal(&client, &loser, "failed").await;
    assert_eq!(wire.count(&loser, "task1"), 0);
    no_consumer(&client, &wire, &loser).await;
    proof_completed(&client, &run).await;
    assert_eq!(node_result(&client, &run, "task1").await, TASK1_TEXT);
    assert!(node_result(&client, &run, "proof").await.is_null());
    no_consumer(&client, &wire, &run).await;

    let lease = open_lease(POSITIVE);
    lease.lock().unwrap();
    let lease_alias = Path::new(STORE_ALIAS)
        .join("leases")
        .join(format!("{POSITIVE}.lock"));
    let other = File::open(lease_alias).unwrap();
    assert!(matches!(
        other.try_lock_shared(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    let stat = lease.metadata().unwrap();
    let alias_stat = other.metadata().unwrap();
    assert_eq!(
        (stat.dev(), stat.ino()),
        (alias_stat.dev(), alias_stat.ino())
    );

    let candidate = git(PRODUCER, &["rev-parse", "HEAD"]);
    assert_eq!(git(PRODUCER, &["rev-parse", "HEAD^"]), baseline);
    assert_eq!(
        git(PRODUCER, &["show", "HEAD:fixture.txt"]),
        "committed trivial fixture"
    );
    assert_eq!(git(PRODUCER, &["status", "--porcelain"]), "");
    assert_eq!(git(CONSUMER, &["rev-parse", "HEAD"]), baseline);
    git(CONSUMER, &["checkout", "--quiet", "--detach", &candidate]);
    assert_eq!(git(CONSUMER, &["status", "--porcelain"]), "");
    let proof_ref = select(&dir, &approval.receipt(&claim, TASK1_TEXT, &candidate));
    let first = native.0.id();
    native.stop(&client).await;
    lease.unlock().unwrap();

    let task2_id = attempt_session_id(&run, "task2", 0);
    wire.observed.lock().unwrap().hold_send_for = Some(task2_id.clone());
    native = Native::boot(
        &client,
        WORKFLOW,
        "workflow-after-selection",
        true,
        &wire.url,
    )
    .await;
    let second = native.0.id();
    let acknowledgement = wait_for("real Harness accepted Task 2", || async {
        wire.observed
            .lock()
            .unwrap()
            .accepted_unacknowledged
            .clone()
    })
    .await;
    assert_eq!(acknowledgement["result"]["session_id"], task2_id);
    assert!(matches!(
        lease.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    {
        let observed = wire.observed.lock().unwrap();
        let sent = observed
            .sends
            .iter()
            .find(|send| send["session_id"] == task2_id)
            .unwrap();
        assert_eq!(sent["options"]["metadata"]["fs_scope"]["root"], CONSUMER);
        assert_eq!(sent["idempotency_key"], task2_id);
        assert_eq!(sent["opening_only"], true);
    }
    let accepted = harness_status(&client, &task2_id).await;
    assert_eq!(accepted["status"], "running");
    let record = state::get_run(&client, &run).await.unwrap().unwrap();
    let witness =
        serde_json::to_value(record.nodes["task2"].dispatch_witness.as_ref().unwrap()).unwrap();
    assert_eq!(
        witness,
        json!({
            "run_id":run, "node":"task2", "session_id":task2_id, "approval_sha256":approval.digest,
            "proof":proof_ref, "checkout":CONSUMER
        })
    );
    assert_eq!(status(&client, &run).await["nodes"]["task2"], "pending");
    native.stop(&client).await;

    {
        let mut observed = wire.observed.lock().unwrap();
        observed.hold_send_for = None;
        observed.ambiguous_status_for = Some(task2_id.clone());
    }
    native = Native::boot(
        &client,
        WORKFLOW,
        "workflow-after-harness-acceptance",
        true,
        &wire.url,
    )
    .await;
    let third = native.0.id();
    wait_for(
        "Workflow probed the unacknowledged Harness turn",
        || async {
            sweep(&client).await;
            (wire.observed.lock().unwrap().ambiguous_probes > 0).then_some(json!(true))
        },
    )
    .await;
    for _ in 0..3 {
        sweep(&client).await;
        sleep(Duration::from_millis(100)).await;
    }
    assert!(wire.observed.lock().unwrap().ambiguous_probes > 0);
    assert_eq!(wire.count(&run, "task2"), 1);
    assert_eq!(status(&client, &run).await["nodes"]["task2"], "pending");
    wire.observed.lock().unwrap().ambiguous_status_for = None;
    wait_for("Workflow adopted original native session", || async {
        sweep(&client).await;
        let run_state = status(&client, &run).await;
        (run_state["nodes"]["task2"] == "running").then_some(run_state)
    })
    .await;
    let recovered = state::get_run(&client, &run).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(recovered.nodes["task2"].dispatch_witness.as_ref().unwrap()).unwrap(),
        witness
    );
    assert_eq!(
        recovered.nodes["task2"].session_id.as_deref(),
        Some(task2_id.as_str())
    );
    assert_eq!(
        harness_status(&client, &task2_id).await["turn_id"],
        accepted["turn_id"]
    );

    fs::write(file("finish-consumer"), []).unwrap();
    terminal(&client, &run, "completed").await;
    let actual = {
        let observed = observed.lock().unwrap();
        assert_eq!(observed.edits, 1);
        let calls = &observed.calls[&task2_id];
        assert_eq!(calls.len(), 1);
        let message = calls[0]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "user")
            .flat_map(|message| message["content"].as_array().unwrap())
            .filter_map(|content| content["text"].as_str())
            .find(|text| text.starts_with("BIKE_TASK2"))
            .unwrap();
        let payload = message
            .split_once("<workflow_input")
            .unwrap()
            .1
            .split_once(">\n")
            .unwrap()
            .1
            .split_once("\n</workflow_input>")
            .unwrap()
            .0;
        serde_json::from_str::<Value>(payload).unwrap()
    };
    assert_eq!(actual, json!({"task1":TASK1_TEXT,"proof":proof_ref}));
    assert_eq!(wire.count(&run, "task1"), 1);
    assert_eq!(wire.count(&run, "task2"), 1);
    assert_eq!(git(PRODUCER, &["rev-list", "--count", "HEAD"]), "2");
    // A Workflow disconnect can also settle the unsettled Approval Gate RPC.
    // The wire tap already established that the original start reply was lost.
    let release_observation = lost_launch.await.unwrap();
    println!(
        "BIKE_LOCAL_PASS {}",
        json!({
            "run":run,"lost_start_reply":true,"release_rpc_returned":release_observation.is_ok(),
            "competing_run":loser,"competing_sends":0,"claim_only_sends":0,
            "task1_sends":1,"edits":1,"task2_sends":1,"resends_while_ambiguous":0,"same_witness":true,
            "task2_generations":1,"task2_session":task2_id,"task2_turn":accepted["turn_id"],"input":actual,
            "workflow_pids":[first,second,third],"lease_inode":stat.ino(),"candidate":candidate
        })
    );
    denied_receipts(&client, &wire, &observed, &baseline, &candidate).await;
    native.stop(&client).await;
    client.shutdown_async().await;
}
