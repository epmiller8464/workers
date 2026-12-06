// Exercise the normal reserve, dispatch and checkpoint writes with an approved
// run and a scripted Harness at the SDK transport boundary.
use super::*;
use futures_util::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use tokio_tungstenite::tungstenite::Message;

#[derive(Default)]
struct Bus {
    status: Value,
    send_error: String,
    drop_send_reply: bool,
    reject_next_stop: bool,
    sends: Vec<Value>,
    stops: Vec<Value>,
    disposed: Vec<Value>,
    saved: Option<WorkflowRunRecord>,
    cleanup_finished: Arc<tokio::sync::Notify>,
}

impl Bus {
    fn reply(&mut self, function: &str, data: &Value) -> Result<Value, String> {
        match function {
            "state::set" => {
                if data["scope"] == state::SCOPE_RUN {
                    self.saved = Some(serde_json::from_value(data["value"].clone()).unwrap());
                }
            }
            "harness::status" => {
                let mut status = self.status.clone();
                if data.get("idempotency_key") != data.get("session_id")
                    && let Some(report) = status.as_object_mut()
                {
                    report.remove("send_turn_id");
                }
                return Ok(status);
            }
            "harness::send" => {
                self.sends.push(data.clone());
                return Err(self.send_error.clone());
            }
            "harness::stop" => {
                self.stops.push(data.clone());
                if std::mem::take(&mut self.reject_next_stop) {
                    assert!(self.saved.as_ref().unwrap().nodes["task1"].guarded_stop_pending);
                    return Err("temporary stop failure".into());
                }
                if self.stops.len() == 2 {
                    self.cleanup_finished.notify_one();
                }
            }
            "harness::session-tree" => {
                return Ok(json!({"sessions":[{"session_id":data["root_session_id"]}]}));
            }
            "harness::observers::list" => return Ok(json!({"observers":[{"observer_id":"wake"}]})),
            "harness::observers::dispose" => self.disposed.push(data.clone()),
            "workflow::tick" => return Ok(json!({"message_receipt_id":"queued"})),
            "engine::workers::register" => return Ok(json!({"success":true})),
            other => panic!("unexpected dispatch call {other}"),
        }
        Ok(json!({}))
    }
}

struct Dispatch {
    deps: Deps,
    bus: Arc<Mutex<Bus>>,
    server: tokio::task::JoinHandle<()>,
    def: WorkflowDef,
    run: WorkflowRunRecord,
    sid: String,
}

impl Drop for Dispatch {
    fn drop(&mut self) {
        self.deps.iii.shutdown();
        self.server.abort();
    }
}

impl Dispatch {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let bus = Arc::new(Mutex::new(Bus::default()));
        let calls = bus.clone();
        let (connected, ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let welcome = json!({"type":"workerregistered","worker_id":"dispatch-test","features":["observe.v1","observe.v2","local-dispatch.v1"]});
            ws.send(Message::text(welcome.to_string())).await.unwrap();
            connected.send(()).unwrap();
            while let Some(Ok(frame)) = ws.next().await {
                let Message::Text(text) = frame else { continue };
                let req: Value = serde_json::from_str(&text).unwrap();
                if req["type"] != "invokefunction" {
                    continue;
                }
                let function = req["function_id"].as_str().unwrap();
                let mut reply = json!({"type":"invocationresult","invocation_id":req["invocation_id"],"function_id":function});
                let result = {
                    let mut bus = calls.lock().unwrap();
                    let result = bus.reply(function, &req["data"]);
                    if function == "harness::send" && bus.drop_send_reply {
                        continue;
                    }
                    result
                };
                match result {
                    Ok(value) => reply["result"] = value,
                    Err(message) => {
                        reply["error"] = json!({"code":"HANDLER_ERROR","message":message})
                    }
                }
                ws.send(Message::text(reply.to_string())).await.unwrap();
            }
        });
        let (mut deps, _) = super::tests::recording_deps(false);
        deps.iii = Arc::new(iii_sdk::register_worker(&url, Default::default()));
        ready.await.unwrap();
        Arc::make_mut(&mut *deps.cfg.write().await).dispatch_timeout_ms = 500;
        let approved: crate::functions::start::StartRequest =
            serde_json::from_value(crate::checkpoint::tests::graph()).unwrap();
        let def = approved.definition;
        let run = super::tests::fresh_record();
        let sid = ids::attempt_session_id(&run.run_id, "task1", 0);
        Self {
            deps,
            bus,
            server,
            def,
            run,
            sid,
        }
    }

    async fn dispatch(&mut self) -> NodeCheckpoint {
        let floor = self.run.step + 1;
        fire_ready(
            &self.deps,
            &self.def,
            &mut self.run,
            &["task1".into()],
            &BTreeMap::new(),
            floor,
            |_, run| Ok(Some(BoundRun::for_dispatch_test(run, "task1"))),
        )
        .await
        .unwrap();
        self.bus.lock().unwrap().saved.as_ref().unwrap().nodes["task1"].clone()
    }

    async fn lose_ack(&mut self) {
        self.bus.lock().unwrap().drop_send_reply = true;
        let cp = self.dispatch().await;
        assert_eq!(cp.state, NodeState::Pending);
        assert!(cp.dispatch_witness.is_some());
        assert_eq!(
            self.bus.lock().unwrap().sends[0]["idempotency_key"],
            self.sid
        );
    }

    fn status(&self, current: &str, opening: Option<&str>) {
        self.bus.lock().unwrap().status = json!({"session_id":self.sid,"turn_id":current,
            "send_turn_id":opening,"status":"running"});
    }
}

#[tokio::test]
async fn guarded_dispatch_recovers_only_the_opening_turn() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.status("other-turn", Some("first"));
    fixture.bus.lock().unwrap().status["session_id"] = json!("unrelated-session");
    assert_eq!(fixture.dispatch().await.state, NodeState::Pending);
    fixture.status("later", None);
    let cp = fixture.dispatch().await;
    assert_eq!(
        cp.state,
        NodeState::Pending,
        "an uncorrelated turn was adopted"
    );
    assert!(cp.turn_id.is_none());
    fixture.status("first", Some("first"));
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Running);
    assert_eq!(cp.turn_id.as_deref(), Some("first"));
    assert_eq!(cp.pending_at, cp.sent_at);
    let bus = fixture.bus.lock().unwrap();
    assert_eq!(bus.sends.len(), 1);
    assert!(bus.stops.is_empty());
}

#[tokio::test]
async fn guarded_dispatch_stops_a_later_turn_only_in_the_owned_session() {
    let mut fixture = Dispatch::new().await;
    // A collision before the first send cannot authorize cleanup.
    fixture.status("stranger", Some("other"));
    assert_eq!(fixture.dispatch().await.state, NodeState::Failed);
    assert!(fixture.bus.lock().unwrap().stops.is_empty());

    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.status("later", Some("first"));
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Failed, "later turn was adopted");
    assert!(cp.result_error.unwrap().contains("original Harness send"));
    let cleanup = {
        let bus = fixture.bus.lock().unwrap();
        assert!(
            !bus.stops.is_empty(),
            "failed checkpoint left its owned session running"
        );
        bus.cleanup_finished.clone()
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), cleanup.notified())
        .await
        .expect("cleanup did not finish disposing the session's observers");
    let bus = fixture.bus.lock().unwrap();
    assert_eq!(
        bus.stops,
        vec![json!({"session_id":fixture.sid,"quiet_deadlines":true}); 2]
    );
    assert_eq!(
        bus.disposed,
        [json!({"session_id":fixture.sid,"observer_id":"wake"})]
    );
    assert_eq!(bus.sends.len(), 1);
}

#[tokio::test]
async fn guarded_dispatch_retries_a_failed_stop_after_restart() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.status("later", Some("first"));
    fixture.bus.lock().unwrap().reject_next_stop = true;
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.guarded_stop_pending);

    fixture.run = fixture.bus.lock().unwrap().saved.clone().unwrap();
    // Even if status no longer shows the mismatch, only the stop may be retried.
    fixture.status("first", Some("first"));
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Failed);
    assert!(!cp.guarded_stop_pending);
    assert!(cp.result_error.unwrap().contains("original Harness send"));
    let bus = fixture.bus.lock().unwrap();
    assert!(bus.stops.len() >= 2);
    assert!(
        bus.stops
            .iter()
            .all(|stop| stop["session_id"] == fixture.sid)
    );
    assert_eq!(bus.sends.len(), 1);
}

#[tokio::test]
async fn guarded_dispatch_fails_on_an_explicit_refusal() {
    let mut fixture = Dispatch::new().await;
    fixture.bus.lock().unwrap().send_error = "harness/invalid_request: session is read-only".into();
    let cp = fixture.dispatch().await;
    assert_eq!(
        cp.state,
        NodeState::Failed,
        "explicit refusal left the node pending"
    );
    assert!(cp.result_error.unwrap().contains("session is read-only"));
    let bus = fixture.bus.lock().unwrap();
    assert_eq!(bus.sends.len(), 1);
    assert!(bus.stops.is_empty());
}
