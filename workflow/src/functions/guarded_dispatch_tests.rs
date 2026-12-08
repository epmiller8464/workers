// Exercise the normal reserve, dispatch and checkpoint writes with an approved
// run and a scripted Harness at the SDK transport boundary.
use super::*;
use futures_util::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use tokio_tungstenite::tungstenite::Message;

#[derive(Default)]
struct Bus {
    status: Value,
    reject_status: bool,
    send_reply: Value,
    send_error: String,
    drop_send_reply: bool,
    reject_next_stop: bool,
    stop_unacknowledged: bool,
    live_after_stops: BTreeSet<usize>,
    reject_stop: Option<usize>,
    sends: Vec<Value>,
    stops: Vec<Value>,
    observers: Vec<String>,
    disposed: Vec<Value>,
    reject_dispose: Option<String>,
    saved: Option<WorkflowRunRecord>,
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
                if self.reject_status {
                    return Err("temporary status failure".into());
                }
                let mut status = self.status.clone();
                if data.get("idempotency_key") != data.get("session_id")
                    && let Some(report) = status.as_object_mut()
                {
                    report.remove("send_turn_id");
                    report.remove("guarded_send_turn_id");
                }
                return Ok(status);
            }
            "harness::send" => {
                self.sends.push(data.clone());
                if self.send_error.is_empty() {
                    return Ok(self.send_reply.clone());
                }
                return Err(self.send_error.clone());
            }
            "harness::stop" => {
                self.stops.push(data.clone());
                let number = self.stops.len();
                if std::mem::take(&mut self.reject_next_stop) || self.reject_stop == Some(number) {
                    assert!(self.saved.as_ref().unwrap().nodes["task1"].guarded_stop_pending);
                    return Err("temporary stop failure".into());
                }
                if self.live_after_stops.contains(&number) {
                    self.status["turn_id"] = json!(format!("queued-{number}"));
                    self.status["status"] = json!("running");
                } else if !self.stop_unacknowledged {
                    self.status["status"] = json!("cancelled");
                    self.status["expects_wake"] = json!(!self.observers.is_empty());
                    self.status["wake_retirement_suppressed"] = json!(true);
                }
                return Ok(json!({"stopping": !self.stop_unacknowledged}));
            }
            "harness::session-tree" => {
                let root = &data["root_session_id"];
                return Ok(
                    json!({"root_session_id":root,"complete":true,"sessions":[{"session_id":root}]}),
                );
            }
            "harness::observers::list" => {
                let observers: Vec<_> = self
                    .observers
                    .iter()
                    .map(|id| json!({"observer_id": id}))
                    .collect();
                return Ok(json!({"observers":observers}));
            }
            "harness::observers::dispose" => {
                let id = data["observer_id"].as_str().unwrap();
                if self.reject_dispose.as_deref() == Some(id) {
                    return Err("temporary disposal failure".into());
                }
                self.disposed.push(data.clone());
                let removed = self.observers.iter().any(|observer| observer == id);
                self.observers.retain(|observer| observer != id);
                return Ok(json!({"removed":removed}));
            }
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
        let bus = Arc::new(Mutex::new(Bus {
            observers: vec!["wake".into()],
            ..Bus::default()
        }));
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
        let bus = self.bus.lock().unwrap();
        assert_eq!(bus.sends[0]["idempotency_key"], self.sid);
        assert_eq!(bus.sends[0]["opening_only"], true);
    }

    async fn reconcile(&mut self) -> NodeCheckpoint {
        crate::reconcile::reconcile_run(&self.deps, &self.def, &mut self.run)
            .await
            .unwrap();
        self.run.nodes["task1"].clone()
    }

    fn status(&self, current: &str, opening: Option<&str>) {
        self.bus.lock().unwrap().status = json!({"session_id":self.sid,"turn_id":current,
            "send_turn_id":opening,"guarded_send_turn_id":opening,"status":"running"});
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
    fixture.bus.lock().unwrap().status["guarded_send_turn_id"] = Value::Null;
    assert_eq!(fixture.dispatch().await.state, NodeState::Pending);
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
async fn guarded_dispatch_recovers_legacy_witnesses_with_the_original_evidence() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.run.nodes.get_mut("task1").unwrap().guarded_opening = false;
    fixture.status("first", Some("first"));
    fixture.bus.lock().unwrap().status["guarded_send_turn_id"] = Value::Null;
    let checkpoint = fixture.dispatch().await;
    assert_eq!(checkpoint.state, NodeState::Running);
    assert_eq!(checkpoint.turn_id.as_deref(), Some("first"));
    assert_eq!(fixture.bus.lock().unwrap().sends.len(), 1);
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
    let cp = fixture.reconcile().await;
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
async fn guarded_stop_retries_an_unacknowledged_stop_while_the_session_is_live() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.status("later", Some("first"));
    fixture.bus.lock().unwrap().stop_unacknowledged = true;
    let cp = fixture.dispatch().await;
    assert!(cp.guarded_stop_pending);
    assert_eq!(cp.state, NodeState::Pending);
    {
        let mut bus = fixture.bus.lock().unwrap();
        assert_eq!(bus.stops.len(), 1);
        assert!(bus.disposed.is_empty());
        bus.status["status"] = json!("completed");
        bus.status["expects_wake"] = json!(false);
    }
    fixture.run = fixture.bus.lock().unwrap().saved.clone().unwrap();
    let cp = fixture.reconcile().await;
    assert_eq!(cp.state, NodeState::Failed);
    assert!(!cp.guarded_stop_pending);
    let bus = fixture.bus.lock().unwrap();
    assert!(bus.stops.len() >= 2);
    assert_eq!(bus.sends.len(), 1);
}

#[tokio::test]
async fn guarded_stop_checks_the_current_turn_after_both_positive_replies() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.status("later", Some("first"));
    fixture.bus.lock().unwrap().live_after_stops = BTreeSet::from([1, 3]);

    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.guarded_stop_pending);
    assert!(fixture.bus.lock().unwrap().disposed.is_empty());

    let cp = fixture.reconcile().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.guarded_stop_pending);
    assert_eq!(fixture.bus.lock().unwrap().disposed.len(), 1);

    let cp = fixture.reconcile().await;
    assert_eq!(cp.state, NodeState::Failed);
    assert!(!cp.guarded_stop_pending);
    assert_eq!(fixture.bus.lock().unwrap().sends.len(), 1);
}

#[tokio::test]
async fn guarded_stop_retries_partial_disposal_and_a_failed_final_stop_after_restart() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.status("later", Some("first"));
    {
        let mut bus = fixture.bus.lock().unwrap();
        bus.observers.push("second".into());
        bus.reject_dispose = Some("second".into());
        bus.reject_stop = Some(3);
    }
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.guarded_stop_pending);
    {
        let mut bus = fixture.bus.lock().unwrap();
        assert_eq!(bus.observers, ["second"]);
        assert_eq!(bus.stops.len(), 1);
        bus.reject_dispose = None;
        fixture.run = bus.saved.clone().unwrap();
    }

    let cp = fixture.reconcile().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.guarded_stop_pending);
    {
        let bus = fixture.bus.lock().unwrap();
        assert!(bus.observers.is_empty());
        assert_eq!(bus.stops.len(), 3);
        fixture.run = bus.saved.clone().unwrap();
        assert!(fixture.run.nodes["task1"].guarded_stop_pending);
    }

    let cp = fixture.reconcile().await;
    assert_eq!(cp.state, NodeState::Failed);
    assert!(!cp.guarded_stop_pending);
    let bus = fixture.bus.lock().unwrap();
    assert_eq!(bus.disposed.len(), 2);
    assert_eq!(bus.stops.len(), 5);
    assert_eq!(bus.sends.len(), 1);
}

#[tokio::test]
async fn guarded_status_probe_times_out_without_sending_or_stopping_an_unowned_session() {
    let mut fixture = Dispatch::new().await;
    fixture.bus.lock().unwrap().reject_status = true;
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.dispatch_witness.is_none());
    assert!(cp.send_failed_at.is_some());
    fixture.def.nodes.get_mut("task1").unwrap().timeout_ms = Some(1);
    fixture.run.nodes.get_mut("task1").unwrap().send_failed_at = Some(fixture.deps.now_ms() - 1);
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Failed);
    assert!(
        cp.result_error
            .unwrap()
            .contains("temporary status failure")
    );
    let bus = fixture.bus.lock().unwrap();
    assert!(bus.sends.is_empty());
    assert!(bus.stops.is_empty());
}

#[tokio::test]
async fn guarded_dispatch_expires_an_unconfirmed_send_without_resending_or_stopping() {
    let mut fixture = Dispatch::new().await;
    fixture.lose_ack().await;
    fixture.def.nodes.get_mut("task1").unwrap().timeout_ms = Some(1);
    fixture.run.nodes.get_mut("task1").unwrap().sent_at = Some(fixture.deps.now_ms() - 1);
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Failed);
    assert!(cp.result_error.unwrap().contains("node timeout"));
    let bus = fixture.bus.lock().unwrap();
    assert_eq!(bus.sends.len(), 1);
    assert!(bus.stops.is_empty());
}

#[tokio::test]
async fn guarded_dispatch_requires_an_opening_only_acknowledgement() {
    let mut fixture = Dispatch::new().await;
    fixture.bus.lock().unwrap().send_reply =
        json!({"session_id":fixture.sid,"turn_id":"other","accepted":true,"merged":true});
    let cp = fixture.dispatch().await;
    assert_eq!(cp.state, NodeState::Pending);
    assert!(cp.turn_id.is_none());
}

#[tokio::test]
async fn guarded_reconciliation_persists_and_retries_a_later_turn_stop() {
    let mut fixture = Dispatch::new().await;
    fixture.bus.lock().unwrap().send_reply =
        json!({"session_id":fixture.sid,"turn_id":"first","accepted":true,"opened":true});
    assert_eq!(fixture.dispatch().await.state, NodeState::Running);
    fixture.status("later", Some("first"));
    fixture.bus.lock().unwrap().reject_next_stop = true;
    let checkpoint = fixture.reconcile().await;
    assert!(checkpoint.guarded_stop_pending);
    assert!(matches!(
        crate::timeout::timeout_action(&checkpoint, 1, 0, fixture.deps.now_ms() + 10),
        crate::timeout::TimeoutAction::StillWaiting
    ));
    assert!(matches!(
        decide(&fixture.def, &fixture.run),
        TickDecision::Park
    ));

    fixture.run = fixture.bus.lock().unwrap().saved.clone().unwrap();
    fixture.status("first", Some("first"));
    let checkpoint = fixture.reconcile().await;
    assert_eq!(checkpoint.state, NodeState::Failed);
    assert!(!checkpoint.guarded_stop_pending);
    let bus = fixture.bus.lock().unwrap();
    assert_eq!(bus.sends.len(), 1);
    assert!(bus.stops.len() >= 2);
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
