#[path = "support/real_engine.rs"]
mod real_engine;

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use github::{config::Config, configuration::ConfigCell, events, functions};
use real_engine::{RealEngine, call};
use serde_json::json;
use tokio::sync::RwLock;

fn staged_executable(variable: &str) -> String {
    let path = std::env::var(variable)
        .unwrap_or_else(|_| panic!("SCOOTER_NATIVE_UNAVAILABLE: {variable} is missing"));
    assert!(
        Path::new(&path).is_absolute()
            && Command::new(&path)
                .arg("--version")
                .output()
                .is_ok_and(|output| output.status.success()),
        "SCOOTER_NATIVE_UNAVAILABLE: {variable} is unusable"
    );
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the staged real Engine and gh fixture"]
async fn typed_pr_view_returns_exact_head() {
    staged_executable("III_ENGINE_BIN");
    let gh_executable = staged_executable("SCOOTER_PR_VIEW_GH");
    let config: ConfigCell = Arc::new(RwLock::new(Arc::new(Config {
        gh_executable,
        ..Config::default()
    })));
    let engine = RealEngine::start().await.expect("real Engine is required");
    let worker = engine.client("github").await;
    let caller = engine.client("scooter-proof").await;
    let emitter = events::register_on_called(&worker);
    functions::register_all(&worker, &config, &emitter);
    engine.function(&caller, functions::pr::VIEW_ID).await;
    let response = call(
        &caller,
        functions::pr::VIEW_ID,
        json!({"repo": "iii-hq/workers", "number": 1998}),
    )
    .await
    .expect("the registered PR view runs the gh fixture");

    let value = &response["value"];
    assert_eq!(value["number"], 1998);
    assert_eq!(
        value["headRefName"],
        "andersonleal/mot-6005-workflow-a-run-cannot-give-its-nodes"
    );
    assert_eq!(value["baseRefName"], "main");
    assert_eq!(value["isDraft"], false);
    assert_eq!(
        value["headRefOid"], "4686bb42715d90b80319700979a10ac9ad7e8df4",
        "PR view must return the exact headRefOid"
    );
    println!("SCOOTER_NATIVE_OK {value}");
    caller.shutdown_async().await;
    worker.shutdown_async().await;
}
