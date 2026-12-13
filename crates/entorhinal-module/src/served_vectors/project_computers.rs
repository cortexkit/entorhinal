use super::*;
use crate::{folder_presence::METHOD, watches::PROJECT_COMPUTERS as WATCH, HandlerError};
use tokio::sync::{mpsc, Notify};

const DIR: &str = "project-computers-v1";
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[tokio::test]
async fn project_computers_fleet_vectors() {
    let (gated, fleet) = crate::two_machine_acceptance::fleet_project_computers().await;
    for (name, bytes) in [("old-member-v1.1.json", gated), ("fleet-v1.1.json", fleet)] {
        published_file(DIR, name, vec![format!(
            "  {{\"op\":\"{METHOD}\",\"request\":{{}},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{}}}",
            String::from_utf8(bytes).unwrap()
        )]);
    }
}

#[tokio::test]
async fn project_computers_disabled_vector_and_commit_wake() {
    let f = Fixture::new("presence-disabled").await;
    let handler = &f.handler;
    let unknown = f.success(READER, METHOD, json!({})).await;
    assert!(unknown.get("thisComputer").is_none());
    handler.health.origin.set_daemon(Some(A.into()));
    handler
        .with_store(|store| {
            handler.health.origin.check(store).unwrap();
            Ok(())
        })
        .unwrap();
    // Registration takes canonical paths: macOS temp folders resolve through
    // /private, and Windows canonical paths drop the verbatim prefix.
    let dir = crate::tests::canonical_test_path(&f.dir);
    let root = dir.join("plain-local-folder");
    std::fs::create_dir(&root).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-local","name":"Local notes","roots":[root]}),
    )
    .await;
    let idle = handler.start_folder_presence_observing_idle();
    wait_for_idle(&idle).await;

    let (record, reply) = f.record(METHOD, json!({})).await;
    assert_eq!(reply["result"]["thisComputer"], A);
    let node = f.success(READER, "node.self", json!({})).await;
    assert_eq!(reply["result"]["thisComputer"], node["box_id"]);
    assert_eq!(
        reply["result"]["projects"],
        json!([
            {"projectId":"pj-local","computers":[{"machine":A,"rootKeys":[],"unkeyed":true}]}
        ])
    );
    assert_eq!(reply["result"]["workspaces"], json!([]));
    published_file(DIR, "sharing-disabled-v1.1.json", vec![record]);
    for invalid in [Value::Null, json!([]), json!({"unexpected":true})] {
        assert_eq!(
            refusal(f.outcome(READER, METHOD, invalid).await)["code"],
            "invalid_params"
        );
    }
    let another = dir.join("another-local-folder");
    std::fs::create_dir(&another).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-another","name":"Another project","roots":[another]}),
    )
    .await;
    // The worker had parked on the commit notification before registration.
    // Its next idle event means it has processed the new folder.
    wait_for_idle(&idle).await;
    let reply = f.success(READER, METHOD, json!({})).await;
    assert_eq!(reply["projects"][0]["projectId"], "pj-another");
    assert_eq!(reply["projects"].as_array().unwrap().len(), 2);
    handler.stop_folder_presence().await;
}

struct WatchSink {
    notices: mpsc::UnboundedSender<Vec<u8>>,
    cancel: Notify,
}

#[async_trait::async_trait]
impl crate::watches::WatchTransport for WatchSink {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.notices.send(body).unwrap();
        Ok(())
    }

    async fn ended(&self) {
        self.cancel.notified().await;
    }
}

#[tokio::test]
async fn project_computers_watch_notifies_on_local_presence() {
    let f = Fixture::new("presence-watch").await;
    let handler = &f.handler;
    handler.health.origin.set_daemon(Some(A.into()));
    handler
        .with_store(|store| {
            handler.health.origin.check(store).unwrap();
            Ok(())
        })
        .unwrap();
    let root = crate::tests::canonical_test_path(&f.dir).join("local-folder");
    std::fs::create_dir(&root).unwrap();
    f.success(
        DIRECT,
        "register",
        json!({"projectId":"pj-local","name":"Local notes","roots":[root]}),
    )
    .await;
    let before = f.success(READER, METHOD, json!({})).await;
    assert_eq!(before["projects"], json!([]));

    let (notices, mut received) = mpsc::unbounded_channel();
    let sink = WatchSink {
        notices,
        cancel: Notify::new(),
    };
    let invalid = json!({"method":WATCH,"params":{"cursor":null}}).to_string();
    assert_eq!(
        refusal(handler.serve_watch(&sink, invalid.as_bytes(), READER).await)["code"],
        "invalid_request"
    );
    let request = json!({"method":WATCH,"params":{}}).to_string();
    let stream = handler.serve_watch(&sink, request.as_bytes(), READER);
    let client = async {
        let initial = received.recv().await.unwrap();
        // Registering the folder already committed. Only the reconciler can
        // publish its presence while the watch is open.
        handler.start_folder_presence_observing_idle();
        let changed = received.recv().await.unwrap();
        let after = f.success(READER, METHOD, json!({})).await;
        assert_eq!(after["projects"][0]["computers"][0]["machine"], A);
        sink.cancel.notify_one();
        [initial, changed]
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(stream, client)
    })
    .await;
    handler.stop_folder_presence().await;
    let (outcome, notices) = result.expect("project.computers_watch must report local presence");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    let frames = notices
        .into_iter()
        .enumerate()
        .map(|(seq, bytes)| {
            let notice = String::from_utf8(bytes).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&notice).unwrap(),
                json!({"kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}})
            );
            format!("{{\"type\":\"StreamData\",\"body\":{notice}}}")
        })
        .collect::<Vec<_>>()
        .join(",");
    published_file(DIR, "watch-v1.1.json", vec![format!(
        "  {{\"op\":{WATCH:?},\"request\":{{}},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":{READER_MODULE:?}}},\"frames\":[{frames}]}}"
    )]);
}

async fn wait_for_idle(idle: &tokio::sync::Notify) {
    tokio::time::timeout(std::time::Duration::from_secs(10), idle.notified())
        .await
        .expect("folder presence worker did not settle");
}
