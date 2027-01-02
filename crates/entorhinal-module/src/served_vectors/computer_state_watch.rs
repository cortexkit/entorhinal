use super::{
    bus_changes_tests::Published, published_file, refusal, Fixture, CORE, DIRECT, INCARNATION,
};
use crate::{
    tests::{app_stamp, flow_stamp, phone_stamp, reserved},
    watches::{WatchTransport, COMPUTER_STATE as WATCH},
    HandlerError, HandlerOutcome, ProjectsHandler, RouteAdmission, RouteKey,
};
use entorhinal_core::{
    computer_removal::{RemovalObservation, RemovedBy},
    hub_reconcile::{Cause, Incident, IncidentIdentity, PendingReconcile},
    RegistryStore,
};
use serde_json::{json, Value};
use std::time::Duration;
use subc_protocol::Principal;
use tokio::{
    sync::{mpsc, Notify},
    time::timeout,
};

const APP: RouteKey = (910, 1);
const PHONE: RouteKey = (911, 1);
const FLOW: RouteKey = (912, 1);
const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Sink {
    notices: Option<mpsc::UnboundedSender<Vec<u8>>>,
    accept: Notify,
    cancel: Notify,
}

impl Sink {
    fn new() -> (Self, mpsc::UnboundedReceiver<Vec<u8>>) {
        let (notices, received) = mpsc::unbounded_channel();
        (
            Self {
                notices: Some(notices),
                ..Self::default()
            },
            received,
        )
    }
}

#[async_trait::async_trait]
impl WatchTransport for Sink {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.notices
            .as_ref()
            .expect("a refused watch must not emit")
            .send(body)
            .unwrap();
        self.accept.notified().await;
        Ok(())
    }

    async fn ended(&self) {
        self.cancel.notified().await;
    }
}

fn request(params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":WATCH,"params":params})).unwrap()
}

async fn next(
    received: &mut mpsc::UnboundedReceiver<Vec<u8>>,
    seq: u64,
    changed: &[&str],
) -> String {
    let bytes = timeout(WAIT, received.recv())
        .await
        .expect("computer state notice")
        .unwrap();
    let notice = String::from_utf8(bytes).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&notice).unwrap(),
        json!({
            "kind":"changed", "changed":changed, "cursor":{"incarnation":INCARNATION,"seq":seq}
        })
    );
    format!("{{\"type\":\"StreamData\",\"body\":{notice}}}")
}

async fn quiet(received: &mut mpsc::UnboundedReceiver<Vec<u8>>) {
    assert!(
        timeout(Duration::from_millis(350), received.recv())
            .await
            .is_err(),
        "unexpected extra computer state notice"
    );
}

fn open_incident(handler: &ProjectsHandler) -> Incident {
    handler
        .with_store(|store| {
            let identity = IncidentIdentity {
                incident_id: "bc".repeat(16),
                fleet_id: "cd".repeat(16),
                hub_id: "ac".repeat(32),
                origin: "ef".repeat(16),
            };
            store.initialize_hub_join_replay(&identity.hub_id)?;
            let installed = store.reconcile_installed_log()?.unwrap();
            let incident = store
                .record_hub_reconcile_incident(
                    &installed,
                    &identity,
                    Cause::ListsParted,
                    1,
                    Some(0),
                )?
                .unwrap();
            crate::hub_move::restore_reconcile_fence(
                &handler.health,
                store.installed_hub_id()?,
                &incident,
            );
            Ok(incident)
        })
        .unwrap()
}

fn start_repair(
    store: &RegistryStore,
    identity: &IncidentIdentity,
) -> Result<(), entorhinal_core::RegistryError> {
    let id = &identity.incident_id;
    store.record_hold_acknowledged(id)?;
    store.record_start_plan(id, "recovery", &[])?;
    store.record_start_acknowledged(id, "recovery", &[])?;
    let digest = "ad".repeat(32);
    store.reset_for_reconcile(
        &PendingReconcile {
            incident_id: id.clone(),
            fleet_id: identity.fleet_id.clone(),
            hub_id: identity.hub_id.clone(),
            backup_path: store.preserve_pre_reconcile_backup(100, &digest)?,
            report_digest: digest,
            common_prefix: 0,
            target_hub_head: 0,
            target_tip_sha256: "bf".repeat(32),
            plan: json!({"entries":[],"outcomes":{}}),
            step: 0,
        },
        &[],
    )?;
    Ok(())
}

#[tokio::test]
async fn computer_state_watch_records_transitions() {
    let f = Fixture::new("computer-state-watch").await;
    let handler = &f.handler;
    for (route, principal, stamp) in [
        (APP, reserved("callosum"), app_stamp()),
        (PHONE, reserved("callosum"), phone_stamp(None)),
        (FLOW, Principal::Direct, flow_stamp(Some("fl_nightly"))),
    ] {
        handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(principal), Some(&stamp)),
        );
    }
    let empty = request(json!({}));
    let sink = Sink::default();
    let phone = refusal(handler.serve_watch(&sink, &empty, PHONE).await);
    assert_eq!(phone["code"], "caller_forbidden");
    for (route, code) in [
        (CORE, "caller_forbidden"),
        (FLOW, "flow_scope_not_admitted"),
    ] {
        assert_eq!(
            refusal(handler.serve_watch(&sink, &empty, route).await)["code"],
            code
        );
    }
    for params in [Value::Null, json!([]), json!({"cursor":null})] {
        assert_eq!(
            refusal(handler.serve_watch(&sink, &request(params), APP).await)["code"],
            "invalid_request"
        );
    }

    let (sink, mut received) = Sink::new();
    let stream = handler.serve_watch(&sink, &empty, APP);
    let client = async {
        let opening = next(&mut received, 0, &["reconcile", "rest"]).await;
        // The opening read is complete, but the transport is still blocked.
        // Returning from the send must not lose the intervening rest change.
        handler
            .apply_removal_observation(
                RemovalObservation::Removed {
                    at_ms: 40,
                    by: RemovedBy::OtherDevice,
                    box_id: Some("ac".repeat(16)),
                },
                true,
            )
            .await
            .unwrap();
        assert!(handler.health.fence.is_active());
        sink.accept.notify_one();
        let resting = next(&mut received, 1, &["rest"]).await;
        sink.accept.notify_one();
        quiet(&mut received).await;

        handler
            .apply_removal_observation(RemovalObservation::InAccount, true)
            .await
            .unwrap();
        assert!(!handler.health.fence.is_active());
        let working = next(&mut received, 2, &["rest"]).await;
        sink.accept.notify_one();
        quiet(&mut received).await;

        let incident = open_incident(handler);
        let diverged = next(&mut received, 3, &["reconcile"]).await;
        sink.accept.notify_one();
        quiet(&mut received).await;

        handler
            .with_store(|store| {
                start_repair(store, &incident.identity)?;
                let id = &incident.identity.incident_id;
                store.advance_hub_reconcile(id, 0, 1)?;
                store.clear_incident_if_started(id)
            })
            .unwrap();
        let synced = next(&mut received, 4, &["reconcile"]).await;
        sink.accept.notify_one();
        quiet(&mut received).await;
        sink.cancel.notify_one();
        [opening, resting, working, diverged, synced].join(",")
    };
    let (outcome, frames) = tokio::join!(stream, client);
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    assert!(handler.bus_changes_task.lock().unwrap().is_none());
    crate::tests::stop_store_tasks(handler).await;

    published_file("computer-state-watch-v1", "watch.json", vec![
        format!("  {{\"op\":{WATCH:?},\"request\":{{}},\"audience\":\"app\",\"principal\":{{\"kind\":\"reserved\",\"moduleId\":\"callosum\"}},\"frames\":[{frames}]}}"),
        format!("  {{\"op\":{WATCH:?},\"request\":{{}},\"audience\":\"phone\",\"principal\":{{\"kind\":\"reserved\",\"moduleId\":\"callosum\"}},\"error\":{phone}}}"),
    ]);
}

#[tokio::test]
async fn computer_state_watch_skips_repair_progress_and_keeps_the_bus_publisher() {
    let f = Fixture::new("computer-state-watch-bus").await;
    let handler = &f.handler;
    let incident = open_incident(handler);
    handler
        .with_store(|store| start_repair(store, &incident.identity))
        .unwrap();
    let mut published = Published::start(handler, Default::default());
    let marker = published.next_reconcile_token().await;
    published.idle().await;

    let empty = request(json!({}));
    let (sink, mut received) = Sink::new();
    let stream = handler.serve_watch(&sink, &empty, DIRECT);
    let client = async {
        next(&mut received, 0, &["reconcile", "rest"]).await;
        sink.accept.notify_one();
        let id = &incident.identity.incident_id;
        handler
            .with_store(|store| {
                store.advance_hub_reconcile(id, 0, 1)?;
                assert_eq!(store.hub_reconcile_status()?.unwrap().done, 1);
                Ok(())
            })
            .unwrap();
        // Even when another signal prompts a read, a completed replay step
        // does not change either status token.
        handler.health.fence.changed.notify_waiters();
        quiet(&mut received).await;
        published.assert_no_reconcile_put();

        handler
            .with_store(|store| store.clear_incident_if_started(id))
            .unwrap();
        next(&mut received, 1, &["reconcile"]).await;
        sink.accept.notify_one();
        assert_ne!(published.next_reconcile_token().await, marker);
        quiet(&mut received).await;
        published.assert_no_reconcile_put();
        sink.cancel.notify_one();
    };
    let (outcome, ()) = tokio::join!(stream, client);
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    handler.stop_bus_changes().await;
}
