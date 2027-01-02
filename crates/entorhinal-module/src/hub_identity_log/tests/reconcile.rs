use async_trait::async_trait;
use entorhinal_core::hub_reconcile::IncidentIdentity;
use subc_protocol::Principal;

use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    hub_reconcile::{
        callosum::{HoldOutcome, PermissionRecoveryClient, PermissionRecoveryStatus},
        APPLY, REPORT, STATUS,
    },
    served_vectors::bus_changes_tests::{reconcile_token, Published, KEYS},
    RouteAdmission, RouteKey,
};

use super::*;

struct Recovery {
    events: Mutex<Vec<&'static str>>,
    hold: Mutex<Option<Result<HoldOutcome, HandlerError>>>,
    start: Mutex<Option<Result<HoldOutcome, HandlerError>>>,
    after_confirm: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    slot: Arc<Mutex<Option<RegistryStore>>>,
    phase: Mutex<Option<&'static str>>,
}

#[async_trait]
impl PermissionRecoveryClient for Recovery {
    async fn advertises_permission_recovery(&self, _: Instant) -> Result<bool, HandlerError> {
        self.events.lock().unwrap().push("capability");
        Ok(true)
    }

    async fn hold(&self, _: &IncidentIdentity, _: Instant) -> Result<HoldOutcome, HandlerError> {
        self.events.lock().unwrap().push("hold");
        self.hold
            .lock()
            .unwrap()
            .take()
            .unwrap_or(Ok(HoldOutcome::Held))
    }

    async fn start(
        &self,
        id: &IncidentIdentity,
        recovery_id: &str,
        witnesses: &[String],
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        self.events.lock().unwrap().push("start");
        let store = self.slot.lock().unwrap().as_ref().unwrap().clone();
        let incident = store.hub_reconcile_incident().unwrap().unwrap();
        assert_eq!(&incident.identity, id);
        assert!(incident.hold_acknowledged);
        assert!(!incident.start_acknowledged);
        assert_eq!(incident.recovery_id.as_deref(), Some(recovery_id));
        assert_eq!(incident.witnesses_json, Some(json!(witnesses)));
        assert_eq!(witnesses, [A, B]);
        assert!(store.pending_hub_reconcile().unwrap().is_none());
        self.start
            .lock()
            .unwrap()
            .take()
            .unwrap_or(Ok(HoldOutcome::Held))
    }

    async fn status(
        &self,
        incident_id: &str,
        _: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        self.events.lock().unwrap().push("status");
        assert_eq!(incident_id, "fa".repeat(16));
        let phase = self
            .phase
            .lock()
            .unwrap()
            .ok_or_else(crate::hub_reconcile::callosum::unavailable)?;
        let done = match phase {
            "waiting" => "pending",
            "complete" => "acknowledged",
            _ => "none",
        };
        let mut reply = json!({"phase":phase,"done":done,"blockers":[],"more_blockers":false});
        if phase == "waiting" {
            reply["missing_witnesses"] = json!([B]);
        }
        Ok(Some(serde_json::from_value(reply).unwrap()))
    }
}

#[async_trait]
impl OperatorConfirmer for Recovery {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert!(summary.contains("A copy of this computer's list is kept."));
        assert!(summary.contains("Removals made here that aren't repeated: 1."));
        self.events.lock().unwrap().push("prompt");
        let store = self.slot.lock().unwrap().as_ref().unwrap().clone();
        let incident = store.hub_reconcile_incident().unwrap().unwrap();
        assert!(incident.hold_acknowledged);
        assert!(store.pending_hub_reconcile().unwrap().is_none());
        if let Some(after_confirm) = self.after_confirm.lock().unwrap().take() {
            after_confirm();
        }
        Ok(())
    }
}

const DIRECT: RouteKey = (910, 1);
const HUB_HEAD: u64 = 6;
const LOST_FONSO: &str = "agent_0123456789abcdef";

async fn request(handler: &ProjectsHandler, method: &str, params: Value) -> crate::HandlerOutcome {
    handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            DIRECT,
        )
        .await
}

fn result(outcome: crate::HandlerOutcome) -> Value {
    match outcome {
        crate::HandlerOutcome::Response(bytes) => {
            serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
        }
        crate::HandlerOutcome::Error { code, message }
        | crate::HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            panic!("{code}: {message}")
        }
        _ => panic!("unexpected outcome"),
    }
}

fn project(id: &str, delete: bool) -> Value {
    let upsert = if delete {
        json!([])
    } else {
        json!([{"project_id":id,"name":format!("Project {id}"),"implicit":0,"seed_identity":null,"created_at":1,"updated_at":1}])
    };
    let delete = if delete {
        json!([{ "project_id": id }])
    } else {
        json!([])
    };
    json!({"op":"project.shared","tables":{"project":{"upsert":upsert,"delete":delete}},"agents":[]})
}

fn fonso() -> Value {
    let (_scratch, tail) = tail_with(0, A, vec![]);
    let store = tail.sql.test_store();
    let before = store.generation().unwrap();
    let reply: Value = serde_json::from_slice(
        &store
            .agent_mutation(
                "agent.create",
                json!({
                    "role":"assistant", "name":"Pera", "tag":"pera", "request_key":"create-pera",
                }),
                10,
            )
            .unwrap(),
    )
    .unwrap();
    let generated = reply["result"]["agent"]["agent_id"].as_str().unwrap();
    let change = store.agent_changes(before, None).unwrap().entries.remove(0);
    serde_json::from_str(
        &serde_json::to_string(&change)
            .unwrap()
            .replace(generated, LOST_FONSO),
    )
    .unwrap()
}

async fn fixture() -> (
    Scratch,
    Arc<IdentityLog<Positions, TestKeys>>,
    ProjectsHandler,
    Arc<Recovery>,
) {
    let (scratch, mut tail) = tail(0).await;
    let store = tail.sql.test_store();
    let local_fonso = fonso();
    let hub_fonso = serde_json::from_str(
        &local_fonso
            .to_string()
            .replace(LOST_FONSO, "agent_fedcba9876543210"),
    )
    .unwrap();
    for (position, writer, body) in [
        (1, A, part(1, 1)),
        (2, A, project("pj-shared", false)),
        (
            3,
            A,
            json!({"op":"member.set_name","author":A,"display_name":"Orchard"}),
        ),
        (4, A, project("pj-carry", false)),
        (5, A, project("pj-shared", true)),
        (6, B, project("pj-lost-foreign", false)),
        (7, A, local_fonso),
    ] {
        let record = signed(&tail, position, position, writer, body).await;
        put(&tail, &record);
        tail.apply(record).await.unwrap();
    }
    store.record_first_hub_id(&"ab".repeat(32)).unwrap();
    for (position, body) in [
        (4, project("pj-survivor", false)),
        (
            5,
            json!({"op":"member.set_name","author":B,"display_name":"Meadow"}),
        ),
        (6, hub_fonso),
    ] {
        put(
            &tail,
            &signed(&tail, position, position + 10, B, body).await,
        );
    }
    tail.link
        .transport
        .entries
        .lock()
        .unwrap()
        .retain(|pos, _| *pos <= HUB_HEAD);
    tail.link
        .transport
        .reconcile_writes
        .store(true, Ordering::Release);
    observe_hub(&tail.health, "ab");
    store
        .record_hub_reconcile_incident(
            &store.reconcile_installed_log().unwrap().unwrap(),
            &IncidentIdentity {
                incident_id: "fa".repeat(16),
                fleet_id: format!("{:032x}", 1),
                hub_id: "ab".repeat(32),
                origin: A.into(),
            },
            entorhinal_core::hub_reconcile::Cause::HubLogGap,
            1,
            Some(HUB_HEAD),
        )
        .unwrap()
        .unwrap();
    let refusal = tail.reconnect().await.unwrap_err();
    tail.stop(HUB_HEAD, refusal).await;

    let mut handler = ProjectsHandler::with_runtime("reconcile-test".into(), || 123_456);
    handler.store = scratch.1.clone();
    handler.health = tail.health.clone();
    let recovery = Arc::new(Recovery {
        events: Mutex::default(),
        hold: Mutex::default(),
        start: Mutex::default(),
        after_confirm: Mutex::default(),
        slot: handler.store.clone(),
        phase: Mutex::new(Some("holding")),
    });
    handler.permission_recovery = recovery.clone();
    handler.operator_confirmer = recovery.clone();
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let log = reconcile_log(&tail, handler.health.clone());
    *handler.hub_shared_log.lock().unwrap() = Some(log.clone());
    handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(
        ResumeProbe(log.clone()),
    )));
    let transport = Arc::downgrade(&tail.link.transport);
    *tail.link.transport.tail_feed.lock().unwrap() = Some(crate::hub_transport::test_tail_feed(
        handler.health.clone(),
        HUB_HEAD + 2,
        move |cursor| {
            futures_util::stream::unfold(
                (transport.clone(), cursor + 1),
                |(transport, cursor)| async move {
                    loop {
                        let bytes = transport
                            .upgrade()?
                            .entries
                            .lock()
                            .unwrap()
                            .get(&cursor)
                            .cloned();
                        if let Some(bytes) = bytes {
                            return Some((
                                Some(LogDelivery {
                                    sequence: cursor,
                                    bytes,
                                }),
                                (transport, cursor + 1),
                            ));
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                },
            )
        },
    ));
    store.apply_entry("test.seed_local_reconcile_facts", "{}", "test", None, |tx| tx.execute_batch(
        "INSERT INTO role_gen_high_water VALUES('executive',13);
         INSERT INTO project_root(canonical_root,project_id,added_at) VALUES('/reconcile/carry','pj-carry',1);
         INSERT INTO root_binding(canonical_root,project_id,incarnation,registration_epoch,bound_seq)
             VALUES('/reconcile/carry','pj-carry','carry-incarnation','carry-binding',1);
         INSERT INTO root_approval VALUES('carry-binding',1);"
    )).unwrap();
    (scratch, log, handler, recovery)
}

async fn review(handler: &ProjectsHandler) -> Value {
    let report = result(request(handler, REPORT, json!({})).await);
    assert_eq!(report["witnesses"], json!([A, B]));
    assert_eq!(
        report["permission_recovery"],
        json!({"phase":"holding","done":"none","blockers":[],"more_blockers":false})
    );
    apply_params(&report)
}

fn apply_params(report: &Value) -> Value {
    json!({"report_digest":report["report_digest"],"choices":{format!("{:032x}",5):"leave_untouched"}})
}

async fn status(handler: &ProjectsHandler) -> Value {
    result(request(handler, STATUS, json!({})).await)
}

async fn poll_status(handler: &ProjectsHandler, ready: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = status(handler).await;
            if ready(&reply) {
                break reply;
            }
            assert_ne!(reply["state"], "failed", "{reply}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reconciliation status did not advance")
}

fn record(name: &str, method: &str, params: &Value, value: &Value) {
    crate::served_vectors::hub_reconcile::record(name, method, params, json!({"result":value}));
}

#[tokio::test]
async fn hub_reconcile_match_served_vectors() {
    let (_scratch, log, handler, recovery) = fixture().await;
    let preview = result(request(&handler, REPORT, json!({})).await);
    assert_eq!(preview["witnesses"], json!([A, B]));
    let items = preview["items"].as_array().unwrap();
    assert_eq!(
        items[0]["subject"],
        json!({"kind":"project","id":"pj-carry","name":"Project pj-carry"})
    );
    assert_eq!(items[0]["action"], "added");
    assert_eq!(items[0]["writer_name"], "Orchard");
    assert_eq!(items[1]["action"], "removed");
    assert_eq!(items[1]["subject"]["name"], "Project pj-shared");
    assert_eq!(items[2]["writer_name"], "Meadow");
    assert_eq!(
        items[3]["subject"],
        json!({"kind":"fonso","id":LOST_FONSO,"name":"Pera"})
    );
    assert_eq!(items[3]["renamed_to"], "Pera-Orchard");
    assert_eq!(preview["hub_added"]["total"], 3);
    assert_eq!(preview["hub_added"]["more"], 0);
    assert_eq!(
        preview["hub_added"]["items"][0],
        json!({
            "position":4,"entry_id":format!("{:032x}",14),"op":"project.shared","writer":B,"writer_name":"Meadow",
            "subject":{"kind":"project","id":"pj-survivor","name":"Project pj-survivor"},"action":"added",
        })
    );
    record("report.json", REPORT, &json!({}), &preview);

    let params = apply_params(&preview);
    let running = result(request(&handler, APPLY, params.clone()).await);
    assert_eq!(running["state"], "running");
    assert_eq!(running["phase"], "replay_hub");
    assert_eq!(running["done"], 0);
    assert_eq!(running["total"], 4);
    record("apply-running.json", APPLY, &params, &running);

    let waiting = poll_status(&handler, |reply| reply["state"] == "waiting_permissions").await;
    assert_eq!(waiting["permission_recovery"]["phase"], "holding");
    assert_eq!(waiting["done"], waiting["total"]);
    assert_eq!(
        waiting["renamed"],
        json!([{"agent_id":LOST_FONSO,"from":"Pera","to":items[3]["renamed_to"]}])
    );
    let store = handler.hub_sql().test_store();
    let live = rusqlite::Connection::open_with_flags(
        store.store_folder().join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let name: String = live
        .query_row(
            "SELECT name FROM agent WHERE agent_id=?1",
            [LOST_FONSO],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(items[3]["renamed_to"], name);
    *recovery.phase.lock().unwrap() = Some("waiting");
    let waiting = status(&handler).await;
    assert_eq!(waiting["state"], "waiting_permissions");
    record(
        "status-waiting-permissions.json",
        STATUS,
        &json!({}),
        &waiting,
    );
    *recovery.phase.lock().unwrap() = None;
    let unknown = status(&handler).await;
    assert_eq!(unknown["state"], "waiting_permissions");
    assert!(unknown["permission_recovery"].is_null());
    *recovery.phase.lock().unwrap() = Some("complete");
    let done = status(&handler).await;
    assert_eq!(done["state"], "done");
    record("status-done.json", STATUS, &json!({}), &done);
    wait_until(|| !log.link.transport.tail_starts.lock().unwrap().is_empty()).await;
    handler.stop_hub_tasks().await;
    let mut restarted = ProjectsHandler::with_runtime("reconcile-restarted".into(), || 123_456);
    restarted.store = handler.store.clone();
    restarted.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let done = status(&restarted).await;
    assert_eq!(done["state"], "done");
    assert!(done["permission_recovery"].is_null());
    record("status-done-restarted.json", STATUS, &json!({}), &done);

    let (_scratch, log, handler, _) = fixture().await;
    let params = review(&handler).await;
    assert_eq!(
        result(request(&handler, APPLY, params).await)["state"],
        "running"
    );
    log.link.transport.entries.lock().unwrap().remove(&HUB_HEAD);
    let failed = poll_status(&handler, |reply| reply["state"] == "failed").await;
    assert_eq!(failed["error"]["code"], "reconcile_report_stale");
    assert_eq!(failed["phase"], "replay_hub");
    record("status-failed.json", STATUS, &json!({}), &failed);
    handler.stop_hub_tasks().await;
}

#[tokio::test]
async fn hub_reconcile_caps_the_surviving_branch_preview() {
    let (_scratch, log, handler, _) = fixture().await;
    for position in HUB_HEAD + 1..=57 {
        let mut body = project("pj-survivor", false);
        body["tables"]["project"]["upsert"][0]["name"] = json!(format!("Renamed {position}"));
        let entry = signed_with(
            log.link.signer.as_ref(),
            log.link.vault.as_ref(),
            position,
            (B, 0),
            "project.shared",
            body,
            position + 100,
        )
        .await;
        log.link
            .transport
            .entries
            .lock()
            .unwrap()
            .insert(position, entry.bytes);
    }
    let preview = result(request(&handler, REPORT, json!({})).await);
    let added = &preview["hub_added"];
    assert_eq!(added["total"], 54);
    assert_eq!(added["more"], 4);
    let items = added["items"].as_array().unwrap();
    assert_eq!(items.len(), 50);
    assert_eq!(items[3]["action"], "renamed");
    assert_eq!(items[3]["subject"]["name"], "Renamed 7");
    assert_eq!(items[49]["position"], 53);
}

#[tokio::test]
async fn hub_reconcile_refuses_fresh_terminal_start_without_resetting() {
    let (_scratch, _log, handler, recovery) = fixture().await;
    let params = review(&handler).await;
    *recovery.start.lock().unwrap() = Some(Ok(HoldOutcome::Finished(
        crate::hub_reconcile::callosum::TerminalPhase::Complete,
    )));
    assert_eq!(
        crate::served_vectors::refusal(request(&handler, APPLY, params.clone()).await)["code"],
        "permission_recovery_unavailable"
    );
    let store = handler.hub_sql().test_store();
    let planned = store.hub_reconcile_incident().unwrap().unwrap();
    assert!(planned.hold_acknowledged);
    assert!(!planned.start_acknowledged);
    assert!(planned.recovery_id.is_some());
    assert!(store.pending_hub_reconcile().unwrap().is_none());
    assert!(handler.health.hub.movement.fence_cause().is_some());
    assert_eq!(
        recovery
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| **event == "start")
            .count(),
        1
    );
}

#[tokio::test]
async fn hub_reconcile_reuses_start_plan_after_retryable_start_refusal() {
    let (_scratch, _log, handler, recovery) = fixture().await;
    let params = review(&handler).await;
    *recovery.start.lock().unwrap() = Some(Ok(HoldOutcome::GroupNotReady));
    assert_eq!(
        crate::served_vectors::refusal(request(&handler, APPLY, params.clone()).await)["code"],
        "fed_not_ready"
    );
    let planned = handler
        .hub_sql()
        .test_store()
        .hub_reconcile_incident()
        .unwrap()
        .unwrap();
    assert!(!planned.start_acknowledged);
    let reply = result(request(&handler, APPLY, params).await);
    assert_eq!(
        reply["recovery_id"].as_str(),
        planned.recovery_id.as_deref()
    );
    assert_eq!(reply["state"], "running");
    poll_status(&handler, |reply| reply["state"] == "waiting_permissions").await;
    handler.stop_hub_tasks().await;
}

#[tokio::test]
async fn hub_reconcile_split_detection_durably_acknowledges_only_a_held_reply() {
    let (scratch, mut tail) = tail(0).await;
    let store = tail.sql.test_store();
    let genesis = signed(&tail, 1, 1, A, part(1, 1)).await;
    put(&tail, &genesis);
    tail.apply(genesis).await.unwrap();
    store.record_first_hub_id(&"ab".repeat(32)).unwrap();
    let recovery = Arc::new(Recovery {
        events: Mutex::default(),
        hold: Mutex::new(Some(Ok(HoldOutcome::GroupNotReady))),
        start: Mutex::default(),
        after_confirm: Mutex::default(),
        slot: scratch.1.clone(),
        phase: Mutex::new(Some("holding")),
    });
    tail.permission_recovery = recovery.clone();
    observe_hub(&tail.health, "ab");
    tail.compared_hub = Some(crate::hub_identity_log::reconcile::ComparedHub {
        hub_id: "ab".repeat(32),
        installed: store.reconcile_installed_log().unwrap().unwrap(),
    });
    let mut handler = ProjectsHandler::with_runtime("reconcile-marker".into(), || 123_456);
    handler.store = scratch.1.clone();
    handler.health = tail.health.clone();
    handler.commits = tail.commits.clone();
    let mut published = Published::start(&handler, Arc::default());
    let startup = published.take(KEYS).await;
    let empty = reconcile_token(&startup["hub.reconcile"]);
    published.idle().await;

    tail.persist_reconcile_fence("hub_log_gap", Some(0)).await;
    let waiting = store.hub_reconcile_incident().unwrap().unwrap();
    assert!(!waiting.hold_acknowledged);
    assert_eq!(
        handler.health.hub.movement.fence_cause(),
        Some("hub_log_gap")
    );
    assert_ne!(published.next_reconcile_token().await, empty);

    // Keep the hub behind and refuse the next hold too. The fenced tail
    // must not wake itself into checking again before the retry timer.
    tail.link.transport.entries.lock().unwrap().clear();
    *recovery.hold.lock().unwrap() = Some(Ok(HoldOutcome::GroupNotReady));
    {
        let checked = wait_until(|| recovery.events.lock().unwrap().len() >= 4);
        let mut fenced = std::pin::pin!(tail.wait_for_fence_resolution());
        tokio::select! {
            _ = checked => (),
            _ = &mut fenced => panic!("the tail left its fence"),
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut fenced)
                .await
                .is_err()
        );
        assert_eq!(
            recovery.events.lock().unwrap().len(),
            4,
            "fence rechecked without a wakeup"
        );
    }
    tail.persist_reconcile_fence("hub_log_gap", Some(0)).await;
    let held = store.hub_reconcile_incident().unwrap().unwrap();
    assert_eq!(held.identity, waiting.identity);
    assert!(held.hold_acknowledged);
    assert!(!held.start_acknowledged);
    assert_eq!(
        *recovery.events.lock().unwrap(),
        [
            "capability",
            "hold",
            "capability",
            "hold",
            "capability",
            "hold"
        ]
    );
    handler.stop_bus_changes().await;
}

#[tokio::test]
async fn hub_reconcile_rechecks_the_live_digest_after_presence() {
    let (_scratch, log, handler, recovery) = fixture().await;
    let params = review(&handler).await;
    let entry = signed_with(
        log.link.signer.as_ref(),
        log.link.vault.as_ref(),
        4,
        (A, 0),
        "project.shared",
        project("pj-new-hub-branch", false),
        23,
    )
    .await;
    let transport = log.link.transport.clone();
    *recovery.after_confirm.lock().unwrap() = Some(Box::new(move || {
        transport
            .entries
            .lock()
            .unwrap()
            .insert(entry.sequence, entry.bytes);
    }));
    assert_eq!(
        crate::served_vectors::refusal(request(&handler, APPLY, params).await)["code"],
        "reconcile_report_stale"
    );
    assert_eq!(
        *recovery.events.lock().unwrap(),
        [
            "capability",
            "status",
            "capability",
            "hold",
            "prompt",
            "capability"
        ]
    );
    assert!(handler
        .hub_sql()
        .test_store()
        .pending_hub_reconcile()
        .unwrap()
        .is_none());
}

fn assert_completed(store: &RegistryStore, reply: &Value) {
    assert!(store.hub_reconcile_incident().unwrap().is_none());
    assert!(store.pending_hub_reconcile().unwrap().is_none());
    let path = reply["backup_path"].as_str().unwrap();
    let backup =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let count = |connection: &rusqlite::Connection, sql: &str| {
        connection
            .query_row(sql, [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(
        count(
            &backup,
            "SELECT count(*) FROM project WHERE project_id='pj-lost-foreign'"
        ),
        1
    );
    let live = rusqlite::Connection::open_with_flags(
        store.store_folder().join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(count(&live, "SELECT count(*) FROM project WHERE project_id IN ('pj-shared','pj-survivor','pj-carry')"), 3);
    assert_eq!(
        count(
            &live,
            "SELECT count(*) FROM project WHERE project_id='pj-lost-foreign'"
        ),
        0
    );
    assert_eq!(
        count(
            &live,
            "SELECT gen FROM role_gen_high_water WHERE role='executive'"
        ),
        13
    );
    assert_eq!(
        count(
            &live,
            "SELECT count(*) FROM root_approval WHERE registration_epoch='carry-binding'"
        ),
        1
    );
}

#[tokio::test]
async fn hub_reconcile_applies_confirmed_changes_and_preserves_backup_floors_and_roots() {
    let (_scratch, log, handler, recovery) = fixture().await;
    let params = review(&handler).await;
    assert_eq!(*recovery.events.lock().unwrap(), ["capability", "status"]);
    recovery.events.lock().unwrap().clear();
    let reply = result(request(&handler, APPLY, params.clone()).await);
    assert_eq!(
        *recovery.events.lock().unwrap(),
        ["capability", "hold", "prompt", "capability", "start"]
    );
    assert_eq!(reply["state"], "running");
    let expected_id = entorhinal_catalog::sha256_hex(format!(
        "ck-permission-recovery/v1\n{}\n{}",
        reply["incident_id"].as_str().unwrap(),
        params["report_digest"].as_str().unwrap()
    ));
    assert_eq!(reply["recovery_id"], expected_id);
    poll_status(&handler, |reply| reply["state"] == "waiting_permissions").await;
    assert_completed(&handler.hub_sql().test_store(), &reply);
    wait_until(|| !log.link.transport.tail_starts.lock().unwrap().is_empty()).await;
    assert_eq!(handler.health.hub.movement.fence_cause(), None);
    assert_eq!(
        *log.link.transport.tail_starts.lock().unwrap(),
        [HUB_HEAD + 2]
    );
    wait_until(|| log.membership_ready()).await;
    let deadline = Instant::now() + READ_BUDGET;
    let expected = log.log_head(deadline).await.unwrap();
    wait_for_applied(&log, expected, deadline).await.unwrap();
    let entry = log
        .append(
            PlannedAppend {
                request_key: "normal-write-after-reconcile",
                params_digest: "normal-write-digest",
                writer_ep: 0,
                expected,
                body: project("pj-normal-after", false),
            },
            |_, body| Ok(Replanned::Body(body.clone())),
            deadline,
        )
        .await
        .unwrap();
    wait_for_applied(&log, entry.position.unwrap(), deadline)
        .await
        .unwrap();
    handler.stop_hub_tail().await;
}

#[tokio::test]
async fn bus_changes_reconcile_tracks_apply_and_permissions_but_not_progress() {
    let (_scratch, log, mut handler, _recovery) = fixture().await;
    // Drive replay explicitly so the publisher sees each committed boundary.
    handler.hub_switch = None;
    let store = handler.hub_sql().test_store();
    let mut published = Published::start(&handler, Arc::default());
    let initial = published.take(KEYS).await;
    let open = reconcile_token(&initial["hub.reconcile"]);
    published.idle().await;

    let params = review(&handler).await;
    let running = result(request(&handler, APPLY, params).await);
    let applying = published.next_reconcile_token().await;
    assert_ne!(open, applying);
    assert_eq!(running["state"], "running");
    assert_eq!(running["done"], 0);
    published.idle().await;

    let fault_store = store.clone();
    *log.link.transport.reconcile_fault.lock().unwrap() = Some(Arc::new(move || {
        fault_store.pending_hub_reconcile().unwrap().unwrap().step == 1
    }));
    let pending = store.pending_hub_reconcile().unwrap().unwrap();
    let retry = log
        .continue_reconcile(pending, Instant::now() + READ_BUDGET)
        .await
        .unwrap_err();
    assert_eq!(retry.code, "hub_unavailable");
    let status_after_progress = store.hub_reconcile_status().unwrap().unwrap();
    assert_eq!(status_after_progress.done, 1);
    assert_eq!(status_after_progress.phase.as_deref(), Some("replay_local"));
    // Journal commits can wake the publisher even if the reconcile facts did
    // not change. Make it read the new progress before checking for puts.
    handler.commits.notify_waiters();
    published.idle().await;
    published.assert_no_reconcile_put();

    *log.link.transport.reconcile_fault.lock().unwrap() = None;
    let pending = store.pending_hub_reconcile().unwrap().unwrap();
    log.continue_reconcile(pending, Instant::now() + READ_BUDGET)
        .await
        .unwrap();
    let applied = published.next_reconcile_token().await;
    assert_ne!(applying, applied);
    assert_eq!(status(&handler).await["state"], "waiting_permissions");

    let id = running["incident_id"].as_str().unwrap();
    assert!(crate::hub_recovery::finish(
        &handler.served_hub_sql(),
        id,
        crate::hub_reconcile::callosum::TerminalPhase::Complete,
        Instant::now() + READ_BUDGET,
    )
    .await
    .unwrap());
    assert_ne!(applied, published.next_reconcile_token().await);
    assert_eq!(status(&handler).await["state"], "done");
    handler.stop_bus_changes().await;
}

#[tokio::test]
async fn hub_reconcile_hold_refusals_never_set_acknowledgment_or_prompt() {
    let (_scratch, _log, handler, recovery) = fixture().await;
    let params = review(&handler).await;
    for (outcome, code) in [
        (
            Ok(HoldOutcome::GuardsPending {
                modules: Some(vec!["test-guard".into()]),
            }),
            "guards_pending",
        ),
        (Ok(HoldOutcome::GroupNotReady), "fed_not_ready"),
        (
            Ok(HoldOutcome::Finished(
                crate::hub_reconcile::callosum::TerminalPhase::Complete,
            )),
            "permission_recovery_unavailable",
        ),
        (
            Err(crate::hub_reconcile::callosum::unavailable()),
            "permission_recovery_unavailable",
        ),
    ] {
        *recovery.hold.lock().unwrap() = Some(outcome);
        recovery.events.lock().unwrap().clear();
        match request(&handler, APPLY, params.clone()).await {
            crate::HandlerOutcome::Error { code: actual, .. } => assert_eq!(actual, code),
            crate::HandlerOutcome::ErrorWithDetail {
                code: actual,
                detail,
                ..
            } => {
                assert_eq!(actual, code);
                assert_eq!(detail, json!({"modules":["test-guard"]}));
            }
            _ => panic!("hold refusal did not refuse apply"),
        }
        assert_eq!(*recovery.events.lock().unwrap(), ["capability", "hold"]);
        let store = handler.hub_sql().test_store();
        assert!(
            !store
                .hub_reconcile_incident()
                .unwrap()
                .unwrap()
                .hold_acknowledged
        );
        assert!(store.pending_hub_reconcile().unwrap().is_none());
        assert!(handler.health.hub.movement.fence_cause().is_some());
    }
}

struct ResumeProbe(Arc<IdentityLog<Positions, TestKeys>>);

#[async_trait]
impl crate::hub_switch::Probe for ResumeProbe {
    fn activate(&self) {}
    async fn head(&self, _: Instant) -> Result<u64, HandlerError> {
        panic!("normal discovery ran during recovery")
    }
    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        Ok(A.into())
    }
    async fn start_installed(
        &self,
        runtime: &crate::hub_switch::Runtime,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        Some(self.0.start_installed_tail(deadline).await.map(|tail| {
            *runtime.tail.lock().unwrap() = Some(tail);
            *runtime.shared.lock().unwrap() = Some(self.0.clone());
        }))
    }
}

#[tokio::test]
async fn hub_reconcile_startup_resumes_steps_zero_and_one_without_repeating_permission_start() {
    for step in [0, 1] {
        let (scratch, log, handler, recovery) = fixture().await;
        let params = review(&handler).await;
        let weak = Arc::downgrade(&handler.store);
        *log.link.transport.reconcile_fault.lock().unwrap() = Some(Arc::new(move || {
            weak.upgrade()
                .unwrap()
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .pending_hub_reconcile()
                .unwrap()
                .is_some_and(|pending| pending.step == step)
        }));
        let running = result(request(&handler, APPLY, params).await);
        assert_eq!(running["state"], "running");
        assert_eq!(running["done"], 0);
        let retrying = poll_status(&handler, |reply| {
            reply["error"]["code"] == "hub_unavailable"
        })
        .await;
        assert_eq!(retrying["state"], "running");
        assert_eq!(retrying["done"], step);
        let pending = handler
            .hub_sql()
            .test_store()
            .pending_hub_reconcile()
            .unwrap()
            .unwrap();
        assert_eq!(pending.step, step);
        let old = handler
            .hub_sql()
            .test_store()
            .hub_reconcile_incident()
            .unwrap()
            .unwrap();
        assert!(old.start_acknowledged);
        assert_eq!(old.witnesses_json, Some(json!([A, B])));
        assert!(pending.backup_path.is_file());
        drop(handler);
        *log.link.transport.reconcile_fault.lock().unwrap() = None;
        recovery.slot.lock().unwrap().take();
        *recovery.slot.lock().unwrap() = Some(RegistryStore::open(&scratch.2).unwrap());

        let mut restarted =
            ProjectsHandler::with_runtime("reconcile-restarted".into(), crate::unix_millis);
        restarted.store = recovery.slot.clone();
        restarted.permission_recovery = recovery.clone();
        restarted.route_admissions().insert(
            DIRECT,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        observe_hub(&restarted.health, "ab");
        let log = Arc::new(IdentityLog::new(
            restarted.hub_sql(),
            restarted.health.clone(),
            restarted.writer.clone(),
            restarted.commits.clone(),
            A.parse().unwrap(),
            0,
            Link {
                transport: log.link.transport.clone(),
                trust: log.link.trust.clone(),
                signer: log.link.signer.clone(),
                peers: log.link.peers.clone(),
                vault: log.link.vault.clone(),
            },
        ));
        *restarted.hub_shared_log.lock().unwrap() = Some(log.clone());
        restarted.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(
            ResumeProbe(log.clone()),
        )));
        restarted.start_catch_up();
        let waiting =
            poll_status(&restarted, |reply| reply["state"] == "waiting_permissions").await;
        assert_eq!(waiting["recovery_id"], running["recovery_id"]);
        assert_eq!(waiting["backup_path"], running["backup_path"]);
        assert_eq!(waiting["done"], running["total"]);
        wait_until(|| {
            restarted.health.hub.movement.fence_cause().is_none()
                && !log.link.transport.tail_starts.lock().unwrap().is_empty()
        })
        .await;
        assert_eq!(
            recovery
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| **event == "start")
                .count(),
            1
        );
        assert_completed(
            &restarted.hub_sql().test_store(),
            &json!({"backup_path":pending.backup_path}),
        );
        restarted.stop_hub_tasks().await;
    }
}

#[tokio::test]
async fn hub_reconcile_verified_history_keeps_unlisted_writers_and_readmitted_members() {
    let (_scratch, tail) = tail(0).await;
    let signer = TestKeys::new();
    let mut entries = Vec::new();
    for (position, writer, kind, body) in [
        (1, C, "member.set_name", member(C)),
        (2, B, "member.removed", removed(C, &[&signer])),
        (
            3,
            B,
            "member.admitted",
            json!({"box_id":C,"after_removal_id":format!("remove-{C}"),"request_id":"readmit-c"}),
        ),
    ] {
        let record = signed_with(
            tail.link.signer.as_ref(),
            tail.link.vault.as_ref(),
            position,
            (writer, 0),
            kind,
            body,
            position,
        )
        .await;
        entries.push(entorhinal_core::hub_reconcile::RetainedEntry {
            bytes: record.bytes,
            signer: Some(signer.public_hex()),
            body: None,
        });
    }
    let reconcile_members = crate::hub_membership::reconcile_members;
    assert_eq!(
        reconcile_members(&entries[..1], &[]).unwrap(),
        (
            std::collections::BTreeSet::from([C.into()]),
            Default::default()
        )
    );
    assert_eq!(
        reconcile_members(&entries[..2], &[]).unwrap(),
        (
            std::collections::BTreeSet::from([B.into()]),
            std::collections::BTreeSet::from([C.into()])
        )
    );
    assert_eq!(
        reconcile_members(&entries, &[]).unwrap(),
        (
            std::collections::BTreeSet::from([B.into(), C.into()]),
            Default::default()
        )
    );
}
