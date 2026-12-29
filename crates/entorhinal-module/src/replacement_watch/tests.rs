use super::*;
use crate::{
    tests::{scratch_descriptor, stop_store_tasks},
    RouteAdmission,
};
use entorhinal_core::{RegistryStore, SessionRegistration};
use subc_client_rs::{HealthStatus, ModuleHandler};
use subc_protocol::Principal;
use tokio::sync::mpsc;

const AT_MS: i64 = 1798286400000;
const ID: &str = "9f8405f81a72fafbba4d45fb33404834";
const DIRECT: crate::RouteKey = (80, 1);

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/callosum-replacement-v1/cases.json"
    ))
    .unwrap()
}

fn decode(value: &Value) -> Option<IncomingReplacement> {
    decode_notice(value.to_string().as_bytes()).unwrap()
}

#[test]
fn replacement_watch_decodes_all_callosum_read_fixtures() {
    let fixture = fixture();
    let cases = fixture["cases"].as_array().unwrap();
    let read = |name| decode(&cases.iter().find(|case| case["name"] == name).unwrap()["reply"]);
    assert_eq!(read("read_null"), None);
    let named = IncomingReplacement {
        id: ID.into(),
        by: Some("Studio".into()),
        at_ms: AT_MS,
        state: ReplacementState::Replaced,
        same_key: false,
    };
    assert_eq!(read("read_replaced_named"), Some(named.clone()));
    assert_eq!(
        decode(&json!({"result":{"replacement":{
            "id":ID,"by":"Studio","at_ms":AT_MS,"state":"replaced","same_key":true,
            "a_future_field":"ignored"
        }}})),
        Some(IncomingReplacement {
            same_key: true,
            ..named.clone()
        })
    );
    assert_eq!(
        read("read_kept"),
        Some(IncomingReplacement {
            state: ReplacementState::Kept,
            ..named
        })
    );
    assert_eq!(
        read("read_replaced_without_name"),
        Some(IncomingReplacement {
            id: "742033eb583fa53b346977c61420e9c3".into(),
            by: None,
            at_ms: 1798286460000,
            state: ReplacementState::Replaced,
            same_key: false,
        })
    );
    for bad in [
        json!({}),
        json!({"replacement":{"at_ms":5,"state":"replaced"}}),
        json!({"replacement":{"id":"a","state":"replaced"}}),
        json!({"replacement":{"id":"a","at_ms":5,"state":"other"}}),
    ] {
        assert!(
            decode_notice(bad.to_string().as_bytes()).is_err(),
            "accepted {bad}"
        );
    }
}

struct Source {
    input: Mutex<Option<mpsc::UnboundedReceiver<Vec<u8>>>>,
    waiting: mpsc::UnboundedSender<()>,
}

#[async_trait]
impl ReplacementSource for Source {
    async fn open(&self) -> Result<Notices, WatchError> {
        let input = self.input.lock().await.take().ok_or(WatchError::Retry)?;
        Ok(stream::unfold(
            (input, self.waiting.clone()),
            |(mut input, waiting)| async {
                waiting.send(()).ok()?;
                let bytes = input.recv().await?;
                Some((Ok(bytes), (input, waiting)))
            },
        )
        .boxed())
    }
}

async fn waiting(progress: &mut mpsc::UnboundedReceiver<()>) {
    assert_eq!(
        time::timeout(Duration::from_secs(5), progress.recv())
            .await
            .unwrap(),
        Some(())
    );
}

fn result(reply: Result<Vec<u8>, HandlerError>) -> Value {
    serde_json::from_slice::<Value>(&reply.unwrap()).unwrap()["result"].clone()
}

fn create_fonso(store: &RegistryStore) -> String {
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let bytes = store
        .agent_mutation(
            "agent.create",
            json!({
                "role":"assistant", "name":"Test Fonso", "tag":"test", "request_key":"create",
            }),
            10,
        )
        .unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agent"]["agent_id"]
        .as_str()
        .unwrap()
        .into()
}

fn install(handler: &ProjectsHandler, store: RegistryStore) {
    crate::install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store),
    );
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
}

async fn assert_health_replaced(handler: &ProjectsHandler) {
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert_eq!(health.summary.as_deref(), Some("This computer was replaced by another of your computers on 26 December. Its Fonsos work there now."));
}

#[tokio::test]
async fn replacement_watch_replays_callosum_notices_and_fences_served_operations() {
    let fixture = fixture();
    let notices = fixture["watch"]["notices"].as_array().unwrap();
    let (dir, descriptor) = scratch_descriptor("replacement-watch");
    let store = RegistryStore::open(&descriptor).unwrap();
    let agent = create_fonso(&store);
    store
        .register_session(&SessionRegistration {
            agent_id: &agent,
            ref_kind: "session",
            session_ref: "s",
            harness: "h",
            session_id: "s",
            project_root: None,
            registered_by: "host",
            runner: Some("broca"),
            role: None,
            network: None,
            now_ms: 10,
        })
        .unwrap();
    store.observe_role_gen("connector_home", 5).unwrap();
    let (send, input) = mpsc::unbounded_channel();
    let (progress, mut receive) = mpsc::unbounded_channel();
    let mut handler = ProjectsHandler::with_runtime("replacement".into(), || 700);
    handler.replacement_watch.source = Arc::new(Source {
        input: Mutex::new(Some(input)),
        waiting: progress,
    });
    install(&handler, store.clone());
    let handler = handler.into_served().0;
    handler.start_replacement_watch();
    waiting(&mut receive).await;

    send.send(notices[0].to_string().into_bytes()).unwrap();
    waiting(&mut receive).await;
    assert!(store.active_replacement().is_none());
    assert_eq!(
        result(handler.agent_where(json!({"agent_id":agent})))["status"],
        "unclaimed"
    );

    send.send(notices[1].to_string().into_bytes()).unwrap();
    waiting(&mut receive).await;
    let row = store.active_replacement().unwrap();
    assert_eq!(row.id, ID);
    assert_eq!(row.state, ReplacementState::Replaced);
    assert_health_replaced(&handler).await;
    let location = result(handler.agent_where(json!({"agent_id":agent})));
    assert_eq!(location["status"], "held_elsewhere");
    assert_eq!(location["holder_name"], "Studio");
    assert_eq!(
        result(handler.agent_where_many(json!({"agentIds":[agent]})))["agents"][0]["status"],
        "held_elsewhere"
    );
    assert_eq!(
        result(handler.memory_read("context.session", json!({"agent_id":agent})))["where"]
            ["status"],
        "held_elsewhere"
    );
    let session = result(handler.session_residence(json!({"runner":"broca","session":"s"})));
    assert_eq!(session["state"], "elsewhere");
    assert_eq!(session["holder_name"], "Studio");
    for installed in [false, true] {
        handler
            .health
            .hub_membership
            .store(u64::from(installed), Ordering::Release);
        let read = result(handler.role_read(json!({"role":"connector_home"})));
        assert_eq!(read["held_here"], false);
        assert_eq!(read["held_elsewhere"], true);
        assert_eq!(read["epoch"], 5);
        assert_eq!(read["holder_name"], "Studio");
        let fence = result(handler.role_fence(json!({"role":"connector_home"})));
        assert_eq!(fence["held_here"], false);
        assert_eq!(fence["epoch"], 5);
    }
    assert_eq!(
        store
            .grant_local_role_gen("connector_home", || true)
            .unwrap(),
        None
    );
    let at = tokio::time::Instant::now();
    for refusal in [
        handler.admit_move(json!({}), DIRECT, at).await,
        handler.take_residence(json!({}), DIRECT, at).await,
        handler.take_role(json!({}), DIRECT, at).await,
        handler.admit_archive(json!({}), DIRECT, at).await,
        handler.register_session(json!({}), crate::sessions::SessionRole::Host),
    ] {
        let error = refusal.unwrap_err();
        assert_eq!(error.code, "computer_replaced");
        assert_eq!(
            error.detail,
            Some(json!({"id": ID, "at_ms": AT_MS, "by":"Studio"}))
        );
    }

    send.send(notices[2].to_string().into_bytes()).unwrap();
    waiting(&mut receive).await;
    let row = store.active_replacement().unwrap();
    assert_eq!(row.state, ReplacementState::Kept);
    assert!(row.kept_handled);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert!(health.summary.is_none());
    assert_eq!(
        result(handler.agent_where(json!({"agent_id": agent})))["status"],
        "unclaimed"
    );
    assert_eq!(
        store
            .agent_snapshot()
            .unwrap()
            .agents
            .into_iter()
            .find(|r| r.agent_id == agent)
            .unwrap()
            .status,
        "live"
    );
    assert!(store.verify().unwrap().ok);
    stop_store_tasks(&handler).await;
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn replacement_watch_restart_enforces_persisted_fence_and_finishes_a_pending_keep() {
    let fixture = fixture();
    let notices = fixture["watch"]["notices"].as_array().unwrap();
    let (dir, descriptor) = scratch_descriptor("replacement-restart");
    let store = RegistryStore::open(&descriptor).unwrap();
    let agent = create_fonso(&store);
    store
        .record_replacement_notice(decode(&notices[1]))
        .unwrap();
    drop(store);

    // Install from SQLite with no Callosum source running at all.
    let store = RegistryStore::open(&descriptor).unwrap();
    let handler = ProjectsHandler::with_runtime("replacement".into(), || 700);
    install(&handler, store.clone());
    assert_health_replaced(&handler).await;
    assert_eq!(
        result(handler.agent_where(json!({"agent_id":agent})))["status"],
        "held_elsewhere"
    );
    store
        .record_replacement_notice(decode(&notices[2]))
        .unwrap();
    assert!(!store.active_replacement().unwrap().kept_handled);
    stop_store_tasks(&handler).await;
    drop(handler);
    drop(store);

    let store = RegistryStore::open(&descriptor).unwrap();
    let (_send, input) = mpsc::unbounded_channel();
    let (progress, mut receive) = mpsc::unbounded_channel();
    let mut handler = ProjectsHandler::with_runtime("replacement".into(), || 700);
    handler.replacement_watch.source = Arc::new(Source {
        input: Mutex::new(Some(input)),
        waiting: progress,
    });
    install(&handler, store.clone());
    let handler = handler.into_served().0;
    handler.start_replacement_watch();
    waiting(&mut receive).await;
    // The source has not sent anything, so release must have come from startup.
    assert!(store.active_replacement().unwrap().kept_handled);
    assert!(handler.health().await.summary.is_none());
    assert_eq!(
        result(handler.agent_where(json!({"agent_id": agent})))["status"],
        "unclaimed"
    );
    assert_eq!(
        store
            .agent_snapshot()
            .unwrap()
            .agents
            .into_iter()
            .find(|r| r.agent_id == agent)
            .unwrap()
            .status,
        "live"
    );
    stop_store_tasks(&handler).await;
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn replacement_watch_legacy_kept_waits_for_callosum_key_provenance() {
    for same_key in [true, false] {
        let (dir, descriptor) = scratch_descriptor("replacement-legacy-keep");
        let store = RegistryStore::open(&descriptor).unwrap();
        let agent = create_fonso(&store);
        store.apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1", [])?;
            tx.execute(
                "INSERT INTO computer_replacement(id,replacement_id,at_ms,state,kept_handled,same_key)
                 VALUES(1,?1,?2,'kept',0,NULL)", rusqlite::params![ID, AT_MS],
            )?;
            Ok(())
        }).unwrap();
        drop(store);

        let store = RegistryStore::open(&descriptor).unwrap();
        assert!(
            !store
                .apply_replacement_kept(ID, AT_MS, 600)
                .unwrap()
                .applied
        );
        assert!(
            !store
                .apply_replacement_same_key_lift(ID, AT_MS)
                .unwrap()
                .applied
        );
        let (send, input) = mpsc::unbounded_channel();
        let (progress, mut receive) = mpsc::unbounded_channel();
        let mut handler = ProjectsHandler::with_runtime("replacement".into(), || 700);
        let probe = Arc::new(OfflineProbe(Notify::new()));
        if !same_key {
            handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(probe.clone()));
        }
        handler.replacement_watch.source = Arc::new(Source {
            input: Mutex::new(Some(input)),
            waiting: progress,
        });
        install(&handler, store.clone());
        let handler = handler.into_served().0;
        handler.start_replacement_watch();
        waiting(&mut receive).await;
        let pending = store.active_replacement().unwrap();
        assert_eq!(pending.same_key, None);
        assert!(pending.is_fence_active());
        assert!(handler.health.replacement.is_active());
        assert_eq!(store.identity_log_status().unwrap().state, "enabled");
        assert_eq!(
            result(handler.agent_where(json!({"agent_id":agent})))["status"],
            "held_elsewhere"
        );

        let mut kept = json!({"replacement":{"id":ID,"at_ms":AT_MS,"state":"kept"}});
        if same_key {
            kept["replacement"]["same_key"] = json!(true);
        }
        send.send(kept.to_string().into_bytes()).unwrap();
        waiting(&mut receive).await;
        let handled = store.active_replacement().unwrap();
        assert_eq!(handled.same_key, Some(same_key));
        assert!(!handled.is_fence_active());
        assert!(!handler.health.replacement.is_active());
        let location = handler.agent_where(json!({"agent_id":agent}));
        if same_key {
            assert_eq!(store.identity_log_status().unwrap().state, "enabled");
            assert_eq!(result(location)["status"], "unclaimed");
        } else {
            assert_eq!(store.identity_log_status().unwrap().state, "disabled");
            assert_eq!(result(location)["status"], "unclaimed");
            assert_eq!(
                store
                    .agent_snapshot()
                    .unwrap()
                    .agents
                    .into_iter()
                    .find(|row| row.agent_id == agent)
                    .unwrap()
                    .status,
                "live"
            );
            time::timeout(Duration::from_secs(5), probe.0.notified())
                .await
                .unwrap();
        }
        stop_store_tasks(&handler).await;
        drop(handler);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

struct OfflineProbe(Notify);

#[async_trait]
impl crate::hub_switch::Probe for OfflineProbe {
    fn activate(&self) {}

    async fn head(&self, _: time::Instant) -> Result<u64, HandlerError> {
        self.0.notify_one();
        Err(HandlerError::new("hub_unavailable", "hub is offline"))
    }

    async fn local_box(&self, _: time::Instant) -> Result<String, HandlerError> {
        unreachable!("catch-up cannot enable an offline hub")
    }
}
