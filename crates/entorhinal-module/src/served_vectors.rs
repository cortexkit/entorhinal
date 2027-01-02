use crate::fake_registry::CatalogTestStore as _;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc},
};

use cortexkit_agent_identity as aid;
use cortexkit_project_identity as pid;
use entorhinal_core::{
    agent::{avatar_fingerprint, AgentAvatar},
    move_store::{AgentMove, MoveSide, MoveStep},
    RegistryStore,
};
use rusqlite::{params, Connection};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::Principal;

use crate::log_client::{LogTransport, TransportError};
use crate::{
    install_store, tests::reserved, ProjectsHandler, RouteAdmission, RouteKey, WRITER_MODULE,
};

#[path = "memory_benchmark.rs"]
mod memory_benchmark;
#[path = "watch_tests.rs"]
mod watch_tests;
pub(crate) use watch_tests::record as published_watch_record;

#[path = "bus_changes_tests.rs"]
pub(crate) mod bus_changes_tests;

#[path = "served_vectors/session_residence_tests.rs"]
mod session_residence_tests;

mod project_computers;
#[path = "served_vectors/projects_place.rs"]
mod projects_place;

#[path = "served_vectors/project_kinds.rs"]
mod project_kinds;

#[path = "served_vectors/agent_list.rs"]
mod agent_list;
#[path = "served_vectors/agent_supervisor.rs"]
mod agent_supervisor;
#[path = "served_vectors/github_identity_vault.rs"]
mod github_identity_vault;

#[path = "served_vectors/hub_join_history.rs"]
mod hub_join_history;
pub(crate) mod hub_reconcile;
mod hub_switch_protection;

mod agent_rest;
#[path = "served_vectors/agent_retired_chats.rs"]
mod agent_retired_chats;
mod computer_state_watch;

#[path = "served_vectors/catalog_default_installs.rs"]
mod catalog_default_installs;
pub(crate) use catalog_default_installs::{
    load_signed_install_fixture, serve_signed_install_fixture,
};
#[path = "served_vectors/catalog_installed.rs"]
mod catalog_installed;
mod catalog_retired;
#[path = "themes/tests.rs"]
mod themes;

fn journal_legacy_pins(
    store: &RegistryStore,
    agent: &str,
    pins: &[entorhinal_core::catalog_agent::CatalogPin],
) {
    let digest = entorhinal_core::catalog_agent::pin_digest(pins).unwrap();
    let payload =
        json!({"entry":{"op":"catalog.pin","agent_id":agent,"pins":pins,"pin_digest":digest}});
    store
        .apply_entry("catalog.pin", &payload.to_string(), "fixture", None, |_| {
            Ok(())
        })
        .unwrap();
}

mod agents_ever_here;
mod context_session_v1_4;
mod project_remove;
mod project_removed;
mod register_many;
mod relocate_root;
mod unmanaged_projects;

const DIRECT: RouteKey = (901, 1);
const CORE: RouteKey = (902, 1);
const READER: RouteKey = (903, 1);
const READER_MODULE: &str = "phone";
const INCARNATION: &str = "0123456789abcdef";
const HEAD: &str = "agent_0000000000000001";
const ASSISTANT: &str = "agent_0000000000000002";
const NO_AVATAR: &str = "agent_0000000000000003";
const RETIRED: &str = "agent_0000000000000004";
const UNKNOWN: &str = "agent_ffffffffffffffff";
const ROLE_PLEXUS: RouteKey = (905, 1);
const ROLE: &str = "x";

// Use the preserved migrations so the import sees the same columns and defaults
// as a core snapshot, including the name claims required for live identities.
pub(super) const MIGRATIONS: &[&str] = &[
    include_str!(
        "../../entorhinal-core/tests/fixtures/core-agent-migrations/076_agent_registry.sql"
    ),
    include_str!(
        "../../entorhinal-core/tests/fixtures/core-agent-migrations/080_agent_github_identity.sql"
    ),
    include_str!(
        "../../entorhinal-core/tests/fixtures/core-agent-migrations/082_wake_delivery.sql"
    ),
    include_str!(
        "../../entorhinal-core/tests/fixtures/core-agent-migrations/109_agent_generation.sql"
    ),
    include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/112_agent_avatar.sql"),
    include_str!("../../entorhinal-core/tests/fixtures/core-agent-migrations/126_agent_labels.sql"),
];

struct Fixture {
    dir: PathBuf,
    handler: ProjectsHandler,
    descriptor: crate::StorageDescriptor,
}

impl Fixture {
    async fn new(label: &str) -> Self {
        Self::with_confirmer(
            label,
            std::sync::Arc::new(Approve {
                summaries: std::sync::Mutex::new(vec![]),
            }),
        )
        .await
    }

    async fn with_confirmer(label: &str, confirmer: std::sync::Arc<Approve>) -> Self {
        let fixture = Self::empty(label, confirmer);
        // The shared fixture has no local checkout until a test registers one.
        // Without a local path, its fleet placement is portable across machines.
        seed_project_without_local_checkout(
            &fixture.handler,
            "pj-vector-served-project",
            "Served project",
            Some("served-workspace"),
        );
        fixture.settle_startup_jobs().await;
        fixture
    }

    async fn with_historical_project(label: &str, confirmer: Arc<Approve>) -> Self {
        let fixture = Self::empty(label, confirmer);
        fixture.settle_startup_jobs().await;
        fixture.seed_historical_project(json!({"projectId":"served-project","name":"Served project","workspaceId":"served-workspace"}));
        fixture
    }

    // Some published replies hash project IDs. Replay the original fixture IDs
    // so those hashes come from the handler rather than being rewritten.
    fn seed_historical_project(&self, params: Value) {
        self.handler
            .with_store(|store| {
                store.apply_entry("register", &params.to_string(), "fixture", None, |_| Ok(()))?;
                store.rebuild()?;
                Ok(())
            })
            .unwrap();
    }

    // Installing a store starts blocking catalog jobs that hold a store handle.
    // Drop cannot await them, and Windows cannot delete the scratch folder while
    // one is still open, so every fixture lets them finish before the test runs.
    async fn settle_startup_jobs(&self) {
        self.handler.catalog_sql.wait().await;
    }

    fn empty(label: &str, confirmer: Arc<dyn crate::agent_ops::OperatorConfirmer>) -> Self {
        Self::empty_in(&std::env::temp_dir(), label, confirmer)
    }

    fn empty_in(
        root: &Path,
        label: &str,
        confirmer: Arc<dyn crate::agent_ops::OperatorConfirmer>,
    ) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor_in(root, label);
        let handler = ProjectsHandler::with_runtime(INCARNATION.into(), || 700)
            .with_operator_confirmer(confirmer);
        let store = RegistryStore::open(&descriptor).unwrap();
        install_store(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(store),
        );
        for (route, principal) in [
            (DIRECT, Principal::Direct),
            (CORE, reserved(WRITER_MODULE)),
            (READER, reserved(READER_MODULE)),
        ] {
            handler
                .route_admissions()
                .insert(route, RouteAdmission::from_bind(Some(principal), None));
        }
        Self {
            dir,
            handler,
            descriptor,
        }
    }

    async fn outcome(&self, route: RouteKey, op: &str, request: Value) -> HandlerOutcome {
        use crate::project_pack::{CLEAR, PREVIEW, PREVIEW_SEED, SEED, SET, SET_DEFAULT};
        let outcome = self
            .handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":op,"params":request})).unwrap(),
                route,
            )
            .await;
        if matches!(
            op,
            PREVIEW | PREVIEW_SEED | SEED | SET | SET_DEFAULT | CLEAR
        ) {
            // A pack deadline can return while blocking catalog work still owns
            // scratch files. Drain it before assertions can unwind the fixture.
            self.handler.catalog_sql.wait().await;
        }
        outcome
    }

    async fn success(&self, route: RouteKey, op: &str, request: Value) -> Value {
        let outcome = self.outcome(route, op, request).await;
        let HandlerOutcome::Response(bytes) = outcome else {
            panic!("{op} refused fixture setup: {}", refusal(outcome));
        };
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
    }

    fn snapshot(&self) -> Connection {
        let source = Connection::open(self.dir.join("core-snapshot.db")).unwrap();
        for migration in MIGRATIONS {
            source.execute_batch(migration).unwrap();
        }
        source
    }

    async fn import(&self) -> HandlerOutcome {
        self.outcome(
            CORE,
            "agent.import",
            json!({"snapshot_path":self.dir.join("core-snapshot.db"),"request_key":"served-import"}),
        )
        .await
    }

    async fn record(&self, op: &str, request: Value) -> (String, Value) {
        let reply = match self.outcome(READER, op, request.clone()).await {
            HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
            outcome => serde_json::to_string(&refusal(outcome)).unwrap(),
        };
        let decoded = serde_json::from_str(&reply).unwrap();
        // Embed successful replies verbatim: parsing and re-serializing them
        // would conceal a handler change in whitespace or object-key order.
        let record = format!(
            "  {{\"op\":{},\"request\":{},\"principal\":{},\"reply\":{reply}}}",
            json!(op),
            request,
            json!({"kind":"reserved","moduleId":READER_MODULE}),
        );
        (record, decoded)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Release SQLite and the lease before removing files on Windows.
        self.handler.store.lock().unwrap().take();
        // A panic here during an unwinding test would abort the whole runner.
        if let Err(error) = std::fs::remove_dir_all(&self.dir) {
            eprintln!("scratch folder {} not removed: {error}", self.dir.display());
        }
    }
}

struct RoleFixture {
    dir: PathBuf,
    handler: ProjectsHandler,
}

impl RoleFixture {
    fn new() -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor("role-claims-vectors");
        let handler = ProjectsHandler::with_runtime(INCARNATION.into(), || 700);
        install_store(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(RegistryStore::open(&descriptor).unwrap()),
        );
        handler.route_admissions().insert(
            ROLE_PLEXUS,
            RouteAdmission::from_bind(Some(reserved("plexus")), None),
        );
        Self { dir, handler }
    }
    async fn record(
        &self,
        records: &mut Vec<String>,
        case: &str,
        method: &str,
        params: Value,
        route: RouteKey,
        principal: Value,
    ) -> Value {
        let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let outcome = self.handler.handle_served_request(&request, route).await;
        let (kind, reply) = match outcome {
            HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
            other => ("error", refusal(other).to_string()),
        };
        let decoded = serde_json::from_str(&reply).unwrap();
        records.push(format!(
            "  {{\"case\":{},\"request_bytes\":{},\"principal\":{},\"outcome\":{},\"reply_bytes\":{}}}",
            json!(case),
            json!(String::from_utf8(request).unwrap()),
            principal,
            json!(kind),
            json!(reply)
        ));
        decoded
    }
}

impl Drop for RoleFixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(super) fn refusal(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Error { code, message } => {
            json!({"code":code,"message":message,"detail":null})
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => json!({"code":code,"message":message,"detail":detail}),
        _ => panic!("expected a handler refusal"),
    }
}

pub(super) fn hub_join_vector(
    op: &str,
    request: Value,
    outcome: HandlerOutcome,
    expected_error: Option<&str>,
    records: &mut Vec<String>,
) -> Value {
    let reply = match outcome {
        HandlerOutcome::Response(bytes) => {
            assert!(expected_error.is_none(), "{op} succeeded unexpectedly");
            String::from_utf8(bytes).unwrap()
        }
        outcome => {
            let value = refusal(outcome);
            assert_eq!(value["code"].as_str(), expected_error, "{op}: {value}");
            value.to_string()
        }
    };
    records.push(format!(
        "  {{\"op\":{},\"request\":{request},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}", json!(op)
    ));
    let reply: Value = serde_json::from_str(&reply).unwrap();
    if expected_error.is_some() {
        reply
    } else {
        reply["result"].clone()
    }
}

#[tokio::test(start_paused = true)]
async fn hub_move_served_vectors_and_monotonic_hold() {
    use crate::hub_move::{ConnectionState, HubRef, ADMIT, CANCEL, STATUS};
    use crate::tests::{device_stamp, phone_stamp};
    use subc_protocol::scope::FederatedPeerClass;

    const CALLOSUM: RouteKey = (910, 1);
    const PHONE: RouteKey = (911, 1);
    const COMPUTER: RouteKey = (912, 1);

    async fn sample(
        fixture: &Fixture,
        route: RouteKey,
        op: &str,
        request: Value,
        code: Option<&str>,
        records: &mut Vec<String>,
    ) -> Value {
        let outcome = fixture.outcome(route, op, request.clone()).await;
        let reply = match outcome {
            HandlerOutcome::Response(bytes) => {
                assert!(code.is_none(), "{op} succeeded unexpectedly");
                String::from_utf8(bytes).unwrap()
            }
            outcome => {
                let value = refusal(outcome);
                assert_eq!(value["code"].as_str(), code, "{op}: {value}");
                value.to_string()
            }
        };
        let admission = fixture.handler.admission_for(route);
        let mut principal = match admission.principal.as_ref().unwrap() {
            Principal::Direct => json!({"kind":"direct"}),
            Principal::Reserved { module_id } => json!({"kind":"reserved","moduleId":module_id}),
            other => panic!("unexpected vector principal: {other:?}"),
        };
        if let Some(peer) = admission.paired_peer() {
            principal["peerClass"] = json!(peer.peer_class);
        }
        records.push(format!(
            "  {{\"op\":{},\"request\":{request},\"principal\":{principal},\"reply\":{reply}}}",
            json!(op)
        ));
        serde_json::from_str(&reply).unwrap()
    }

    let fixture = Fixture::new("hub-move-vectors").await;
    for (route, scope) in [
        (CALLOSUM, None),
        (PHONE, Some(phone_stamp(None))),
        (COMPUTER, Some(device_stamp(FederatedPeerClass::Computer))),
    ] {
        fixture.handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(reserved("callosum")), scope.as_ref()),
        );
    }
    let mut admit = vec![];
    let mut cancel = vec![];
    let mut status = vec![];
    let old_id = "11".repeat(32);
    let new_id = "22".repeat(32);
    fixture
        .handler
        .with_store(|store| store.record_first_hub_id(&old_id))
        .unwrap();
    let movement = &fixture.handler.health.hub.movement;
    movement.set_installed(Some(old_id.clone()));
    movement.use_paused_clock(700);
    let request = json!({"request_key":"hub-move-1"});
    let accepted = sample(&fixture, DIRECT, ADMIT, request.clone(), None, &mut admit).await;
    let hold_until = accepted["result"]["hold_until_ms"].as_i64().unwrap();
    assert_eq!(hold_until, 1_800_700);
    let held = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(
        held["result"],
        json!({"installed_hub_id":old_id,"state":"installed","moves_held":true,"hold_until_ms":hold_until})
    );
    assert_eq!(
        refusal(
            fixture
                .outcome(
                    DIRECT,
                    "agent.move",
                    json!({"agent_id":"agent_missing","to":"studio","request_key":"agent-move-1"})
                )
                .await
        )["code"],
        "hub_moving"
    );
    tokio::time::advance(std::time::Duration::from_secs(600)).await;
    let replay = sample(&fixture, DIRECT, ADMIT, request.clone(), None, &mut admit).await;
    assert_eq!(replay, accepted);
    let refused = sample(
        &fixture,
        CALLOSUM,
        ADMIT,
        json!({"request_key":"callosum-move"}),
        Some("hub_move_held"),
        &mut admit,
    )
    .await;
    assert_eq!(refused["detail"], json!({"hold_until_ms":hold_until}));

    tokio::time::advance(std::time::Duration::from_secs(1_200)).await;
    let expired = sample(&fixture, DIRECT, STATUS, json!({}), None, &mut status).await;
    assert_eq!(
        expired["result"],
        json!({"installed_hub_id":old_id,"state":"installed","moves_held":false})
    );
    sample(
        &fixture,
        DIRECT,
        ADMIT,
        request,
        Some("request_key_reused"),
        &mut admit,
    )
    .await;
    assert_eq!(
        sample(&fixture, DIRECT, CANCEL, json!({}), None, &mut cancel).await["result"]["cleared"],
        false
    );
    let direct_key = json!({"request_key":"hub-move-2"});
    let callosum_key = json!({"request_key":"callosum-move"});
    for (route, key, wrong_key) in [
        (DIRECT, direct_key.clone(), callosum_key.clone()),
        (CALLOSUM, callosum_key.clone(), direct_key),
    ] {
        let accepted = sample(&fixture, route, ADMIT, key.clone(), None, &mut admit).await;
        assert_eq!(accepted["result"]["admitted"], true);
        let until = accepted["result"]["hold_until_ms"].as_i64().unwrap();
        if route == CALLOSUM {
            tokio::time::advance(std::time::Duration::from_secs(600)).await;
            let replay = sample(&fixture, route, ADMIT, key.clone(), None, &mut admit).await;
            assert_eq!(replay, accepted);
            for other_route in [DIRECT, CALLOSUM] {
                let refused = sample(
                    &fixture,
                    other_route,
                    ADMIT,
                    json!({"request_key":"another-move"}),
                    Some("hub_move_held"),
                    &mut admit,
                )
                .await;
                assert_eq!(refused["detail"], json!({"hold_until_ms":until}));
            }
            let refused = sample(
                &fixture,
                route,
                CANCEL,
                json!({}),
                Some("invalid_request"),
                &mut cancel,
            )
            .await;
            assert_eq!(
                refused["message"],
                "request_key is required for callosum hub.cancel_move"
            );
        }
        let mismatch = sample(&fixture, route, CANCEL, wrong_key, None, &mut cancel).await;
        assert_eq!(mismatch["result"], json!({"cleared":false}));
        let still_held = fixture.success(route, STATUS, json!({})).await;
        assert_eq!(
            still_held["hold_until_ms"], until,
            "mismatch cleared the hold"
        );
        let matching = sample(&fixture, route, CANCEL, key, None, &mut cancel).await;
        assert_eq!(matching["result"], json!({"cleared":true}));
    }
    sample(
        &fixture,
        CALLOSUM,
        ADMIT,
        callosum_key,
        Some("request_key_reused"),
        &mut admit,
    )
    .await;
    assert_eq!(
        sample(
            &fixture,
            DIRECT,
            ADMIT,
            json!({"request_key":"manual-recovery"}),
            None,
            &mut admit
        )
        .await["result"]["admitted"],
        true
    );
    assert_eq!(
        sample(&fixture, DIRECT, CANCEL, json!({}), None, &mut cancel).await["result"]["cleared"],
        true
    );

    movement.observe(ConnectionState {
        hub: None,
        moving: true,
    });
    assert_eq!(
        refusal(
            fixture
                .outcome(
                    DIRECT,
                    "agent.move",
                    json!({"agent_id":"agent_missing","to":"studio","request_key":"agent-move-2"})
                )
                .await
        )["code"],
        "hub_moving"
    );
    movement.observe(ConnectionState {
        hub: Some(HubRef {
            id: new_id,
            generation: 2,
        }),
        moving: false,
    });
    assert_eq!(
        sample(&fixture, READER, STATUS, json!({}), None, &mut status).await["result"]["state"],
        "seeding"
    );
    fixture
        .handler
        .health
        .log_state
        .store(6, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        sample(&fixture, READER, STATUS, json!({}), None, &mut status).await["result"]["state"],
        "fenced"
    );
    fixture
        .handler
        .health
        .log_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    movement.observe(ConnectionState::default());

    fixture.handler.with_store(|store| store.apply_entry("fixture", "{}", "test", None, |tx| {
        tx.execute("UPDATE identity_log_state SET state='enabled', hub_log_base=0,last_applied_position=1", [])?;
        Ok(())
    })).unwrap();
    assert_eq!(
        sample(&fixture, READER, STATUS, json!({}), None, &mut status).await["result"]["state"],
        "backfill_incomplete"
    );
    sample(
        &fixture,
        DIRECT,
        ADMIT,
        json!({"request_key":"no-wire"}),
        Some("backfill_incomplete"),
        &mut admit,
    )
    .await;
    fixture
        .handler
        .with_store(|store| {
            store.record_hub_kv(
                "move.00000000000000000000000000000001",
                1,
                Some((b"fixture", Some(&json!({"state":"published"})))),
                700,
            )
        })
        .unwrap();
    let open = sample(
        &fixture,
        DIRECT,
        ADMIT,
        json!({"request_key":"cut-open"}),
        Some("agent_move_open"),
        &mut admit,
    )
    .await;
    assert_eq!(
        open["detail"]["moves"],
        json!(["00000000000000000000000000000001"])
    );
    sample(
        &fixture,
        READER,
        ADMIT,
        json!({"request_key":"forbidden"}),
        Some("write_not_permitted"),
        &mut admit,
    )
    .await;
    for (route, refusal) in [
        (PHONE, "write_not_permitted"),
        (COMPUTER, "caller_forbidden"),
    ] {
        sample(
            &fixture,
            route,
            ADMIT,
            json!({"request_key":"forbidden"}),
            Some(refusal),
            &mut admit,
        )
        .await;
    }
    sample(
        &fixture,
        READER,
        CANCEL,
        json!({}),
        Some("write_not_permitted"),
        &mut cancel,
    )
    .await;
    sample(
        &fixture,
        DIRECT,
        ADMIT,
        json!({"request_key":""}),
        Some("invalid_request"),
        &mut admit,
    )
    .await;
    sample(
        &fixture,
        DIRECT,
        ADMIT,
        json!({}),
        Some("invalid_params"),
        &mut admit,
    )
    .await;
    sample(
        &fixture,
        DIRECT,
        CANCEL,
        json!({"request_key":""}),
        Some("invalid_request"),
        &mut cancel,
    )
    .await;
    sample(
        &fixture,
        DIRECT,
        CANCEL,
        json!({"unknown":true}),
        Some("invalid_params"),
        &mut cancel,
    )
    .await;
    sample(
        &fixture,
        READER,
        STATUS,
        json!({"unknown":true}),
        Some("invalid_params"),
        &mut status,
    )
    .await;
    // A different fleet on the newly observed hub means a join is pending.
    // This mirrors the hub-join detection setup: the connection has moved to
    // the new hub while the store still reports the old installed hub, and
    // the join target has been recorded.
    let join_id = "22".repeat(32);
    movement.observe(ConnectionState {
        hub: Some(HubRef {
            id: join_id.clone(),
            generation: 2,
        }),
        moving: false,
    });
    movement
        .set_join_target(Some(crate::hub_join::Target {
            hub: HubRef {
                id: join_id.clone(),
                generation: 2,
            },
            fleet: "ff".repeat(32),
            old_fleet: "ee".repeat(32),
        }))
        .unwrap();
    let joining = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(
        joining["result"],
        json!({"installed_hub_id":old_id,"state":"join_pending","moves_held":true})
    );
    movement.set_join_target(None).unwrap();
    movement.observe(ConnectionState::default());
    // No hub has been recorded yet: a fresh store reports a null installed hub.
    let fresh = Fixture::new("hub-move-vectors-no-hub").await;
    let uninstalled = sample(&fresh, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(
        uninstalled["result"],
        json!({"installed_hub_id":Value::Null,"state":"installed","moves_held":false})
    );

    // Append one sample per known fence cause after the original records.
    movement.set_installed(Some(old_id.clone()));
    movement.observe(ConnectionState {
        hub: Some(HubRef {
            id: old_id.clone(),
            generation: 1,
        }),
        moving: false,
    });

    movement.breach.store(true, Ordering::Release);
    fixture
        .handler
        .health
        .log_state
        .store(6, std::sync::atomic::Ordering::Relaxed);
    let lists_parted = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(lists_parted["result"]["cause"], json!("lists_parted"));
    movement.breach.store(false, Ordering::Release);
    fixture
        .handler
        .health
        .log_state
        .store(0, std::sync::atomic::Ordering::Relaxed);

    fixture.handler.health.hub.mark_bucket_reset();
    let bucket_reset = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(bucket_reset["result"]["cause"], json!("bucket_reset"));
    fixture.handler.health.hub.finish_move(old_id.clone());

    fixture
        .handler
        .health
        .log_state
        .store(4, std::sync::atomic::Ordering::Relaxed);
    let log_gap = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(log_gap["result"]["cause"], json!("log_gap"));

    fixture
        .handler
        .health
        .log_state
        .store(5, std::sync::atomic::Ordering::Relaxed);
    let signature_invalid = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(
        signature_invalid["result"]["cause"],
        json!("signature_invalid")
    );

    movement.set_fence_cause("record_unreadable");
    fixture
        .handler
        .health
        .log_state
        .store(6, std::sync::atomic::Ordering::Relaxed);
    let record_unreadable = sample(&fixture, READER, STATUS, json!({}), None, &mut status).await;
    assert_eq!(
        record_unreadable["result"]["cause"],
        json!("record_unreadable")
    );
    fixture
        .handler
        .health
        .log_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    movement.clear_fence_cause();

    for (name, records) in [
        ("admit-move.json", admit),
        ("cancel-move.json", cancel),
        ("move-status.json", status),
    ] {
        published_file("hub-move-v1", name, records);
    }
}

pub(crate) fn seed_agent(
    source: &Connection,
    id: &str,
    name: &str,
    avatar: Option<&Value>,
    retired: bool,
    head: bool,
) {
    source.execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms,avatar_genome,avatar_type,avatar_version)
         VALUES(?1,?2,'',?3,?4,10,10,?5,?6,?7,?8,?9)",
        params![id,name,if head { "head" } else { "assistant" },head.then_some("pj-vector-served-project"),retired.then_some("deleted"),retired.then_some(10),avatar.and_then(|v| v["genome"].as_str()),avatar.and_then(|v| v["type"].as_str()),avatar.and_then(|v| v["version"].as_i64())],
    ).unwrap();
    source.execute(
        "INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms,released_at_ms)
         VALUES(?1,?2,?3,?4,?5,10,?6)",
        params![id,if head { "workspace" } else { "assistant" },if head { "served-workspace" } else { "global" },name.to_lowercase(),name,retired.then_some(10)],
    ).unwrap();
}

fn assert_avatar_reply(actual: &Value, expected: &Value) {
    let mut expected_keys: Vec<_> = expected
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    expected_keys.extend(["generation", "incarnation"]);
    expected_keys.sort_unstable();
    let actual_keys: Vec<_> = actual
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        actual_keys, expected_keys,
        "avatar reply has unexpected top-level keys"
    );
    assert!(actual["generation"].as_i64().unwrap() > 0);
    assert_eq!(actual["incarnation"], INCARNATION);
    assert_eq!(
        actual["avatars"], expected["avatars"],
        "avatar entries differ"
    );
}

fn normalize_fixture_ids(served: String) -> String {
    // Published samples predate the `pj-` rule. Record with valid fixture IDs
    // but keep the historical spellings in the byte comparison.
    served.replace("pj-vector-", "")
}

pub(crate) fn make_install_generation_legacy(store: &RegistryStore, id: &str) {
    // Keep the ack rows and serve the historical reply from facts without the marker.
    let updated = rusqlite::Connection::open(store.store_folder().join("store.db"))
        .unwrap()
        .execute(
            "UPDATE catalog_generation SET install_pins=json_remove(install_pins, '$.consumers_recorded')
             WHERE target='install' AND generation_id=?1",
            [id],
        )
        .unwrap();
    assert_eq!(updated, 1);
}

pub(crate) fn published_file(directory: &str, name: &str, mut records: Vec<String>) {
    // Historical inventories describe the wire before the automatic update
    // members. The dedicated current samples assert the additional bytes.
    let current = directory == "catalog-installed-v1"
        && matches!(
            name,
            "pending-error.json" | "many-packages.json" | "uses-behind.json"
        );
    if !current {
        for record in &mut records {
            catalog_installed::preserve_before_pending_error(record);
        }
    }
    if !current
        && !matches!(
            directory,
            "catalog-auto-updates-v1"
                | "catalog-consumer-skipped-v1"
                | "catalog-capability-missing-v1"
        )
    {
        for record in &mut records {
            catalog_installed::preserve_before_automatic_updates(record);
        }
    }
    if matches!(
        directory,
        "catalog-installed-v1"
            | "catalog-default-install-v1"
            | "catalog-review-v2"
            | "catalog-github-skills-v1"
    ) && !matches!(
        name,
        "structure.json"
            | "update-available.json"
            | "update-check.json"
            | "github-row.json"
            | "dependency-updates.json"
            | "pending-error.json"
            | "many-packages.json"
            | "uses-behind.json"
    ) {
        for record in &mut records {
            catalog_installed::preserve_before_structure(record);
        }
    }
    if agent_identity_vector(directory, name) {
        let records: Vec<Value> = records
            .iter()
            .map(|record| serde_json::from_str(record).unwrap())
            .collect();
        assert_agent_identity_records(&format!("served {directory}/{name}"), &records);
    }
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(directory)
        .join(name);
    let served = normalize_fixture_ids(normalize_registration_revisions(format!(
        "[\n{}\n]\n",
        records.join(",\n")
    )));
    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1") {
        if std::fs::read(&path).is_ok_and(|old| old == served.as_bytes()) {
            return;
        }
        // A remote worker can write new artifacts but not replace checked-in
        // inputs. Only the files with changed bytes need to be copied back.
        let path = std::env::var_os("ENTO_SERVED_VECTORS_OUTPUT")
            .map(|output| PathBuf::from(output).join(directory).join(name))
            .unwrap_or(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, served).unwrap();
        println!("wrote {directory}/{name}");
    } else {
        let published = String::from_utf8(std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            published, served,
            "{name} differs from the real handler reply"
        );
    }
}

fn normalize_registration_revisions(raw: String) -> String {
    let mut ids = std::collections::BTreeMap::new();
    let mut normalized = String::new();
    let mut copied = 0;
    for (offset, _) in raw.match_indices("rev1:") {
        let Some((generation, rest)) = raw[offset + 5..].split_once(':') else {
            continue;
        };
        let Some(hash) = rest.get(..32) else { continue };
        if generation.is_empty()
            || !generation.bytes().all(|b| b.is_ascii_digit())
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
            || rest.as_bytes().get(32) != Some(&b'"')
        {
            continue;
        }
        let start = offset + 5 + generation.len() + 1;
        let next = ids.len() + 1;
        let sample = ids.entry(hash).or_insert(next);
        normalized.push_str(&raw[copied..start]);
        normalized.push_str(&format!("{sample:032x}"));
        copied = start + 32;
    }
    normalized.push_str(&raw[copied..]);
    normalized
}

#[test]
fn test_vector_sha256sums_match_samples() {
    use sha2::{Digest, Sha256};
    use std::{collections::BTreeSet, fs};

    let sample_hash = |path: &Path, expected: &str| {
        let bytes = fs::read(path).unwrap_or_else(|err| {
            panic!(
                "{}: expected SHA-256 {expected}, actual SHA-256 <unavailable>: {err}",
                path.display()
            )
        });
        format!("{:x}", Sha256::digest(bytes))
    };

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let mut folders = vec![root.clone()];
    let mut manifests = 0;
    while let Some(folder) = folders.pop() {
        let mut files = Vec::new();
        let entries =
            fs::read_dir(&folder).unwrap_or_else(|err| panic!("{}: {err}", folder.display()));
        for entry in entries {
            let entry = entry.unwrap_or_else(|err| panic!("{}: {err}", folder.display()));
            let path = entry.path();
            if entry
                .file_type()
                .unwrap_or_else(|err| panic!("{}: {err}", path.display()))
                .is_dir()
            {
                folders.push(path);
            } else {
                files.push(path);
            }
        }

        let manifest = folder.join("SHA256SUMS");
        if !files.contains(&manifest) {
            continue;
        }
        manifests += 1;
        let sums = fs::read_to_string(&manifest)
            .unwrap_or_else(|err| panic!("{}: {err}", manifest.display()));
        let mut listed = BTreeSet::new();
        for line in sums.lines() {
            let (expected, name) = line.split_once("  ").unwrap_or_else(|| {
                panic!("{}: invalid checksum entry {line:?}", manifest.display())
            });
            let path = folder.join(name);
            let actual = sample_hash(&path, expected);
            assert!(
                actual == expected,
                "{}: expected SHA-256 {expected}, actual SHA-256 {actual}",
                path.display()
            );
            listed.insert(path);
        }

        for path in files {
            if path == manifest || path.ends_with("README.md") || listed.contains(&path) {
                continue;
            }
            let actual = sample_hash(&path, "<unlisted>");
            panic!(
                "{}: expected SHA-256 <unlisted>, actual SHA-256 {actual}",
                path.display()
            );
        }
    }
    assert!(manifests > 0, "no SHA256SUMS under {}", root.display());
}

fn agent_identity_vector(directory: &str, name: &str) -> bool {
    matches!(
        (directory, name),
        ("context-v1", "project.json" | "session-held-here-hub.json")
            | (
                "memory-context-v1",
                "context-project.json"
                    | "context-project-pack-unset.json"
                    | "context-project-pack-set-certified.json"
                    | "context-project-pack-set-third-party.json"
                    | "context-session.json"
                    | "context-session-populated.json"
            )
            | (
                "memory-pack-v1",
                "agent-part-via-persona.json"
                    | "no-project.json"
                    | "project-pack-set-blocked.json"
                    | "project-pack-set-local.json"
                    | "project-pack-set-missing.json"
                    | "project-pack-unset.json"
                    | "project-pack-v1.4-certified.json"
                    | "project-pack-v1.4-third-party.json"
                    | "project-pack-v1.4-unresolved.json"
            )
            | (
                "agent-sessions-v1",
                "where.json"
                    | "where-hub.json"
                    | "where-many-hub.json"
                    | "where-many-hub-mixed.json"
                    | "where-many-hub-startup.json"
                    | "where-held-here-hub.json"
                    | "where-moving-hub-source.json"
                    | "where-moving-hub-receiver.json"
                    | "where-moving-hold-message.json"
                    | "where-many-hub-moving.json"
                    | "where-sharing-off.json"
                    | "session-for-ref.json"
                    | "session-for-runner.json"
                    | "session-for-harness.json"
                    | "session-lookup-cases.json"
            )
            | (
                "agent-identity-reads-v1",
                "agent-resolve.json"
                    | "agent-resolve-merged.json"
                    | "fleet-identity.json"
                    | "agent-list-include-gone.json"
            )
    )
}

fn agent_identity_params_are_structurally_valid(op: &str, params: &Value) -> bool {
    let Some(params) = params.as_object() else {
        return false;
    };
    match op {
        "agent.session_for_ref" => {
            return params.len() == 2
                && params.get("ref_kind").is_some_and(Value::is_string)
                && params.get("ref").is_some_and(Value::is_string);
        }
        "agent.session_for_runner" => {
            return params.len() == 2
                && params.get("runner").is_some_and(Value::is_string)
                && params.get("session").is_some_and(Value::is_string);
        }
        "agent.session_for_harness" => {
            return params.len() == 2
                && params.get("harness").is_some_and(Value::is_string)
                && params.get("session").is_some_and(Value::is_string);
        }
        "agent.list" => {
            // The crate models only these list filters; any other member
            // is refused, as the handler does for unknown fields. A present
            // null decodes as absent, as `Option` fields do.
            for (key, value) in params {
                match key.as_str() {
                    "include_gone" => {
                        if !(value.is_boolean() || value.is_null()) {
                            return false;
                        }
                    }
                    "limit" => {
                        if !(value.is_null() || value.as_u64().is_some()) {
                            return false;
                        }
                    }
                    "cursor" => {
                        if !(value.is_string() || value.is_null()) {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            return true;
        }
        "agent.fleet_identity" => return params.keys().all(|key| key == "token"),
        _ => {}
    }
    if params.len() != 1 {
        return false;
    }
    match op {
        "context.project" => params.get("folder").is_some_and(Value::is_string),
        "context.session" | "agent.resolve" | "agent.where" => {
            params.get("agent_id").is_some_and(Value::is_string)
        }
        "agent.where_many" => params
            .get("agentIds")
            .and_then(Value::as_array)
            .is_some_and(|ids| ids.iter().all(Value::is_string)),
        _ => panic!("unexpected identity operation {op}"),
    }
}

fn check_agent_identity_record<P: DeserializeOwned, R: DeserializeOwned + Serialize>(
    label: &str,
    record: &Value,
    errors: &mut Vec<String>,
) {
    let request = if let Some(op) = record.get("op") {
        json!({"method": op, "params": record["request"]})
    } else {
        record["request"].clone()
    };
    // Typed decoding checks wire structure; string bounds and admission stay in the handler.
    let structurally_valid = agent_identity_params_are_structurally_valid(
        request["method"].as_str().unwrap(),
        &request["params"],
    );
    let decoded = serde_json::from_value::<aid::Request<P>>(request.clone());
    if decoded.is_ok() != structurally_valid {
        errors.push(format!(
            "{label}: request decoding disagrees with structural validity {structurally_valid}: {request}; error: {:?}",
            decoded.err()
        ));
    }
    let reply = &record["reply"];
    match serde_json::from_value::<aid::Outcome<R>>(reply.clone()) {
        Ok(decoded) => {
            if reply["code"] == "not_found" {
                assert!(
                    matches!(
                        &decoded,
                        aid::Outcome::Refusal(refusal) if refusal.code == aid::RefusalCode::NotFound
                    ),
                    "{label}: not_found must have a named variant"
                );
            }
            if request["method"] == "agent.fleet_identity"
                && matches!(&decoded, aid::Outcome::Success(_))
            {
                let result = &reply["result"];
                if result["unchanged"] == true {
                    assert!(
                        result.get("agents").is_none(),
                        "{label}: unchanged fleet has agents"
                    );
                } else {
                    assert_eq!(result["unchanged"], false, "{label}");
                    assert!(
                        result["agents"].is_array(),
                        "{label}: full fleet lacks agents"
                    );
                }
            }
            if request["method"] == "agent.list" {
                // `gone` is omitted when empty and never null; `next_cursor` is
                // omitted on the last page and never null. The crate keeps the
                // absent and null spellings apart by refusing null.
                if let aid::Outcome::Success(_) = &decoded {
                    let result = &reply["result"];
                    if let Some(gone) = result.get("gone") {
                        let gone = gone.as_array().expect("{label}: gone must be an array");
                        assert!(!gone.is_empty(), "{label}: gone must be omitted when empty");
                        for entry in gone {
                            let gone = &entry["gone"];
                            if gone["reason"] == "deleted" {
                                assert!(
                                    gone.get("into_agent_id").is_none(),
                                    "{label}: deleted gone must omit into_agent_id"
                                );
                            } else {
                                assert!(
                                    gone.get("into_agent_id").is_some_and(Value::is_string),
                                    "{label}: merged gone must carry into_agent_id"
                                );
                            }
                        }
                    }
                    if let Some(cursor) = result.get("next_cursor") {
                        assert!(cursor.is_string(), "{label}: next_cursor must be a string");
                    }
                }
                if let aid::Outcome::Refusal(refusal) = &decoded {
                    if reply["code"] == "invalid_cursor" {
                        assert_eq!(
                            refusal.code,
                            aid::RefusalCode::new("invalid_cursor"),
                            "{label}: invalid_cursor must stay an unfamiliar code"
                        );
                    } else {
                        assert_eq!(
                            refusal.code,
                            aid::RefusalCode::InvalidRequest,
                            "{label}: list refusal must be invalid_request"
                        );
                    }
                }
            }
            let encoded = serde_json::to_value(decoded).unwrap();
            if *reply != encoded {
                errors.push(format!(
                    "{label}: reply members changed: {reply} -> {encoded}"
                ));
            }
        }
        Err(error) => errors.push(format!("{label}: reply decode failed: {error}; {reply}")),
    }
}

fn assert_agent_identity_records(label: &str, records: &[Value]) {
    assert!(!records.is_empty(), "{label}: no records");
    let mut errors = Vec::new();
    for (index, record) in records.iter().enumerate() {
        let label = format!("{label}[{index}]");
        let op = record.get("op").unwrap_or(&record["request"]["method"]);
        match op.as_str().unwrap() {
            "context.project" => check_agent_identity_record::<
                aid::ContextProjectParams,
                aid::ContextProjectReply,
            >(&label, record, &mut errors),
            "context.session" => check_agent_identity_record::<
                aid::ContextSessionParams,
                context_session_v1_4::Reply,
            >(&label, record, &mut errors),
            "agent.resolve" => check_agent_identity_record::<
                aid::AgentResolveParams,
                aid::AgentResolveReply,
            >(&label, record, &mut errors),
            "agent.where" => check_agent_identity_record::<
                aid::AgentWhereParams,
                aid::AgentWhereReply,
            >(&label, record, &mut errors),
            "agent.where_many" => check_agent_identity_record::<
                aid::AgentWhereManyParams,
                aid::AgentWhereManyReply,
            >(&label, record, &mut errors),
            "agent.session_for_ref" => check_agent_identity_record::<
                aid::AgentSessionForRefParams,
                aid::AgentSessionForRefReply,
            >(&label, record, &mut errors),
            "agent.session_for_runner" => check_agent_identity_record::<
                aid::AgentSessionForRunnerParams,
                aid::AgentSessionForRunnerReply,
            >(&label, record, &mut errors),
            "agent.session_for_harness" => check_agent_identity_record::<
                aid::AgentSessionForHarnessParams,
                aid::AgentSessionForHarnessReply,
            >(&label, record, &mut errors),
            "agent.fleet_identity" => check_agent_identity_record::<
                aid::AgentFleetIdentityParams,
                aid::AgentFleetIdentityReply,
            >(&label, record, &mut errors),
            "agent.list" => {
                check_agent_identity_record::<aid::AgentListParams, aid::AgentListReply>(
                    &label,
                    record,
                    &mut errors,
                )
            }
            op => errors.push(format!("{label}: unexpected operation {op}")),
        }
    }
    assert!(!records.is_empty(), "{label}: no records");
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn agent_identity_published_records_roundtrip_exactly() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let mut records = Vec::new();
    for (directory, name) in [
        ("context-v1", "session-held-here-hub.json"),
        ("memory-context-v1", "context-project.json"),
        ("memory-context-v1", "context-project-pack-unset.json"),
        (
            "memory-context-v1",
            "context-project-pack-set-certified.json",
        ),
        (
            "memory-context-v1",
            "context-project-pack-set-third-party.json",
        ),
        ("memory-context-v1", "context-session.json"),
        ("memory-context-v1", "context-session-populated.json"),
        ("memory-pack-v1", "agent-part-via-persona.json"),
        ("memory-pack-v1", "no-project.json"),
        ("memory-pack-v1", "project-pack-set-blocked.json"),
        ("memory-pack-v1", "project-pack-set-local.json"),
        ("memory-pack-v1", "project-pack-set-missing.json"),
        ("memory-pack-v1", "project-pack-unset.json"),
        ("memory-pack-v1", "project-pack-v1.4-certified.json"),
        ("memory-pack-v1", "project-pack-v1.4-third-party.json"),
        ("memory-pack-v1", "project-pack-v1.4-unresolved.json"),
        ("memory-pack-v1", "project-pack-set-blocked.json"),
        ("memory-pack-v1", "project-pack-set-local.json"),
        ("memory-pack-v1", "project-pack-set-missing.json"),
        ("memory-pack-v1", "project-pack-unset.json"),
        ("agent-sessions-v1", "where.json"),
        ("agent-sessions-v1", "where-hub.json"),
        ("agent-sessions-v1", "where-many-hub.json"),
        ("agent-sessions-v1", "where-many-hub-mixed.json"),
        ("agent-sessions-v1", "where-many-hub-startup.json"),
        ("agent-sessions-v1", "where-held-here-hub.json"),
        ("agent-sessions-v1", "where-moving-hub-source.json"),
        ("agent-sessions-v1", "where-moving-hub-receiver.json"),
        ("agent-sessions-v1", "where-moving-hold-message.json"),
        ("agent-sessions-v1", "where-many-hub-moving.json"),
        ("agent-sessions-v1", "where-sharing-off.json"),
        ("agent-sessions-v1", "session-for-ref.json"),
        ("agent-sessions-v1", "session-for-runner.json"),
        ("agent-sessions-v1", "session-for-harness.json"),
        ("agent-sessions-v1", "session-lookup-cases.json"),
        ("agent-identity-reads-v1", "agent-resolve.json"),
        ("agent-identity-reads-v1", "agent-resolve-merged.json"),
        ("agent-identity-reads-v1", "agent-list-include-gone.json"),
        ("agent-identity-reads-v1", "fleet-identity.json"),
    ] {
        let path = root.join(directory).join(name);
        let batch: Vec<Value> = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(
            !batch.is_empty(),
            "published {directory}/{name}: no records"
        );
        records.extend(batch);
    }
    // The automation-pack samples keep exact bytes as strings; a flow pin's
    // status there may carry `stale_since_ms`, which the crate must keep.
    let packs: Vec<Value> = serde_json::from_slice(
        &std::fs::read(root.join("catalog-packs-v1").join("context.json")).unwrap(),
    )
    .unwrap();
    assert!(
        !packs.is_empty(),
        "published catalog-packs-v1/context.json: no records"
    );
    for record in packs {
        let parse =
            |key: &str| -> Value { serde_json::from_str(record[key].as_str().unwrap()).unwrap() };
        records.push(json!({"request": parse("request_bytes"), "reply": parse("reply_bytes")}));
    }
    assert_agent_identity_records("published identity vectors", &records);
}

#[test]
fn hub_move_status_published_records_roundtrip_exactly() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/hub-move-v1/move-status.json");
    let records: Vec<Value> = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        records.len(),
        13,
        "published hub-move-v1/move-status.json: unexpected record count"
    );
    let hub_id = "1".repeat(64);
    for (index, record) in records.iter().enumerate() {
        let label = format!("published hub-move-v1/move-status.json[{index}]");
        assert_eq!(record["op"], "hub.move_status", "{label}");
        let reply = &record["reply"];
        let decoded: aid::Outcome<aid::HubMoveStatusReply> = serde_json::from_value(reply.clone())
            .unwrap_or_else(|error| panic!("{label}: reply decode failed: {error}; {reply}"));
        // Decode then re-encode must reproduce the sample members exactly.
        assert_eq!(
            serde_json::to_value(&decoded).unwrap(),
            *reply,
            "{label}: reply members changed"
        );
        if index == 5 {
            assert_eq!(record["request"], json!({"unknown": true}), "{label}");
            let aid::Outcome::Refusal(refusal) = decoded else {
                panic!("{label}: expected an invalid_params refusal");
            };
            assert_eq!(refusal.code, aid::RefusalCode::InvalidParams, "{label}");
            continue;
        }
        assert_eq!(record["request"], json!({}), "{label}");
        let aid::Outcome::Success(success) = decoded else {
            panic!("{label}: expected a status reply");
        };
        let status = success.result;
        let expected = match index {
            0 => (
                aid::HubMoveState::Installed,
                true,
                aid::Presence::new(1_800_700),
                aid::Presence::missing(),
            ),
            1 | 7 => (
                aid::HubMoveState::Installed,
                false,
                aid::Presence::missing(),
                aid::Presence::missing(),
            ),
            2 => (
                aid::HubMoveState::Seeding,
                true,
                aid::Presence::missing(),
                aid::Presence::missing(),
            ),
            // Record 3 is fenced without a known cause, so `cause` stays absent.
            3 => (
                aid::HubMoveState::Fenced,
                true,
                aid::Presence::missing(),
                aid::Presence::missing(),
            ),
            4 => (
                aid::HubMoveState::BackfillIncomplete,
                false,
                aid::Presence::missing(),
                aid::Presence::missing(),
            ),
            6 => (
                aid::HubMoveState::JoinPending,
                true,
                aid::Presence::missing(),
                aid::Presence::missing(),
            ),
            8 => (
                aid::HubMoveState::Fenced,
                false,
                aid::Presence::missing(),
                aid::Presence::new(aid::HubFenceCause::ListsParted),
            ),
            9 => (
                aid::HubMoveState::Fenced,
                false,
                aid::Presence::missing(),
                aid::Presence::new(aid::HubFenceCause::BucketReset),
            ),
            10 => (
                aid::HubMoveState::Fenced,
                false,
                aid::Presence::missing(),
                aid::Presence::new(aid::HubFenceCause::LogGap),
            ),
            11 => (
                aid::HubMoveState::Fenced,
                false,
                aid::Presence::missing(),
                aid::Presence::new(aid::HubFenceCause::SignatureInvalid),
            ),
            12 => (
                aid::HubMoveState::Fenced,
                false,
                aid::Presence::missing(),
                aid::Presence::new(aid::HubFenceCause::RecordUnreadable),
            ),
            _ => unreachable!("{label}: unexpected record"),
        };
        assert_eq!(status.state, expected.0, "{label}");
        assert_eq!(status.moves_held, expected.1, "{label}");
        assert_eq!(status.hold_until_ms, expected.2, "{label}");
        assert_eq!(status.cause, expected.3, "{label}");
        // `hold_until_ms` is present only with an active deadline, even when
        // moves are held; the crate keeps the absent spelling apart from null.
        assert_eq!(
            reply["result"].get("hold_until_ms").is_some(),
            !status.hold_until_ms.is_missing(),
            "{label}: hold_until_ms presence must track the deadline"
        );
        // `cause` is a string on fenced replies whose cause is known, and is
        // omitted otherwise, never written as null or on non-fenced states.
        assert_eq!(
            reply["result"].get("cause").is_some(),
            !status.cause.is_missing(),
            "{label}: cause presence must match the typed cause"
        );
        if status.cause.is_missing() {
            assert!(reply["result"].get("cause").is_none(), "{label}");
        } else {
            assert_eq!(status.state, aid::HubMoveState::Fenced, "{label}");
            assert!(reply["result"]["cause"].is_string(), "{label}");
        }
        if index == 7 {
            // No hub has been recorded yet: the reply reports a null hub id
            // with an installed state, and the crate keeps null apart from a
            // missing member by refusing omission.
            assert_eq!(reply["result"]["installed_hub_id"], Value::Null, "{label}");
            assert_eq!(status.installed_hub_id, None, "{label}");
        } else {
            assert_eq!(
                reply["result"]["installed_hub_id"],
                json!(hub_id),
                "{label}"
            );
            assert_eq!(
                status.installed_hub_id.as_deref(),
                Some(hub_id.as_str()),
                "{label}"
            );
        }
    }
    // A null deadline is refused while an absent deadline is accepted, and a
    // missing hub id is refused while null is accepted.
    assert!(serde_json::from_value::<aid::HubMoveStatusReply>(json!({
        "installed_hub_id": Value::Null,
        "state": "installed",
        "moves_held": false,
        "hold_until_ms": Value::Null,
    }))
    .is_err());
    assert!(serde_json::from_value::<aid::HubMoveStatusReply>(json!({
        "state": "installed",
        "moves_held": false,
    }))
    .is_err());
    assert!(serde_json::from_value::<aid::HubMoveStatusReply>(json!({
        "installed_hub_id": Value::Null,
        "state": "fenced",
        "moves_held": false,
        "cause": Value::Null,
    }))
    .is_err());
}

#[test]
fn agent_list_reply_absent_and_null_stay_distinct() {
    // The published list pages omit `gone` when empty and `next_cursor` on the
    // last page, never writing null. The crate keeps the absent spelling apart
    // from null by refusing null, and keeps an absent `into_agent_id` apart
    // from a merged destination.
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-identity-reads-v1/agent-list-include-gone.json");
    let records: Vec<Value> = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        records.len(),
        8,
        "published agent-list-include-gone.json: no records"
    );
    for (index, live, gone, cursor) in [
        (0_usize, 2_usize, 2_usize, Some("agent_0000000000000704")),
        (1, 4, 0, Some("agent_0000000000000708")),
        (2, 1, 0, None),
        (3, 4, 0, Some("agent_0000000000000706")),
    ] {
        let record = &records[index];
        assert_eq!(record["op"], "agent.list");
        let decoded: aid::Outcome<aid::AgentListReply> =
            serde_json::from_value(record["reply"].clone()).unwrap();
        let aid::Outcome::Success(success) = decoded else {
            panic!("agent.list record {index} must succeed");
        };
        assert_eq!(success.result.agents.len(), live, "record {index} agents");
        assert_eq!(success.result.gone.len(), gone, "record {index} gone");
        assert_eq!(
            success.result.next_cursor,
            cursor.map_or_else(aid::Presence::missing, |id| aid::Presence::new(
                id.to_owned()
            )),
            "record {index} cursor"
        );
        if index == 0 {
            assert_eq!(success.result.gone[0].gone.reason, aid::GoneReason::Deleted);
            assert!(success.result.gone[0].gone.into_agent_id.is_missing());
            assert!(record["reply"]["result"]["gone"][0]["gone"]
                .get("into_agent_id")
                .is_none());
            assert_eq!(
                success.result.gone[1].gone.into_agent_id,
                aid::Presence::new("agent_0000000000000705".to_owned())
            );
        }
    }
    let page = json!({"agents": [], "generation": 14, "incarnation": "0123456789abcdef"});
    let decoded: aid::AgentListReply = serde_json::from_value(page.clone()).unwrap();
    assert!(decoded.gone.is_empty());
    assert!(decoded.next_cursor.is_missing());
    assert_eq!(serde_json::to_value(decoded).unwrap(), page);
    for field in ["gone", "next_cursor"] {
        let mut null = page.clone();
        null[field] = Value::Null;
        assert!(
            serde_json::from_value::<aid::AgentListReply>(null).is_err(),
            "{field} null must be refused"
        );
    }
}

#[tokio::test]
async fn agent_identity_pin_status_projection_roundtrips() {
    pin_status_projection::roundtrip().await;
}

mod pin_status_projection;

#[tokio::test]
async fn agent_identity_requests_enforce_structure_not_semantics() {
    let fixture = Fixture::new("agent-identity-request-validation").await;
    let mut records = Vec::new();
    for (op, field, value, code) in [
        (
            "context.project",
            "folder",
            json!("/unused"),
            "invalid_params",
        ),
        (
            "context.session",
            "agent_id",
            json!(ASSISTANT),
            "invalid_params",
        ),
        (
            "agent.resolve",
            "agent_id",
            json!(ASSISTANT),
            "invalid_request",
        ),
        (
            "agent.where",
            "agent_id",
            json!(ASSISTANT),
            "invalid_request",
        ),
        (
            "agent.where_many",
            "agentIds",
            json!([ASSISTANT]),
            "invalid_request",
        ),
    ] {
        let mut invalid_params = vec![
            json!({}),
            json!({field:null}),
            json!({field:42}),
            json!({field:value,"extra":true}),
            Value::Null,
            json!(false),
            json!(42),
            json!("params"),
            json!([]),
            json!({field:false}),
            json!({field:{}}),
        ];
        if op == "agent.where_many" {
            invalid_params.extend([
                json!({field:"not-an-array"}),
                json!({field:[null]}),
                json!({field:[42]}),
                json!({field:[false]}),
                json!({field:[{}]}),
                json!({field:[[]]}),
            ]);
        } else {
            invalid_params.push(json!({field:[]}));
        }
        for params in invalid_params {
            assert!(!agent_identity_params_are_structurally_valid(op, &params));
            let (record, reply) = fixture.record(op, params).await;
            assert_eq!(reply["code"], code);
            records.push(serde_json::from_str(&record).unwrap());
        }
        let params = json!({field:value});
        assert!(agent_identity_params_are_structurally_valid(op, &params));
        let (record, _) = fixture.record(op, params).await;
        records.push(serde_json::from_str(&record).unwrap());
    }
    for params in [
        json!({"agentIds":[]}),
        json!({"agentIds":[ASSISTANT, ASSISTANT]}),
        json!({"agentIds":(1..=65).map(|id| format!("agent_{id:016x}")).collect::<Vec<_>>()}),
        json!({"agentIds":["invalid"]}),
    ] {
        assert!(agent_identity_params_are_structurally_valid(
            "agent.where_many",
            &params
        ));
        let (record, reply) = fixture.record("agent.where_many", params).await;
        assert_eq!(reply["code"], "invalid_request");
        records.push(serde_json::from_str(&record).unwrap());
    }
    let (record, reply) = fixture
        .record("agent.where", json!({"agent_id":"invalid"}))
        .await;
    assert_eq!(reply["code"], "invalid_request");
    records.push(serde_json::from_str(&record).unwrap());
    assert_agent_identity_records("served request contract probes", &records);
}

#[tokio::test]
async fn agent_identity_session_lookup_requests_enforce_structure_not_semantics() {
    let fixture = Fixture::new("agent-identity-session-lookup-validation").await;
    let mut records = Vec::new();
    for (op, params) in [
        (
            "agent.session_for_ref",
            json!({"ref_kind":"open-kind","ref":"unregistered"}),
        ),
        (
            "agent.session_for_runner",
            json!({"runner":"open-runner","session":"unregistered"}),
        ),
    ] {
        let mut invalid_params = Vec::new();
        let mut extra = params.clone();
        extra["unexpected"] = json!(true);
        invalid_params.push(extra);
        for key in params.as_object().unwrap().keys() {
            let mut missing = params.clone();
            missing.as_object_mut().unwrap().remove(key);
            invalid_params.push(missing);
            for wrong_type in [Value::Null, json!(7), json!(false), json!([]), json!({})] {
                let mut wrong = params.clone();
                wrong[key] = wrong_type;
                invalid_params.push(wrong);
            }
        }
        for params in invalid_params {
            assert!(!agent_identity_params_are_structurally_valid(op, &params));
            let (record, reply) = fixture.record(op, params).await;
            assert_eq!(reply["code"], "invalid_request");
            records.push(serde_json::from_str(&record).unwrap());
        }
        let (record, reply) = fixture.record(op, params.clone()).await;
        assert_eq!(reply["code"], "not_found");
        records.push(serde_json::from_str(&record).unwrap());
        for key in params.as_object().unwrap().keys() {
            for value in [String::new(), "x".repeat(513), "\u{0001}".into()] {
                let mut semantic_probe = params.clone();
                semantic_probe[key] = json!(value);
                assert!(agent_identity_params_are_structurally_valid(
                    op,
                    &semantic_probe
                ));
                let (record, _) = fixture.record(op, semantic_probe).await;
                records.push(serde_json::from_str(&record).unwrap());
            }
        }
    }
    for params in [
        json!({}),
        json!({"token":null}),
        json!({"token":7}),
        json!({"token":false}),
        json!({"token":[]}),
        json!({"token":{"future":true}}),
        json!({"token":"not-a-token"}),
        json!({"token":""}),
    ] {
        assert!(agent_identity_params_are_structurally_valid(
            "agent.fleet_identity",
            &params
        ));
        let (record, reply) = fixture.record("agent.fleet_identity", params).await;
        assert_eq!(reply["result"]["unchanged"], false);
        assert!(reply["result"]["agents"].is_array());
        records.push(serde_json::from_str(&record).unwrap());
    }
    for params in [
        json!({"unexpected":true}),
        json!({"token":7,"unexpected":true}),
    ] {
        assert!(!agent_identity_params_are_structurally_valid(
            "agent.fleet_identity",
            &params
        ));
        let (record, reply) = fixture.record("agent.fleet_identity", params).await;
        assert_eq!(reply["code"], "invalid_request");
        records.push(serde_json::from_str(&record).unwrap());
    }
    assert_agent_identity_records("served session lookup request probes", &records);
}

#[test]
fn agent_identity_refusal_codes_have_named_variants() {
    for (wire, expected) in [
        ("not_found", pid::RefusalCode::NotFound),
        ("invalid_request", pid::RefusalCode::InvalidRequest),
        ("store_unavailable", pid::RefusalCode::StoreUnavailable),
        ("module_draining", pid::RefusalCode::ModuleDraining),
        ("storage_unavailable", pid::RefusalCode::StorageUnavailable),
        ("storage_error", pid::RefusalCode::StorageError),
        ("encode_failed", pid::RefusalCode::EncodeFailed),
        ("unknown_agent", pid::RefusalCode::UnknownAgent),
        ("gone", pid::RefusalCode::Gone),
        (
            "claim_integrity_failed",
            pid::RefusalCode::ClaimIntegrityFailed,
        ),
        ("store_corrupt", pid::RefusalCode::StoreCorrupt),
    ] {
        let decoded: aid::RefusalCode = serde_json::from_value(json!(wire)).unwrap();
        assert_eq!(decoded, expected);
        assert_eq!(serde_json::to_value(decoded).unwrap(), json!(wire));
    }
}

#[tokio::test]
async fn served_records_match_published_files() {
    let fixture = Fixture::new("served-records").await;
    let source = fixture.snapshot();
    seed_agent(
        &source,
        HEAD,
        "Ada",
        Some(&json!({"genome":"a".repeat(2048),"type":"creature.classic","version":2})),
        false,
        true,
    );
    seed_agent(
        &source,
        ASSISTANT,
        "Lin",
        Some(&json!({"genome":"b".repeat(2048),"type":"creature.classic"})),
        false,
        false,
    );
    seed_agent(&source, NO_AVATAR, "Sam", None, false, false);
    seed_agent(
        &source,
        RETIRED,
        "Grace",
        Some(&json!({"genome":"c".repeat(2048),"type":"creature.classic","version":1})),
        true,
        false,
    );
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(bytes) = imported else {
        panic!("served-record import refused: {}", refusal(imported));
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agents_imported"],
        4
    );

    let (full_record, full) = fixture.record("agent.fleet_identity", json!({})).await;
    let agents = full["result"]["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 3);
    assert_eq!(
        agents
            .iter()
            .map(|a| a["agentId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [HEAD, ASSISTANT, NO_AVATAR]
    );
    assert_eq!(
        agents[0]["project"],
        json!({"id":"pj-vector-served-project","name":"Served project"})
    );
    assert_eq!(
        agents[0]["workspace"],
        json!({"id":"served-workspace","name":"served-workspace"})
    );
    assert_eq!(agents[0]["avatar"]["version"], 2);
    assert!(agents[1]["avatar"].get("version").is_none());
    assert!(agents[2].get("avatar").is_none());
    let (unchanged_record, unchanged) = fixture
        .record(
            "agent.fleet_identity",
            json!({"token":full["result"]["token"]}),
        )
        .await;
    assert_eq!(unchanged["result"]["unchanged"], true);
    assert!(unchanged["result"].get("agents").is_none());
    let (unknown_record, unknown) = fixture
        .record("agent.fleet_identity", json!({"unknown":true}))
        .await;
    assert_eq!(unknown["code"], "invalid_request");
    published_file(
        "agent-identity-reads-v1",
        "fleet-identity.json",
        vec![full_record, unchanged_record, unknown_record],
    );

    let (all_record, all) = fixture
        .record("agent.avatar_read", json!({"agentIds":[HEAD,ASSISTANT]}))
        .await;
    let head_fingerprint = &agents[0]["avatar"]["fingerprint"];
    let assistant_fingerprint = &agents[1]["avatar"]["fingerprint"];
    assert_avatar_reply(
        &all["result"],
        &json!({"avatars":[
            {"agentId":HEAD,"genome":"a".repeat(2048),"type":"creature.classic","version":2,"fingerprint":head_fingerprint},
            {"agentId":ASSISTANT,"genome":"b".repeat(2048),"type":"creature.classic","fingerprint":assistant_fingerprint}
        ]}),
    );
    let (mixed_record, mixed) = fixture
        .record(
            "agent.avatar_read",
            json!({"agentIds":[ASSISTANT,UNKNOWN,NO_AVATAR,RETIRED,HEAD,ASSISTANT]}),
        )
        .await;
    // Avatar reads preserve duplicates and also serve stored terminal avatars;
    // fleet identity, in contrast, lists only live agents.
    let retired_fingerprint = avatar_fingerprint(&AgentAvatar {
        genome: "c".repeat(2048),
        avatar_type: Some("creature.classic".into()),
        version: Some(1),
    });
    assert_avatar_reply(
        &mixed["result"],
        &json!({"avatars":[
            {"agentId":ASSISTANT,"genome":"b".repeat(2048),"type":"creature.classic","fingerprint":assistant_fingerprint},
            {"agentId":RETIRED,"genome":"c".repeat(2048),"type":"creature.classic","version":1,"fingerprint":retired_fingerprint},
            {"agentId":HEAD,"genome":"a".repeat(2048),"type":"creature.classic","version":2,"fingerprint":head_fingerprint},
            {"agentId":ASSISTANT,"genome":"b".repeat(2048),"type":"creature.classic","fingerprint":assistant_fingerprint}
        ]}),
    );
    let mut records = vec![all_record, mixed_record];
    for ids in [json!([]), json!(vec![HEAD; 65]), json!([""])] {
        let (record, error) = fixture
            .record("agent.avatar_read", json!({"agentIds":ids}))
            .await;
        assert_eq!(error["code"], "invalid_request");
        records.push(record);
    }
    published_file("agent-identity-reads-v1", "avatar-read.json", records);
}

#[tokio::test]
async fn agent_resolve_records_match_published_file() {
    const HIREE: &str = "agent_0000000000000005";
    let fixture = Fixture::new("served-agent-resolve").await;
    let source = fixture.snapshot();
    seed_agent(
        &source,
        HEAD,
        "Mira",
        Some(&json!({"genome":"d".repeat(2048),"type":"creature.classic","version":3})),
        false,
        true,
    );
    seed_agent(&source, RETIRED, "Ivo", None, true, false);
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(bytes) = imported else {
        panic!("resolve fixture import refused: {}", refusal(imported));
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agents_imported"],
        2
    );
    fixture
        .success(
            CORE,
            "agent.update_tag",
            json!({"agent_id":HEAD,"tag":"Research lead","request_key":"resolve-head-tag"}),
        )
        .await;
    fixture
        .success(
            CORE,
            "agent.set_labels",
            json!({"agent_id":HEAD,"labels":["research","planning"],"request_key":"resolve-head-labels"}),
        )
        .await;
    // The ordinary create mutation accepts a fixed id for fixture setup without
    // bypassing its placement, supervisor, name-claim, or journal validation.
    fixture
        .handler
        .store
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .with_principal("reserved:prefrontal")
        .agent_mutation_with_id(
            "agent.create",
            json!({"role":"hiree","name":"Neri","tag":"Research helper","project_id":"pj-vector-served-project","supervisor_agent_id":HEAD,"request_key":"resolve-hiree"}),
            700,
            Some(HIREE),
        )
        .unwrap();

    let mut records = Vec::new();
    for (id, status) in [
        (HEAD, "live"),
        (HIREE, "live"),
        (RETIRED, "retired"),
        (UNKNOWN, "unknown"),
    ] {
        let (record, reply) = fixture
            .record("agent.resolve", json!({"agent_id":id}))
            .await;
        assert_eq!(reply["result"]["status"], status);
        records.push(record);
    }
    for request in [
        json!({}),
        json!({"agent_id":42}),
        json!({"agent_id":HEAD,"unknown":true}),
    ] {
        let (record, reply) = fixture.record("agent.resolve", request).await;
        assert_eq!(reply["code"], "invalid_request");
        records.push(record);
    }
    published_file("agent-identity-reads-v1", "agent-resolve.json", records);
}

#[tokio::test]
async fn agent_resolve_merged_records_match_published_file() {
    const MERGED: &str = "agent_0000000000000601";
    const SURVIVOR: &str = "agent_0000000000000602";
    let fixture = Fixture::new("served-agent-resolve-merged").await;
    drop(fixture.snapshot());
    let imported = fixture.import().await;
    let HandlerOutcome::Response(bytes) = imported else {
        panic!(
            "merged resolve fixture import refused: {}",
            refusal(imported)
        );
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agents_imported"],
        0
    );
    {
        let mut store = fixture.handler.store.lock().unwrap();
        let writer = store
            .as_mut()
            .unwrap()
            .with_principal("reserved:prefrontal");
        // Fixed ids keep the records reproducible while real mutations enforce
        // name claims and write the merge's terminal state and journal entries.
        for (id, name) in [(MERGED, "Luma"), (SURVIVOR, "Sora")] {
            writer
                .agent_mutation_with_id(
                    "agent.create",
                    json!({"role":"assistant","name":name,"tag":"Research assistant","request_key":format!("resolve-merged-create-{name}")}),
                    700,
                    Some(id),
                )
                .unwrap();
        }
        writer
            .agent_mutation(
                "agent.merge",
                json!({"agent_id":MERGED,"into_agent_id":SURVIVOR,"request_key":"resolve-merged-merge"}),
                700,
            )
            .unwrap();
    }

    let mut records = Vec::new();
    for (id, status, merged_into, gone) in [
        (
            MERGED,
            "merged",
            json!(SURVIVOR),
            json!({"at":700,"reason":"merged","into_agent_id":SURVIVOR}),
        ),
        (SURVIVOR, "live", Value::Null, Value::Null),
    ] {
        let (record, reply) = fixture
            .record("agent.resolve", json!({"agent_id":id}))
            .await;
        assert_eq!(reply["result"]["agent_id"], id);
        assert_eq!(reply["result"]["status"], status);
        assert_eq!(reply["result"]["merged_into"], merged_into);
        assert_eq!(reply["result"]["gone"], gone);
        records.push(record);
    }
    published_file(
        "agent-identity-reads-v1",
        "agent-resolve-merged.json",
        records,
    );
}

#[tokio::test]
async fn github_identity_records_match_published_file() {
    const MERGED: &str = "agent_0000000000000601";
    const SURVIVOR: &str = "agent_0000000000000602";
    const READER_MODULE: &str = "claustrum";
    let fixture = Fixture::new("served-github-identity").await;
    fixture.handler.route_admissions().insert(
        READER,
        RouteAdmission::from_bind(Some(reserved(READER_MODULE)), None),
    );
    let source = fixture.snapshot();
    for (id, name, head) in [
        (HEAD, "Mira", true),
        (ASSISTANT, "Neri", false),
        (NO_AVATAR, "Tavi", false),
        (RETIRED, "Ivo", false),
        (MERGED, "Luma", false),
        (SURVIVOR, "Sora", false),
    ] {
        seed_agent(&source, id, name, None, false, head);
    }
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(bytes) = imported else {
        panic!(
            "GitHub identity fixture import refused: {}",
            refusal(imported)
        );
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agents_imported"],
        6
    );
    for (id, identity) in [
        (
            HEAD,
            json!({"kind":"app","app_id":314159,"app_slug":"fern-bot","installation_id":271828,"client_id":"Iv23syntheticFernBot","credential_ref":"github_app:fern-bot","coauthor_line":"Co-authored-by: fern-bot[bot] <314159+fern-bot[bot]@users.noreply.github.com>"}),
        ),
        (
            ASSISTANT,
            json!({"kind":"app","app_id":314159,"app_slug":"fern-bot","credential_ref":"github_app:fern-bot","coauthor_line":"Co-authored-by: fern-bot[bot] <314159+fern-bot[bot]@users.noreply.github.com>"}),
        ),
        (
            NO_AVATAR,
            json!({"kind":"user_token","login":"fern-gardener","credential_ref":"github_user:fern-gardener","coauthor_line":null}),
        ),
    ] {
        fixture
            .success(
                CORE,
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":identity,"request_key":format!("github-identity-{id}")}),
            )
            .await;
    }
    fixture
        .success(
            CORE,
            "agent.dispose",
            json!({"agent_id":RETIRED,"request_key":"github-identity-retire"}),
        )
        .await;
    fixture
        .success(
            CORE,
            "agent.merge",
            json!({"agent_id":MERGED,"into_agent_id":SURVIVOR,"request_key":"github-identity-merge"}),
        )
        .await;

    let mut records = Vec::new();
    for id in [
        HEAD, ASSISTANT, NO_AVATAR, SURVIVOR, UNKNOWN, RETIRED, MERGED,
    ] {
        let op = "agent.github_identity";
        let request = json!({"agent_id":id});
        let reply = match fixture.outcome(READER, op, request.clone()).await {
            HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
            outcome => serde_json::to_string(&refusal(outcome)).unwrap(),
        };
        // Keep the handler's success bytes, including its result envelope, so
        // whitespace and key-order changes also invalidate the published file.
        records.push(format!(
            "  {{\"op\":{},\"request\":{},\"principal\":{},\"reply\":{reply}}}",
            json!(op),
            request,
            json!({"kind":"reserved","moduleId":READER_MODULE}),
        ));
    }
    published_file("agent-github-identity-v1", "github-identity.json", records);
}

#[test]
fn github_identity_published_records_decode() {
    #[derive(Debug, PartialEq, serde::Deserialize, Serialize)]
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    enum GithubIdentity {
        App {
            app_id: i64,
            app_slug: String,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            installation_id: Option<i64>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            client_id: Option<String>,
            credential_ref: String,
            coauthor_line: String,
        },
        UserToken {
            login: String,
            credential_ref: String,
            coauthor_line: Option<String>,
        },
    }

    #[derive(Debug, serde::Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct GithubIdentityResult {
        github_identity: Option<GithubIdentity>,
        agent_generation: i64,
        generation: i64,
        incarnation: String,
        #[serde(rename = "projectId", default, skip_serializing_if = "Option::is_none")]
        project_id: Option<String>,
    }

    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-github-identity-v1/github-identity.json");
    let records: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(records.len(), 7);
    for record in &records {
        assert_eq!(record["op"], "agent.github_identity");
        assert_eq!(
            record["principal"],
            json!({"kind":"reserved","moduleId":"claustrum"})
        );
    }
    for (index, record) in records[..4].iter().enumerate() {
        let result = &record["reply"]["result"];
        let decoded: GithubIdentityResult = serde_json::from_value(result.clone()).unwrap();
        assert_eq!(decoded.incarnation, INCARNATION);
        assert!(decoded.agent_generation > 0);
        assert!(decoded.generation >= decoded.agent_generation);
        assert_eq!(
            decoded.project_id.as_deref(),
            (index == 0).then_some("served-project")
        );
        assert_eq!(serde_json::to_value(&decoded).unwrap(), *result);
        match (index, decoded.github_identity) {
            (
                0 | 1,
                Some(GithubIdentity::App {
                    app_id,
                    app_slug,
                    installation_id,
                    client_id,
                    credential_ref,
                    coauthor_line,
                }),
            ) => {
                assert_eq!(app_id, 314159);
                assert_eq!(app_slug, "fern-bot");
                assert_eq!(installation_id, (index == 0).then_some(271828));
                assert_eq!(
                    client_id.as_deref(),
                    (index == 0).then_some("Iv23syntheticFernBot")
                );
                assert_eq!(credential_ref, "github_app:fern-bot");
                assert_eq!(
                    coauthor_line,
                    "Co-authored-by: fern-bot[bot] <314159+fern-bot[bot]@users.noreply.github.com>"
                );
            }
            (
                2,
                Some(GithubIdentity::UserToken {
                    login,
                    credential_ref,
                    coauthor_line,
                }),
            ) => {
                assert_eq!(login, "fern-gardener");
                assert_eq!(credential_ref, "github_user:fern-gardener");
                assert_eq!(coauthor_line, None);
            }
            (3, None) => (),
            other => panic!("unexpected identity record: {other:?}"),
        }
    }
    let common_app = &records[1]["reply"]["result"]["github_identity"];
    assert!(common_app.get("installation_id").is_none());
    assert!(common_app.get("client_id").is_none());
    assert_eq!(
        records[2]["reply"]["result"]["github_identity"].get("coauthor_line"),
        Some(&Value::Null)
    );
    assert_eq!(
        records[3]["reply"]["result"].get("github_identity"),
        Some(&Value::Null)
    );
    assert_eq!(records[4]["request"]["agent_id"], UNKNOWN);
    assert_eq!(
        records[4]["reply"],
        json!({"code":"unknown_agent","message":format!("unknown Fonso {UNKNOWN}"),"detail":null})
    );
    for (index, detail) in [
        (5, json!({"reason":"deleted","at":700})),
        (
            6,
            json!({"reason":"merged","at":700,"into_agent_id":"agent_0000000000000602"}),
        ),
    ] {
        assert_eq!(
            records[index]["reply"],
            json!({"code":"gone","message":"Fonso is gone","detail":detail})
        );
    }
}

const SESSION_AGENT: &str = "agent_0000000000000101";
const REF_OWNER: &str = "agent_0000000000000102";
const CLAIMED_AGENT: &str = "agent_0000000000000103";
const LEGACY_AGENT: &str = "agent_0000000000000104";
const WHERE_UNCLAIMED: &str = "agent_0000000000000105";
const WHERE_MOVING: &str = "agent_0000000000000108";
const SESSION_REF: &str = "0123456789abcdef0123456789abcdef";
const OPENCODE_REF: &str = "abcdef0123456789abcdef0123456789";
/// The reference of the Broca session whose `agent.session_for_ref` reply
/// names its runner.
const RUNNER_REF: &str = "44444444444444444444444444444444";
const SELF_AUTHOR: &str = "1111111111111111";
const OTHER_AUTHOR: &str = "2222222222222222";
const PLEXUS_MODULE: &str = "plexus";
const SESSION_CORE: RouteKey = (904, 1);
const SESSION_REGISTRAR: RouteKey = (905, 1);
const SESSION_READER: RouteKey = (906, 1);
const SESSION_FORBIDDEN: RouteKey = (907, 1);

struct SessionFixture {
    dir: PathBuf,
    handler: ProjectsHandler,
}

impl SessionFixture {
    async fn new(label: &str) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor(label);
        let resolver = crate::sessions::FakeResolver::new();
        resolver.set(
            crate::sessions::ORCHESTRATOR_CAPABILITY,
            crate::sessions::ProviderResolution::Provider(WRITER_MODULE.into()),
        );
        resolver.set(
            crate::sessions::HOST_CAPABILITY,
            crate::sessions::ProviderResolution::Provider(WRITER_MODULE.into()),
        );
        let mut handler = ProjectsHandler::with_runtime(INCARNATION.into(), || 700);
        handler.provider_resolver = resolver;
        let store = RegistryStore::open(&descriptor).unwrap();
        install_store(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(store),
        );
        for (route, module_id) in [
            (SESSION_CORE, WRITER_MODULE),
            (SESSION_REGISTRAR, WRITER_MODULE),
            (SESSION_READER, READER_MODULE),
            (SESSION_FORBIDDEN, PLEXUS_MODULE),
        ] {
            handler.route_admissions().insert(
                route,
                RouteAdmission::from_bind(Some(reserved(module_id)), None),
            );
        }
        // The store install starts the built-in registry job on the blocking
        // pool. Let it finish so no handle is open when `Drop` deletes the
        // scratch folder, which Windows refuses while a file is in use.
        handler.catalog_sql.wait().await;
        Self { dir, handler }
    }

    fn snapshot(&self) -> Connection {
        let source = Connection::open(self.dir.join("session-snapshot.db")).unwrap();
        for migration in MIGRATIONS {
            source.execute_batch(migration).unwrap();
        }
        source
    }

    async fn import(&self) -> HandlerOutcome {
        let body = serde_json::to_vec(&json!({
            "method":"agent.import",
            "params":{
                "snapshot_path":self.dir.join("session-snapshot.db"),
                "request_key":"session-vector-import"
            }
        }))
        .unwrap();
        self.handler
            .handle_served_request(&body, SESSION_CORE)
            .await
    }

    fn store(&self) -> RegistryStore {
        self.handler.store.lock().unwrap().as_ref().unwrap().clone()
    }

    fn seed_legacy_binding(&self) {
        self.store()
            .apply_entry("fixture.legacy_session", "{}", "fixture", None, |tx| {
                // Schema 8 rows predate project_root; migration 9 backfills an empty root for them.
                tx.execute(
                    "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms) VALUES(?1,?2,?3,?4,?5,'','host',700)",
                    params!["pi-session", "fedcba98765432100123456789abcdef", LEGACY_AGENT, "pi", "old-session"],
                )?;
                Ok(())
            })
            .unwrap();
    }

    /// Historical rows may have no runner; keep those read cases independent
    /// of registrations, which now always name their hosting module.
    fn seed_binding(&self, request: &Value, runner: Option<&str>) {
        self.store().apply_entry("fixture.session", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner)
                 VALUES(?1,?2,?3,?4,?5,?6,'orchestrator',700,?7)",
                params![request["ref_kind"].as_str().unwrap(), request["ref"].as_str().unwrap(),
                    request["agent_id"].as_str().unwrap(), request["harness"].as_str().unwrap(),
                    request["session_id"].as_str().unwrap(), request["project_root"].as_str().unwrap_or(""), runner],
            )?;
            Ok(())
        }).unwrap();
    }

    async fn record(
        &self,
        route: RouteKey,
        principal: &str,
        method: &str,
        params: Value,
    ) -> (String, Value) {
        let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let outcome = self.handler.handle_served_request(&request, route).await;
        let reply = match outcome {
            HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
            refused => serde_json::to_string(&refusal(refused)).unwrap(),
        };
        let decoded = serde_json::from_str(&reply).unwrap();
        let record = format!(
            "  {{\"request\":{},\"principal\":{},\"reply\":{reply}}}",
            String::from_utf8(request).unwrap(),
            json!({"kind":"reserved","moduleId":principal}),
        );
        (record, decoded)
    }
}

impl Drop for SessionFixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

fn json_string_contents(value: &str) -> String {
    let encoded = serde_json::to_string(value).unwrap();
    encoded[1..encoded.len() - 1].to_owned()
}

fn normalize_project_record(
    mut record: String,
    scratch_root: &str,
    paths: &[(String, String)],
    implicit_ids: &[(String, String)],
    reply: &Value,
) -> String {
    for (actual, stable) in implicit_ids {
        record = record.replace(actual, stable);
    }
    if let Some(root_records) = reply
        .pointer("/result/rootRecords")
        .and_then(Value::as_array)
    {
        for root_record in root_records {
            if let Some(epoch) = root_record.get("registrationEpoch").and_then(Value::as_str) {
                record = record.replace(epoch, "00000000000000000000000000000001");
            }
        }
    }
    let mut paths = paths.to_vec();
    paths.sort_by_key(|(actual, _)| std::cmp::Reverse(actual.len()));
    for (actual, stable) in paths {
        record = record.replace(
            &json_string_contents(&actual),
            &json_string_contents(&stable),
        );
    }
    record.replace(
        &json_string_contents(scratch_root),
        &json_string_contents("/fixture"),
    )
}

#[tokio::test]
async fn project_resolve_v1_records_match_published_files() {
    for (name, records) in project_resolve_v1_records()
        .await
        .into_iter()
        .chain(project_root_keys_v1_records().await)
    {
        published_file("project-resolve-v1", name, records);
    }
}

#[tokio::test]
async fn project_resolve_v1_records_roundtrip_through_project_identity() {
    fn changed_members(before: &Value, after: &Value, path: &str, changes: &mut Vec<String>) {
        match (before, after) {
            (Value::Object(left), Value::Object(right)) => {
                for (key, value) in left {
                    let next = format!("{path}/{key}");
                    match right.get(key) {
                        Some(other) => changed_members(value, other, &next, changes),
                        None => changes.push(format!("{next}: lost {value}")),
                    }
                }
                for (key, value) in right {
                    if !left.contains_key(key) {
                        changes.push(format!("{path}/{key}: added {value}"));
                    }
                }
            }
            (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
                for (index, (value, other)) in left.iter().zip(right).enumerate() {
                    changed_members(value, other, &format!("{path}/{index}"), changes);
                }
            }
            _ if before != after => changes.push(format!("{path}: {before} -> {after}")),
            _ => {}
        }
    }

    fn check_record<P: DeserializeOwned, R: DeserializeOwned + Serialize>(
        label: &str,
        record: &Value,
    ) {
        let request = serde_json::from_value::<pid::Request<P>>(record["request"].clone());
        // Requests refused as invalid_params must fail typed decoding; all other
        // published and freshly served requests must remain decodable.
        if record["reply"]["code"] == "invalid_params" {
            assert!(request.is_err(), "{label}: invalid_params request decoded");
        } else {
            request.unwrap_or_else(|error| panic!("{label}: request decode failed: {error}"));
        }

        let mut reply = record["reply"].clone();
        let decoded: pid::Outcome<R> = serde_json::from_value(reply.clone())
            .unwrap_or_else(|error| panic!("{label}: reply decode failed: {error}; reply={reply}"));
        let encoded = serde_json::to_value(decoded)
            .unwrap_or_else(|error| panic!("{label}: reply encode failed: {error}"));
        if record["request"]["method"] == "enumerate" {
            // The pinned project-identity reader accepts additive fields but
            // does not model this new revision. Validate it on the wire, then
            // check that the reader still preserves every older member.
            let generation = reply["result"]["generation"].as_i64().unwrap();
            let prefix = format!("rev1:{generation}:");
            for project in reply["result"]["projects"].as_array_mut().unwrap() {
                for root in project["rootRecords"].as_array_mut().into_iter().flatten() {
                    let revision = root
                        .as_object_mut()
                        .unwrap()
                        .remove("registrationRevision")
                        .unwrap();
                    let hash = revision.as_str().unwrap().strip_prefix(&prefix).unwrap();
                    assert_eq!(hash.len(), 32, "{label}: registration revision hash length");
                    assert!(hash.bytes().all(|b| b.is_ascii_hexdigit()));
                }
            }
        }
        let mut changes = Vec::new();
        changed_members(&reply, &encoded, "", &mut changes);
        // Value equality preserves member presence, including null versus absent,
        // without depending on object key order or platform-specific JSON bytes.
        assert_eq!(
            reply,
            encoded,
            "{label}: project-identity round trip changed members:\n{}",
            changes.join("\n")
        );
    }

    // Check both committed examples and freshly served replies: otherwise a
    // handler change could escape the typed check until the examples are updated.
    let mut files = project_resolve_v1_records().await.to_vec();
    files.push((
        "resolve-remote.json",
        project_resolve_remote_v1_records().await,
    ));
    files.push((
        "enumerate-file-ids.json",
        project_enumerate_file_ids_records().await,
    ));
    files.extend(project_root_keys_v1_records().await);
    for (name, served) in files {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/project-resolve-v1")
            .join(name);
        let published: Vec<Value> =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let served: Vec<Value> = served
            .iter()
            .map(|record| serde_json::from_str(record).unwrap())
            .collect();
        for (source, records) in [("published", published), ("served", served)] {
            assert!(!records.is_empty(), "{source} {name}: no records");
            for (index, record) in records.iter().enumerate() {
                let label = format!("{source} {name}[{index}]");
                match record["request"]["method"].as_str().unwrap() {
                    "resolve" => {
                        check_record::<pid::ResolveParams, pid::ResolveReply>(&label, record)
                    }
                    "resolve_project_id" => check_record::<
                        pid::ResolveProjectIdParams,
                        pid::ResolveProjectIdReply,
                    >(&label, record),
                    "resolve_remote" => check_record::<
                        pid::ResolveRemoteParams,
                        pid::ResolveRemoteReply,
                    >(&label, record),
                    "enumerate" => {
                        check_record::<pid::EnumerateParams, pid::EnumerateReply>(&label, record)
                    }
                    method => panic!("{label}: unexpected method {method}"),
                }
            }
        }
    }
}

pub(super) fn seed_project_without_local_checkout(
    handler: &ProjectsHandler,
    project_id: &str,
    name: &str,
    workspace: Option<&str>,
) {
    // Older projects can be present without local roots, but did not record
    // that they can never acquire a folder. Seed the historical journal shape.
    let request = json!({"projectId":project_id,"name":name,"workspaceId":workspace,"roots":[]});
    handler
        .with_store(|store| {
            store.with_principal("reserved:prefrontal").apply_entry("register", &request.to_string(), "module", None, |tx| {
                let now: i64 = tx.query_row("SELECT created_at FROM registry_journal ORDER BY seq DESC LIMIT 1", [], |row| row.get(0))?;
                tx.execute("INSERT INTO project (project_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3)", rusqlite::params![project_id, name, now])?;
                if let Some(workspace) = workspace {
                    tx.execute("INSERT OR IGNORE INTO workspace (workspace_id,name,created_at,updated_at) VALUES(?1,?1,?2,?2)", rusqlite::params![workspace, now])?;
                    tx.execute("INSERT INTO project_workspace (project_id,workspace_id) VALUES(?1,?2)", [project_id, workspace])?;
                    tx.execute("INSERT INTO workspace_member (workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)", [workspace, project_id])?;
                }
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
}

fn seed_unbound_project(handler: &ProjectsHandler, params: Value) {
    let req = serde_json::from_value(params).unwrap();
    handler
        .with_store(|store| {
            store
                .with_principal("reserved:prefrontal")
                .register_at(req, (handler.clock)())?;
            handler
                .health
                .generation
                .store(store.generation()?, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
}

async fn project_resolve_v1_records() -> [(&'static str, Vec<String>); 4] {
    let fixture = SessionFixture::new("served-project-resolve-v1").await;

    let root = fixture.dir.join("root-checkout");
    std::fs::create_dir_all(root.join(".git")).unwrap();
    std::fs::write(root.join(".git/config"), "[core]\n\tbare = false\n").unwrap();
    let root = crate::tests::canonical_test_path(&root)
        .to_string_lossy()
        .into_owned();
    let subfolder = PathBuf::from(&root).join("subfolder");
    std::fs::create_dir_all(&subfolder).unwrap();
    let subfolder = crate::tests::canonical_test_path(subfolder)
        .to_string_lossy()
        .into_owned();

    let gone_root = fixture.dir.join("gone-checkout");
    std::fs::create_dir_all(gone_root.join(".git")).unwrap();
    std::fs::write(gone_root.join(".git/config"), "[core]\n\tbare = false\n").unwrap();
    let gone_root = crate::tests::canonical_test_path(&gone_root)
        .to_string_lossy()
        .into_owned();

    for (project_id, name, workspace_id, project_root) in [
        (
            "pj-resolve-root",
            "Resolve Root",
            "ws-resolve",
            root.as_str(),
        ),
        ("pj-gone-root", "Gone Root", "ws-gone", gone_root.as_str()),
    ] {
        seed_unbound_project(
            &fixture.handler,
            json!({
                "projectId":project_id,
                "name":name,
                "roots":[project_root],
                "workspaceId":workspace_id
            }),
        );
    }

    let worktree = fixture.dir.join("external-worktree");
    let admin = PathBuf::from(&root)
        .join(".git")
        .join("worktrees")
        .join("project-resolve-v1");
    std::fs::create_dir_all(&admin).unwrap();
    std::fs::write(admin.join("commondir"), "../..\n").unwrap();
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::write(
        worktree.join(".git"),
        format!("gitdir: {}\n", admin.display()),
    )
    .unwrap();
    let worktree = crate::tests::canonical_test_path(worktree)
        .to_string_lossy()
        .into_owned();

    std::fs::remove_dir_all(PathBuf::from(&gone_root)).unwrap();

    let implicit = fixture.dir.join("implicit-folder");
    std::fs::create_dir_all(&implicit).unwrap();
    let implicit = crate::tests::canonical_test_path(implicit)
        .to_string_lossy()
        .into_owned();
    let alias_source = fixture.dir.join("alias-source");
    std::fs::create_dir_all(&alias_source).unwrap();
    let alias_source = crate::tests::canonical_test_path(alias_source)
        .to_string_lossy()
        .into_owned();
    let alias_id = entorhinal_core::implicit_project_id(&alias_source);
    let alias_stable_id = entorhinal_core::implicit_project_id("/fixture/alias-source");
    let (_, upgraded) = fixture
        .record(
            SESSION_CORE,
            WRITER_MODULE,
            "upgrade_implicit",
            json!({
                "implicitId":alias_id,
                "projectId":"pj-alias-target",
                "name":"Alias Target"
            }),
        )
        .await;
    assert!(
        upgraded.get("result").is_some(),
        "fixture alias creation failed: {upgraded}"
    );

    let fixed_token = "0123456789abcdef".repeat(4);
    std::fs::write(
        PathBuf::from(&root)
            .join(".git")
            .join("cortexkit-root-incarnation"),
        format!("{fixed_token}\n"),
    )
    .unwrap();
    {
        let mut store = fixture.handler.store.lock().unwrap();
        let store = store.as_mut().unwrap();
        store.bind_root(&root, "project-resolve-v1").unwrap();
    }

    let scratch_root = crate::tests::canonical_test_path(&fixture.dir)
        .to_string_lossy()
        .into_owned();
    let paths = [
        (root.clone(), "/fixture/root-checkout".to_string()),
        (
            subfolder.clone(),
            "/fixture/root-checkout/subfolder".to_string(),
        ),
        (worktree.clone(), "/fixture/external-worktree".to_string()),
        (implicit.clone(), "/fixture/implicit-folder".to_string()),
        (gone_root.clone(), "/fixture/gone-checkout".to_string()),
        (alias_source.clone(), "/fixture/alias-source".to_string()),
    ];
    let implicit_id = entorhinal_core::implicit_project_id(&implicit);
    let implicit_stable_id = entorhinal_core::implicit_project_id("/fixture/implicit-folder");
    let implicit_ids = [
        (implicit_id, implicit_stable_id),
        (alias_id.clone(), alias_stable_id),
    ];

    let mut resolve_records = Vec::new();
    for path in [&root, &subfolder, &worktree, &implicit, &gone_root] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "resolve",
                json!({"canonicalRoot":path}),
            )
            .await;
        resolve_records.push(normalize_project_record(
            record,
            &scratch_root,
            &paths,
            &implicit_ids,
            &reply,
        ));
    }
    let (malformed, malformed_reply) = fixture
        .record(SESSION_READER, READER_MODULE, "resolve", json!({}))
        .await;
    assert_eq!(malformed_reply["code"], "invalid_params");
    resolve_records.push(normalize_project_record(
        malformed,
        &scratch_root,
        &paths,
        &implicit_ids,
        &malformed_reply,
    ));

    let mut project_id_records = Vec::new();
    for project_id in ["pj-resolve-root", alias_id.as_str(), "pj-no-such-project"] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "resolve_project_id",
                json!({"projectId":project_id}),
            )
            .await;
        project_id_records.push(normalize_project_record(
            record,
            &scratch_root,
            &paths,
            &implicit_ids,
            &reply,
        ));
    }

    let enumeration = SessionFixture::new("served-project-enumerate-v1").await;
    for (project_id, name) in [
        ("pj-dashboard-editor", "Editor"),
        ("pj-dashboard-terminal", "Terminal"),
    ] {
        seed_project_without_local_checkout(
            &enumeration.handler,
            project_id,
            name,
            Some("ws-dashboard"),
        );
    }
    let (record, _) = enumeration
        .record(SESSION_READER, READER_MODULE, "enumerate", json!({}))
        .await;
    let enumerate_records = vec![record];

    // Keep the additional lifecycle writes separate so the original records'
    // generations and published bytes remain unchanged.
    let identities = SessionFixture::new("served-project-root-identities-v1").await;
    let root = identities.dir.join("remotes-checkout");
    let unreadable = identities.dir.join("unreadable-config-checkout");
    for (path, project_id, name) in [
        (&root, "pj-remotes-root", "Remotes Root"),
        (&unreadable, "pj-unreadable-root", "Unreadable Config Root"),
    ] {
        std::fs::create_dir_all(path.join(".git")).unwrap();
        std::fs::write(path.join(".git/config"), "[core]\n\tbare = false\n").unwrap();
        // Register the canonical form: on macOS the temp folder sits under
        // /var, a link to /private/var, and registration refuses a path that
        // isn't canonical.
        let canonical = crate::tests::canonical_test_path(path);
        seed_unbound_project(
            &identities.handler,
            json!({"projectId":project_id,"name":name,"roots":[canonical]}),
        );
    }
    let root = crate::tests::canonical_test_path(root)
        .to_string_lossy()
        .into_owned();
    let unreadable = crate::tests::canonical_test_path(unreadable)
        .to_string_lossy()
        .into_owned();
    std::fs::write(
        PathBuf::from(&root).join(".git/config"),
        concat!(
            "[remote \"origin\"]\n\turl = https://github.com/example-org/widgets.git\n",
            "[remote \"upstream\"]\n\turl = git@github.com:example-upstream/widgets.git\n",
        ),
    )
    .unwrap();
    // Invalid UTF-8 makes reading the config fail even when tests run as root;
    // permission bits would not reliably produce an unreadable config.
    std::fs::write(PathBuf::from(&unreadable).join(".git/config"), [0xff]).unwrap();
    std::fs::write(
        PathBuf::from(&root).join(".git/cortexkit-root-incarnation"),
        format!("{fixed_token}\n"),
    )
    .unwrap();

    // Every path a reply can name maps to its fixed spelling explicitly. Only
    // replacing the scratch root would leave the platform's separator inside
    // the rest of the path, so Windows would publish `/fixture\remotes-checkout`.
    let mut stable_paths = vec![
        (root.clone(), "/fixture/remotes-checkout".to_string()),
        (
            unreadable.clone(),
            "/fixture/unreadable-config-checkout".to_string(),
        ),
    ];

    async fn record_root_state(
        fixture: &SessionFixture,
        path: &str,
        identity: &str,
        stable_paths: &[(String, String)],
        records: &mut Vec<String>,
    ) -> Value {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "resolve",
                json!({"canonicalRoot":path}),
            )
            .await;
        assert_eq!(reply["result"]["rootRecords"][0]["identity"], identity);
        let scratch_root = crate::tests::canonical_test_path(&fixture.dir)
            .to_string_lossy()
            .into_owned();
        records.push(normalize_project_record(
            record,
            &scratch_root,
            stable_paths,
            &[],
            &reply,
        ));
        reply
    }

    let mut identity_records = Vec::new();
    record_root_state(
        &identities,
        &root,
        "unbound",
        &stable_paths,
        &mut identity_records,
    )
    .await;
    record_root_state(
        &identities,
        &unreadable,
        "unbound",
        &stable_paths,
        &mut identity_records,
    )
    .await;

    let store = identities.store();
    store.bind_root(&root, "project-resolve-v1").unwrap();
    store.approve_root(&root, "project-resolve-v1").unwrap();
    let bound = record_root_state(
        &identities,
        &root,
        "bound",
        &stable_paths,
        &mut identity_records,
    )
    .await;
    let epoch = bound["result"]["rootRecords"][0]["registrationEpoch"]
        .as_str()
        .unwrap();
    let container = identities.dir.join("attached-worktrees");
    std::fs::create_dir_all(&container).unwrap();
    let container = crate::tests::canonical_test_path(container)
        .to_string_lossy()
        .into_owned();
    store
        .attach_derived_parent(entorhinal_core::AttachDerivedParentRequest {
            project_id: "pj-remotes-root".into(),
            root: root.clone(),
            incarnation: fixed_token,
            registration_epoch: epoch.into(),
            container: container.clone(),
            ..Default::default()
        })
        .unwrap();
    let worktree = PathBuf::from(&container).join("retired-worktree");
    let admin = PathBuf::from(&root).join(".git/worktrees/retired-worktree");
    std::fs::create_dir_all(&admin).unwrap();
    std::fs::write(admin.join("commondir"), "../..\n").unwrap();
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::write(
        worktree.join(".git"),
        format!("gitdir: {}\n", admin.display()),
    )
    .unwrap();
    let worktree = crate::tests::canonical_test_path(worktree)
        .to_string_lossy()
        .into_owned();
    stable_paths.push((container.clone(), "/fixture/attached-worktrees".to_string()));
    stable_paths.push((
        worktree.clone(),
        "/fixture/attached-worktrees/retired-worktree".to_string(),
    ));
    std::fs::write(
        PathBuf::from(&root).join(".git/cortexkit-root-incarnation"),
        format!("{}\n", "e".repeat(64)),
    )
    .unwrap();
    record_root_state(
        &identities,
        &root,
        "replaced",
        &stable_paths,
        &mut identity_records,
    )
    .await;
    // Rebinding retires the epoch retained by the attached container. Resolve
    // reaches the retired worktree record through the containment path.
    store.bind_root(&root, "project-resolve-v1").unwrap();
    record_root_state(
        &identities,
        &worktree,
        "retired",
        &stable_paths,
        &mut identity_records,
    )
    .await;
    [
        ("resolve.json", resolve_records),
        ("resolve-project-id.json", project_id_records),
        ("enumerate.json", enumerate_records),
        ("resolve-root-records.json", identity_records),
    ]
}

async fn project_root_keys_v1_records() -> [(&'static str, Vec<String>); 2] {
    // Keep key assignment and ownership changes in a separate store so the
    // existing examples retain their generations and exact reply bytes.
    let fixture = SessionFixture::new("served-project-root-keys-v1").await;
    let store = fixture.store();
    let holder = "ab".repeat(16);
    store.begin_hub_enable(&"cd".repeat(16), &holder).unwrap();
    let plan = store.hub_enable_plan().unwrap().unwrap();
    let snapshot = serde_json::from_str(&plan.preimage).unwrap();
    let part = entorhinal_core::remote_apply::RemoteEntry {
        position: 1,
        entry_id: "01".repeat(16),
        author: holder.clone(),
        signer: "test".into(),
        key_id: "test".into(),
        envelope_version: 1,
        kind: "snapshot".into(),
        entry: plan.preimage.into_bytes(),
    };
    store
        .install_hub_snapshot(&snapshot, &[(part, 0)], &holder)
        .unwrap();

    let remote = fixture.dir.join("remote-checkout");
    let label = fixture.dir.join("label-checkout");
    for path in [&remote, &label] {
        std::fs::create_dir_all(path.join(".git")).unwrap();
        std::fs::write(path.join(".git/config"), "[core]\n\tbare = false\n").unwrap();
    }
    std::fs::write(
        remote.join(".git/config"),
        concat!(
            "[remote \"origin\"]\n\turl = https://github.com/example-org/widgets.git\n",
            "[remote \"upstream\"]\n\turl = https://github.com/example-upstream/widgets.git\n",
        ),
    )
    .unwrap();
    let canonical = |path: &PathBuf| {
        crate::tests::canonical_test_path(path)
            .to_string_lossy()
            .into_owned()
    };
    let remote = canonical(&remote);
    let label = canonical(&label);
    store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some("pj-root-keys".into()),
            name: "Root Keys".into(),
            roots: vec![remote.clone(), label.clone()],
            label: Some("operator-assets".into()),
            ..Default::default()
        })
        .unwrap();
    let scratch_root = canonical(&fixture.dir);
    let paths = [
        (remote.clone(), "/fixture/remote-checkout".to_string()),
        (label.clone(), "/fixture/label-checkout".to_string()),
    ];
    let mut resolve_records = Vec::new();
    for (path, key) in [
        (
            &remote,
            json!({"kind":"remote","rootKey":"example-org/widgets"}),
        ),
        (&label, json!({"kind":"label","rootKey":"operator-assets"})),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "resolve",
                json!({"canonicalRoot":path}),
            )
            .await;
        let roots = reply["result"]["rootRecords"].as_array().unwrap();
        let root = roots.iter().find(|root| root["root"] == *path).unwrap();
        assert_eq!(root["rootKey"], key);
        assert_eq!(root["rootKeyMismatch"], false);
        resolve_records.push(normalize_project_record(
            record,
            &scratch_root,
            &paths,
            &[],
            &reply,
        ));
    }

    let (mut record, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "enumerate", json!({}))
        .await;
    let projects = reply["result"]["projects"].as_array().unwrap();
    assert_eq!(projects.len(), 1);
    assert_eq!(projects[0]["projectId"], "pj-root-keys");
    let roots = projects[0]["rootRecords"].as_array().unwrap();
    assert_eq!(roots.len(), 2);
    for (root, path, key, stable_file_id) in [
        (
            &roots[0],
            &label,
            json!({"kind":"label","rootKey":"operator-assets"}),
            "unix:1:100",
        ),
        (
            &roots[1],
            &remote,
            json!({"kind":"remote","rootKey":"example-org/widgets"}),
            "unix:1:101",
        ),
    ] {
        assert_eq!(root["root"], *path);
        assert_eq!(root["rootKey"], key);
        assert_eq!(root["rootKeyMismatch"], false);
        let file_id = root["fileId"].as_str().unwrap();
        assert_eq!(file_id, expected_file_id(Path::new(path)));
        record = record.replace(&json_string_contents(file_id), stable_file_id);
    }
    let enumerate_records = vec![normalize_project_record(
        record,
        &scratch_root,
        &paths,
        &[],
        &reply,
    )];

    // Ownership can change without reassigning the durable key. The next
    // resolve reports the old key alongside the current remotes and mismatch.
    store
        .set_owned_remotes(entorhinal_core::SetOwnedRemotesRequest {
            root: remote.clone(),
            remotes: Some(vec!["upstream".into()]),
            ..Default::default()
        })
        .unwrap();
    let (record, reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "resolve",
            json!({"canonicalRoot":remote}),
        )
        .await;
    let roots = reply["result"]["rootRecords"].as_array().unwrap();
    let root = roots.iter().find(|root| root["root"] == remote).unwrap();
    assert_eq!(
        root["rootKey"],
        json!({"kind":"remote","rootKey":"example-org/widgets"})
    );
    assert_eq!(root["rootKeyMismatch"], true);
    resolve_records.push(normalize_project_record(
        record,
        &scratch_root,
        &paths,
        &[],
        &reply,
    ));
    [
        ("resolve-root-keys.json", resolve_records),
        ("enumerate-root-keys.json", enumerate_records),
    ]
}

#[tokio::test]
async fn project_enumerate_file_ids_records_match_published_file() {
    published_file(
        "project-resolve-v1",
        "enumerate-file-ids.json",
        project_enumerate_file_ids_records().await,
    );
}

/// `enumerate` with a workspace root, a bound git root and a plain-folder root,
/// so each carries `fileId`. File identities differ per machine and run, so the
/// published bytes replace each one with a fixed value of the same format and
/// the test checks separately that the served values match the shared crate.
async fn project_enumerate_file_ids_records() -> Vec<String> {
    let fixture = SessionFixture::new("served-project-enumerate-file-ids-v1").await;
    let workspace = fixture.dir.join("workspace");
    let git_root = workspace.join("git-checkout");
    let plain_root = workspace.join("plain-folder");
    std::fs::create_dir_all(git_root.join(".git")).unwrap();
    std::fs::write(git_root.join(".git/config"), "[core]\n\tbare = false\n").unwrap();
    std::fs::create_dir_all(&plain_root).unwrap();
    let canonical = |path: &PathBuf| {
        crate::tests::canonical_test_path(path)
            .to_string_lossy()
            .into_owned()
    };
    let (workspace, git_root, plain_root) = (
        canonical(&workspace),
        canonical(&git_root),
        canonical(&plain_root),
    );
    seed_unbound_project(
        &fixture.handler,
        json!({"projectId":"pj-file-ids","name":"File Ids","roots":[git_root, plain_root]}),
    );
    let (_, reply) = fixture.record(SESSION_CORE, WRITER_MODULE, "assign_workspace",
        json!({"projectId":"pj-file-ids","workspaceId":"ws-file-ids","workspaceName":"File Ids"}),
    ).await;
    assert!(
        reply.get("result").is_some(),
        "fixture assignment failed: {reply}"
    );
    // Seed a historical workspace root with no approval.
    fixture
        .store()
        .with_principal("direct")
        .set_workspace_root_at(
            entorhinal_core::SetWorkspaceRootRequest {
                workspace_id: "ws-file-ids".into(),
                root: Some(workspace.clone()),
                ..Default::default()
            },
            700,
        )
        .unwrap();
    std::fs::write(
        PathBuf::from(&git_root).join(".git/cortexkit-root-incarnation"),
        format!("{}\n", "0123456789abcdef".repeat(4)),
    )
    .unwrap();
    let store = fixture.store();
    store
        .bind_root(&git_root, "project-enumerate-file-ids")
        .unwrap();
    store
        .approve_root(&git_root, "project-enumerate-file-ids")
        .unwrap();
    store
        .bind_root(&plain_root, "project-enumerate-file-ids")
        .unwrap();
    store
        .approve_root(&plain_root, "project-enumerate-file-ids")
        .unwrap();

    let (mut record, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "enumerate", json!({}))
        .await;
    let result = &reply["result"];
    let records = result["projects"][0]["rootRecords"].as_array().unwrap();
    let identities = [
        (
            result["workspaces"][0]["fileId"].clone(),
            &workspace,
            "unix:1:100",
        ),
        (records[0]["fileId"].clone(), &git_root, "unix:1:101"),
        (records[1]["fileId"].clone(), &plain_root, "unix:1:102"),
    ];
    for (served, path, stable) in identities {
        let served = served.as_str().expect("every readable root carries fileId");
        assert_eq!(
            served,
            expected_file_id(Path::new(path)),
            "{path}: fileId differs from the shared crate's format"
        );
        record = record.replace(&json_string_contents(served), stable);
    }
    assert_eq!(records[0]["identity"], "bound");
    assert_eq!(records[1]["identity"], "bound");
    assert_eq!(records[1]["approval"]["state"], "approved");
    assert_eq!(records[1]["incarnation"]["kind"], "token");
    let token = records[1]["incarnation"]["value"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|byte| byte.is_ascii_hexdigit()));
    record = record.replace(token, &"b".repeat(64));
    if let Some(epoch) = records[0]["registrationEpoch"].as_str() {
        record = record.replace(epoch, "00000000000000000000000000000001");
    }
    let epoch = records[1]["registrationEpoch"].as_str().unwrap();
    record = record.replace(epoch, "00000000000000000000000000000002");
    let scratch_root = canonical(&fixture.dir);
    let paths = [
        (git_root, "/fixture/workspace/git-checkout".to_string()),
        (plain_root, "/fixture/workspace/plain-folder".to_string()),
        (workspace, "/fixture/workspace".to_string()),
    ];
    vec![normalize_project_record(
        record,
        &scratch_root,
        &paths,
        &[],
        &reply,
    )]
}

#[tokio::test]
async fn project_enumerate_workspace_approval_records_match_published_file() {
    const DIRECT: RouteKey = (908, 1);
    let mut fixture = SessionFixture::new("workspace-approval-vector").await;
    fixture.handler.operator_confirmer = std::sync::Arc::new(Approve {
        summaries: std::sync::Mutex::new(Vec::new()),
    });
    fixture.handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let fixture_root = crate::tests::canonical_test_path(&fixture.dir);
    let store = fixture.store();
    let writer = store.with_principal("direct");
    let mut paths = Vec::new();
    let mut replaced_id = None;
    for (id, name) in [
        ("approved", "Approved"),
        ("replaced", "Replaced"),
        ("unapproved", "Unapproved"),
    ] {
        writer
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: id.into(),
                    name: name.into(),
                },
                700,
            )
            .unwrap();
        let path = fixture_root.join(id);
        std::fs::create_dir(&path).unwrap();
        let root = path.to_str().unwrap();
        if id == "unapproved" {
            writer
                .set_workspace_root_at(
                    entorhinal_core::SetWorkspaceRootRequest {
                        workspace_id: id.into(),
                        root: Some(root.into()),
                        ..Default::default()
                    },
                    700,
                )
                .unwrap();
        } else {
            let (_, reply) = fixture
                .record(
                    DIRECT,
                    "direct",
                    "set_workspace_root",
                    json!({"workspaceId":id,"root":root}),
                )
                .await;
            assert_eq!(reply["result"]["approval"]["state"], "approved", "{reply}");
            if id == "replaced" {
                replaced_id = Some(expected_file_id(&path));
                std::fs::rename(&path, fixture_root.join("original")).unwrap();
                std::fs::create_dir(&path).unwrap();
            }
        }
        paths.push((root.to_owned(), format!("/fixture/{id}")));
    }
    let (mut record, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "enumerate", json!({}))
        .await;
    serde_json::from_value::<pid::Outcome<pid::EnumerateReply>>(reply.clone())
        .expect("the published reader decodes workspace approval");
    let workspaces = reply["result"]["workspaces"].as_array().unwrap();
    assert_eq!(workspaces.len(), 3);
    for (index, (workspace, (root, _))) in workspaces.iter().zip(&paths).enumerate() {
        let file_id = expected_file_id(Path::new(root));
        assert_eq!(workspace["fileId"], file_id);
        if index == 1 {
            assert_ne!(replaced_id.as_deref(), Some(file_id.as_str()));
        }
        let expected = if index == 0 {
            json!({"state":"approved","journalSeq":3})
        } else {
            json!({"state":"unapproved","journalSeq":null})
        };
        assert_eq!(workspace["approval"], expected);
        record = record.replace(
            &json_string_contents(&file_id),
            &format!("unix:1:{}", 100 + index),
        );
    }
    published_file(
        "project-resolve-v1",
        "enumerate-workspace-approval.json",
        vec![normalize_project_record(
            record,
            fixture_root.to_str().unwrap(),
            &paths,
            &[],
            &reply,
        )],
    );
}

/// The daemon's `projects.enumerate` control op must answer exactly what a
/// routed `enumerate {}` answers, because the settings gate compares the
/// recorded facts against either at commit.
#[tokio::test]
async fn projects_enumerate_control_op_matches_routed_enumerate() {
    use subc_client_rs::ModuleHandler;
    let fixture = SessionFixture::new("served-projects-enumerate-control").await;
    let root = fixture.dir.join("checkout");
    std::fs::create_dir_all(root.join(".git")).unwrap();
    std::fs::write(root.join(".git/config"), "[core]\n\tbare = false\n").unwrap();
    let root = crate::tests::canonical_test_path(&root)
        .to_string_lossy()
        .into_owned();
    fixture
        .handler
        .seed_project(
            json!({"projectId":"pj-control","name":"Control","roots":[root]}),
            "reserved:prefrontal",
        )
        .unwrap();
    let (_, routed) = fixture
        .record(SESSION_READER, READER_MODULE, "enumerate", json!({}))
        .await;

    assert_eq!(
        fixture.handler.control_ops(),
        vec![
            "projects.enumerate".to_string(),
            "projects.generation".to_string()
        ]
    );
    let control = fixture
        .handler
        .on_control_request(
            "projects.enumerate",
            json!({"op":"projects.enumerate"}),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(control["op"], "projects.enumerate");
    assert_eq!(control["result"], routed["result"]);
    assert!(control["result"]["projects"][0]["rootRecords"][0]["fileId"].is_string());
    serde_json::from_value::<pid::EnumerateReply>(control["result"].clone())
        .expect("control reply decodes as the shared EnumerateReply");

    let unknown = fixture
        .handler
        .on_control_request(
            "projects.other",
            json!({"op":"projects.other"}),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(unknown.code, "unsupported_op");

    fixture.handler.store.lock().unwrap().take();
    let closed = fixture
        .handler
        .on_control_request(
            "projects.enumerate",
            json!({"op":"projects.enumerate"}),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        (closed.code.as_str(), closed.message.as_str()),
        ("unavailable", "store not open yet")
    );
}

/// The identity `cortexkit-project-identity` would build for `path`, so the test
/// fails if entorhinal's format ever drifts from the daemon's.
fn expected_file_id(path: &Path) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).unwrap();
        pid::file_id_unix(metadata.dev(), metadata.ino())
    }
    #[cfg(windows)]
    {
        // The format check is the crate's; the numbers come from entorhinal's
        // own reader, which is the only Windows file-index reader here.
        let served = entorhinal_core::file_id(path).unwrap();
        let mut parts = served.split(':').skip(1);
        let serial: u32 = parts.next().unwrap().parse().unwrap();
        let index: u64 = parts.next().unwrap().parse().unwrap();
        pid::file_id_windows(serial, index)
    }
}

#[tokio::test]
async fn project_resolve_remote_v1_records_match_published_file() {
    published_file(
        "project-resolve-v1",
        "resolve-remote.json",
        project_resolve_remote_v1_records().await,
    );
}

async fn project_resolve_remote_v1_records() -> Vec<String> {
    let fixture = SessionFixture::new("served-project-resolve-remote-v1").await;
    let fixed_token = "0123456789abcdef".repeat(4);
    let mut paths = Vec::new();
    for (folder, project_id, name, repo) in [
        ("widgets-checkout", "pj-widgets", "Widgets", "widgets"),
        ("shared-one", "pj-shared-one", "Shared One", "shared"),
        ("shared-two", "pj-shared-two", "Shared Two", "shared-two"),
        (
            "unreadable-config-checkout",
            "pj-unreadable",
            "Unreadable Config",
            "hidden",
        ),
    ] {
        let root = fixture.dir.join(folder);
        std::fs::create_dir_all(root.join(".git")).unwrap();
        std::fs::write(
            root.join(".git/config"),
            format!("[remote \"origin\"]\n\turl = https://github.com/example-org/{repo}.git\n"),
        )
        .unwrap();
        std::fs::write(
            root.join(".git/cortexkit-root-incarnation"),
            format!("{fixed_token}\n"),
        )
        .unwrap();
        // Registration requires canonical paths, including macOS's /private/var
        // spelling when the temporary directory is reached through /var.
        let root = crate::tests::canonical_test_path(root)
            .to_string_lossy()
            .into_owned();
        fixture
            .handler
            .seed_project(
                json!({"projectId":project_id,"name":name,"roots":[root]}),
                "reserved:prefrontal",
            )
            .unwrap();
        // Map complete paths, not just the scratch prefix: Windows separators
        // inside a path must also become the fixed forward-slash spelling.
        paths.push((root, format!("/fixture/{folder}")));
    }
    // Registration refuses an already owned repository. Git config can change
    // afterwards, so two legitimately registered projects can become ambiguous.
    std::fs::write(
        PathBuf::from(&paths[2].0).join(".git/config"),
        "[remote \"origin\"]\n\turl = https://github.com/example-org/shared.git\n",
    )
    .unwrap();
    let scratch_root = crate::tests::canonical_test_path(&fixture.dir)
        .to_string_lossy()
        .into_owned();
    let mut records = Vec::new();
    for (owner, repo) in [
        ("example-org", "widgets"),
        ("example-org", "missing"),
        ("example-org", "shared"),
        ("EXAMPLE-ORG", "WiDgEtS"),
        ("example-org", "hidden"),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "resolve_remote",
                json!({"owner":owner,"repo":repo}),
            )
            .await;
        records.push(normalize_project_record(
            record,
            &scratch_root,
            &paths,
            &[],
            &reply,
        ));
    }
    // Invalid UTF-8 reliably fails config reads even for privileged runners;
    // permission bits do not. The previously found repository must disappear
    // without preventing another readable root from matching.
    std::fs::write(PathBuf::from(&paths[3].0).join(".git/config"), [0xff]).unwrap();
    for repo in ["hidden", "widgets"] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "resolve_remote",
                json!({"owner":"example-org","repo":repo}),
            )
            .await;
        records.push(normalize_project_record(
            record,
            &scratch_root,
            &paths,
            &[],
            &reply,
        ));
    }
    let (record, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "resolve_remote", json!({}))
        .await;
    assert_eq!(reply["code"], "invalid_params");
    records.push(normalize_project_record(
        record,
        &scratch_root,
        &paths,
        &[],
        &reply,
    ));
    records
}

#[tokio::test]
async fn node_self_records_match_published_file() {
    let fixture = SessionFixture::new("served-node-self").await;
    let (disabled, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "node.self", json!({}))
        .await;
    assert_eq!(
        reply,
        json!({"result":{"author":null,"display_name":null,"sharing":"disabled"}})
    );
    fixture
        .store()
        .apply_entry("fixture.node", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled' WHERE id=1",
                [],
            )?;
            tx.execute(
                "INSERT INTO self_identity(id,self_author,learned_at_ms) VALUES(1,?1,700)",
                [SELF_AUTHOR],
            )?;
            tx.execute(
                "INSERT INTO member_name(author,display_name) VALUES(?1,?2),(?3,?4)",
                params![
                    OTHER_AUTHOR,
                    "Other machine",
                    SELF_AUTHOR,
                    "Workshop machine"
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let (named, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "node.self", json!({}))
        .await;
    assert_eq!(
        reply,
        json!({"result":{"author":SELF_AUTHOR,"display_name":"Workshop machine","sharing":"enabled"}})
    );
    fixture
        .store()
        .apply_entry("fixture.unnamed", "{}", "fixture", None, |tx| {
            tx.execute("DELETE FROM member_name WHERE author=?1", [SELF_AUTHOR])?;
            Ok(())
        })
        .unwrap();
    let (unnamed, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "node.self", json!({}))
        .await;
    assert_eq!(
        reply,
        json!({"result":{"author":SELF_AUTHOR,"display_name":null,"sharing":"enabled"}})
    );
    published_file(
        "agent-sessions-v1",
        "node-self.json",
        vec![disabled, named, unnamed],
    );
}

async fn session_records_fixture(label: &str) -> SessionFixture {
    let fixture = SessionFixture::new(label).await;
    let source = fixture.snapshot();
    for (id, name) in [
        (SESSION_AGENT, "Session Agent"),
        (REF_OWNER, "Reference Owner"),
        (CLAIMED_AGENT, "Claimed Agent"),
        (LEGACY_AGENT, "Legacy Agent"),
        (WHERE_UNCLAIMED, "Unclaimed Agent"),
    ] {
        seed_agent(&source, id, name, None, false, false);
    }
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(imported) = imported else {
        panic!("session-vector import refused: {}", refusal(imported));
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&imported).unwrap()["result"]["agents_imported"],
        5
    );
    fixture.seed_legacy_binding();
    fixture
}

#[tokio::test]
async fn node_self_box_record_matches_published_file() {
    let fixture = session_records_fixture("served-member-box").await;
    fixture
        .store()
        .apply_entry("fixture.node_box", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO self_identity(id,self_author,learned_at_ms) VALUES(1,?1,700)",
                ["11".repeat(16)],
            )?;
            tx.execute(
                "INSERT INTO member_name(author,display_name) VALUES(?1,'This machine')",
                ["11".repeat(16)],
            )?;
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let own_box = "cd".repeat(16);
    fixture
        .handler
        .health
        .origin
        .set_daemon(Some(own_box.clone()));
    let (node, reply) = fixture
        .record(SESSION_READER, READER_MODULE, "node.self", json!({}))
        .await;
    assert_eq!(reply["result"]["box_id"], own_box);
    published_file("agent-sessions-v1", "node-self-box.json", vec![node]);
}

#[tokio::test]
async fn session_records_match_published_files() {
    let fixture = session_records_fixture("served-sessions").await;

    let registration = json!({
        "agent_id":SESSION_AGENT,
        "ref_kind":"pi-session",
        "ref":SESSION_REF,
        "harness":"pi",
        "session_id":"session-001",
        "runner":"pi-runner",
        "project_root":"/workspace/session-vectors"
    });
    let (register_record, registered) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            registration.clone(),
        )
        .await;
    assert_eq!(registered["result"]["registered_by"], "orchestrator");
    assert_eq!(registered["result"]["registered_at_ms"], 700);
    let re_registration = json!({
        "agent_id":SESSION_AGENT,
        "ref_kind":"pi-session",
        "ref":SESSION_REF,
        "harness":"pi",
        "session_id":"session-002",
        "runner":"pi-runner",
        "project_root":"/workspace/session-vectors/reopened"
    });
    let (reregister_record, reregistered) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            re_registration.clone(),
        )
        .await;
    assert_eq!(reregistered["result"]["session_id"], "session-002");

    let opencode_registration = json!({
        "agent_id":SESSION_AGENT,
        "ref_kind":"opencode-session",
        "ref":OPENCODE_REF,
        "harness":"opencode",
        "session_id":"opencode-session-001",
        "runner":"opencode",
        "project_root":"/workspace/session-vectors/opencode"
    });
    let (opencode_record, opencode_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            opencode_registration.clone(),
        )
        .await;
    assert_eq!(opencode_reply["result"]["registered_by"], "orchestrator");

    let mut ref_collision = registration.clone();
    ref_collision["agent_id"] = json!(REF_OWNER);
    ref_collision["session_id"] = json!("owner-session");
    let (ref_collision_record, ref_collision_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            ref_collision,
        )
        .await;
    assert_eq!(ref_collision_reply["code"], "ref_bound_elsewhere");

    let remote_box = "22".repeat(16);
    crate::hub_residence::install_observed_claim(&fixture.handler, CLAIMED_AGENT, &remote_box);
    fixture
        .store()
        .apply_entry("fixture.member_name", "{}", "fixture", None, |tx| {
            tx.execute(
                "INSERT INTO member_name(author,display_name) VALUES(?1,?2)",
                params![remote_box, "Other machine"],
            )?;
            Ok(())
        })
        .unwrap();
    let mut held_collision = registration.clone();
    held_collision["agent_id"] = json!(CLAIMED_AGENT);
    held_collision["ref"] = json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    held_collision["session_id"] = json!("held-session");
    let (held_collision_record, held_collision_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            held_collision,
        )
        .await;
    assert_eq!(held_collision_reply["code"], "held_elsewhere");

    let (forbidden_record, forbidden_reply) = fixture
        .record(
            SESSION_FORBIDDEN,
            PLEXUS_MODULE,
            "agent.register_session",
            registration.clone(),
        )
        .await;
    assert_eq!(forbidden_reply["code"], "caller_forbidden");

    let mut missing_runner = registration.clone();
    missing_runner.as_object_mut().unwrap().remove("runner");
    let (missing_runner_record, missing_runner_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            missing_runner,
        )
        .await;
    assert_eq!(missing_runner_reply["code"], "invalid_request");
    assert!(missing_runner_reply["message"]
        .as_str()
        .unwrap()
        .contains("runner"));
    published_file(
        "agent-sessions-v1",
        "register-session-missing-runner.json",
        vec![missing_runner_record],
    );

    let mut unknown_field = registration;
    unknown_field["unexpected"] = json!(true);
    let (unknown_field_record, unknown_field_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            unknown_field,
        )
        .await;
    assert_eq!(unknown_field_reply["code"], "invalid_request");
    published_file(
        "agent-sessions-v1",
        "register-session.json",
        vec![
            register_record,
            reregister_record,
            opencode_record,
            ref_collision_record,
            held_collision_record,
            forbidden_record,
            unknown_field_record,
        ],
    );

    // The read samples retain rows from before runners were required, in a
    // separate store from the runner-bearing registration samples above.
    let fixture = session_records_fixture("served-session-reads").await;
    fixture.seed_binding(&re_registration, None);
    fixture.seed_binding(&opencode_registration, None);

    let (for_session_found, found_session) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.for_session",
            json!({"harness":"pi","session_id":"session-002"}),
        )
        .await;
    assert_eq!(found_session["result"]["agent_id"], SESSION_AGENT);
    let (opencode_for_session, opencode_session) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.for_session",
            json!({"harness":"opencode","session_id":"opencode-session-001"}),
        )
        .await;
    assert_eq!(opencode_session["result"]["agent_id"], SESSION_AGENT);
    let (for_session_missing, missing_session) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.for_session",
            json!({"harness":"pi","session_id":"not-registered"}),
        )
        .await;
    assert_eq!(missing_session["code"], "not_found");
    published_file(
        "agent-sessions-v1",
        "for-session.json",
        vec![for_session_found, opencode_for_session, for_session_missing],
    );

    let (for_ref_found, found_ref) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.session_for_ref",
            json!({"ref_kind":"pi-session","ref":SESSION_REF}),
        )
        .await;
    let (opencode_for_ref, opencode_ref_reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.session_for_ref",
            json!({"ref_kind":"opencode-session","ref":OPENCODE_REF}),
        )
        .await;
    let (legacy_ref, legacy_reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.session_for_ref",
            json!({"ref_kind":"pi-session","ref":"fedcba98765432100123456789abcdef"}),
        )
        .await;
    assert!(legacy_reply["result"]["project_root"].is_null());
    // A binding whose runner was recorded, so the sample pins the reply that
    // names it; the replies above have no runner and so carry no `runner`
    // key. This registration is not a published record, which keeps
    // register-session.json unchanged.
    let (_, runner_registered) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            json!({
                "agent_id":SESSION_AGENT,
                "ref_kind":"broca-session",
                "ref":RUNNER_REF,
                "harness":"broca",
                "session_id":"broca-session-001",
                "project_root":"/workspace/session-vectors/broca",
                "runner":"broca"
            }),
        )
        .await;
    assert!(
        runner_registered.get("result").is_some(),
        "{runner_registered}"
    );
    let (runner_ref, runner_reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.session_for_ref",
            json!({"ref_kind":"broca-session","ref":RUNNER_REF}),
        )
        .await;
    assert_eq!(runner_reply["result"]["runner"], "broca");
    for reply in [&found_ref, &opencode_ref_reply, &legacy_reply] {
        assert!(reply["result"].get("runner").is_none(), "{reply}");
    }
    let (for_ref_missing, missing_ref) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.session_for_ref",
            json!({"ref_kind":"pi-session","ref":"no-such-reference"}),
        )
        .await;
    assert_eq!(missing_ref["code"], "not_found");
    published_file(
        "agent-sessions-v1",
        "session-for-ref.json",
        vec![
            for_ref_found,
            opencode_for_ref,
            legacy_ref,
            runner_ref,
            for_ref_missing,
        ],
    );
    assert_eq!(
        found_ref["result"]["project_root"],
        "/workspace/session-vectors/reopened"
    );
    assert_eq!(
        opencode_ref_reply["result"]["project_root"],
        "/workspace/session-vectors/opencode"
    );

    // On a machine that has never turned sharing on, no other machine can hold an
    // agent, so an agent with no cached claim is a verified "unclaimed".
    // Core's head registration accepts exactly this reply.
    let (sharing_off, sharing_off_reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.where",
            json!({"agent_id":WHERE_UNCLAIMED}),
        )
        .await;
    assert_eq!(
        sharing_off_reply["result"],
        json!({"known":true,"status":"unclaimed","holder":null,"holder_name":null,"epoch":0,"cut_id":null,"read_at_ms":null,"stale":false})
    );
    published_file(
        "agent-sessions-v1",
        "where-sharing-off.json",
        vec![sharing_off],
    );
    // A native enable plan has no residence watch until after installation.
    fixture
        .store()
        .apply_entry("fixture.sharing_on", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabling',enable_id='sample-plan' WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let (unclaimed, reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.where",
            json!({"agent_id":WHERE_UNCLAIMED}),
        )
        .await;
    assert_eq!(
        reply["result"],
        json!({"known":false,"status":"unclaimed","holder":null,"holder_name":null,"epoch":0,"cut_id":null,"read_at_ms":null,"stale":true})
    );
    let (unknown_agent, unknown_agent_reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.where",
            json!({"agent_id":"agent_ffffffffffffffff"}),
        )
        .await;
    assert_eq!(unknown_agent_reply["code"], "unknown_agent");
    published_file(
        "agent-sessions-v1",
        "where.json",
        vec![unclaimed, unknown_agent],
    );
}

/// Lookup edge cases use real registrations, including a new binding whose
/// omitted project root is unknown rather than a synthetic migrated row.
/// Fleet records retain an issued token across an identity edit to distinguish
/// an unchanged reply from a stale-token full reply.
#[tokio::test]
async fn session_lookup_cases_match_published_file() {
    use entorhinal_core::{move_record::MoveRef, session_carry::SESSION_BINDINGS_KIND};

    const AGENT: &str = "agent_0000000000000201";
    const FULL_REF: &str = "55555555555555555555555555555555";
    const NULL_REF: &str = "66666666666666666666666666666666";
    const BARE_REF: &str = "77777777777777777777777777777777";
    const SESSION_DIRECT: RouteKey = (908, 1);
    let fixture = SessionFixture::new("served-session-lookups").await;
    let mut receiver = SessionFixture::new("served-session-lookups-receiver").await;
    receiver.handler.operator_confirmer = Arc::new(crate::agent_ops::tests::Yes);
    receiver.handler.route_admissions().insert(
        SESSION_DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let root = fixture.dir.join("lookup-project");
    std::fs::create_dir_all(root.join(".git")).unwrap();
    // Canonicalize before registration so macOS's /var symlink cannot make
    // the handler return a different spelling than the path mapped below.
    let root = crate::tests::canonical_test_path(&root)
        .to_string_lossy()
        .into_owned();
    for (machine, machine_id) in [
        (&fixture, "lookup-source-machine"),
        (&receiver, "lookup-receiver-machine"),
    ] {
        machine
            .store()
            .check_store_origin(Some(machine_id), 700)
            .unwrap();
        machine
            .handler
            .seed_project(
                json!({
                    "projectId":"pj-vector-served-project","name":"Lookup project","roots":[root],
                    "workspaceId":"served-workspace"
                }),
                "direct",
            )
            .unwrap();
        let source = machine.snapshot();
        seed_agent(
            &source,
            AGENT,
            "Lookup Explorer",
            Some(&json!({"genome":"d".repeat(2048),"type":"creature.classic","version":2})),
            false,
            true,
        );
        drop(source);
        let imported = machine.import().await;
        assert!(matches!(imported, HandlerOutcome::Response(_)));
    }

    for params in [
        json!({"agent_id":AGENT,"ref_kind":"broca-session","ref":FULL_REF,
            "harness":"broca","session_id":"lookup-ended","runner":"lookup-runner",
            "project_root":root,"network":"yes"}),
        json!({"agent_id":AGENT,"ref_kind":"broca-session","ref":NULL_REF,
            "harness":"broca","session_id":"lookup-rootless","runner":"lookup-runner"}),
    ] {
        let (_, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.register_session",
                params,
            )
            .await;
        assert_eq!(reply["result"]["registered_by"], "orchestrator", "{reply}");
    }
    fixture.seed_binding(
        &json!({"agent_id":AGENT,"ref_kind":"pi-session","ref":BARE_REF,
        "harness":"pi","session_id":"lookup-runnerless"}),
        None,
    );
    let (_, ended) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness":"broca","session":"lookup-ended","runner":"lookup-runner"}),
        )
        .await;
    assert_eq!(ended, json!({"result":{"found":true,"ended_at_ms":700}}));

    // Finished sessions outside the moved ref set retain their source data
    // holder. Export and activation install that metadata without SQL edits.
    let refs = vec![
        MoveRef {
            ref_kind: "broca-session".into(),
            reference: NULL_REF.into(),
        },
        MoveRef {
            ref_kind: "pi-session".into(),
            reference: BARE_REF.into(),
        },
    ];
    let mut moving = AgentMove {
        cut_id: "cut-session-lookups".into(),
        agent_id: AGENT.into(),
        side: MoveSide::Source,
        peer: "lookup-peer".into(),
        step: MoveStep::Preparing,
        plan: json!({"participants":[
            {"module_id":"lookup-runner","refs":refs,"external":[]},
            {"module_id":"entorhinal","refs":[{"ref_kind":SESSION_BINDINGS_KIND,"ref":AGENT}],"external":[]}
        ]}),
        request_body: None,
        record_version: 1,
        claim_version: None,
        claim_take_body: None,
        claim_take_version: None,
        claim_landed_version: None,
        seal_sent: false,
        abort_requested: None,
        hold: None,
        cut_accept: None,
        reason: None,
        detail: None,
        request_key: None,
        attempts: 0,
        activated_at_ms: None,
        created_at_ms: 700,
        updated_at_ms: 700,
        kind: None,
        archive_id: None,
        protection_ticket: None,
    };
    fixture.store().insert_agent_move(&moving).unwrap();
    let carried = fixture
        .store()
        .export_session_bindings(&moving.cut_id, AGENT)
        .unwrap();
    let holder = carried
        .iter()
        .find(|row| row.session_ref == FULL_REF)
        .unwrap()
        .held_on
        .as_ref()
        .unwrap();
    assert_eq!(holder, "lookup-source-machine");
    moving.side = MoveSide::Receiver;
    moving.step = MoveStep::Activating;
    receiver.store().insert_agent_move(&moving).unwrap();
    moving.step = MoveStep::Activated;
    moving.activated_at_ms = Some(700);
    let (_, installed) = receiver
        .store()
        .activate_agent_move_carrying(&moving, &refs, &carried)
        .unwrap();
    assert_eq!(installed.installed, 3);
    assert_eq!(installed.placeholders, 0);

    let mut records = Vec::new();
    for (method, cases) in [
        (
            "agent.session_for_ref",
            vec![
                (json!({"ref_kind":"broca-session","ref":FULL_REF}), None),
                (json!({"ref_kind":"pi-session","ref":BARE_REF}), None),
                (
                    json!({"ref_kind":"broca-session","ref":"lookup-missing"}),
                    Some("not_found"),
                ),
                (json!({"ref_kind":"broca-session"}), Some("invalid_request")),
                (
                    json!({"ref_kind":"broca-session","ref":7}),
                    Some("invalid_request"),
                ),
                (
                    json!({"ref_kind":"broca-session","ref":FULL_REF,"unexpected":true}),
                    Some("invalid_request"),
                ),
            ],
        ),
        (
            "agent.session_for_runner",
            vec![
                (
                    json!({"runner":"lookup-runner","session":"lookup-ended"}),
                    None,
                ),
                (
                    json!({"runner":"lookup-runner","session":"lookup-rootless"}),
                    None,
                ),
                (
                    json!({"runner":"lookup-runner","session":"lookup-missing"}),
                    Some("not_found"),
                ),
                (json!({"runner":"lookup-runner"}), Some("invalid_request")),
                (
                    json!({"runner":"lookup-runner","session":7}),
                    Some("invalid_request"),
                ),
                (
                    json!({"runner":"lookup-runner","session":"lookup-ended","session_id":"lookup-ended"}),
                    Some("invalid_request"),
                ),
                (
                    json!({"runner":"lookup-runner","session":"lookup-runnerless"}),
                    Some("not_found"),
                ),
            ],
        ),
    ] {
        for (index, (params, refusal_code)) in cases.into_iter().enumerate() {
            let (record, reply) = receiver
                .record(SESSION_READER, READER_MODULE, method, params)
                .await;
            if let Some(code) = refusal_code {
                assert_eq!(reply["code"], code, "{reply}");
                assert!(reply["detail"].is_null(), "{reply}");
            } else if method == "agent.session_for_ref" {
                let expected = if index == 0 {
                    json!({"agent_id":AGENT,"ref_kind":"broca-session","ref":FULL_REF,
                        "harness":"broca","session_id":"lookup-ended","project_root":root,
                        "runner":"lookup-runner","incarnation":INCARNATION,"heldOn":holder})
                } else {
                    json!({"agent_id":AGENT,"ref_kind":"pi-session","ref":BARE_REF,
                        "harness":"pi","session_id":"lookup-runnerless","project_root":null,
                        "incarnation":INCARNATION})
                };
                assert_eq!(reply["result"], expected, "ref lookup fields");
            } else {
                let expected = if index == 0 {
                    json!({"agent_id":AGENT,"harness":"broca","session":"lookup-ended",
                        "ref_kind":"broca-session","ref":FULL_REF,"runner":"lookup-runner",
                        "project_root":root,"ended_at_ms":700,"network":"yes",
                        "network_history":[{"network":"yes","since_ms":700}],"incarnation":INCARNATION,
                        "heldOn":holder})
                } else {
                    json!({"agent_id":AGENT,"harness":"broca","session":"lookup-rootless",
                        "ref_kind":"broca-session","ref":NULL_REF,"runner":"lookup-runner",
                        "project_root":null,"ended_at_ms":null,"network":"unknown","network_history":[],
                        "incarnation":INCARNATION})
                };
                assert_eq!(reply["result"], expected, "runner lookup fields");
            }
            // Map the entire JSON-escaped path explicitly; replacing only a
            // scratch prefix would leave Windows separators in the suffix.
            records.push(record.replace(
                &json_string_contents(&root),
                "/fixture/session-lookups/populated",
            ));
        }
    }
    assert_eq!(records.len(), 13);

    async fn fleet_edit(fixture: &SessionFixture, method: &str, params: Value) {
        let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let outcome = fixture
            .handler
            .handle_served_request(&request, SESSION_DIRECT)
            .await;
        if !matches!(outcome, HandlerOutcome::Response(_)) {
            panic!("fleet setup refused: {}", refusal(outcome));
        }
    }
    fleet_edit(
        &receiver,
        "agent.update_tag",
        json!({
            "agent_id":AGENT,"tag":"lookup","request_key":"lookup-fleet-tag"
        }),
    )
    .await;
    fleet_edit(
        &receiver,
        "agent.set_labels",
        json!({
            "agent_id":AGENT,"labels":["lookup"],"request_key":"lookup-fleet-labels"
        }),
    )
    .await;
    let (record, full) = receiver
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.fleet_identity",
            json!({}),
        )
        .await;
    assert_eq!(full["result"]["unchanged"], false);
    assert_eq!(full["result"]["agents"].as_array().unwrap().len(), 1);
    assert_eq!(full["result"]["agents"][0]["agentId"], AGENT);
    assert_eq!(full["result"]["agents"][0]["tag"], "lookup");
    assert_eq!(full["result"]["agents"][0]["labels"], json!(["lookup"]));
    assert_eq!(
        full["result"]["agents"][0]["avatar"]["type"],
        "creature.classic"
    );
    assert_eq!(full["result"]["agents"][0]["avatar"]["version"], 2);
    assert_eq!(
        full["result"]["agents"][0]["project"],
        json!({
            "id":"pj-vector-served-project","name":"Lookup project","canonicalRoot":root
        })
    );
    assert_eq!(
        full["result"]["agents"][0]["workspace"],
        json!({
            "id":"served-workspace","name":"served-workspace"
        })
    );
    assert_eq!(full["result"]["logPosition"], 0);
    assert_eq!(full["result"]["incarnation"], INCARNATION);
    let token = full["result"]["token"].as_str().unwrap();
    let generation = full["result"]["generation"].as_i64().unwrap();
    assert!(generation > 0);
    records.push(record.replace(
        &json_string_contents(&root),
        "/fixture/session-lookups/populated",
    ));
    let (record, unchanged) = receiver
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.fleet_identity",
            json!({"token":token}),
        )
        .await;
    assert_eq!(
        unchanged["result"],
        json!({"generation":generation,
        "incarnation":INCARNATION,"logPosition":0,"token":token,"unchanged":true})
    );
    records.push(record);

    // Invalidate a token that the handler actually issued, rather than
    // constructing a string that only resembles an older token.
    fleet_edit(
        &receiver,
        "agent.update_tag",
        json!({
            "agent_id":AGENT,"tag":"lookup-next","request_key":"lookup-fleet-tag-next"
        }),
    )
    .await;
    let mut refreshed = None;
    for (params, refusal_code) in [
        (json!({"token":token}), None),
        (json!({"unexpected":true}), Some("invalid_request")),
        (json!({"token":7}), None),
        (json!({"token":"not-a-token"}), None),
    ] {
        let (record, reply) = receiver
            .record(
                SESSION_READER,
                READER_MODULE,
                "agent.fleet_identity",
                params,
            )
            .await;
        if let Some(code) = refusal_code {
            assert_eq!(reply["code"], code, "{reply}");
            assert!(reply["detail"].is_null());
        } else {
            assert_eq!(reply["result"]["unchanged"], false);
            assert_eq!(reply["result"]["generation"], generation + 1);
            assert_eq!(reply["result"]["agents"][0]["tag"], "lookup-next");
            assert_ne!(reply["result"]["token"], token);
            if let Some(expected) = &refreshed {
                assert_eq!(&reply, expected, "bad tokens return the full fleet");
            } else {
                refreshed = Some(reply.clone());
            }
        }
        records.push(record.replace(
            &json_string_contents(&root),
            "/fixture/session-lookups/populated",
        ));
    }
    assert_eq!(records.len(), 19);
    published_file("agent-sessions-v1", "session-lookup-cases.json", records);
}

#[tokio::test]
async fn sessions_head_runners_match_published_file() {
    const AGENT: &str = "agent_0000000000000301";
    const CORE_REF: &str = "11111111111111111111111111111111";
    const THALAMUS_REF: &str = "22222222222222222222222222222222";
    const REKEYED_REF: &str = "33333333333333333333333333333333";
    const RUNNER: &str = "thalamus-harness";
    const FIXED_ROOT: &str = "/fixture/head-project";

    let fixture = SessionFixture::new("served-head-runners").await;
    let root = fixture.dir.join("head-project");
    std::fs::create_dir_all(root.join(".git")).unwrap();
    let root = crate::tests::canonical_test_path(&root)
        .to_string_lossy()
        .into_owned();
    fixture
        .handler
        .seed_project(
            json!({
                "projectId":"pj-vector-served-project", "name":"Orchard", "roots":[root],
                "workspaceId":"served-workspace"
            }),
            "reserved:prefrontal",
        )
        .unwrap();
    let source = fixture.snapshot();
    seed_agent(&source, AGENT, "Orchard Head", None, false, true);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));

    let core = json!({
        "agent_id":AGENT, "ref_kind":"opencode-session", "ref":CORE_REF,
        "harness":"opencode", "session_id":"head-core-plugin", "project_root":root,
        "runner":"opencode"
    });
    let thalamus = json!({
        "agent_id":AGENT, "ref_kind":"opencode-session", "ref":THALAMUS_REF,
        "harness":"opencode", "session_id":"head-thalamus", "project_root":root,
        "runner":RUNNER
    });
    let registrations = SessionFixture::new("served-head-registrations").await;
    let source = registrations.snapshot();
    seed_agent(&source, AGENT, "Orchard Head", None, false, false);
    drop(source);
    assert!(matches!(
        registrations.import().await,
        HandlerOutcome::Response(_)
    ));
    let mut registration_records = Vec::new();
    for params in [core.clone(), thalamus.clone()] {
        let (record, reply) = registrations
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.register_session",
                params,
            )
            .await;
        assert_eq!(reply["result"]["registered_by"], "orchestrator", "{reply}");
        registration_records.push(record.replace(
            &json_string_contents(&root),
            &json_string_contents(FIXED_ROOT),
        ));
    }
    published_file(
        "agent-sessions-v1",
        "register-session-head.json",
        registration_records,
    );

    fixture.seed_binding(&core, None);
    fixture.seed_binding(&thalamus, Some(RUNNER));
    let mut records = Vec::new();

    for (reference, runner) in [(CORE_REF, None), (REKEYED_REF, Some(RUNNER))] {
        if let Some(runner) = runner {
            let mut rekey = core.clone();
            rekey["ref"] = json!(reference);
            rekey["runner"] = json!(runner);
            let (record, reply) = fixture
                .record(
                    SESSION_REGISTRAR,
                    WRITER_MODULE,
                    "agent.register_session",
                    rekey,
                )
                .await;
            assert_eq!(reply["result"]["ref"], REKEYED_REF, "{reply}");
            assert_eq!(reply["result"]["registered_by"], "orchestrator");
            records.push(record);
        }

        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "agent.sessions",
                json!({"agent_id":AGENT}),
            )
            .await;
        assert_eq!(reply["result"]["incarnation"], INCARNATION);
        assert_eq!(reply["result"].get("next_cursor"), Some(&Value::Null));
        let sessions = reply["result"]["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 2, "re-keying must not add a session row");
        for (session, expected_ref, expected_runner) in [
            ("head-core-plugin", reference, runner),
            ("head-thalamus", THALAMUS_REF, Some(RUNNER)),
        ] {
            let row = sessions
                .iter()
                .find(|row| row["session"] == session)
                .unwrap();
            assert_eq!(row["harness"], "opencode");
            assert_eq!(row["ref_kind"], "opencode-session");
            assert_eq!(row["ref"], expected_ref);
            assert_eq!(row.get("runner"), Some(&json!(expected_runner)));
            assert_eq!(row["project_root"], root);
        }
        records.push(record);
    }

    // Replace the entire JSON-escaped root in requests and replies so Windows
    // separators and canonical path prefixes cannot leak into the sample.
    let records = records
        .into_iter()
        .map(|record| {
            record.replace(
                &json_string_contents(&root),
                &json_string_contents(FIXED_ROOT),
            )
        })
        .collect();
    published_file("agent-sessions-v1", "sessions-head-runners.json", records);
}

#[tokio::test]
async fn session_rekey_records_match_published_files() {
    let fixture = SessionFixture::new("served-session-rekey").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    seed_agent(&source, REF_OWNER, "Reference Owner", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let mut records = Vec::new();
    let initial = json!({
        "agent_id":SESSION_AGENT, "ref_kind":"pi-session", "ref":SESSION_REF,
        "harness":"pi", "session_id":"session-rekey",
        "project_root":"/workspace/session-vectors", "runner":"pi-runner", "network":"yes"
    });
    let (record, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            initial.clone(),
        )
        .await;
    assert_eq!(reply["result"]["ref"], SESSION_REF);
    records.push(record);
    let mut rekey = initial;
    rekey["ref"] = json!("runner-session-ref");
    for field in ["project_root", "network"] {
        rekey.as_object_mut().unwrap().remove(field);
    }
    let (record, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            rekey.clone(),
        )
        .await;
    assert_eq!(reply["result"]["ref"], "runner-session-ref");
    assert_eq!(
        reply["result"]["project_root"],
        "/workspace/session-vectors"
    );
    records.push(record);
    rekey["agent_id"] = json!(REF_OWNER);
    rekey["ref"] = json!("another-agent-ref");
    let (record, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            rekey,
        )
        .await;
    assert_eq!(reply["code"], "session_bound_elsewhere");
    records.push(record);
    let rootless = json!({
        "agent_id":SESSION_AGENT, "ref_kind":"pi-session", "ref":"rootless-ref",
        "harness":"pi", "session_id":"rootless-session", "runner":"pi-runner"
    });
    let (record, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            rootless.clone(),
        )
        .await;
    assert_eq!(reply["result"].get("project_root"), Some(&Value::Null));
    records.push(record);
    published_file("agent-sessions-v1", "register-session-rekey.json", records);

    for (method, params) in [
        (
            "agent.session_for_ref",
            json!({"ref_kind":"pi-session", "ref":"rootless-ref"}),
        ),
        (
            "agent.session_for_runner",
            json!({"runner":"pi-runner", "session":"rootless-session"}),
        ),
    ] {
        let (_, reply) = fixture
            .record(SESSION_READER, READER_MODULE, method, params)
            .await;
        assert!(reply.get("result").is_some(), "{reply}");
        assert_eq!(reply["result"].get("project_root"), Some(&Value::Null));
    }
    let (_, page) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.sessions",
            json!({"agent_id":SESSION_AGENT}),
        )
        .await;
    let sessions = page["result"]["sessions"].as_array().unwrap();
    assert_eq!(
        sessions
            .iter()
            .find(|row| row["ref"] == "rootless-ref")
            .unwrap()
            .get("project_root"),
        Some(&Value::Null)
    );
    let known = sessions
        .iter()
        .find(|row| row["ref"] == "runner-session-ref")
        .unwrap();
    assert_eq!(known["project_root"], "/workspace/session-vectors");
    assert_eq!(known["runner"], "pi-runner");
    assert_eq!(known["network"], "yes");

    for invalid in [Value::Null, json!(""), json!(1), json!("x".repeat(4097))] {
        let mut params = rootless.clone();
        params["project_root"] = invalid;
        let (_, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.register_session",
                params,
            )
            .await;
        assert_eq!(reply["code"], "invalid_request");
    }
}

#[tokio::test]
async fn session_role_records_match_published_files() {
    let fixture = SessionFixture::new("served-session-roles").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let params = json!({
        "agent_id":SESSION_AGENT, "ref_kind":"broca-session", "ref":"delegated-ref",
        "harness":"broca", "session_id":"delegated-session", "runner":"broca",
        "project_root":"/fixture/project", "role":"delegated"
    });
    let (registration, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            params.clone(),
        )
        .await;
    assert_eq!(reply["result"]["role"], "delegated");
    published_file(
        "agent-sessions-v1",
        "register-session-delegated.json",
        vec![registration],
    );
    let mut reads = Vec::new();
    for (method, params) in [
        ("agent.sessions", json!({"agent_id":SESSION_AGENT})),
        (
            "agent.session_for_ref",
            json!({"ref_kind":"broca-session","ref":"delegated-ref"}),
        ),
        (
            "agent.session_for_runner",
            json!({"runner":"broca","session":"delegated-session"}),
        ),
        (
            "agent.session_for_harness",
            json!({"harness":"broca","session":"delegated-session"}),
        ),
    ] {
        let (record, reply) = fixture
            .record(SESSION_READER, READER_MODULE, method, params)
            .await;
        let row = if method == "agent.sessions" {
            &reply["result"]["sessions"][0]
        } else {
            &reply["result"]
        };
        assert_eq!(row["role"], "delegated", "{method}: {reply}");
        reads.push(record);
    }
    published_file("agent-sessions-v1", "sessions-delegated.json", reads);
    let before = fixture
        .store()
        .session_binding_for("broca", "delegated-session")
        .unwrap();
    let mut unknown = params;
    unknown["role"] = json!("worker");
    unknown["network"] = json!("yes");
    let (refusal, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            unknown,
        )
        .await;
    assert_eq!(reply["code"], "invalid_request");
    assert_eq!(
        fixture
            .store()
            .session_binding_for("broca", "delegated-session")
            .unwrap(),
        before
    );
    assert!(fixture
        .store()
        .session_binding_for_runner("broca", "delegated-session")
        .unwrap()
        .unwrap()
        .network_history
        .is_empty());
    published_file(
        "agent-sessions-v1",
        "register-session-unknown-role.json",
        vec![refusal],
    );
}

mod session_registration_revision;

/// Head and delegated rows side by side: the head session carries no `role`
/// member at all, while the delegated session carries `"delegated"`. Both
/// rows always carry `registered_at_ms`, with the head older so the
/// newest-first order cannot stand in for the role.
#[tokio::test]
async fn session_roles_open_records_match_published_file() {
    let mut fixture = SessionFixture::new("served-session-roles-open").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let head = json!({
        "agent_id": SESSION_AGENT,
        "ref_kind": "broca-session",
        "ref": "roles-head-ref",
        "harness": "broca",
        "session_id": "roles-head",
        "runner": "broca",
        "project_root": "/fixture/project"
    });
    let (_, head_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            head,
        )
        .await;
    assert!(head_reply.get("result").is_some(), "{head_reply}");
    assert!(
        head_reply["result"].get("role").is_none(),
        "head register reply must omit role: {head_reply}"
    );
    fixture.handler.clock = || 710;
    let delegated = json!({
        "agent_id": SESSION_AGENT,
        "ref_kind": "broca-session",
        "ref": "roles-delegated-ref",
        "harness": "broca",
        "session_id": "roles-delegated",
        "runner": "broca",
        "project_root": "/fixture/project",
        "role": "delegated"
    });
    let (_, delegated_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            delegated,
        )
        .await;
    assert_eq!(
        delegated_reply["result"]["role"], "delegated",
        "{delegated_reply}"
    );
    let (record, reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.sessions",
            json!({"agent_id": SESSION_AGENT, "open": true}),
        )
        .await;
    let sessions = reply["result"]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 2, "{reply}");
    assert_eq!(sessions[0]["session"], "roles-delegated", "{reply}");
    assert_eq!(sessions[0]["role"], "delegated", "{reply}");
    assert_eq!(sessions[0]["registered_at_ms"], 710, "{reply}");
    assert_eq!(sessions[1]["session"], "roles-head", "{reply}");
    assert!(
        sessions[1].get("role").is_none(),
        "head row must omit role, never null: {reply}"
    );
    assert_eq!(sessions[1]["registered_at_ms"], 700, "{reply}");
    assert!(reply["result"]["next_cursor"].is_null(), "{reply}");
    published_file(
        "agent-sessions-v1",
        "sessions-open-roles.json",
        vec![record],
    );
}

/// The same head/delegated pair behind `agent.sessions_watch`: the opening
/// resync lists both rows, then ending the delegated session reports it as
/// removed under the open-only filter.
#[tokio::test(start_paused = true)]
async fn session_roles_watch_records_match_published_file() {
    use async_trait::async_trait;
    use tokio::sync::mpsc;

    struct RolesWatchSink {
        sender: mpsc::UnboundedSender<Vec<u8>>,
        cancel: tokio::sync::watch::Sender<bool>,
    }

    #[async_trait]
    impl crate::watches::WatchTransport for RolesWatchSink {
        async fn emit(&self, body: Vec<u8>) -> Result<(), crate::HandlerError> {
            self.sender.send(body).unwrap();
            Ok(())
        }
        async fn ended(&self) {
            let _ = self.cancel.subscribe().wait_for(|value| *value).await;
        }
    }

    async fn pending(future: std::pin::Pin<&mut impl std::future::Future>) {
        let mut future = future;
        loop {
            std::future::poll_fn(|cx| {
                assert!(
                    future.as_mut().poll(cx).is_pending(),
                    "watch ended unexpectedly"
                );
                std::task::Poll::Ready(())
            })
            .await;
            if crate::agent_reads::READS_IN_FLIGHT.with(std::cell::Cell::get) == 0 {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn debounce(future: std::pin::Pin<&mut impl std::future::Future>) {
        let mut future = future;
        pending(future.as_mut()).await;
        tokio::time::advance(std::time::Duration::from_millis(200)).await;
        pending(future).await;
    }

    fn notice(receiver: &mut mpsc::UnboundedReceiver<Vec<u8>>) -> (String, Value) {
        let body = receiver.try_recv().expect("watch notice");
        assert!(body.len() <= 192 * 1024);
        let text = String::from_utf8(body).unwrap();
        let decoded: Value = serde_json::from_str(&text).unwrap();
        (text, decoded)
    }

    let mut fixture = SessionFixture::new("served-session-roles-watch").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let head = json!({
        "agent_id": SESSION_AGENT,
        "ref_kind": "broca-session",
        "ref": "roles-head-ref",
        "harness": "broca",
        "session_id": "roles-head",
        "runner": "broca",
        "project_root": "/fixture/project"
    });
    let (_, head_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            head,
        )
        .await;
    assert!(
        head_reply["result"].get("role").is_none(),
        "head register reply must omit role: {head_reply}"
    );
    fixture.handler.clock = || 710;
    let delegated = json!({
        "agent_id": SESSION_AGENT,
        "ref_kind": "broca-session",
        "ref": "roles-delegated-ref",
        "harness": "broca",
        "session_id": "roles-delegated",
        "runner": "broca",
        "project_root": "/fixture/project",
        "role": "delegated"
    });
    let (_, delegated_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            delegated,
        )
        .await;
    assert_eq!(
        delegated_reply["result"]["role"], "delegated",
        "{delegated_reply}"
    );
    let params = json!({"agent_id": SESSION_AGENT, "open": true});
    fixture.handler.clock = || 720;
    let body =
        serde_json::to_vec(&json!({"method": "agent.sessions_watch", "params": params})).unwrap();
    let (sink, mut receiver) = {
        let (sender, receiver) = mpsc::unbounded_channel();
        let (cancel, _) = tokio::sync::watch::channel(false);
        (RolesWatchSink { sender, cancel }, receiver)
    };
    let watch = fixture.handler.serve_watch(&sink, &body, SESSION_READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    let (resync_text, resync) = notice(&mut receiver);
    assert_eq!(resync["kind"], "resync", "{resync}");
    let sessions = resync["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 2, "{resync}");
    assert_eq!(sessions[0]["session"], "roles-delegated", "{resync}");
    assert_eq!(sessions[0]["role"], "delegated", "{resync}");
    assert_eq!(sessions[0]["registered_at_ms"], 710, "{resync}");
    assert_eq!(sessions[1]["session"], "roles-head", "{resync}");
    assert!(
        sessions[1].get("role").is_none(),
        "head row must omit role, never null: {resync}"
    );
    assert_eq!(sessions[1]["registered_at_ms"], 700, "{resync}");
    let (_, end_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness": "broca", "session": "roles-delegated"}),
        )
        .await;
    assert_eq!(
        end_reply,
        json!({"result": {"found": true, "ended_at_ms": 720}}),
        "{end_reply}"
    );
    debounce(watch.as_mut()).await;
    let (changes_text, changes) = notice(&mut receiver);
    assert_eq!(changes["kind"], "changes", "{changes}");
    assert_eq!(changes["sessions"], json!([]), "{changes}");
    assert_eq!(
        changes["removed"],
        json!([{"harness": "broca", "session": "roles-delegated"}]),
        "{changes}"
    );
    assert!(
        matches!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "watch emitted more than one change notice"
    );
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
    let frames = format!(
        "{{\"type\":\"StreamData\",\"body\":{resync_text}}},{{\"type\":\"StreamData\",\"body\":{changes_text}}}",
    );
    let record = format!(
        "  {{\"op\":{},\"request\":{},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":\"callosum\"}},\"frames\":[{frames}]}}",
        json!("agent.sessions_watch"),
        params,
    );
    published_file(
        "agent-sessions-v1",
        "sessions-watch-roles.json",
        vec![record],
    );
}

#[test]
fn session_role_round_trips_through_published_identity_types() {
    // Readers that re-encode replies (Magic Context's strict context reader)
    // must keep `role`, so the published types have to carry it byte for byte.
    fn check<R: DeserializeOwned + Serialize>(reply: &Value) {
        let decoded: aid::Outcome<R> = serde_json::from_value(reply.clone()).unwrap();
        let encoded = serde_json::to_value(decoded).unwrap();
        assert_eq!(reply["result"]["role"], "delegated");
        assert_eq!(&encoded, reply, "published types must keep every member");
    }
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-sessions-v1/sessions-delegated.json");
    let records: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    for record in records {
        match record["request"]["method"].as_str().unwrap() {
            "agent.sessions" => {}
            "agent.session_for_ref" => check::<aid::AgentSessionForRefReply>(&record["reply"]),
            "agent.session_for_runner" => {
                check::<aid::AgentSessionForRunnerReply>(&record["reply"])
            }
            "agent.session_for_harness" => {
                check::<aid::AgentSessionForHarnessReply>(&record["reply"])
            }
            other => panic!("unexpected delegated sample {other}"),
        }
    }
}

const CONTEXT_HUB_BOX: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

async fn context_where_fixture() -> SessionFixture {
    let fixture = SessionFixture::new("served-context-where").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    fixture
}

async fn context_where_record(fixture: &SessionFixture, method: &str) -> (String, Value) {
    let (record, reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            method,
            json!({"agent_id":SESSION_AGENT}),
        )
        .await;
    assert!(reply["result"].is_object(), "{method}: {reply}");
    (record, reply["result"].clone())
}

#[tokio::test]
async fn context_session_where_reads_held_here_hub_claim() {
    let mut fixture = context_where_fixture().await;
    let (_, local) = context_where_record(&fixture, "context.session").await;
    let (_, whereabouts) = context_where_record(&fixture, "agent.where").await;
    assert_eq!(local["where"], whereabouts);
    assert_eq!(
        whereabouts,
        json!({"known":true,"status":"unclaimed","holder":null,"holder_name":null,
               "epoch":0,"cut_id":null,"read_at_ms":null,"stale":false})
    );

    crate::hub_residence::install_observed_claim(&fixture.handler, SESSION_AGENT, CONTEXT_HUB_BOX);
    let (_, whereabouts) = context_where_record(&fixture, "agent.where").await;
    assert_eq!(whereabouts["status"], "held_here");
    assert_eq!(whereabouts["epoch"], 1);
    assert_eq!(whereabouts["holder_box"], CONTEXT_HUB_BOX);
    assert_eq!(whereabouts["read_at_ms"], 700);
    assert_eq!(whereabouts["known"], true);
    assert_eq!(whereabouts["stale"], false);
    let (record, context) = context_where_record(&fixture, "context.session").await;
    assert_eq!(context["where"]["status"], "held_here");
    assert_eq!(context["where"]["epoch"], 1);
    assert_eq!(context["where"], whereabouts);

    // Neither reply advances the cached observation time just by reading it.
    fixture.handler.clock = || 900;
    assert_eq!(
        context_where_record(&fixture, "context.session").await.0,
        record
    );
    assert_eq!(
        context_where_record(&fixture, "agent.where").await.1,
        whereabouts
    );
    published_file("context-v1", "session-held-here-hub.json", vec![record]);
}

#[tokio::test]
async fn context_session_where_copies_hub_holder_and_archive_values() {
    const OTHER_BOX: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let remote = context_where_fixture().await;
    crate::hub_residence::install_observed_claim(&remote.handler, SESSION_AGENT, OTHER_BOX);
    let (_, elsewhere) = context_where_record(&remote, "agent.where").await;
    assert_eq!(elsewhere["status"], "held_elsewhere");
    assert_eq!(elsewhere["holder"], OTHER_BOX);
    assert_eq!(elsewhere["holder_box"], OTHER_BOX);
    assert_eq!(
        context_where_record(&remote, "context.session").await.1["where"],
        elsewhere
    );

    let archived = context_where_fixture().await;
    crate::hub_residence::install_observed_archive(&archived.handler, SESSION_AGENT);
    let (_, mut whereabouts) = context_where_record(&archived, "agent.where").await;
    assert_eq!(whereabouts["status"], "archived");
    assert_eq!(whereabouts["archived_on"], CONTEXT_HUB_BOX);
    assert_eq!(whereabouts["epoch"], 2);
    let row = whereabouts.as_object_mut().unwrap();
    // For archives, only agent.where adds agent_id. Only context.session
    // keeps holder and holder_name, both null.
    assert_eq!(row.remove("agent_id"), Some(json!(SESSION_AGENT)));
    assert_eq!(row.insert("holder".into(), Value::Null), None);
    assert_eq!(row.insert("holder_name".into(), Value::Null), None);
    assert_eq!(
        context_where_record(&archived, "context.session").await.1["where"],
        whereabouts
    );
}

#[tokio::test]
async fn moving_agent_where_reports_checkpoints_and_waiting_ms() {
    const CUT_ID: &str = "cut-moving-agent";
    for side in [MoveSide::Source, MoveSide::Receiver] {
        let fixture = SessionFixture::new("served-where-moving").await;
        let source = fixture.snapshot();
        seed_agent(&source, WHERE_MOVING, "Moving Agent", None, false, false);
        drop(source);

        let imported = fixture.import().await;
        let HandlerOutcome::Response(imported) = imported else {
            panic!(
                "moving session-vector import refused: {}",
                refusal(imported)
            );
        };
        assert_eq!(
            serde_json::from_slice::<Value>(&imported).unwrap()["result"]["agents_imported"],
            1
        );
        let epoch = if side == MoveSide::Source { 1 } else { 2 };

        let mut row = AgentMove {
            cut_id: CUT_ID.into(),
            agent_id: WHERE_MOVING.into(),
            side,
            peer: OTHER_AUTHOR.into(),
            step: if side == MoveSide::Source {
                MoveStep::Published
            } else {
                MoveStep::PickedUp
            },
            plan: if side == MoveSide::Source {
                json!({"_source":{"published_at_ms":650}})
            } else {
                json!({"_receiver":{}})
            },
            request_body: Some(json!({"agent_id":WHERE_MOVING,"to":"Other machine"})),
            record_version: 0,
            claim_version: Some(epoch),
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 600,
            updated_at_ms: 650,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        };
        let store = fixture.store();
        if side == MoveSide::Source {
            store.insert_agent_move(&row).unwrap();
        } else {
            assert_eq!(store.admit_received_move(&row).unwrap(), row);
            row.step = MoveStep::Claimed;
            assert!(store.update_agent_move(&row).unwrap());
        }

        let (_, answer) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "agent.where",
                json!({"agent_id":WHERE_MOVING}),
            )
            .await;
        assert_eq!(answer["result"]["status"], "unclaimed");
        assert_eq!(
            answer["result"]["moving"]["side"],
            if side == MoveSide::Source {
                "source"
            } else {
                "receiver"
            }
        );
        assert_eq!(
            answer["result"]["moving"]["step"],
            if side == MoveSide::Source {
                "published"
            } else {
                "claimed"
            }
        );
        if side == MoveSide::Source {
            assert_eq!(answer["result"]["moving"]["waiting_ms"], 50);

            let params = json!({"agent_id":WHERE_MOVING});
            let read =
                |method| fixture.record(SESSION_READER, READER_MODULE, method, params.clone());
            fixture
                .handler
                .health
                .hub_membership
                .store(1, std::sync::atomic::Ordering::Release);
            let (_, starting) = read("agent.where").await;
            assert_eq!(
                starting["result"],
                json!({"known":false,"status":"unclaimed","holder":null,"holder_name":null,
                       "epoch":0,"cut_id":null,"read_at_ms":null,"stale":true})
            );
            assert_eq!(
                read("context.session").await.1["result"]["where"],
                starting["result"]
            );

            crate::hub_residence::install_observed_claim(
                &fixture.handler,
                WHERE_MOVING,
                CONTEXT_HUB_BOX,
            );
            let (_, mut hub) = read("agent.where").await;
            assert_eq!(hub["result"]["status"], "held_here");
            // Both moving objects keep the stored checkpoint and timestamp.
            // Only agent.where adds the elapsed time, waiting_ms.
            let moving = hub["result"]["moving"].as_object_mut().unwrap();
            assert_eq!(moving.remove("waiting_ms"), Some(json!(50)));
            assert_eq!(
                moving.keys().map(String::as_str).collect::<Vec<_>>(),
                [
                    "cut_id",
                    "message",
                    "peer",
                    "peer_name",
                    "side",
                    "status",
                    "step",
                    "waiting_since_ms"
                ]
            );
            assert_eq!(
                read("context.session").await.1["result"]["where"],
                hub["result"]
            );
        } else {
            assert!(answer["result"]["moving"]["waiting_ms"].is_null());
        }
    }
}

/// The reference of a live Broca worker session in the lifecycle samples.
const LIVE_WORKER_REF: &str = "11111111111111111111111111111111";
/// The reference of an ended Broca worker session in the lifecycle samples.
const ENDED_WORKER_REF: &str = "22222222222222222222222222222222";
/// The reference of a Pi session registered without a runner.
const NO_RUNNER_REF: &str = "33333333333333333333333333333333";

/// Served samples for the session lifecycle: a registration naming its
/// runner, `agent.end_session` replies, `agent.set_session_network` replies,
/// and an agent's two-page session list with a live worker whose network
/// went from `yes` to `no`, an ended worker and a row with no runner, both
/// with no network history.
#[tokio::test]
async fn session_lifecycle_records_match_published_files() {
    let mut fixture = SessionFixture::new("served-session-lifecycle").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(_) = imported else {
        panic!("lifecycle import refused: {}", refusal(imported));
    };

    let worker = |session_ref: &str, session_id: &str| {
        json!({
            "agent_id":SESSION_AGENT,
            "ref_kind":"broca-session",
            "ref":session_ref,
            "harness":"broca",
            "session_id":session_id,
            "project_root":"/workspace/session-vectors",
            "runner":"broca"
        })
    };
    let (register_record, registered) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            worker(LIVE_WORKER_REF, "broca-live"),
        )
        .await;
    assert_eq!(registered["result"]["registered_by"], "orchestrator");
    assert!(registered["result"].get("runner").is_none());
    published_file(
        "agent-sessions-v1",
        "register-session-runner.json",
        vec![register_record],
    );
    let (_, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            worker(ENDED_WORKER_REF, "broca-ended"),
        )
        .await;
    assert!(reply.get("result").is_some(), "{reply}");
    fixture.seed_binding(
        &json!({
            "agent_id":SESSION_AGENT,
            "ref_kind":"pi-session",
            "ref":NO_RUNNER_REF,
            "harness":"pi",
            "session_id":"pi-session-001",
            "project_root":"/workspace/session-vectors"
        }),
        None,
    );

    let mut end_records = Vec::new();
    for (params, expected) in [
        (
            json!({"harness":"broca","session":"broca-ended","runner":"broca"}),
            json!({"result":{"found":true,"ended_at_ms":700}}),
        ),
        (
            json!({"harness":"broca","session":"broca-ended","runner":"broca"}),
            json!({"result":{"found":true,"ended_at_ms":700}}),
        ),
        (
            json!({"harness":"broca","session":"never-registered"}),
            json!({"result":{"found":false}}),
        ),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.end_session",
                params,
            )
            .await;
        assert_eq!(reply, expected);
        end_records.push(record);
    }
    let (mismatch, mismatch_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness":"broca","session":"broca-live","runner":"thalamus-harness"}),
        )
        .await;
    assert_eq!(mismatch_reply["code"], "runner_mismatch");
    end_records.push(mismatch);
    published_file("agent-sessions-v1", "end-session.json", end_records);

    // The live worker's network: `yes`, the same value again (nothing
    // written, the first entry's time), then `no` once the clock moved on.
    let network = |session: &str, network: &str| json!({"harness":"broca","session":session,"network":network});
    let mut network_records = Vec::new();
    for (params, expected) in [
        (
            network("broca-live", "yes"),
            json!({"result":{"network":"yes","since_ms":700}}),
        ),
        (
            network("broca-live", "yes"),
            json!({"result":{"network":"yes","since_ms":700}}),
        ),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.set_session_network",
                params,
            )
            .await;
        assert_eq!(reply, expected);
        network_records.push(record);
    }
    fixture.handler.clock = || 710;
    let (record, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.set_session_network",
            network("broca-live", "no"),
        )
        .await;
    assert_eq!(reply, json!({"result":{"network":"no","since_ms":710}}));
    network_records.push(record);

    // The reconciled bucket contains only the live worker.
    {
        let mut state = fixture.handler.liveness.lock().unwrap();
        state
            .bus
            .apply(crate::liveness_bus::tests::put(
                "broca.broca-live",
                "broca",
                "broca-live",
                "active",
            ))
            .unwrap();
        crate::liveness_bus::tests::reconcile(&mut state);
    }
    let (first_page, first) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.sessions",
            json!({"agent_id":SESSION_AGENT,"limit":2}),
        )
        .await;
    let liveness = |page: &Value| {
        page["result"]["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (row["ref"].clone(), row["liveness"].clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        liveness(&first),
        [
            (json!(LIVE_WORKER_REF), json!("active")),
            (json!(ENDED_WORKER_REF), json!("gone"))
        ]
    );
    let cursor = first["result"]["next_cursor"].clone();
    assert!(cursor.is_string());
    let (second_page, second) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.sessions",
            json!({"agent_id":SESSION_AGENT,"cursor":cursor,"limit":2}),
        )
        .await;
    assert_eq!(liveness(&second), [(json!(NO_RUNNER_REF), json!("gone"))]);
    assert!(second["result"]["sessions"][0]["runner"].is_null());
    assert!(second["result"]["next_cursor"].is_null());
    published_file(
        "agent-sessions-v1",
        "sessions.json",
        vec![first_page, second_page],
    );

    // A runner's session id resolves to its binding; an unknown pair, and a
    // session registered without a runner, are `not_found` like
    // `agent.for_session`'s miss.
    let mut runner_records = Vec::new();
    for (params, found) in [
        (json!({"runner":"broca","session":"broca-live"}), true),
        (json!({"runner":"broca","session":"broca-ended"}), true),
        (
            json!({"runner":"broca","session":"never-registered"}),
            false,
        ),
        (json!({"runner":"broca","session":"pi-session-001"}), false),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "agent.session_for_runner",
                params,
            )
            .await;
        if found {
            assert_eq!(reply["result"]["harness"], "broca");
        } else {
            assert_eq!(reply["code"], "not_found");
            assert!(reply["detail"].is_null());
        }
        runner_records.push(record);
    }
    assert_eq!(
        runner_records.len(),
        4,
        "live, ended, unknown and runner-less lookups"
    );
    published_file(
        "agent-sessions-v1",
        "session-for-runner.json",
        runner_records,
    );

    let mut open_records = Vec::new();
    let mut cursor = Value::Null;
    loop {
        let mut request = json!({"agent_id":SESSION_AGENT,"open":true,"limit":1});
        if !cursor.is_null() {
            request["cursor"] = cursor;
        }
        let (record, reply) = fixture
            .record(SESSION_READER, READER_MODULE, "agent.sessions", request)
            .await;
        assert!(reply["result"]["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["ended_at_ms"].is_null()));
        cursor = reply["result"]["next_cursor"].clone();
        open_records.push(record);
        if cursor.is_null() {
            break;
        }
    }
    published_file("agent-sessions-v1", "sessions-open.json", open_records);

    fixture
        .handler
        .with_store(|store| {
            store.apply_entry("fixture.remote_finished", "{}", "fixture", None, |tx| {
                tx.execute(
                    "UPDATE session_binding SET held_on='source-machine' WHERE ref=?1",
                    [ENDED_WORKER_REF],
                )?;
                Ok(())
            })
        })
        .unwrap();
    let (listed, reply) = fixture
        .record(
            SESSION_READER,
            READER_MODULE,
            "agent.sessions",
            json!({"agent_id":SESSION_AGENT}),
        )
        .await;
    assert_eq!(reply["result"]["sessions"][1]["heldOn"], "source-machine");
    let (refused, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            worker(ENDED_WORKER_REF, "broca-ended"),
        )
        .await;
    assert_eq!(reply["code"], "session_on_other_machine");
    published_file(
        "agent-sessions-v1",
        "sessions-held-on.json",
        vec![listed, refused],
    );

    // Fill the ended worker's history to the cap through the handler, after
    // the reads above so they show it with no history. The next different
    // value is refused with nothing written.
    for entry in 0..entorhinal_core::NETWORK_HISTORY_MAX {
        let (_, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.set_session_network",
                network("broca-ended", if entry % 2 == 0 { "yes" } else { "no" }),
            )
            .await;
        assert!(reply.get("result").is_some(), "{reply}");
    }
    let (full, full_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.set_session_network",
            network("broca-ended", "yes"),
        )
        .await;
    assert_eq!(full_reply["code"], "network_history_full");
    network_records.push(full);
    let (unknown, unknown_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.set_session_network",
            network("never-registered", "no"),
        )
        .await;
    assert_eq!(unknown_reply["code"], "not_found");
    network_records.push(unknown);
    published_file(
        "agent-sessions-v1",
        "set-session-network.json",
        network_records,
    );
}

/// Served samples for `agent.end_session` with `if_runnerless`: ending a
/// runnerless row, the `runner_present` refusal on a row with a runner, the
/// contradictory-params refusal, the repeat and unknown answers with the
/// guard, and today's request without the guard.
#[tokio::test]
async fn end_session_if_runnerless_records_match_published_file() {
    const GUARDED_LIVE_REF: &str = "55555555555555555555555555555555";
    const GUARDED_BARE_REF: &str = "66666666666666666666666666666666";
    let fixture = SessionFixture::new("served-session-if-runnerless").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(_) = imported else {
        panic!("if-runnerless import refused: {}", refusal(imported));
    };
    let (_, reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.register_session",
            json!({
                "agent_id": SESSION_AGENT,
                "ref_kind": "broca-session",
                "ref": GUARDED_LIVE_REF,
                "harness": "broca",
                "session_id": "guarded-live",
                "project_root": "/workspace/session-vectors",
                "runner": "broca"
            }),
        )
        .await;
    assert!(reply.get("result").is_some(), "{reply}");
    fixture.seed_binding(
        &json!({
            "agent_id": SESSION_AGENT,
            "ref_kind": "pi-session",
            "ref": GUARDED_BARE_REF,
            "harness": "pi",
            "session_id": "runnerless-1",
            "project_root": "/workspace/session-vectors"
        }),
        None,
    );

    let mut records = Vec::new();
    let (guarded, guarded_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness": "broca", "session": "guarded-live", "if_runnerless": true}),
        )
        .await;
    assert_eq!(guarded_reply["code"], "runner_present");
    assert_eq!(guarded_reply["detail"], json!({"runner": "broca"}));
    records.push(guarded);
    assert!(
        fixture
            .store()
            .session_binding_for_harness("broca", "guarded-live")
            .unwrap()
            .unwrap()
            .ended_at_ms
            .is_none(),
        "the runner_present refusal writes nothing"
    );

    let (contradictory, contradictory_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness": "broca", "session": "guarded-live", "runner": "broca", "if_runnerless": true}),
        )
        .await;
    assert_eq!(contradictory_reply["code"], "invalid_params");
    records.push(contradictory);
    assert!(
        fixture
            .store()
            .session_binding_for_harness("broca", "guarded-live")
            .unwrap()
            .unwrap()
            .ended_at_ms
            .is_none(),
        "the contradictory refusal writes nothing"
    );

    for params in [
        json!({"harness": "pi", "session": "runnerless-1", "if_runnerless": true}),
        json!({"harness": "pi", "session": "runnerless-1", "if_runnerless": true}),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.end_session",
                params,
            )
            .await;
        assert_eq!(
            reply,
            json!({"result": {"found": true, "ended_at_ms": 700}})
        );
        records.push(record);
    }
    let (unknown, unknown_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness": "pi", "session": "never-registered", "if_runnerless": true}),
        )
        .await;
    assert_eq!(unknown_reply, json!({"result": {"found": false}}));
    records.push(unknown);
    let (plain, plain_reply) = fixture
        .record(
            SESSION_REGISTRAR,
            WRITER_MODULE,
            "agent.end_session",
            json!({"harness": "broca", "session": "guarded-live"}),
        )
        .await;
    assert_eq!(
        plain_reply,
        json!({"result": {"found": true, "ended_at_ms": 700}})
    );
    records.push(plain);
    published_file(
        "agent-sessions-v1",
        "end-session-if-runnerless.json",
        records,
    );
}
#[tokio::test]
async fn session_for_harness_records_match_published_file() {
    let fixture = SessionFixture::new("served-session-for-harness").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let root = fixture.dir.join("project").to_string_lossy().into_owned();
    for (session_ref, harness, session, runner) in [
        (LIVE_WORKER_REF, "pi", "worker", Some("broca")),
        (NO_RUNNER_REF, "opencode", "head", None),
        (ENDED_WORKER_REF, "pi", "remote-ended", Some("broca")),
    ] {
        let params = json!({"agent_id":SESSION_AGENT,"ref_kind":"pi-session","ref":session_ref,
            "harness":harness,"session_id":session,"runner":runner,"project_root":root});
        if runner.is_none() {
            fixture.seed_binding(&params, None);
            continue;
        }
        let (_, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.register_session",
                params,
            )
            .await;
        assert!(reply.get("result").is_some(), "{reply}");
    }
    for network in ["yes", "no"] {
        let (_, reply) = fixture
            .record(
                SESSION_REGISTRAR,
                WRITER_MODULE,
                "agent.set_session_network",
                json!({"harness":"pi","session":"worker","network":network}),
            )
            .await;
        assert!(reply.get("result").is_some(), "{reply}");
    }
    fixture
        .store()
        .end_session("pi", "remote-ended", None, false, 710)
        .unwrap();
    fixture
        .store()
        .apply_entry("fixture.remote_finished", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE session_binding SET held_on='source-machine' WHERE ref=?1",
                [ENDED_WORKER_REF],
            )?;
            Ok(())
        })
        .unwrap();
    let mut records = Vec::new();
    for (params, expected_code) in [
        (json!({"harness":"pi","session":"worker"}), None),
        (json!({"harness":"opencode","session":"head"}), None),
        (json!({"harness":"pi","session":"remote-ended"}), None),
        (
            json!({"harness":"pi","session":"missing"}),
            Some("not_found"),
        ),
        (
            json!({"harness":"pi","session":"worker","session_id":"worker"}),
            Some("invalid_request"),
        ),
    ] {
        let (record, reply) = fixture
            .record(
                SESSION_READER,
                READER_MODULE,
                "agent.session_for_harness",
                params.clone(),
            )
            .await;
        if let Some(code) = expected_code {
            assert_eq!(reply["code"], code);
            assert!(reply["detail"].is_null());
        } else {
            assert_eq!(reply["result"]["project_root"], root);
            match params["session"].as_str().unwrap() {
                "worker" => {
                    assert_eq!(reply["result"]["runner"], "broca");
                    assert_eq!(reply["result"]["network"], "no");
                    assert_eq!(
                        reply["result"]["network_history"].as_array().unwrap().len(),
                        2
                    );
                    let (_, runner_reply) = fixture
                        .record(
                            SESSION_READER,
                            READER_MODULE,
                            "agent.session_for_runner",
                            json!({"runner":"broca","session":"worker"}),
                        )
                        .await;
                    assert_eq!(reply, runner_reply);
                }
                "head" => assert!(reply["result"]["runner"].is_null()),
                "remote-ended" => {
                    assert_eq!(reply["result"]["heldOn"], "source-machine");
                    assert_eq!(reply["result"]["ended_at_ms"], 710);
                }
                _ => unreachable!(),
            }
        }
        // Escape the native path before replacing it so Windows separators
        // and Unix paths produce the same published JSON bytes.
        records.push(record.replace(
            &json_string_contents(&root),
            &json_string_contents("/fixture/project"),
        ));
    }
    published_file("agent-sessions-v1", "session-for-harness.json", records);
}

/// The SHA-256 of each agent-sessions sample whose bytes must not change.
/// Core decodes these replies strictly, so later additions (the session
/// lifecycle, then network access) must not change a byte of them. The last
/// two were added with the lifecycle and pinned when network access was.
/// `session-for-ref.json` was re-pinned when `agent.session_for_ref` began
/// naming a recorded runner: it gained a record with a runner, and its
/// existing records kept their bytes.
/// `register-session.json` was re-pinned for the required runner, then for
/// the hub box ID in the `held_elsewhere` refusal, then for the guarded
/// registration's field in the list of known fields. All other replies kept
/// their bytes.
/// `where.json` was re-pinned when the legacy claim-cache records were removed.
/// Its unclaimed and unknown-agent records kept their bytes. The session
/// refusal samples were re-pinned when their messages started calling the
/// long-lived AI partner a Fonso instead of an agent.
const PINNED_SESSION_SAMPLES: [(&str, &str); 7] = [
    (
        "for-session.json",
        "5f55d58a876474bf99379ad5c7702347bd5a96b474e1796793b287251532ba5f",
    ),
    (
        "register-session.json",
        "ddefff82eec213c42ee0bc7c19c992f19f7ae7e579a8498bf084f062a3152e97",
    ),
    (
        "session-for-ref.json",
        "0518d6680019ab38216615a07f976512101625bcdd303f78140e0be35ce50859",
    ),
    (
        "where.json",
        "cb9931afebf82037605a860ec4133a67782b3a3ac61904469a3a0a97c03d10e4",
    ),
    (
        "where-sharing-off.json",
        "0b8fe82664439e2eb38e0816f900c08f7822bdfe29373a77579cfbbd080c6b63",
    ),
    (
        "end-session.json",
        "7d03afb09ac7a666435b4f0e6d4c47ee5a9219ad0d222c7e7ff7eccad830aff1",
    ),
    (
        "register-session-runner.json",
        "d339d3fb4f05b87b05a779be0a3898cc43f58a2f32ae45bfc7fa17216321745d",
    ),
];

/// The earlier samples keep their pinned bytes, and `SHA256SUMS` names every
/// JSON sample in the directory with its current hash.
#[test]
fn agent_session_samples_keep_their_pinned_bytes_and_checksums() {
    use sha2::{Digest, Sha256};
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-sessions-v1");
    let hash = |name: &str| {
        format!(
            "{:x}",
            Sha256::digest(std::fs::read(directory.join(name)).unwrap())
        )
    };
    for (name, pinned) in PINNED_SESSION_SAMPLES {
        assert_eq!(hash(name), pinned, "{name} changed");
    }
    let sums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").expect("a SHA256SUMS line");
        assert_eq!(hash(name), sum, "SHA256SUMS is stale for {name}");
        listed.push(name.to_owned());
    }
    let mut samples: Vec<String> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".json"))
        .collect();
    samples.sort();
    listed.sort();
    assert_eq!(listed, samples, "SHA256SUMS lists every sample");
}

#[tokio::test]
async fn avatar_read_matches_core_contract_v1_0() {
    let core: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/core-avatar-read-vectors-v1.0.json"
    ))
    .unwrap();
    assert_eq!(core["version"], "avatar-read-vectors-v1.0");
    let vectors = core["vectors"].as_array().unwrap();
    assert!(!vectors.is_empty());
    let mut ids = BTreeMap::new();
    let mut original_ids = BTreeMap::new();
    for vector in vectors {
        for id in vector["request"]["agentIds"].as_array().unwrap() {
            let id = id.as_str().unwrap();
            let mapped = map_core_agent_id(id);
            if let Some(previous) = original_ids.insert(mapped.clone(), id) {
                assert_eq!(
                    previous, id,
                    "core id mapping is not one-to-one: {previous} and {id} map to {mapped}"
                );
            }
            ids.insert(id, mapped);
        }
    }
    let mut avatars = BTreeMap::new();
    for vector in vectors {
        for avatar in vector["reply"]["avatars"].as_array().unwrap() {
            let id = avatar["agentId"].as_str().unwrap();
            assert!(
                ids.contains_key(id),
                "core vector {} has an unmapped reply agentId {id}",
                vector["name"]
            );
            if let Some(previous) = avatars.insert(id, avatar) {
                assert_eq!(previous, avatar, "conflicting core triples for {id}");
            }
        }
    }
    assert!(!avatars.is_empty());
    let fixture = Fixture::new("core-avatar-contract").await;
    let source = fixture.snapshot();
    for (index, (id, avatar)) in avatars.iter().enumerate() {
        seed_agent(
            &source,
            &ids[id],
            &format!("Avatar {index}"),
            Some(avatar),
            false,
            false,
        );
    }
    // The absent id represents a known row without an avatar, while the unknown
    // id remains unseeded. Both omissions must survive the mapped request.
    let absent = ids.get("agent-avatar-absent");
    if let Some(id) = absent {
        seed_agent(&source, id, "No avatar", None, false, false);
    }
    drop(source);
    let imported = fixture.import().await;
    let HandlerOutcome::Response(bytes) = imported else {
        panic!("mapped core-avatar import refused: {}", refusal(imported));
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agents_imported"],
        avatars.len() + usize::from(absent.is_some())
    );
    for vector in vectors {
        let mut request = vector["request"].clone();
        for id in request["agentIds"].as_array_mut().unwrap() {
            let mapped = ids.get(id.as_str().unwrap()).unwrap_or_else(|| {
                panic!(
                    "core vector {} uses an unmapped request id {id}",
                    vector["name"]
                )
            });
            *id = json!(mapped);
        }
        let mut actual = fixture.success(READER, "agent.avatar_read", request).await;
        // Core no longer serves agent identity, so its frozen fixture has no
        // fingerprint. Require that one extra member, then compare all legacy
        // members exactly after reversing the id mapping.
        for avatar in actual["avatars"].as_array_mut().unwrap() {
            let fingerprint = avatar.as_object_mut().unwrap().remove("fingerprint");
            assert!(
                fingerprint.as_ref().is_some_and(Value::is_string),
                "core vector {}: avatar entry must include a fingerprint string",
                vector["name"]
            );
            let mapped = avatar["agentId"].as_str().unwrap();
            let id = original_ids.get(mapped).unwrap_or_else(|| {
                panic!(
                    "core vector {} returned an unmapped agentId {mapped}",
                    vector["name"]
                )
            });
            avatar["agentId"] = json!(id);
        }
        assert_avatar_reply(&actual, &vector["reply"]);
    }
}

fn map_core_agent_id(id: &str) -> String {
    match id {
        "agent-avatar-absent" => "agent_fffffffffffffffe".into(),
        "agent-avatar-unknown" => "agent_ffffffffffffffff".into(),
        _ => {
            let number = id.strip_prefix("agent-avatar-").filter(|number| {
                !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
            }).unwrap_or_else(|| panic!("cannot map core agent id {id}: expected agent-avatar-NN, agent-avatar-absent, or agent-avatar-unknown"));
            let number: u64 = number.parse().unwrap_or_else(|error| {
                panic!("cannot map core agent id {id}: numeric suffix must fit u64 ({error})")
            });
            format!("agent_{number:016x}")
        }
    }
}

pub(super) struct Approve {
    pub(super) summaries: std::sync::Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl crate::agent_ops::OperatorConfirmer for Approve {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), crate::agent_ops::OperatorConfirmError> {
        self.summaries.lock().unwrap().push(summary.into());
        Ok(())
    }
}

#[tokio::test]
async fn served_changes_match_published_file() {
    let confirmer = std::sync::Arc::new(Approve {
        summaries: std::sync::Mutex::new(vec![]),
    });
    let fixture = Fixture::with_confirmer("served-changes", confirmer.clone()).await;
    fixture.handler.seed_project(json!({"projectId":"pj-vector-hiree-project","name":"Hiree project","roots":[],"workspaceId":"served-workspace"}), "direct").unwrap();
    fixture.handler.seed_project(json!({"projectId":"pj-vector-clear-project","name":"Clear project","roots":[],"workspaceId":"served-workspace"}), "direct").unwrap();
    let source = fixture.snapshot();
    seed_agent(&source, HEAD, "Off placement", None, false, true);
    seed_agent(&source, NO_AVATAR, "Stored workspace", None, false, false);
    seed_agent(&source, ASSISTANT, "Live hiree", None, false, false);
    source
        .execute(
            "UPDATE agent SET workspace_id='pj-vector-served-project' WHERE agent_id=?1",
            [HEAD],
        )
        .unwrap();
    source
        .execute(
            "UPDATE agent_name_claim SET namespace_key='pj-vector-served-project' WHERE agent_id=?1",
            [HEAD],
        )
        .unwrap();
    source
        .execute(
            "UPDATE agent SET role='head',project_id='pj-vector-clear-project',workspace_id='served-workspace' WHERE agent_id=?1",
            [NO_AVATAR],
        )
        .unwrap();
    source
        .execute(
            "UPDATE agent SET role='hiree',project_id='pj-vector-hiree-project' WHERE agent_id=?1",
            [ASSISTANT],
        )
        .unwrap();
    source.execute("UPDATE agent_name_claim SET namespace_kind='workspace',namespace_key='served-workspace' WHERE agent_id IN (?1,?2)", params![NO_AVATAR,ASSISTANT]).unwrap();
    // Every agent create and tag change refuses an empty tag, and core's
    // readers reject one too, so these published entries carry real tags.
    for (id, tag) in [
        (HEAD, "Head whose name sits off its project's placement"),
        (NO_AVATAR, "Head that still stores its workspace"),
        (ASSISTANT, "Hiree carried with its project"),
    ] {
        source
            .execute(
                "UPDATE agent SET tag=?2 WHERE agent_id=?1",
                params![id, tag],
            )
            .unwrap();
    }
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let cursor = fixture
        .success(
            READER,
            "agent.changes",
            json!({"incarnation":INCARNATION,"cursor":0,"wait":false}),
        )
        .await["cursor"]
        .as_i64()
        .unwrap();
    let preview = fixture
        .success(READER, "agent.preview_repair_workspaces", json!({}))
        .await;
    assert!(preview["refusal"].is_null());
    assert_eq!(preview["changes"].as_array().unwrap().len(), 2);
    let repaired_bytes = match fixture
        .outcome(
            DIRECT,
            "agent.repair_workspaces",
            json!({"request_key":"served-repair"}),
        )
        .await
    {
        HandlerOutcome::Response(bytes) => bytes,
        outcome => panic!("repair refused: {}", refusal(outcome)),
    };
    let repaired = serde_json::from_slice::<Value>(&repaired_bytes).unwrap()["result"].clone();
    assert_eq!(repaired["cleared"], 2);
    assert_eq!(repaired["moved"], 1);
    let generation = fixture
        .handler
        .with_store(RegistryStore::generation)
        .unwrap();
    match fixture
        .outcome(
            DIRECT,
            "agent.repair_workspaces",
            json!({"request_key":"served-repair"}),
        )
        .await
    {
        HandlerOutcome::Response(bytes) => assert_eq!(bytes, repaired_bytes),
        _ => panic!("cached correction must succeed"),
    }
    assert_eq!(
        fixture
            .handler
            .with_store(RegistryStore::generation)
            .unwrap(),
        generation
    );
    assert_eq!(confirmer.summaries.lock().unwrap().len(), 1);
    let executive = refusal(
        fixture
            .outcome(
                CORE,
                "agent.repair_workspaces",
                json!({"request_key":"served-repair"}),
            )
            .await,
    );
    assert_eq!(executive["code"], "direct_caller_required");
    fixture.success(DIRECT, "assign_workspace", json!({"projectId":"pj-vector-hiree-project","workspaceId":"destination","requestKey":"served-carry"})).await;
    let (record, reply) = fixture
        .record(
            "agent.changes",
            json!({"incarnation":INCARNATION,"cursor":cursor,"wait":false}),
        )
        .await;
    let entries = reply["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    assert!(entries
        .iter()
        .all(|e| e["op"] == "agent.set_namespace" && e["row"]["workspace_id"].is_null()));
    assert_eq!(entries[0]["claims"].as_array().unwrap().len(), 2);
    assert!(entries[1]["claims"].as_array().unwrap().is_empty());
    assert_eq!(entries[2]["claims"].as_array().unwrap().len(), 2);
    assert_eq!(
        *confirmer.summaries.lock().unwrap(),
        vec![
            "repair Fonso workspaces: clear 2 stored workspaces, move 1 name claims",
            "move \"pj-vector-hiree-project\" to \"destination\": \"Live hiree\""
        ]
    );
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-identity-changes-v1/agent-changes.json");
    let served = normalize_fixture_ids(format!("[\n{record}\n]\n"));
    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1") {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &served).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            served,
            "agent.changes differs from the real handler reply"
        );
    }
    let store = fixture.handler.with_store(|s| Ok(s.clone())).unwrap();
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
}

#[tokio::test]
async fn repair_preview_is_open_and_cutover_refusal_precedes_confirmation() {
    let confirmer = std::sync::Arc::new(Approve {
        summaries: std::sync::Mutex::new(vec![]),
    });
    let fixture = Fixture::with_confirmer("repair-before-cutover", confirmer.clone()).await;
    for route in [DIRECT, CORE, READER, (999, 1)] {
        let preview = fixture
            .success(route, "agent.preview_repair_workspaces", json!({}))
            .await;
        assert_eq!(preview["refusal"]["code"], "authority_not_cut_over");
    }
    let before = fixture
        .handler
        .with_store(RegistryStore::generation)
        .unwrap();
    let outcome = refusal(
        fixture
            .outcome(
                DIRECT,
                "agent.repair_workspaces",
                json!({"request_key":"before"}),
            )
            .await,
    );
    assert_eq!(outcome["code"], "authority_not_cut_over");
    let outcome = refusal(
        fixture
            .outcome(CORE, "agent.repair_workspaces", Value::Null)
            .await,
    );
    assert_eq!(outcome["code"], "direct_caller_required");
    assert!(confirmer.summaries.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .handler
            .with_store(RegistryStore::generation)
            .unwrap(),
        before
    );
}

#[path = "catalog_pack_vectors.rs"]
mod packs;

#[tokio::test]
async fn catalog_install_generation_status_and_blob_samples() {
    use entorhinal_core::catalog_agent::{CatalogPin, PreparedPackage, PreparedPlan};
    use entorhinal_core::catalog_install_target::InstallGenerationGraph;
    use entorhinal_core::catalog_trust::{CatalogStatus, TrustWrite};
    let mut f = Fixture::new("catalog-generation-vectors").await;
    let source = f.snapshot();
    seed_agent(&source, ASSISTANT, "Catalog assistant", None, false, false);
    drop(source);
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    let pin = CatalogPin {
        name: "@example/hello-skill".into(),
        version: "1.0.0".into(),
        kind: entorhinal_catalog::Kind::Skill,
        role: None,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: "11".repeat(32),
                archive_sha256: "22".repeat(32),
                publisher_fingerprint: "33".repeat(32),
            },
        ),
        root: true,
        range: Some("^1.0.0".into()),
    };
    let trust_vectors = crate::catalog_trust::tests::vectors("statements");
    let publisher_key = &trust_vectors["keys"]["cortexkit_publish"][0];
    let test_root = trust_vectors["keys"]["root"]["public_key_hex"]
        .as_str()
        .unwrap();
    let certificate = &trust_vectors["ck-key-cert/v1"]["cases"][0]["served"];
    let certificate_text = entorhinal_catalog::jcs::to_string(&certificate["statement"]).unwrap();
    let certified = entorhinal_catalog::statements::verify_key_cert(
        &certificate_text,
        certificate["signature"].as_str().unwrap(),
        test_root,
    )
    .unwrap();
    assert_eq!(certified.public_key, publisher_key["public_key_hex"]);
    let first_party_pin = CatalogPin {
        name: "@cortexkit/hello-skill".into(),
        version: "1.0.0".into(),
        kind: entorhinal_catalog::Kind::Skill,
        role: None,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: "55".repeat(32),
                archive_sha256: "66".repeat(32),
                publisher_fingerprint: publisher_key["fingerprint"].as_str().unwrap().into(),
            },
        ),
        root: true,
        range: Some("^1.0.0".into()),
    };
    let prepared = PreparedPlan {
        packages: vec![
            PreparedPackage {
                pin: first_party_pin.clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: true,
            },
            PreparedPackage {
                pin: pin.clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: false,
            },
        ],
        moves: json!({}),
        connect_ref: None,
        persona_review: None,
        checks: vec![],
    };
    store
        .catalog_registry_add_test(
            "https://registry.example.invalid",
            &["@example".into()],
            false,
            "test-status-key",
            &"44".repeat(32),
            1,
        )
        .unwrap();
    crate::catalog_agent::tests::install_target::replace_pins(
        &store,
        vec![first_party_pin.clone(), pin.clone()],
        "generation-vector-target",
    );
    let selection = store.catalog_install_selection().unwrap();
    let mut prepared = prepared;
    for (package, locked) in prepared.packages.iter_mut().zip(&selection.closure) {
        package.pin = locked.clone();
    }
    f.handler.catalog_agent.consumers = crate::catalog_agent::tests::fixture_consumers(&store);
    let generation = |id: &str| {
        store
            .catalog_ready_install_generation(
                id,
                (
                    &selection.digest().unwrap(),
                    &selection.incarnation_digest(),
                    None,
                ),
                InstallGenerationGraph::default(),
                &prepared,
                [WRITER_MODULE.into()].into(),
                300,
            )
            .unwrap();
        make_install_generation_legacy(&store, id);
    };
    let status = |state: &str, seq: u64| {
        let canonical = json!({"name":pin.name,"version":pin.version,"state":state,"reason":"publisher security notice","archive_sha256":pin.source.catalog().unwrap().archive_sha256,"published_at":"2026-01-01T00:00:00Z","compromise_from":if state == "revoked" {json!("2026-01-01T00:00:00Z")} else {Value::Null}}).to_string();
        store
            .catalog_trust_transaction::<_, entorhinal_core::catalog::CatalogWriteError>(
                "@example",
                |r, _, _| {
                    Ok((
                        (),
                        TrustWrite {
                            statuses: vec![CatalogStatus {
                                name: pin.name.clone(),
                                version: pin.version.clone(),
                                registry_url: r.url.clone(),
                                sequence: seq,
                                changed_at: "2026-01-01T00:00:00Z".into(),
                                published_at: "2026-01-01T00:00:00Z".into(),
                                signer_index: 0,
                                canonical,
                                signature: "fixture".into(),
                                starter_proof: None,
                            }],
                            ..Default::default()
                        },
                    ))
                },
            )
            .unwrap();
    };
    let mut records = Vec::new();
    let mut status_records: Vec<String> = Vec::new();
    async fn record_install(
        f: &Fixture,
        records: &mut Vec<String>,
        status_records: &mut Vec<String>,
        case: &str,
        method: &str,
        params: Value,
    ) -> Value {
        let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let request_str = String::from_utf8(request.clone()).unwrap();
        let outcome = f.handler.handle_served_request(&request, CORE).await;
        // The install-target samples name the caller, and split handler
        // refusals into an `error` object instead of a `reply_bytes` string.
        let principal = reserved(WRITER_MODULE);
        match outcome {
            HandlerOutcome::Response(bytes) => {
                let reply = String::from_utf8(bytes).unwrap();
                let decoded: Value = serde_json::from_str(&reply).unwrap();
                records.push(format!(
                    "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
                    json!(case),
                    json!(&request_str),
                    json!("response"),
                    json!(&reply)
                ));
                let mut status =
                    json!({"case":case,"principal":principal,"request_bytes":request_str});
                status["outcome"] = json!("response");
                status["reply_bytes"] = json!(reply);
                status_records.push(format!("  {status}"));
                decoded
            }
            HandlerOutcome::Error { code, message } => {
                let reply = json!({"code":code,"message":message,"detail":Value::Null}).to_string();
                let decoded: Value = serde_json::from_str(&reply).unwrap();
                records.push(format!(
                    "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
                    json!(case),
                    json!(&request_str),
                    json!("error"),
                    json!(&reply)
                ));
                let mut status =
                    json!({"case":case,"principal":principal,"request_bytes":request_str});
                status["outcome"] = json!("error");
                status["error"] =
                    json!({"code":decoded["code"].clone(),"message":decoded["message"].clone()});
                status_records.push(format!("  {status}"));
                decoded
            }
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => {
                let reply = json!({"code":code,"message":message,"detail":detail}).to_string();
                let decoded: Value = serde_json::from_str(&reply).unwrap();
                records.push(format!(
                    "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
                    json!(case),
                    json!(&request_str),
                    json!("error"),
                    json!(&reply)
                ));
                let mut status =
                    json!({"case":case,"principal":principal,"request_bytes":request_str});
                status["outcome"] = json!("error");
                status["error"] = decoded.clone();
                status_records.push(format!("  {status}"));
                decoded
            }
            _ => panic!("unexpected outcome recording {case}"),
        }
    }
    async fn record_at(
        f: &Fixture,
        records: &mut Vec<String>,
        case: &str,
        method: &str,
        params: Value,
        route: RouteKey,
    ) -> Value {
        let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        let outcome = f.handler.handle_served_request(&request, route).await;
        let (kind, reply) = match outcome {
            HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
            other => ("error", refusal(other).to_string()),
        };
        let decoded: Value = serde_json::from_str(&reply).unwrap();
        records.push(format!(
            "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
            json!(case),
            json!(String::from_utf8(request).unwrap()),
            json!(kind),
            json!(reply)
        ));
        decoded
    }
    let blob_folder = f
        .handler
        .with_store(|store| Ok(store.store_folder().to_path_buf()))
        .unwrap();
    let blob_bytes = b"catalog package bytes";
    let blob_digest = crate::catalog_blob::BlobStore::new(&blob_folder)
        .unwrap()
        .publish(blob_bytes)
        .unwrap();
    f.handler.participant_discovery = std::sync::Arc::new(crate::fake_daemon::FakeDaemon::new(
        crate::fake_daemon::DaemonSnapshot::new(
            1,
            vec![],
            vec![
                json!({"module_id":READER_MODULE,"ready":true,"roles":[],"control_ops":[],"capabilities":{"provides":[crate::catalog_consumer::SKILL],"requires":[]}}),
            ],
        ),
    ));
    use base64::Engine;
    let first_chunk = record_at(
        &f,
        &mut records,
        "blob_first_chunk",
        "catalog.read_blob",
        json!({"sha256":blob_digest,"offset":0,"length":7}),
        READER,
    )
    .await;
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(first_chunk["result"]["bytes"].as_str().unwrap())
            .unwrap(),
        b"catalog"
    );
    // The middle chunk joins the first and final chunks without a gap, so a
    // consumer can assemble the whole blob from captured replies and check
    // its digest.
    let final_offset = blob_bytes.len() - 6;
    let middle_chunk = record_at(
        &f,
        &mut records,
        "blob_middle_chunk",
        "catalog.read_blob",
        json!({"sha256":blob_digest,"offset":7,"length":final_offset - 7}),
        READER,
    )
    .await;
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(middle_chunk["result"]["bytes"].as_str().unwrap())
            .unwrap(),
        &blob_bytes[7..final_offset]
    );
    let final_chunk = record_at(
        &f,
        &mut records,
        "blob_final_chunk",
        "catalog.read_blob",
        json!({"sha256":blob_digest,"offset":final_offset,"length":10}),
        READER,
    )
    .await;
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(final_chunk["result"]["bytes"].as_str().unwrap())
            .unwrap(),
        &blob_bytes[final_offset..]
    );
    let eof = record_at(
        &f,
        &mut records,
        "blob_eof_empty",
        "catalog.read_blob",
        json!({"sha256":blob_digest,"offset":blob_bytes.len(),"length":1}),
        READER,
    )
    .await;
    assert_eq!(eof["result"]["bytes"], "");
    let unknown = record_at(
        &f,
        &mut records,
        "blob_unknown",
        "catalog.read_blob",
        json!({"sha256":"ff".repeat(32),"offset":0,"length":1}),
        READER,
    )
    .await;
    assert_eq!(unknown["code"], "blob_unknown");
    let historical = include_str!("../../../test-vectors/catalog-generation-v1/records.json");
    let blob_samples: Vec<_> = historical
        .lines()
        .filter(|line| line.contains("\"case\":\"blob_"))
        .map(|line| line.trim_end_matches(','))
        .collect();
    assert_eq!(&records[..blob_samples.len()], blob_samples);
    generation("generation:available");
    let ready = record_install(
        &f,
        &mut records,
        &mut status_records,
        "ready",
        "catalog.install_generation",
        json!({}),
    )
    .await;
    assert_eq!(ready["result"]["ready"][0]["state"], "ready");
    let closure = ready["result"]["ready"][0]["closure"].as_array().unwrap();
    assert_eq!(
        closure[0]["publisher"]["fingerprint"],
        first_party_pin
            .source
            .catalog()
            .unwrap()
            .publisher_fingerprint
    );
    assert_eq!(closure[0]["publisher"]["scope"], "@cortexkit");
    assert_eq!(closure[0]["publisher"]["first_party"], true);
    assert_eq!(
        closure[1]["publisher"]["fingerprint"],
        pin.source.catalog().unwrap().publisher_fingerprint
    );
    assert_eq!(closure[1]["publisher"]["scope"], "@example");
    assert_eq!(closure[1]["publisher"]["first_party"], false);
    record_install(
        &f,
        &mut records,
        &mut status_records,
        "ack_success",
        "catalog.ack_activation",
        json!({"target":"install","generation":"generation:available"}),
    )
    .await;
    let active = record_install(
        &f,
        &mut records,
        &mut status_records,
        "active_available",
        "catalog.install_generation",
        json!({}),
    )
    .await;
    assert!(active["result"]["active"].get("pinned_status").is_none());
    status("withdrawn", 1);
    let withdrawn = record_install(
        &f,
        &mut records,
        &mut status_records,
        "active_withdrawn",
        "catalog.install_generation",
        json!({}),
    )
    .await;
    assert_eq!(withdrawn["result"]["active"]["state"], "active");
    assert_eq!(
        withdrawn["result"]["active"]["pinned_status"][0]["state"],
        "withdrawn"
    );
    generation("generation:blocked");
    status("revoked", 2);
    let degraded = record_install(
        &f,
        &mut records,
        &mut status_records,
        "degraded_and_ready_blocked",
        "catalog.install_generation",
        json!({}),
    )
    .await;
    assert_eq!(degraded["result"]["active"]["state"], "degraded");
    assert_eq!(
        degraded["result"]["active"]["error"]["code"],
        "pinned_revoked"
    );
    let refused = record_install(
        &f,
        &mut records,
        &mut status_records,
        "ack_blocked",
        "catalog.ack_activation",
        json!({"target":"install","generation":"generation:blocked"}),
    )
    .await;
    assert_eq!(refused["code"], "activation_blocked");
    assert_eq!(
        degraded["result"]["active"]["pinned_status"][0]["name"],
        pin.name
    );
    // Incarnations mint a fresh random entry id per run, like the other
    // install-target samples, so normalize them before comparing.
    for record in &mut status_records {
        for incarnation in selection.incarnations.values() {
            *record = record.replace(incarnation, &"41".repeat(16));
        }
    }
    published_file("catalog-install-target-v1", "status.json", status_records);
}

#[tokio::test]
async fn role_claims_v1_records_match_published_files() {
    let plexus = json!({"kind":"reserved","moduleId":"plexus"});
    let mut records = Vec::new();

    let f = RoleFixture::new();
    f.handler.catalog_sql.wait().await;
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    let recorded = "aa".repeat(16);
    let other = "bb".repeat(16);
    store.check_store_origin(Some(&recorded), 700).unwrap();
    store.check_store_origin(Some(&other), 700).unwrap();
    assert!(store.is_foreign());
    let unknown = f
        .record(
            &mut records,
            "never_read",
            "role.read",
            json!({"role":ROLE}),
            ROLE_PLEXUS,
            plexus.clone(),
        )
        .await;
    assert_eq!(unknown["result"]["known"], false);
    assert_eq!(unknown["result"]["held_elsewhere"], false);

    store.check_store_origin(Some(&recorded), 700).unwrap();
    let denied = f
        .record(
            &mut records,
            "take_reserved_plexus",
            "role.take",
            json!({
                "role":ROLE,
                "expected_epoch":0,
                "request_id":"22".repeat(16),
                "reason":"run coordinator"
            }),
            ROLE_PLEXUS,
            plexus,
        )
        .await;
    assert_eq!(denied["code"], "caller_forbidden");

    published_file("role-claims-v1", "records.json", records);
}

struct RoleNotice(tokio::sync::mpsc::UnboundedSender<Vec<u8>>);

#[async_trait::async_trait]
impl crate::watches::WatchTransport for RoleNotice {
    async fn emit(&self, body: Vec<u8>) -> Result<(), crate::HandlerError> {
        self.0.send(body).unwrap();
        Ok(())
    }

    async fn ended(&self) {
        std::future::pending().await
    }
}

#[tokio::test]
async fn role_claims_v1_local_lease_read_and_fence_match_published_file() {
    let mut f = RoleFixture::new();
    // Lease admission for `connector_home` requires an explicit `role-lease/v1`
    // declaration now that `plexus` has no built-in role.
    let daemon = crate::fake_daemon::FakeDaemon::new(crate::fake_daemon::DaemonSnapshot::new(
        1,
        vec![],
        vec![json!({
            "module_id": "plexus", "state": "running", "roles": [], "control_ops": [],
            "first_party": true,
            "role_declarations": {"role-lease/v1": {"roles": ["connector_home"]}},
        })],
    ));
    f.handler.participant_discovery = Arc::new(daemon.clone());
    f.handler.provider_resolver = Arc::new(daemon);
    f.handler.start_role_declarations();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !f.handler.role_leases.declarations_loaded() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let handler = &f.handler;
    handler.catalog_sql.wait().await;
    let role = "connector_home";
    let box_id = "cd".repeat(16);
    handler.health.origin.set_daemon(Some(box_id.clone()));
    let params = json!({"role":role});
    let admitted = handler
        .admit_role_lease_watch(params.clone(), ROLE_PLEXUS)
        .unwrap();
    let (send, mut recv) = tokio::sync::mpsc::unbounded_channel();
    let sink = RoleNotice(send);
    let watch = handler.serve_role_lease(&sink, admitted, ROLE_PLEXUS);
    tokio::pin!(watch);
    let notice: Value = tokio::select! {
        result = &mut watch => panic!("lease ended before first notice: {result:?}"),
        notice = tokio::time::timeout(std::time::Duration::from_secs(5), recv.recv()) => {
            serde_json::from_slice(&notice.unwrap().unwrap()).unwrap()
        }
    };
    assert_eq!(notice["holding"], true);
    assert_eq!(notice["gen"], 1);
    handler
        .ack_role_lease(json!({"role":role,"seq":notice["seq"]}), ROLE_PLEXUS)
        .unwrap();

    let plexus = json!({"kind":"reserved","moduleId":"plexus"});
    let node = handler
        .handle_served_request(br#"{"method":"node.self","params":{}}"#, ROLE_PLEXUS)
        .await;
    let HandlerOutcome::Response(node) = node else {
        panic!("expected node.self response, got {node:?}");
    };
    let node: Value = serde_json::from_slice(&node).unwrap();
    assert_eq!(node["result"]["box_id"], box_id);

    let mut records = Vec::new();
    for (state, name, epoch, holding) in [
        ("held", role, 1, true),
        ("released", role, 1, false),
        ("never_granted", ROLE, 0, false),
    ] {
        if state == "released" {
            let request = serde_json::to_vec(
                &json!({"method":"role.lease.release","params":{"role":role,"gen":1}}),
            )
            .unwrap();
            let (response, ended) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(
                        handler.handle_served_request(&request, ROLE_PLEXUS),
                        &mut watch
                    )
                })
                .await
                .unwrap();
            ended.unwrap();
            let HandlerOutcome::Response(body) = response else {
                panic!("expected lease release response, got {response:?}");
            };
            assert_eq!(body, br#"{"result":{"released":true}}"#);
        }

        let holder = (epoch > 0).then_some(&box_id);
        let read = f
            .record(
                &mut records,
                &format!("{state}_read"),
                "role.read",
                json!({"role":name}),
                ROLE_PLEXUS,
                plexus.clone(),
            )
            .await;
        assert_eq!(
            read["result"]["held_here"], holding,
            "role.read must reflect the live local lease"
        );
        assert_eq!(
            read["result"],
            json!({"role":name,"known":true,"held_here":holding,"held_elsewhere":false,
            "epoch":epoch,"holder":holder,"holder_name":null,"source":"local","stale":false})
        );
        let fence = f
            .record(
                &mut records,
                &format!("{state}_fence"),
                "role.fence",
                json!({"role":name}),
                ROLE_PLEXUS,
                plexus.clone(),
            )
            .await;
        assert_eq!(
            fence["result"],
            json!({"role":name,"subject":format!("role:{name}"),
            "version":epoch,"epoch":epoch,"held_here":holding,"holder":holder,"stale":false})
        );
    }
    published_file("role-claims-v1", "local-read-fence.json", records);
}

#[tokio::test]
async fn memory_context_v1_records_match_published_files() {
    let fixture = Fixture::with_historical_project(
        "served-memory-context",
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    )
    .await;
    let root = crate::tests::canonical_test_path(&fixture.dir).join("project");
    std::fs::create_dir_all(root.join(".git/worktrees/context")).unwrap();
    let worktree = crate::tests::canonical_test_path(&fixture.dir).join("worktree");
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::write(root.join(".git/worktrees/context/commondir"), "../..\n").unwrap();
    std::fs::write(
        worktree.join(".git"),
        format!(
            "gitdir: {}\n",
            root.join(".git/worktrees/context").display()
        ),
    )
    .unwrap();
    fixture.seed_historical_project(json!({"projectId":"served-project","name":"Served project","roots":[root],"workspaceId":"served-workspace","domain":"@example/software"}));
    // The historical fixture had a Git binding, but had not bound its plain folder.
    fixture
        .handler
        .with_store(|store| store.bind_unbound_roots("entorhinal"))
        .unwrap();
    let bare = crate::tests::canonical_test_path(&fixture.dir).join("bare");
    std::fs::create_dir_all(&bare).unwrap();
    fixture.seed_historical_project(
        json!({"projectId":"agentless","name":"Agentless","roots":[bare]}),
    );
    let missing = crate::tests::canonical_test_path(&fixture.dir).join("unregistered");
    std::fs::create_dir_all(&missing).unwrap();
    let mut records = Vec::new();
    for folder in [&root, &bare, &missing, &worktree] {
        let (record, reply) = fixture
            .record("context.project", json!({"folder":folder}))
            .await;
        assert!(reply["result"].get("document").is_none());
        if folder == &root || folder == &worktree {
            assert_eq!(reply["result"]["project_id"], "served-project");
            assert_eq!(reply["result"]["domain"], "@example/software");
        }
        if folder == &missing {
            assert_eq!(reply["result"]["project_id"], Value::Null);
            assert_eq!(reply["result"]["via"], "implicit");
            assert!(reply["result"].get("project_pack").is_none());
        }
        records.push(record);
    }
    // Map each folder to a fixed path, as the project-resolve samples do, so the
    // published bytes don't depend on this OS's path separator.
    let stable = [
        (root.clone(), "/fixture/project"),
        (bare.clone(), "/fixture/bare"),
        (missing.clone(), "/fixture/unregistered"),
        (worktree.clone(), "/fixture/worktree"),
    ];
    let records = records
        .into_iter()
        .map(|mut record| {
            for (actual, fixed) in &stable {
                record = record.replace(&json_string_contents(&actual.to_string_lossy()), fixed);
            }
            record
        })
        .collect();
    published_file("context-v1", "project.json", records);

    // Keep the session captures at their published journal generation.
    for (key, domain) in [
        ("clear-domain", json!(null)),
        ("restore-domain", json!("@example/software")),
    ] {
        fixture
            .success(
                DIRECT,
                "project.set_domain",
                json!({"project_id":"served-project","domain":domain,"request_key":key}),
            )
            .await;
    }
    let source = fixture.snapshot();
    seed_agent(&source, ASSISTANT, "Lin", None, false, false);
    seed_agent(&source, NO_AVATAR, "Sam", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture.handler.with_store(|s| Ok(s.clone())).unwrap();
    journal_legacy_pins(
        &store,
        ASSISTANT,
        &[entorhinal_core::catalog_agent::CatalogPin {
            name: "@example/memory".into(),
            version: "1.0.0".into(),
            kind: entorhinal_catalog::Kind::MemoryProfile,
            role: None,
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: "a".repeat(64),
                    archive_sha256: "b".repeat(64),
                    publisher_fingerprint: "c".repeat(64),
                },
            ),
            root: true,
            range: Some("^1.0.0".into()),
        }],
    );
    let (unchanged, _) = fixture
        .record("context.session", json!({"agent_id":NO_AVATAR}))
        .await;
    let historical = include_str!("../../../test-vectors/memory-context-v1/context-session.json");
    assert_eq!(
        unchanged,
        historical.lines().nth(2).unwrap().trim_end_matches(',')
    );
    let legacy = fixture
        .record("context.session", json!({"agent_id":ASSISTANT}))
        .await;
    assert_eq!(legacy.1["result"]["pins"], json!([]));
    rusqlite::Connection::open(fixture.dir.join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO catalog_status(name,version,sequence,changed_at,published_at,signer_index,canonical,signature) VALUES('@example/memory','1.0.0',2,'2026-10-02T00:00:00Z','2026-10-01T00:00:00Z',0,?1,'')",
            [json!({"name":"@example/memory","version":"1.0.0","state":"revoked","published_at":"2026-10-01T00:00:00Z"}).to_string()],
        )
        .unwrap();
    let (record, reply) = fixture
        .record("context.session", json!({"agent_id":ASSISTANT}))
        .await;
    assert_eq!(reply["result"]["pins"], json!([]));
    // The pinned and revoked assistant cases move to the fleet context samples.
    published_file(
        "context-v1",
        "ignored-agent-pins.json",
        vec![legacy.0, record],
    );
}

#[tokio::test]
async fn memory_pack_v1_records_match_published_files() {
    use entorhinal_catalog::{archive, record::MemoryRole, sha256_hex, Kind};
    use entorhinal_core::catalog_agent::CatalogPin;
    let fixture = Fixture::new("served-memory-pack").await;
    let root = crate::tests::canonical_test_path(&fixture.dir).join("project");
    std::fs::create_dir_all(&root).unwrap();
    fixture.handler.seed_project(
        json!({"projectId":"pj-vector-served-project","name":"Served project","roots":[root],"workspaceId":"served-workspace"}),
        "reserved:prefrontal",
    ).unwrap();
    let source = fixture.snapshot();
    seed_agent(&source, HEAD, "Mira", None, false, true);
    seed_agent(&source, ASSISTANT, "Lin", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture.handler.with_store(|s| Ok(s.clone())).unwrap();
    let head = json!({"agent_id":HEAD});
    let (record, reply) = fixture.record("context.session", head.clone()).await;
    assert_eq!(
        reply["result"]["project_pack"],
        json!({"project_id":"pj-vector-served-project","state":"unset"})
    );
    published_file("memory-pack-v1", "project-pack-unset.json", vec![record]);

    let manifest = json!({"schema":"ck-package/v1","kind":"memory-profile","name":"@example/project-memory","version":"1.0.0",
        "summary":"Project memory","license":"MIT","source":"https://example.invalid/memory","files":[],
        "requires":{"capabilities":[],"packages":{}},"body":{"role":"project"}}).to_string();
    let archive =
        archive::write(&[archive::Member::regular("ck.json", manifest.as_bytes())]).unwrap();
    let pack = json!({"name":"@example/project-memory","version":"1.0.0","manifest_sha256":sha256_hex(&manifest),
        "archive_sha256":sha256_hex(&archive),"publisher_fingerprint":"c".repeat(64)});
    store
        .with_principal("operator")
        .set_project_pack_for_test(json!({"op":"project_pack.set",
        "project_id":"pj-vector-served-project","pack":pack,"set_at_ms":700,"set_by":"operator"}))
        .unwrap();
    let (record, reply) = fixture.record("context.session", head.clone()).await;
    let mut context_pack = pack.clone();
    context_pack["publisher"] = json!({"scope":"@example"});
    assert_eq!(
        reply["result"]["project_pack"],
        json!({"project_id":"pj-vector-served-project","state":"set","pack":context_pack,"local":false,"status":null})
    );
    published_file(
        "memory-pack-v1",
        "project-pack-set-missing.json",
        vec![record],
    );

    let blobs = crate::catalog_blob::BlobStore::new(store.store_folder()).unwrap();
    assert_eq!(
        blobs.publish(manifest.as_bytes()).unwrap(),
        pack["manifest_sha256"]
    );
    assert_eq!(blobs.publish(&archive).unwrap(), pack["archive_sha256"]);
    let (record, reply) = fixture.record("context.session", head.clone()).await;
    assert_eq!(
        reply["result"]["project_pack"],
        json!({"project_id":"pj-vector-served-project","state":"set","pack":context_pack,"local":true,"status":null})
    );
    published_file(
        "memory-pack-v1",
        "project-pack-set-local.json",
        vec![record],
    );

    let pins: Vec<_> = [
        ("@example/head", Kind::Persona, None),
        (
            "@example/agent-memory",
            Kind::MemoryProfile,
            Some(MemoryRole::Agent),
        ),
    ]
    .into_iter()
    .map(|(name, kind, role)| CatalogPin {
        name: name.into(),
        version: "1.0.0".into(),
        kind,
        role,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: "a".repeat(64),
                archive_sha256: "b".repeat(64),
                publisher_fingerprint: "c".repeat(64),
            },
        ),
        root: kind == Kind::Persona,
        range: (kind == Kind::Persona).then(|| "^1".into()),
    })
    .collect();
    journal_legacy_pins(&store, HEAD, &pins);
    let (record, reply) = fixture.record("context.session", head.clone()).await;
    assert_eq!(reply["result"]["pins"], json!([]));
    assert_eq!(reply["result"]["project_pack"]["pack"], context_pack);
    // Replaces agent-part-via-persona.json, which read retired agent pins.
    let legacy = record;

    rusqlite::Connection::open(fixture.dir.join("store.db")).unwrap().execute(
        "INSERT INTO catalog_status(name,version,sequence,changed_at,published_at,signer_index,canonical,signature) VALUES(?1,'1.0.0',2,'2026-10-02T00:00:00Z','2026-10-01T00:00:00Z',0,?2,'')",
        [pack["name"].as_str().unwrap(), &json!({"name":pack["name"],"version":"1.0.0","state":"revoked","published_at":"2026-10-01T00:00:00Z"}).to_string()],
    ).unwrap();
    let (record, reply) = fixture.record("context.session", head).await;
    assert_eq!(
        reply["result"]["project_pack"]["status"],
        json!({"state":"revoked","blocked":true})
    );
    assert_eq!(reply["result"]["project_pack"]["local"], true);
    // Replaces project-pack-set-blocked.json without the old agent pins.
    published_file(
        "context-v1",
        "legacy-project-with-agent-pins.json",
        vec![legacy, record],
    );

    let (record, reply) = fixture
        .record("context.session", json!({"agent_id":ASSISTANT}))
        .await;
    assert!(reply["result"].get("project_pack").is_none());
    published_file("memory-pack-v1", "no-project.json", vec![record]);
}

mod memory_pack_v1_4;

#[path = "project_pack_tests.rs"]
pub(crate) mod project_pack_tests;

#[path = "catalog_install_target/remove_tests.rs"]
mod catalog_remove_tests;
#[path = "project_pack_defaults_tests.rs"]
mod project_pack_defaults_tests;

#[test]
fn memory_pack_v1_checksums_match_published_files() {
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/memory-pack-v1");
    let sums: String = [
        "agent-part-via-persona.json",
        "clear-pack-reply.json",
        "cutover.json",
        "no-project.json",
        "pack-change-preview-absent.json",
        "pack-change-preview-clear-old-module.json",
        "pack-change-preview-clear.json",
        "pack-change-preview-count.json",
        "pack-change-preview-refusal.json",
        "pack-change-preview-unknown-project.json",
        "project-pack-set-blocked.json",
        "project-pack-set-local.json",
        "project-pack-set-missing.json",
        "project-pack-unset.json",
        "project-pack-v1.4-certified.json",
        "project-pack-v1.4-third-party.json",
        "project-pack-v1.4-unresolved.json",
        "seed-packs-reply.json",
        "set-default-pack-already-set.json",
        "set-default-pack-no-default.json",
        "set-default-pack-no-domain.json",
        "set-default-pack-reply.json",
        "set-pack-blocked-version.json",
        "set-pack-not-project-pack.json",
        "set-pack-reply.json",
        "set-pack-unknown-project.json",
        "set-pack-untrusted-publisher.json",
    ]
    .into_iter()
    .map(|name| {
        format!(
            "{}  {name}\n",
            entorhinal_catalog::sha256_hex(std::fs::read(directory.join(name)).unwrap())
        )
    })
    .collect();
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[tokio::test]
async fn memory_context_v1_populated_records_match_published_file() {
    use entorhinal_core::remote_apply::{RemoteEntry, ENVELOPE_VERSION};
    const LOCAL_AUTHOR: &str = "11111111111111111111111111111111";
    const REMOTE_AUTHOR: &str = "22222222222222222222222222222222";

    let fixture = Fixture::new("served-memory-context-populated").await;
    let root = crate::tests::canonical_test_path(&fixture.dir).join("project");
    std::fs::create_dir_all(&root).unwrap();
    fixture.handler.seed_project(
            json!({"projectId":"pj-vector-served-project","name":"Served project","roots":[root],"workspaceId":"served-workspace"}),
            "reserved:prefrontal",
        ).unwrap();
    let source = fixture.snapshot();
    seed_agent(&source, ASSISTANT, "Mira", None, false, false);
    seed_agent(&source, RETIRED, "Oren", None, true, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture.handler.with_store(|s| Ok(s.clone())).unwrap();

    let db = rusqlite::Connection::open(fixture.dir.join("store.db")).unwrap();
    db.execute(
        "INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,activated_at_ms,install_pins) VALUES
         ('generation:context-active','install','active','[]','',700,700,?1),
         ('generation:context-ready','install','ready','[]','',700,NULL,?1)",
        [json!({"pins":[],"dependency_of":{},"requires":{}}).to_string()],
    ).unwrap();
    drop(db);

    store
        .apply_remote_entry(
            &RemoteEntry {
                position: store.identity_log_status().unwrap().last_applied_position + 1,
                entry_id: "context-member-name".into(),
                author: REMOTE_AUTHOR.into(),
                signer: "fixture".into(),
                key_id: "fixture".into(),
                envelope_version: ENVELOPE_VERSION,
                kind: "change".into(),
                entry: serde_json::to_vec(&json!({
                    "op":"member.set_name","author":REMOTE_AUTHOR,"display_name":"Juniper laptop"
                }))
                .unwrap(),
            },
            Some(LOCAL_AUTHOR),
        )
        .unwrap();
    const CUT_ID: &str = "cut-context-remote";
    store
        .insert_agent_move(&AgentMove {
            cut_id: CUT_ID.into(),
            agent_id: ASSISTANT.into(),
            side: MoveSide::Source,
            peer: REMOTE_AUTHOR.into(),
            step: MoveStep::Releasing,
            plan: json!({"_source":{}}),
            request_body: Some(json!({"agent_id":ASSISTANT,"to":"Juniper laptop"})),
            record_version: 0,
            claim_version: Some(2),
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 600,
            updated_at_ms: 650,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        })
        .unwrap();

    let (record, reply) = fixture
        .record("context.session", json!({"agent_id":ASSISTANT}))
        .await;
    assert_eq!(
        reply["result"]["catalog_generations"],
        json!([
            {"generation_id":"generation:context-active","state":"active"},
            {"generation_id":"generation:context-ready","state":"ready"}
        ]),
        "session includes active and ready generations"
    );
    assert_eq!(reply["result"]["where"]["status"], "unclaimed");
    assert_eq!(reply["result"]["where"]["epoch"], 0);
    assert_eq!(reply["result"]["where"]["holder"], Value::Null);
    assert_eq!(reply["result"]["where"]["moving"]["step"], "releasing");
    let mut records = vec![record];

    // Session reads check whereabouts before resolving identity, so a retired
    // agent produces a gone refusal, never a successful agent.gone object.
    let (record, reply) = fixture
        .record("context.session", json!({"agent_id":RETIRED}))
        .await;
    assert_eq!(reply["code"], "gone");
    assert_eq!(reply["detail"], json!({"reason":"deleted","at":10}));
    records.push(record);
    let records = records
        .into_iter()
        .map(|record| {
            record.replace(
                &json_string_contents(&root.to_string_lossy()),
                "/fixture/project",
            )
        })
        .collect();
    published_file(
        "memory-context-v1",
        "context-session-populated.json",
        records,
    );
}

struct CatalogConsumerVectorRoute {
    capability: &'static str,
    check_reply: Value,
    prefetch_reply: Value,
    calls: std::sync::Mutex<Vec<(String, Value)>>,
}

#[async_trait::async_trait]
impl LogTransport for CatalogConsumerVectorRoute {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        self.calls.lock().unwrap().push((method.into(), params));
        let result = match method {
            "catalog_consumer.check" => self.check_reply.clone(),
            "catalog_consumer.prefetch" => self.prefetch_reply.clone(),
            _ => return Err(TransportError::Unavailable),
        };
        Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}

struct CatalogConsumerVectorDiscovery {
    snapshot: crate::fake_daemon::DaemonSnapshot,
    routes: BTreeMap<String, Arc<CatalogConsumerVectorRoute>>,
}

#[async_trait::async_trait]
impl crate::catalog_consumer::ConsumerDiscovery for CatalogConsumerVectorDiscovery {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(
            self.snapshot.catalog.clone(),
        ))
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        self.routes
            .get(module)
            .cloned()
            .map(|route| route as Arc<dyn LogTransport>)
            .ok_or(TransportError::Unavailable)
    }
}

fn catalog_consumer_vector_discovery(check_reply: Value) -> CatalogConsumerVectorDiscovery {
    catalog_consumer_vector_discovery_with_prefetch(
        &[
            ("fake-flow-consumer", crate::catalog_consumer::FLOW),
            ("fake-skill-consumer", crate::catalog_consumer::SKILL),
        ],
        check_reply,
        json!({"ready":true}),
    )
}

fn catalog_consumer_vector_discovery_with_prefetch(
    consumers: &[(&str, &'static str)],
    check_reply: Value,
    prefetch_reply: Value,
) -> CatalogConsumerVectorDiscovery {
    let routes = consumers
        .iter()
        .map(|(module, capability)| {
            (
                (*module).to_owned(),
                Arc::new(CatalogConsumerVectorRoute {
                    capability,
                    check_reply: check_reply.clone(),
                    prefetch_reply: prefetch_reply.clone(),
                    calls: std::sync::Mutex::new(Vec::new()),
                }),
            )
        })
        .collect();
    let snapshot = crate::fake_daemon::DaemonSnapshot::new(
        1,
        consumers
            .iter()
            .map(|(module, _)| {
                json!({"module_id":module,"enabled":true,"state":"running","live":true,"health":"ok"})
            })
            .collect(),
        consumers
            .iter()
            .map(|(module, capability)| {
                json!({"module_id":module,"ready":true,"roles":[crate::catalog_agent::tests::consumer_role()],"control_ops":[],"capabilities":{"provides":[capability],"requires":[]}})
            })
            .collect(),
    );
    CatalogConsumerVectorDiscovery { snapshot, routes }
}

#[tokio::test]
async fn catalog_consumer_v1_memory_dependencies_match_published_files() {
    use crate::catalog_consumer;
    use entorhinal_catalog::{record::MemoryRole, Kind};
    use entorhinal_core::catalog_agent::{CatalogPin, PreparedPackage};

    let packages = [
        (
            "@example/project-memory",
            MemoryRole::Project,
            true,
            ["11", "22", "33"],
        ),
        (
            "@example/base-memory",
            MemoryRole::Base,
            false,
            ["44", "55", "33"],
        ),
    ]
    .map(
        |(name, role, root, [manifest, archive, publisher])| PreparedPackage {
            pin: CatalogPin {
                name: name.into(),
                version: "1.0.0".into(),
                kind: Kind::MemoryProfile,
                role: Some(role),
                source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                    entorhinal_core::catalog_pin_source::CatalogDigests {
                        manifest_sha256: manifest.repeat(32),
                        archive_sha256: archive.repeat(32),
                        publisher_fingerprint: publisher.repeat(32),
                    },
                ),
                root,
                range: root.then(|| "^1.0.0".into()),
            },
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        },
    );
    let accepted = json!({"ok":true,"card_section":"Review the project memory pack and its base."});
    let discovery = catalog_consumer_vector_discovery_with_prefetch(
        &[("fake-memory-consumer", catalog_consumer::MEMORY_PROFILE)],
        accepted.clone(),
        json!({"ready":true}),
    );
    let consumers = catalog_consumer::discover(&discovery, &packages)
        .await
        .unwrap();
    let checks = catalog_consumer::check(
        &consumers,
        "plan:catalog-consumer-v1-memory",
        None,
        &packages,
    )
    .await
    .unwrap();
    catalog_consumer::prefetch(
        &discovery,
        "generation:catalog-consumer-v1-memory",
        None,
        &packages,
        &checks,
        tokio::time::Instant::now() + std::time::Duration::from_secs(20),
    )
    .await
    .unwrap();
    for (name, method, reply) in [
        (
            "check-memory-dependency.json",
            "catalog_consumer.check",
            accepted,
        ),
        (
            "prefetch-memory-dependency.json",
            "catalog_consumer.prefetch",
            json!({"ready":true}),
        ),
    ] {
        let requests = catalog_consumer_vector_requests(&discovery, method);
        assert_eq!(requests.len(), 1);
        let received = requests[0]["params"]["packages"].as_array().unwrap();
        assert_eq!(received.len(), 2);
        assert_eq!(received[0]["name"], "@example/project-memory");
        assert_eq!(received[0]["root"], true);
        assert_eq!(received[1]["name"], "@example/base-memory");
        assert_eq!(received[1]["kind"], "memory-profile");
        assert_eq!(received[1]["role"], "base");
        assert_eq!(received[1]["root"], false);
        publish_catalog_consumer_vector(name, json!({"accepted_reply":reply,"requests":requests}));
    }
}

fn catalog_consumer_vector_requests(
    discovery: &CatalogConsumerVectorDiscovery,
    method: &str,
) -> Vec<Value> {
    let mut requests = Vec::new();
    for (module, route) in &discovery.routes {
        for (called_method, params) in route.calls.lock().unwrap().iter() {
            if called_method == method {
                requests.push(json!({
                    "consumer_module":module,
                    "declared_capability":route.capability,
                    "method":called_method,
                    "params":params
                }));
            }
        }
    }
    requests
}

fn publish_catalog_consumer_vector(name: &str, record: Value) {
    let record = serde_json::to_string_pretty(&record).unwrap();
    published_file("catalog-consumer-v1", name, vec![record]);
}

#[tokio::test]
async fn catalog_consumer_v1_requests_match_published_files() {
    use entorhinal_core::catalog_agent::{CatalogPin, PreparedPackage};

    let packages = vec![
        PreparedPackage {
            pin: CatalogPin {
                name: "@example/vector-skill".into(),
                version: "1.0.0".into(),
                kind: entorhinal_catalog::Kind::Skill,
                role: None,
                source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                    entorhinal_core::catalog_pin_source::CatalogDigests {
                        manifest_sha256: "11".repeat(32),
                        archive_sha256: "22".repeat(32),
                        publisher_fingerprint: "33".repeat(32),
                    },
                ),
                root: true,
                range: Some("^1.0.0".into()),
            },
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        },
        PreparedPackage {
            pin: CatalogPin {
                name: "@example/vector-flow".into(),
                version: "2.0.0".into(),
                kind: entorhinal_catalog::Kind::Flow,
                role: None,
                source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                    entorhinal_core::catalog_pin_source::CatalogDigests {
                        manifest_sha256: "44".repeat(32),
                        archive_sha256: "55".repeat(32),
                        publisher_fingerprint: "66".repeat(32),
                    },
                ),
                root: true,
                range: Some("^2.0.0".into()),
            },
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        },
    ];
    let accepted_reply = json!({
        "ok":true,
        "card_section":"Sample catalog consumer review."
    });
    let refusal_reply = json!({
        "ok":false,
        "refusals":[{"package":"@example/vector-skill","reason":"sample refusal"}]
    });
    let discovery = catalog_consumer_vector_discovery(accepted_reply.clone());
    let consumers = crate::catalog_consumer::discover(&discovery, &packages)
        .await
        .unwrap();
    let checks = crate::catalog_consumer::check(
        &consumers,
        "plan:catalog-consumer-v1-fake",
        None,
        &packages,
    )
    .await
    .unwrap();
    let check_requests = catalog_consumer_vector_requests(&discovery, "catalog_consumer.check");

    // Each route must receive one package, and its kind must match its capability.
    assert_eq!(check_requests.len(), 2);
    for request in &check_requests {
        let expected_kind = match request["declared_capability"].as_str().unwrap() {
            crate::catalog_consumer::SKILL => "skill",
            crate::catalog_consumer::FLOW => "flow",
            other => panic!("unexpected consumer capability {other}"),
        };
        let received = request["params"]["packages"].as_array().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0]["kind"], expected_kind);
    }

    let refusal_discovery = catalog_consumer_vector_discovery(refusal_reply.clone());
    let refusal_consumers = crate::catalog_consumer::discover(&refusal_discovery, &packages)
        .await
        .unwrap();
    let refusal = crate::catalog_consumer::check(
        &refusal_consumers,
        "plan:catalog-consumer-v1-fake",
        None,
        &packages,
    )
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "consumer_refused");
    assert_eq!(
        refusal.detail.unwrap()["refusals"],
        refusal_reply["refusals"]
    );

    let prefetch_reply = json!({"ready":true});
    crate::catalog_consumer::prefetch(
        &discovery,
        "generation:catalog-consumer-v1-fake",
        None,
        &packages,
        &checks,
        tokio::time::Instant::now() + std::time::Duration::from_secs(20),
    )
    .await
    .unwrap();
    let prefetch_requests =
        catalog_consumer_vector_requests(&discovery, "catalog_consumer.prefetch");
    assert_eq!(prefetch_requests.len(), 2);
    for request in &prefetch_requests {
        let expected_kind = match request["declared_capability"].as_str().unwrap() {
            crate::catalog_consumer::SKILL => "skill",
            crate::catalog_consumer::FLOW => "flow",
            other => panic!("unexpected consumer capability {other}"),
        };
        let received = request["params"]["packages"].as_array().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0]["kind"], expected_kind);
    }

    publish_catalog_consumer_vector(
        "check.json",
        json!({
            "accepted_reply":accepted_reply,
            "refusal_reply":refusal_reply,
            "requests":check_requests
        }),
    );
    publish_catalog_consumer_vector(
        "prefetch.json",
        json!({
            "accepted_reply":prefetch_reply,
            "requests":prefetch_requests
        }),
    );

    let refusal_prefetch_reply = json!({
        "ready":false,
        "refusals":[{"package":"@example/vector-flow","reason":"sample prefetch refusal"}]
    });
    let refusal_prefetch_discovery = catalog_consumer_vector_discovery_with_prefetch(
        &[
            ("fake-flow-consumer", crate::catalog_consumer::FLOW),
            ("fake-skill-consumer", crate::catalog_consumer::SKILL),
        ],
        accepted_reply.clone(),
        refusal_prefetch_reply.clone(),
    );
    let refusal_prefetch_consumers =
        crate::catalog_consumer::discover(&refusal_prefetch_discovery, &packages)
            .await
            .unwrap();
    let refusal_prefetch_checks = crate::catalog_consumer::check(
        &refusal_prefetch_consumers,
        "plan:catalog-consumer-v1-fake",
        None,
        &packages,
    )
    .await
    .unwrap();
    let prefetch_refusal = crate::catalog_consumer::prefetch(
        &refusal_prefetch_discovery,
        "generation:catalog-consumer-v1-fake",
        None,
        &packages,
        &refusal_prefetch_checks,
        tokio::time::Instant::now() + std::time::Duration::from_secs(20),
    )
    .await
    .unwrap_err();
    assert_eq!(prefetch_refusal.code, "consumer_refused");
    let prefetch_refusal_detail = prefetch_refusal.detail.clone().unwrap();
    assert_eq!(prefetch_refusal_detail["module_id"], "fake-flow-consumer");
    assert_eq!(
        prefetch_refusal_detail["refusals"],
        refusal_prefetch_reply["refusals"]
    );
    let prefetch_refusal_requests =
        catalog_consumer_vector_requests(&refusal_prefetch_discovery, "catalog_consumer.prefetch");
    // Prefetch stops at the first refusal, so only the refusing consumer's
    // request is recorded.
    assert_eq!(prefetch_refusal_requests.len(), 1);
    publish_catalog_consumer_vector(
        "prefetch-refused.json",
        json!({
            "refusal_reply":refusal_prefetch_reply,
            "refusal":{
                "code":prefetch_refusal.code,
                "message":prefetch_refusal.message,
                "detail":prefetch_refusal_detail,
            },
            "requests":prefetch_refusal_requests
        }),
    );

    let agent = Some("agent_0000000000000002");
    let discovery = catalog_consumer_vector_discovery(accepted_reply.clone());
    let consumers = crate::catalog_consumer::discover(&discovery, &packages)
        .await
        .unwrap();
    let checks = crate::catalog_consumer::check(
        &consumers,
        "plan:catalog-consumer-v1-fake",
        agent,
        &packages,
    )
    .await
    .unwrap();
    crate::catalog_consumer::prefetch(
        &discovery,
        "generation:catalog-consumer-v1-fake",
        agent,
        &packages,
        &checks,
        tokio::time::Instant::now() + std::time::Duration::from_secs(20),
    )
    .await
    .unwrap();
    for (name, method, reply) in [
        ("check-agent.json", "catalog_consumer.check", accepted_reply),
        (
            "prefetch-agent.json",
            "catalog_consumer.prefetch",
            prefetch_reply,
        ),
    ] {
        let requests = catalog_consumer_vector_requests(&discovery, method);
        assert_eq!(requests.len(), 2);
        assert!(requests
            .iter()
            .all(|request| request["params"]["agent_id"].as_str() == agent));
        publish_catalog_consumer_vector(name, json!({"accepted_reply":reply,"requests":requests}));
    }
}

#[tokio::test]
async fn served_vectors_placement_facts_v1() {
    let f = Fixture::empty(
        "placement-vectors",
        Arc::new(Approve {
            summaries: std::sync::Mutex::new(vec![]),
        }),
    );
    f.settle_startup_jobs().await;
    let mut records = vec![f.record("placement.read", json!({})).await.0];
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    store
        .with_principal("test")
        .register_at(
            entorhinal_core::RegisterRequest {
                project_id: Some("pj-vector-served-project".into()),
                name: "Served project".into(),
                workspace_id: Some("served-workspace".into()),
                ..Default::default()
            },
            700,
        )
        .unwrap();
    store
        .with_principal("test")
        .register_at(
            entorhinal_core::RegisterRequest {
                project_id: Some("pj-vector-second-project".into()),
                name: "Second".into(),
                ..Default::default()
            },
            701,
        )
        .unwrap();
    store
        .apply_entry("identity_log.enable", "{}", "operator", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                [],
            )?;
            tx.execute(
                "INSERT INTO self_identity VALUES(1,?1,1)",
                ["ab".repeat(16)],
            )?;
            Ok(())
        })
        .unwrap();
    let commit = |id: &str, op: &dyn Fn() -> Result<Vec<u8>, entorhinal_core::RegistryError>| {
        let head = store.identity_log_status().unwrap().last_applied_position;
        let captured = Arc::new(std::sync::Mutex::new(None));
        let slot = captured.clone();
        let result = store.preview_hub_write(
            id.into(),
            move |entry, _| {
                *slot.lock().unwrap() = Some(entry);
            },
            op,
        );
        if let Some(entry) = captured.lock().unwrap().take() {
            assert!(result
                .unwrap_err()
                .to_string()
                .starts_with("hub_write_preview"));
            let entry = entorhinal_core::remote_apply::RemoteEntry {
                position: head + 1,
                entry_id: id.into(),
                author: "ab".repeat(16),
                signer: "test".into(),
                key_id: "test".into(),
                envelope_version: 1,
                kind: "change".into(),
                entry,
            };
            store.apply_hub_remote_entry(&entry, 0, b"fixture").unwrap();
        } else {
            result.unwrap();
        };
    };
    commit("backfill", &|| {
        store
            .with_principal("test")
            .placement_backfill(Default::default(), 702)
    });
    let (first, page) = f.record("placement.read", json!({"limit":1})).await;
    assert!(page["result"]["next"].is_string());
    records.push(first);
    records.push(
        f.record(
            "placement.read",
            json!({"after":page["result"]["next"],"limit":1}),
        )
        .await
        .0,
    );
    commit("register-null", &|| {
        store.with_principal("test").register_at(
            entorhinal_core::RegisterRequest {
                project_id: Some("pj-vector-null-project".into()),
                name: "Null".into(),
                ..Default::default()
            },
            703,
        )
    });
    let (record, page) = f.record("placement.read", json!({"limit":2})).await;
    assert_eq!(page["result"]["through"], 2);
    let after_backfill = page["result"]["next"].clone();
    // Each following page isolates the fact added by one placement operation.
    drop(record);
    let (register, page) = f
        .record("placement.read", json!({"after":after_backfill,"limit":1}))
        .await;
    assert_eq!(page["result"]["facts"][0]["workspace_id"], Value::Null);
    records.push(register);
    commit("assign", &|| {
        store.with_principal("test").assign_workspace_at(
            entorhinal_core::AssignWorkspaceRequest {
                project_id: "pj-vector-null-project".into(),
                workspace_id: "served-workspace".into(),
                ..Default::default()
            },
            704,
        )
    });
    let (page1, page) = f.record("placement.read", json!({"limit":3})).await;
    drop(page1);
    let after_register = page["result"]["next"].clone();
    records.push(
        f.record("placement.read", json!({"after":after_register}))
            .await
            .0,
    );
    commit("same-workspace", &|| {
        store.with_principal("test").assign_workspace_at(
            entorhinal_core::AssignWorkspaceRequest {
                project_id: "pj-vector-null-project".into(),
                workspace_id: "served-workspace".into(),
                ..Default::default()
            },
            705,
        )
    });
    records.push(
        f.record("placement.read", json!({"after":after_register}))
            .await
            .0,
    );
    commit("remove", &|| {
        store.with_principal("test").remove_at(
            entorhinal_core::RemoveRequest {
                project_id: Some("pj-vector-null-project".into()),
                workspace_id: None,
                successor_project_id: None,
                request_key: None,
                actor: None,
            },
            706,
        )
    });
    let (_, page) = f.record("placement.read", json!({"limit":4})).await;
    records.push(
        f.record("placement.read", json!({"after":page["result"]["next"]}))
            .await
            .0,
    );
    let facts = store
        .placement_read(Default::default(), INCARNATION)
        .unwrap()
        .facts;
    drop(store);
    let mut publisher = bus_changes_tests::Published::start(&f.handler, Arc::default());
    let subject = cortexkit_bus_naming::AccountNames::derive("fixture")
        .unwrap()
        .event_subject("entorhinal", "placement_fact", 1)
        .unwrap()
        .replacen("fixture", "{acct}", 1);
    let mut events = Vec::new();
    for (index, fact) in facts.iter().enumerate() {
        let (id, body) = publisher.event().await;
        assert_eq!(id, fact.fact_id);
        assert_eq!(body, serde_json::to_vec(fact).unwrap());
        if index == 0 || id == "e:assign:pj-vector-null-project" {
            let body = String::from_utf8(body).unwrap();
            assert!(records.iter().any(|record| record.contains(&body)));
            events.push(format!(
                "  {}",
                json!({"subject":subject,"headers":{"Nats-Msg-Id":id},"body":body})
            ));
        }
    }
    publisher.idle().await;
    f.handler.stop_bus_changes().await;
    assert_eq!(events.len(), 2);
    published_file("placement-facts-v1", "event.json", events);
    published_file("placement-facts-v1", "records.json", records);
}

#[test]
fn served_vectors_placement_facts_checksums_and_field_order() {
    use sha2::{Digest, Sha256};
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/placement-facts-v1");
    let records = std::fs::read(directory.join("records.json")).unwrap();
    let events = std::fs::read(directory.join("event.json")).unwrap();
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        format!(
            "{:x}  records.json\n{:x}  event.json\n",
            Sha256::digest(&records),
            Sha256::digest(&events)
        )
    );
    let events: Vec<Value> = serde_json::from_slice(&events).unwrap();
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(
            event["subject"],
            "ck.{acct}.event.entorhinal.placement_fact.v1"
        );
        let body = event["body"].as_str().unwrap();
        assert!(body.len() < 4096);
        assert!(std::str::from_utf8(&records).unwrap().contains(body));
        let fact: Value = serde_json::from_str(body).unwrap();
        assert_eq!(event["headers"], json!({"Nats-Msg-Id":fact["fact_id"]}));
    }
    let wire = String::from_utf8(records).unwrap();
    assert!(wire.contains(r#"{"fact_id":"e:register-null:null-project","supersedes":null,"project_id":"null-project","workspace_id":null,"effective_from_ms":703,"recorded_at_ms":703}"#));
}

#[tokio::test]
async fn catalog_available_vectors_match_published_bytes() {
    use entorhinal_core::catalog_browse::{BrowsePackage, BrowsePage};
    use sha2::{Digest, Sha256};

    const DIRECTORY: &str = "catalog-available-v1";
    const READ_AT_MS: i64 = 1_798_312_800_000;
    fn clock() -> i64 {
        READ_AT_MS
    }
    fn sample_pkg(
        name: &str,
        kind: &str,
        version: &str,
        title: Option<&str>,
        summary: &str,
    ) -> BrowsePackage {
        BrowsePackage {
            name: name.to_owned(),
            kind: kind.to_owned(),
            version: version.to_owned(),
            title: title.map(str::to_owned),
            summary: summary.to_owned(),
            publisher: name
                .split_once('/')
                .map(|(s, _)| s)
                .unwrap_or("")
                .to_owned(),
            first_party: true,
            published_at: None,
            memory_role: None,
            platforms_json: None,
        }
    }
    fn record(case: &str, request: &Value, reply: &Value) -> String {
        format!(
            "  {{\"case\":{},\"op\":\"catalog.available\",\"request\":{request},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":\"prefrontal\"}},\"reply\":{reply}}}",
            json!(case),
        )
    }

    let (dir, descriptor) = crate::tests::scratch_descriptor("catalog-available-vectors");
    let store = RegistryStore::open(&descriptor).unwrap();
    let handler = ProjectsHandler::with_runtime(INCARNATION.into(), clock);
    install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store.clone()),
    );
    handler.catalog_sql.wait().await;
    // Vector calls never fetch over the network, even when an on-demand trigger fires.
    handler
        .catalog_browse
        .set_client_factory(|_url, _allowlist| {
            Err(crate::catalog_blob::CatalogError::new(
                "offline",
                "vector generation never fetches",
            ))
        });
    let pre_route: RouteKey = (904, 7);
    handler.route_admissions().insert(
        pre_route,
        RouteAdmission::from_bind(Some(reserved("prefrontal")), None),
    );
    let call = |params: Value| {
        let handler = &handler;
        async move {
            let body =
                serde_json::to_vec(&json!({"method":"catalog.available","params":params})).unwrap();
            match handler.handle_served_request(&body, pre_route).await {
                HandlerOutcome::Response(bytes) => {
                    let value: Value = serde_json::from_slice(&bytes).unwrap();
                    (value.clone(), value["result"].clone())
                }
                outcome => panic!("catalog.available vector call failed: {outcome:?}"),
            }
        }
    };

    let mut records = Vec::new();

    let not_ready_req = json!({});
    let (full, _) = call(not_ready_req.clone()).await;
    assert_eq!(full, json!({"result":{"ready":false,"packages":[]}}));
    records.push(record("not_ready", &not_ready_req, &full));

    let packages = vec![
        sample_pkg(
            "@cortexkit/flow-board-tidy",
            "flow",
            "9.0.4",
            Some("Board reminders"),
            "Collect board reminders into a digest.",
        ),
        sample_pkg(
            "@cortexkit/skill-code-review",
            "skill",
            "2.1.0",
            None,
            "Review code changes for defects.",
        ),
        sample_pkg(
            "@cortexkit/skill-release-notes",
            "skill",
            "1.4.2",
            Some("Release notes"),
            "Draft release notes from merged changes.",
        ),
        sample_pkg(
            "@cortexkit/skill-triage",
            "skill",
            "0.9.1",
            Some("Triage labels"),
            "Label incoming issues by topic.",
        ),
        BrowsePackage {
            name: "@example/skill-community".into(),
            kind: "skill".into(),
            version: "1.0.0".into(),
            title: Some("Community skill".into()),
            summary: "Third-party row excluded by Phase 1.".into(),
            publisher: "@example".into(),
            first_party: false,
            published_at: None,
            memory_role: None,
            platforms_json: None,
        },
        BrowsePackage {
            memory_role: Some("base".into()),
            ..sample_pkg(
                "@cortexkit/memory-base",
                "memory-profile",
                "1.0.0",
                None,
                "Base memory profile excluded.",
            )
        },
    ];
    store
        .replace_browse_snapshot(
            "https://catalog.cortexkit.io",
            READ_AT_MS,
            &[BrowsePage {
                cursor: String::new(),
                etag: Some("\"vectors-v1\"".into()),
                raw_json: "{\"schema\":\"ck-catalog-browse/v1\",\"packages\":[]}".into(),
            }],
            &packages,
        )
        .unwrap();
    for pinned in [
        ("@cortexkit/flow-board-tidy", "9.0.4"),
        ("@cortexkit/skill-triage", "0.9.1"),
    ] {
        store
            .apply_entry("test.vector_pin", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO catalog_install_pin(
                        name, version, kind, role, manifest_sha256, archive_sha256,
                        publisher_fingerprint, installed_by, set_at_ms
                     ) VALUES(?1, ?2, 'skill', NULL, 'm', 'a', 'p', 'person', 1)",
                    params![pinned.0, pinned.1],
                )?;
                Ok(())
            })
            .unwrap();
    }

    let page1_req = json!({"kinds":["skill","flow"],"limit":2});
    let (page1_full, page1) = call(page1_req.clone()).await;
    assert_eq!(page1["ready"], json!(true));
    assert_eq!(page1["read_at_ms"], json!(READ_AT_MS));
    let revision = page1["revision"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(revision, 64));
    assert_eq!(
        page1["packages"],
        json!([
            {
                "name": "@cortexkit/flow-board-tidy",
                "version": "9.0.4",
                "kind": "flow",
                "title": "Board reminders",
                "summary": "Collect board reminders into a digest.",
                "publisher": "@cortexkit",
                "first_party": true,
                "installed": true,
            },
            {
                "name": "@cortexkit/skill-code-review",
                "version": "2.1.0",
                "kind": "skill",
                "summary": "Review code changes for defects.",
                "publisher": "@cortexkit",
                "first_party": true,
                "installed": false,
            },
        ])
    );
    assert_eq!(page1["next"], json!("@cortexkit/skill-code-review"));
    records.push(record("ready_page_1", &page1_req, &page1_full));

    let page2_req = json!({
        "kinds": ["skill", "flow"],
        "limit": 2,
        "after": "@cortexkit/skill-code-review",
    });
    let (page2_full, page2) = call(page2_req.clone()).await;
    assert_eq!(page2["revision"], json!(revision));
    assert_eq!(page2["read_at_ms"], json!(READ_AT_MS));
    assert_eq!(page2["packages"].as_array().unwrap().len(), 2);
    assert_eq!(
        page2["packages"][0]["name"],
        json!("@cortexkit/skill-release-notes")
    );
    assert_eq!(page2["packages"][0]["installed"], json!(false));
    assert_eq!(
        page2["packages"][1]["name"],
        json!("@cortexkit/skill-triage")
    );
    assert_eq!(page2["packages"][1]["installed"], json!(true));
    assert!(page2.get("next").is_none());
    records.push(record("ready_page_2", &page2_req, &page2_full));

    published_file(DIRECTORY, "available.json", records);

    let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(DIRECTORY);
    let update = std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    let sum_line = |name: &str| {
        let bytes = std::fs::read(folder.join(name)).unwrap();
        format!("{:x}  {name}\n", Sha256::digest(bytes))
    };
    let expected_sums = format!("{}{}", sum_line("README.md"), sum_line("available.json"));
    if update {
        std::fs::write(folder.join("SHA256SUMS"), &expected_sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap(),
        expected_sums,
        "catalog-available-v1 SHA256SUMS is stale"
    );

    crate::tests::stop_store_tasks(&handler).await;
    *handler.store.lock().unwrap() = None;
    drop(handler);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
