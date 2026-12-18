//! Drive Occipital's carried-import recordings through the late-import worker.
//!
//! The participant client replay in `occipital_samples` pins every published
//! byte and reply. These tests additionally construct the waiting row from the
//! recording and let `LateImports::pass` choose and issue its own requests.

use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use entorhinal_core::{agent_waiting::WaitingReason, RegistryStore};
use serde_json::{json, Value};
use subc_client_rs::{CatalogList, HandlerOutcome, SupervisorListResponse};

use super::occipital_samples::{
    assert_recorded_request, load_samples, recorded_answer, Sample, CARRIED, CARRIED_REFUSALS,
};
use crate::{
    fake_daemon::{DaemonSnapshot, FakeDaemon},
    fake_door::FakeDoor,
    late_import::LateImports,
    log_client::{LogTransport, TransportError},
    move_driver::{SqlOperations, Worker},
    participant_discovery::{provider_role, ParticipantDiscovery},
    tests::{reserved, scratch_descriptor},
    ProjectsHandler, RouteAdmission, RouteKey,
};

const MODULE: &str = "occipital";
const WAITING_ROUTE: RouteKey = (970, 1);

async fn waiting_for(handler: &ProjectsHandler, agent_id: &str) -> Value {
    let request =
        serde_json::to_vec(&json!({"method":"agent.waiting_for","params":{"agent_id":agent_id}}))
            .unwrap();
    match handler.handle_served_request(&request, WAITING_ROUTE).await {
        HandlerOutcome::Response(bytes) => {
            serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
        }
        other => panic!("agent.waiting_for failed: {other:?}"),
    }
}

struct LateTransport {
    expected: Mutex<VecDeque<Sample>>,
    handler: Arc<ProjectsHandler>,
    check_waiting: bool,
    waiting_reads: Mutex<Vec<String>>,
}

#[async_trait]
impl LogTransport for LateTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        let sample = self
            .expected
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected participant call {method}"));
        let at = format!("{}: {method}", sample.op);
        assert_recorded_request(&at, &sample, method, &params);
        if self.check_waiting && matches!(method, "agent_data.import" | "agent_data.activate") {
            let agent_id = params["carried"]["agent_id"].as_str().unwrap();
            let answer = waiting_for(&self.handler, agent_id).await;
            assert_eq!(
                answer,
                json!({
                    "agent_id":agent_id,
                    "waiting":true,
                    "since_ms":1000,
                    "cut_id":params["cutId"],
                }),
                "{method}: Occipital reads the row before this call"
            );
            self.waiting_reads.lock().unwrap().push(method.into());
        }
        recorded_answer(&sample.reply)
    }
}

struct LateDiscovery {
    daemon: FakeDaemon,
    participant: Arc<LateTransport>,
}

#[async_trait]
impl ParticipantDiscovery for LateDiscovery {
    async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
        self.daemon.supervisor_list().await
    }

    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        self.daemon.catalog_list().await
    }

    async fn open_participant(
        &self,
        module: &str,
    ) -> Result<Arc<dyn LogTransport>, TransportError> {
        assert_eq!(module, MODULE);
        self.daemon.open_participant(module).await?;
        Ok(self.participant.clone())
    }
}

struct LateFixture {
    dir: PathBuf,
    handler: Arc<ProjectsHandler>,
    transport: Arc<LateTransport>,
    discovery: Arc<LateDiscovery>,
}

impl LateFixture {
    fn new(expected: Vec<Sample>, check_waiting: bool) -> Self {
        let import = expected
            .iter()
            .find(|sample| sample.op == "agent_data.import")
            .expect("the late sequence has an import");
        let agent = import.request.params["carried"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let cut = import.request.params["cutId"].as_str().unwrap().to_owned();
        let refs = import.request.params["refs"].to_string();
        let streams = import.request.params["carried"]["streams"].to_string();

        let (dir, descriptor) = scratch_descriptor("occipital-late-import");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
            .unwrap();
        store
            .apply_entry("fixture.waiting", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                     VALUES(?1,'Agent','R','assistant',1,1)",
                    [&agent],
                )?;
                // Resume an import whose claim preceded this pass. This keeps
                // the test focused on the participant exchange, not hub setup.
                tx.execute(
                    "INSERT INTO agent_waiting(
                         agent_id,module,cut_id,since_ms,streams_json,refs_json,importing
                     ) VALUES(?1,?2,?3,1000,?4,?5,1)",
                    rusqlite::params![agent, MODULE, cut, streams, refs],
                )?;
                Ok(())
            })
            .unwrap();

        let handler = Arc::new(ProjectsHandler::with_runtime(
            "occipital-late-import".into(),
            || 1000,
        ));
        *handler.store.lock().unwrap() = Some(store);
        handler.route_admissions().insert(
            WAITING_ROUTE,
            RouteAdmission::from_bind(Some(reserved(MODULE)), None),
        );
        let transport = Arc::new(LateTransport {
            expected: Mutex::new(expected.into()),
            handler: handler.clone(),
            check_waiting,
            waiting_reads: Mutex::new(Vec::new()),
        });
        let daemon = FakeDaemon::new(DaemonSnapshot::new(
            1,
            vec![
                json!({"module_id":MODULE,"state":"running","enabled":true,"live":true,"health":"ok"}),
            ],
            vec![
                json!({"module_id":MODULE,"ready":true,"roles":[provider_role()],"control_ops":[],
                "capabilities":{"provides":["agent-data/v1"],"requires":[]}}),
            ],
        ));
        let discovery = Arc::new(LateDiscovery {
            daemon,
            participant: transport.clone(),
        });
        Self {
            dir,
            handler,
            transport,
            discovery,
        }
    }

    fn worker(&self) -> Worker {
        Worker {
            store: Arc::downgrade(&self.handler.store),
            sql_operations: Arc::new(SqlOperations::default()),
            door: FakeDoor::new([2; 16]).client(),
            discovery: self.discovery.clone(),
            health: self.handler.health.clone(),
            clock: || 1000,
            wake: self.handler.move_wake.clone(),
        }
    }

    fn assert_finished(&self) {
        assert!(
            self.transport.expected.lock().unwrap().is_empty(),
            "the driver did not send every recorded request"
        );
    }
}

impl Drop for LateFixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test(start_paused = true)]
async fn occipital_late_import_replays_and_keeps_waiting_readable_through_activate() {
    let samples = load_samples();
    let agent = samples[CARRIED][1].request.params["carried"]["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let cut = samples[CARRIED][1].request.params["cutId"]
        .as_str()
        .unwrap()
        .to_owned();
    let fixture = LateFixture::new(
        vec![
            samples[CARRIED][0].clone(),
            samples[CARRIED][1].clone(),
            samples[CARRIED][2].clone(),
        ],
        true,
    );

    LateImports::default()
        .pass(&fixture.worker())
        .await
        .unwrap();
    fixture.assert_finished();
    assert_eq!(
        *fixture.transport.waiting_reads.lock().unwrap(),
        ["agent_data.import", "agent_data.activate"]
    );
    let store = fixture.handler.store.lock().unwrap().clone().unwrap();
    assert!(store.agent_waiting_rows(&agent).unwrap().is_empty());
    drop(store);
    assert_eq!(
        waiting_for(&fixture.handler, &agent).await,
        json!({"agent_id":agent,"waiting":false}),
        "only the successful activate deletes the row ({cut})"
    );
}

#[tokio::test(start_paused = true)]
async fn occipital_carried_late_refusals_settle_as_import_failed() {
    for (refusal_index, refuse_activate) in [(1, false), (2, true)] {
        let samples = load_samples();
        let refused = &samples[CARRIED_REFUSALS][refusal_index];
        let code = refused.reply["code"].as_str().unwrap();
        let mut expected = vec![samples[CARRIED][0].clone(), samples[CARRIED][1].clone()];
        if refuse_activate {
            assert_eq!(code, "carried_changed");
            assert!(refused.request.params.get("carried").is_none());
            // The real driver repeats the exact carried value from import. The
            // recorded refusal is therefore fed to that well-formed activate;
            // the recording's deliberately incomplete request is client-replayed
            // separately in `occipital_samples`.
            let mut activate = samples[CARRIED][2].clone();
            activate.reply = refused.reply.clone();
            expected.push(activate);
        } else {
            assert_eq!(code, "not_waiting");
            assert_eq!(refused.request.params, expected[1].request.params);
            expected[1].reply = refused.reply.clone();
        }
        let agent = expected[1].request.params["carried"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let cut = expected[1].request.params["cutId"]
            .as_str()
            .unwrap()
            .to_owned();
        let fixture = LateFixture::new(expected, false);
        let mut imports = LateImports::default();
        imports.pass(&fixture.worker()).await.unwrap();
        fixture.assert_finished();

        let store = fixture.handler.store.lock().unwrap().clone().unwrap();
        let rows = store.agent_waiting_rows(&agent).unwrap();
        assert_eq!(rows.len(), 1, "{code}: the waiting row remains");
        assert_eq!(rows[0].cut_id, cut);
        assert!(!rows[0].importing, "{code}: the move slot is released");
        match &rows[0].reason {
            WaitingReason::ImportFailed { detail } => {
                assert_eq!(detail.code, code);
                assert_eq!(
                    detail.message.as_deref(),
                    refused.reply["message"].as_str(),
                    "{code}: recorded refusal message"
                );
            }
            other => panic!("{code}: expected import_failed, got {other:?}"),
        }
        drop(store);
        // These refusals are not retry actions in late_import's settlement.
        imports.pass(&fixture.worker()).await.unwrap();
        fixture.assert_finished();
    }
}

#[test]
fn occipital_v4_changes_only_the_v3_describe() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    for name in [
        "receiver.json",
        "release.json",
        "empty-agent.json",
        "refusals.json",
        "archive.json",
        "restore.json",
    ] {
        let old = std::fs::read(root.join("occipital-agent-data-v3").join(name)).unwrap();
        let new = std::fs::read(root.join("occipital-agent-data-v4").join(name)).unwrap();
        assert_eq!(new, old, "{name}: v4 changed a file inherited from v3");
    }

    let old = std::fs::read(root.join("occipital-agent-data-v3/source.json")).unwrap();
    let mut new = std::fs::read(root.join("occipital-agent-data-v4/source.json")).unwrap();
    let features = b"        \"features\": [\n          \"carried_import\"\n        ],\n";
    let at = new
        .windows(features.len())
        .position(|window| window == features)
        .expect("source.json adds the carried_import feature");
    new.drain(at..at + features.len());
    assert_eq!(
        new, old,
        "source.json has a difference beyond describe.features"
    );
}
