use super::*;
use crate::{
    fake_daemon::{DaemonCall, DaemonSnapshot, FakeDaemon, WireDaemon},
    fake_participant::FakeParticipant,
    log_client::{LogTransport, SubcConnector, TransportError},
    move_driver::{refresh_due_node, refresh_node, NodeAdvertisement, Worker},
    participant_discovery::{
        participant_target, provider_role, ParticipantDiscovery, SubcParticipantDiscovery,
    },
};
use cortexkit_test_support::ScratchDir;
use subc_client_rs::SupervisorListResponse;

// Read the catalog through the production connector, but call participants in
// process so the fixture doesn't need a real module launch identity.
struct Discovery {
    daemon: FakeDaemon,
    wire: SubcParticipantDiscovery,
    participant: Arc<FakeParticipant>,
}

#[async_trait]
impl ParticipantDiscovery for Discovery {
    async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
        self.wire.supervisor_list().await
    }

    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        self.wire.table().await
    }

    async fn fresh_table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        self.wire.fresh_table().await
    }

    async fn open_participant(
        &self,
        module: &str,
    ) -> Result<Arc<dyn LogTransport>, TransportError> {
        self.daemon.open_participant(module).await?;
        Ok(self.participant.clone())
    }
}

fn snapshot(
    generation: u64,
    runner_state: Option<&str>,
    engram_state: Option<&str>,
    steady_ready: bool,
) -> DaemonSnapshot {
    let configured = |module: &str, state: &str| {
        json!({"module_id":module,"state":state,"enabled":true,"live":state == "running",
            "accepting_drain":state == "restarting","health":"ok"})
    };
    let registration = |module: &str, state: &str, ready: bool| {
        json!({"module_id":module,"state":state,"ready":ready,"control_ops":[],
            "roles":[provider_role()],"capabilities":{"provides":["agent-data/v1"],"requires":[]}})
    };
    let mut catalog = vec![registration("steady", "running", steady_ready)];
    if let Some(state) = runner_state {
        catalog.push(registration(
            "runner",
            state,
            matches!(state, "running" | "restarting"),
        ));
    }
    if let Some(state) = engram_state {
        catalog.push(
            json!({"module_id":"engram","state":state,"roles":[],"control_ops":[],
            "capabilities":{"provides":["engram-hub-cuts/v1"],"requires":[]}}),
        );
    }
    DaemonSnapshot::new(
        generation,
        vec![
            configured("steady", "running"),
            configured("runner", runner_state.unwrap_or("stopped")),
            configured("engram", engram_state.unwrap_or("stopped")),
        ],
        catalog,
    )
}

async fn fake_daemon(
    machine: &mut ArchiveMachine,
    scratch: &ScratchDir,
    initial_state: &str,
) -> (FakeDaemon, WireDaemon, Worker, Arc<FakeParticipant>) {
    let daemon = FakeDaemon::new(snapshot(1, Some(initial_state), Some(initial_state), true));
    let connection_file = scratch.path().join("subc.json");
    let wire = WireDaemon::start(daemon.clone(), &connection_file).await;
    let connector = Arc::new(SubcConnector::from_args([
        "--subc".into(),
        connection_file.into_os_string(),
    ]));
    let participant = Arc::new(FakeParticipant::new(&["session"], vec![]));
    machine.machine.hub_handler().participant_discovery = Arc::new(Discovery {
        daemon: daemon.clone(),
        wire: SubcParticipantDiscovery::new(connector),
        participant: participant.clone(),
    });
    machine.residence_caught_up().await;
    (daemon, wire, machine.worker(), participant)
}

async fn assert_advertisement(machine: &ArchiveMachine, modules: &[&str], engram_hub_cuts: bool) {
    let node = machine
        .watched_node(machine.box_id)
        .await
        .expect("a node record should have been written");
    let advertised: Vec<_> = node
        .participants
        .iter()
        .map(|p| p.module.as_str())
        .collect();
    assert_eq!(advertised, modules);
    assert_eq!(node.engram_hub_cuts, engram_hub_cuts);
}

#[tokio::test]
async fn node_advertisement_keeps_draining_participant_but_move_refuses_it() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    ready(&a, &b).await;
    let scratch = ScratchDir::new("node-advertisement-drain");
    let (daemon, _wire, worker, _) = fake_daemon(&mut a, &scratch, "running").await;
    let mut state = Default::default();
    refresh_node(&worker, &mut state).await.unwrap();
    assert_advertisement(&a, &["runner", "steady"], true).await;
    let key = hub_moves::node_key(A);
    let node = || {
        let cached = a.machine.store().hub_kv_cached(&key).unwrap().unwrap();
        (cached.revision, cached.value.unwrap())
    };
    let initial = node();

    daemon.restart(snapshot(2, Some("restarting"), Some("running"), true));
    let before_refresh = daemon.calls().len();
    refresh_node(&worker, &mut state).await.unwrap();
    a.residence_caught_up().await;
    assert_eq!(
        node(),
        initial,
        "draining must not rewrite the signed node record"
    );
    let calls = daemon.calls();
    let opened: Vec<_> = calls[before_refresh..]
        .iter()
        .filter_map(|call| match call {
            DaemonCall::Open { target, .. } => Some(target.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        opened,
        [participant_target("steady")],
        "refresh only live participants"
    );

    let before_move = daemon.calls().len();
    let reply = MoveRecords::default()
        .call("draining", &a, MOVE, move_request(B, "draining"))
        .await;
    assert_eq!(reply["code"], "participant_unavailable", "{reply}");
    assert_eq!(reply["detail"]["module_id"], "runner", "{reply}");
    assert!(!daemon.calls()[before_move..]
        .iter()
        .any(|call| matches!(call, DaemonCall::Open { .. })));
    assert!(a.machine.store().list_agent_moves().unwrap().is_empty());

    daemon.restart(snapshot(3, Some("running"), Some("running"), true));
    refresh_node(&worker, &mut state).await.unwrap();
    a.residence_caught_up().await;
    assert_eq!(
        node(),
        initial,
        "an unchanged description must not rewrite the signed node record"
    );

    daemon.restart(snapshot(4, Some("starting"), Some("running"), true));
    refresh_node(&worker, &mut state).await.unwrap();
    a.residence_caught_up().await;
    assert_eq!(
        node(),
        initial,
        "starting must keep the last description too"
    );

    for (generation, engram_state) in [(5, "restarting"), (6, "running"), (7, "starting")] {
        daemon.restart(snapshot(
            generation,
            Some("running"),
            Some(engram_state),
            true,
        ));
        refresh_node(&worker, &mut state).await.unwrap();
        a.residence_caught_up().await;
        assert!(
            node() == initial,
            "engram {engram_state} must not rewrite the signed node record"
        );
    }
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn node_advertisement_reads_the_daemon_only_when_discovery_is_due() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-due");
    let (daemon, _wire, worker, _) = fake_daemon(&mut a, &scratch, "running").await;
    let mut state = NodeAdvertisement::default();
    refresh_due_node(&worker, &mut state, true).await.unwrap();
    assert_advertisement(&a, &["runner", "steady"], true).await;

    let settled = daemon.calls();
    daemon.restart(snapshot(2, Some("stopped"), Some("running"), true));
    for _ in 0..3 {
        refresh_due_node(&worker, &mut state, true).await.unwrap();
    }
    assert_eq!(
        daemon.calls(),
        settled,
        "a commit or timer pass must not read the catalog or describe modules"
    );
    assert_advertisement(&a, &["runner", "steady"], true).await;

    state.request_discovery();
    refresh_due_node(&worker, &mut state, true).await.unwrap();
    assert!(daemon.calls().len() > settled.len());
    assert_advertisement(&a, &["steady"], true).await;
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn node_advertisement_omits_participant_first_seen_restarting_or_starting() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-initial");
    let (daemon, _wire, worker, _) = fake_daemon(&mut a, &scratch, "restarting").await;
    let mut state = Default::default();
    refresh_node(&worker, &mut state).await.unwrap();
    assert_advertisement(&a, &["steady"], false).await;

    daemon.restart(snapshot(2, Some("starting"), Some("starting"), true));
    refresh_node(&worker, &mut state).await.unwrap();
    assert_advertisement(&a, &["steady"], false).await;
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn node_advertisement_forgets_terminal_missing_and_unknown_participants() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-drop");
    let (daemon, _wire, worker, _) = fake_daemon(&mut a, &scratch, "running").await;
    let mut state = Default::default();
    for (index, terminal) in [
        Some("stopped"),
        None,
        Some("disabled"),
        Some("failed"),
        Some("future_state"),
    ]
    .into_iter()
    .enumerate()
    {
        let generation = 3 * index as u64 + 2;
        daemon.restart(snapshot(generation, Some("running"), Some("running"), true));
        refresh_node(&worker, &mut state).await.unwrap();
        assert_advertisement(&a, &["runner", "steady"], true).await;

        // The other module is still running but not ready. Preserve its last
        // description without letting it block removal of the terminal module.
        daemon.restart(snapshot(generation + 1, terminal, terminal, false));
        refresh_node(&worker, &mut state).await.unwrap();
        assert_advertisement(&a, &["steady"], false).await;

        daemon.restart(snapshot(
            generation + 2,
            Some("starting"),
            Some("starting"),
            true,
        ));
        refresh_node(&worker, &mut state).await.unwrap();
        assert_advertisement(&a, &["steady"], false).await;
    }
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn node_advertisement_retains_verified_participants_when_all_describes_fail() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-describe-failure");
    let (daemon, _wire, worker, participant) = fake_daemon(&mut a, &scratch, "running").await;
    refresh_node(&worker, &mut Default::default())
        .await
        .unwrap();
    assert_advertisement(&a, &["runner", "steady"], true).await;

    let (trace, _capture) = capture_advertisement_logs();
    let metric = || {
        a.machine
            .handler
            .health
            .move_discovery_no_descriptions
            .load(std::sync::atomic::Ordering::Relaxed)
    };

    // A restart forgets in-memory discovery; the signed node is still watched.
    let mut restarted = Default::default();
    for _ in 0..2 {
        for _ in 0..2 {
            participant.script(
                "agent_data.describe",
                Effect::Reply(json!("invalid describe")),
            );
        }
        refresh_node(&worker, &mut restarted).await.unwrap();
        assert_advertisement(&a, &["runner", "steady"], true).await;
        assert!(metric(), "cached declarations are not fresh describes");
    }

    let trace = String::from_utf8(trace.lock().unwrap().clone()).unwrap();
    for module in ["runner", "steady"] {
        let warnings: Vec<_> = trace
            .lines()
            .filter(|line| {
                line.contains("WARN")
                    && line.contains(&format!("module={module}"))
                    && line.contains("reason=describe_invalid_reply")
            })
            .collect();
        assert_eq!(warnings.len(), 1, "{module}: {trace}");
    }
    assert!(
        trace.lines().any(|line| line.contains("DEBUG")
            && line.contains("node advertisement discovery skips")
            && line.contains("runner")
            && line.contains("steady")),
        "{trace}"
    );
    refresh_node(&worker, &mut restarted).await.unwrap();
    assert!(!metric(), "a fresh describe clears the outage metric");

    daemon.restart(snapshot(2, Some("stopped"), Some("running"), true));
    participant.script(
        "agent_data.describe",
        Effect::Reply(json!("invalid describe")),
    );
    refresh_node(&worker, &mut Default::default())
        .await
        .unwrap();
    assert_advertisement(&a, &["steady"], true).await;
    ArchiveMachine::close_all([a]).await;
}

fn capture_advertisement_logs() -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let log = trace.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || Trace(log.clone()))
        .finish();
    (trace, crate::test_logs::set_default(subscriber))
}

#[tokio::test]
async fn node_advertisement_warns_once_per_publish_failure() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-publish-failure");
    let (daemon, _wire, worker, _) = fake_daemon(&mut a, &scratch, "running").await;
    let (trace, _capture) = capture_advertisement_logs();
    let mut state = Default::default();
    *world.broker.fail_node_sends.lock().unwrap() = true;
    for _ in 0..2 {
        assert_eq!(
            refresh_node(&worker, &mut state).await.unwrap_err().code,
            "hub_not_ready"
        );
    }
    assert!(a.watched_node(A).await.is_none());

    *world.broker.fail_node_sends.lock().unwrap() = false;
    refresh_node(&worker, &mut state).await.unwrap();
    assert_advertisement(&a, &["runner", "steady"], true).await;

    daemon.restart(snapshot(2, Some("stopped"), Some("running"), true));
    *world.broker.fail_node_sends.lock().unwrap() = true;
    assert_eq!(
        refresh_node(&worker, &mut state).await.unwrap_err().code,
        "hub_not_ready"
    );

    let trace = String::from_utf8(trace.lock().unwrap().clone()).unwrap();
    assert_eq!(
        trace
            .lines()
            .filter(|line| line.contains("WARN")
                && line.contains("could not publish node advertisement")
                && line.contains("code=hub_not_ready"))
            .count(),
        2,
        "{trace}"
    );
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn node_advertisement_does_not_resend_a_superseded_attempt() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-superseded-attempt");
    let (_, _wire, worker, _) = fake_daemon(&mut a, &scratch, "running").await;
    *world.broker.fail_node_sends.lock().unwrap() = true;
    let err = a.hub.advertise_node(vec![], true).await.unwrap_err();
    assert_eq!(err.code, "hub_not_ready");
    assert!(a.watched_node(A).await.is_none());

    *world.broker.fail_node_sends.lock().unwrap() = false;
    refresh_node(&worker, &mut Default::default())
        .await
        .unwrap();
    assert_advertisement(&a, &["runner", "steady"], true).await;
    ArchiveMachine::close_all([a]).await;
}
