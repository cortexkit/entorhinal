use super::*;
use crate::{
    fake_daemon::{DaemonCall, DaemonSnapshot, FakeDaemon, WireDaemon},
    fake_participant::FakeParticipant,
    log_client::{LogTransport, SubcConnector, TransportError},
    move_driver::{refresh_node, Worker},
    participant_discovery::{
        participant_target, provider_role, ParticipantDiscovery, SubcParticipantDiscovery,
    },
};
use cortexkit_test_support::ScratchDir;
use subc_client_rs::{CatalogList, SupervisorListResponse};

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

    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        self.wire.catalog_list().await
    }

    async fn installed_catalog(&self) -> Result<CatalogList, TransportError> {
        self.wire.installed_catalog().await
    }

    async fn open_participant(
        &self,
        module: &str,
    ) -> Result<Arc<dyn LogTransport>, TransportError> {
        self.daemon.open_participant(module).await?;
        Ok(self.participant.clone())
    }
}

fn snapshot(generation: u64, runner_state: Option<&str>, steady_ready: bool) -> DaemonSnapshot {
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
    DaemonSnapshot::new(
        generation,
        vec![
            configured("steady", "running"),
            configured("runner", runner_state.unwrap_or("stopped")),
        ],
        catalog,
    )
}

async fn fake_daemon(
    machine: &mut ArchiveMachine,
    scratch: &ScratchDir,
    runner_state: &str,
) -> (FakeDaemon, WireDaemon, Worker) {
    let daemon = FakeDaemon::new(snapshot(1, Some(runner_state), true));
    let connection_file = scratch.path().join("subc.json");
    let wire = WireDaemon::start(daemon.clone(), &connection_file).await;
    let connector = Arc::new(SubcConnector::from_args([
        "--subc".into(),
        connection_file.into_os_string(),
    ]));
    machine.machine.hub_handler().participant_discovery = Arc::new(Discovery {
        daemon: daemon.clone(),
        wire: SubcParticipantDiscovery::new(connector),
        participant: Arc::new(FakeParticipant::new(&["session"], vec![])),
    });
    machine.residence_caught_up().await;
    (daemon, wire, machine.worker())
}

async fn advertised_modules(machine: &ArchiveMachine) -> Vec<String> {
    machine
        .watched_node(machine.box_id)
        .await
        .expect("a node record should have been written")
        .participants
        .into_iter()
        .map(|p| p.module)
        .collect()
}

#[tokio::test]
async fn node_advertisement_keeps_draining_participant_but_move_refuses_it() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    ready(&a, &b).await;
    let scratch = ScratchDir::new("node-advertisement-drain");
    let (daemon, _wire, worker) = fake_daemon(&mut a, &scratch, "running").await;
    let mut state = Default::default();
    refresh_node(&worker, &mut state).await.unwrap();
    assert_eq!(advertised_modules(&a).await, ["runner", "steady"]);
    let key = hub_moves::node_key(A);
    let node = || {
        let cached = a.machine.store().hub_kv_cached(&key).unwrap().unwrap();
        (cached.revision, cached.value.unwrap())
    };
    let initial = node();

    daemon.restart(snapshot(2, Some("restarting"), true));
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

    daemon.restart(snapshot(3, Some("running"), true));
    refresh_node(&worker, &mut state).await.unwrap();
    a.residence_caught_up().await;
    assert_eq!(
        node(),
        initial,
        "an unchanged description must not rewrite the signed node record"
    );

    daemon.restart(snapshot(4, Some("starting"), true));
    refresh_node(&worker, &mut state).await.unwrap();
    a.residence_caught_up().await;
    assert_eq!(
        node(),
        initial,
        "starting must keep the last description too"
    );
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn node_advertisement_omits_participant_first_seen_restarting_or_starting() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-initial");
    let (daemon, _wire, worker) = fake_daemon(&mut a, &scratch, "restarting").await;
    let mut state = Default::default();
    refresh_node(&worker, &mut state).await.unwrap();
    assert_eq!(advertised_modules(&a).await, ["steady"]);

    daemon.restart(snapshot(2, Some("starting"), true));
    refresh_node(&worker, &mut state).await.unwrap();
    assert_eq!(advertised_modules(&a).await, ["steady"]);
    ArchiveMachine::close_all([a]).await;
}

#[tokio::test]
async fn node_advertisement_forgets_terminal_missing_and_unknown_participants() {
    let world = World::new().await;
    let mut a = world.machine(A, &[]);
    let scratch = ScratchDir::new("node-advertisement-drop");
    let (daemon, _wire, worker) = fake_daemon(&mut a, &scratch, "running").await;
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
        daemon.restart(snapshot(generation, Some("running"), true));
        refresh_node(&worker, &mut state).await.unwrap();
        assert_eq!(advertised_modules(&a).await, ["runner", "steady"]);

        // The other module is still running but not ready. Preserve its last
        // description without letting it block removal of the terminal module.
        daemon.restart(snapshot(generation + 1, terminal, false));
        refresh_node(&worker, &mut state).await.unwrap();
        assert_eq!(advertised_modules(&a).await, ["steady"], "{terminal:?}");

        daemon.restart(snapshot(generation + 2, Some("starting"), true));
        refresh_node(&worker, &mut state).await.unwrap();
        assert_eq!(
            advertised_modules(&a).await,
            ["steady"],
            "{terminal:?} must forget the old description"
        );
    }
    ArchiveMachine::close_all([a]).await;
}
