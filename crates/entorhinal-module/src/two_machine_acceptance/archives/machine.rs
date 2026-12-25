use super::{broker::*, *};
use crate::{
    door_client::{CutItem, SealState},
    fake_daemon::{DaemonSnapshot, FakeDaemon},
    fake_participant::FakeParticipant,
    hub_identity_log::{IdentityLog, Link},
    hub_membership::tests::ChangingRoster,
    hub_moves::{Formats, Node, Participant},
    hub_residence::{Residence, SnapshotClaims},
    log_client::{LogConnector, LogTransport, TransportError},
    move_driver::{SqlOperations, Worker},
    move_receiver::Receiver,
    move_source::Source,
    participant_client::{AgentRef, ReleaseTarget, Request},
    participant_discovery::{provider_role, ParticipantDiscovery},
    session_move::{execute_participant, SessionMove},
    sessions::{FakeResolver, ProviderResolution, ORCHESTRATOR_CAPABILITY},
    tests::{flow_stamp, reserved},
};
use async_trait::async_trait;
use entorhinal_core::move_store::{AgentMove, MoveKind, MoveSide, MoveStep};
use tokio::sync::{oneshot, watch};

pub(super) const RELAY: RouteKey = (93, 1);
pub(super) const ENGRAM: RouteKey = (94, 1);
pub(super) const AGENT_ROUTE: RouteKey = (95, 1);
pub(super) const SCOPED: RouteKey = (96, 1);

fn clock() -> i64 {
    700
}

thread_local! { static DRIVER_NOW: std::cell::Cell<i64> = const { std::cell::Cell::new(700) }; }

fn driver_clock() -> i64 {
    DRIVER_NOW.get()
}

/// Move the clock the drivers read forward, as time passing between ticks.
pub(super) fn advance_driver_clock(ms: i64) {
    DRIVER_NOW.set(DRIVER_NOW.get() + ms);
}

struct Image;

impl SnapshotClaims for Image {
    fn claim(&self, agent: &str) -> Option<(Option<String>, i64)> {
        match agent {
            AGENT => Some((Some(A.into()), 1)),
            CATALOG_AGENT => Some((Some(B.into()), 1)),
            _ => None,
        }
    }

    fn hub_ready(&self) -> bool {
        true
    }
}

type Gate = (String, oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Default)]
pub(super) struct Gates(Mutex<Option<Gate>>);

impl Gates {
    pub(super) fn hold(&self, method: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, observed) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        assert!(self
            .0
            .lock()
            .unwrap()
            .replace((method.into(), entered, wait))
            .is_none());
        (observed, resume)
    }

    /// Returns whether a hold was in place.
    pub(super) async fn pause(&self, method: &str) -> bool {
        let gate = {
            let mut slot = self.0.lock().unwrap();
            if slot.as_ref().is_some_and(|(op, _, _)| op == method) {
                slot.take()
            } else {
                None
            }
        };
        if let Some((_, entered, resume)) = gate {
            entered.send(()).unwrap();
            resume.await.unwrap();
            return true;
        }
        false
    }
}

#[derive(Clone)]
struct RecordingDoor(FakeDoor, Arc<Gates>, Arc<DoorEdits>);

#[derive(Default)]
pub(super) struct DoorEdits {
    pub emitted_label: Mutex<Option<Value>>,
    pub display_label: Mutex<Option<Value>>,
    pub read_fault: Mutex<Option<ReadFault>>,
}

#[derive(Clone, Copy)]
pub(super) enum ReadFault {
    WrongAgent,
    HubAuthor,
    MissingPlan,
}

impl RecordingDoor {
    /// Read a stream of a cut that a hub move sealed. The door stand-in serves
    /// a cut's bytes only once it is published. A hub move's cut stays sealed there,
    /// while the real door serves the receiver from the hub's copy.
    fn sealed_read(&self, params: &Value) -> Option<Result<Vec<u8>, TransportError>> {
        let cut = self.0.cut(params["cutId"].as_str()?)?;
        let item = cut
            .items
            .iter()
            .find(|item| params["sessionRef"] == item.session_ref.as_str())?;
        if cut.state != SealState::Sealed || cut.aborted {
            return None;
        }
        let mut params = params.clone();
        params.as_object_mut().unwrap().remove("cutId");
        let source = self.0.for_author(author(&cut.author));
        Some(
            source
                .handle("reserved:entorhinal", "session.read", params)
                .map(|bytes| {
                    let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
                    reply["result"]["digest"] = json!(item.digest);
                    serde_json::to_vec(&reply).unwrap()
                }),
        )
    }
}

#[async_trait]
impl LogConnector for RecordingDoor {
    async fn connect(&self) -> Result<Arc<dyn LogTransport>, TransportError> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl LogTransport for RecordingDoor {
    async fn call(&self, method: &str, mut params: Value) -> Result<Vec<u8>, TransportError> {
        self.1.pause(method).await;
        if let ("cut.seal", Some(label)) = (
            method,
            params
                .get_mut("archive")
                .and_then(|archive| archive.get_mut("label")),
        ) {
            self.2.emitted_label.lock().unwrap().replace(label.clone());
            if let Some(display) = self.2.display_label.lock().unwrap().as_ref() {
                label.clone_from(display);
            }
        }
        if method == "session.read" {
            if let Some(reply) = self.sealed_read(&params) {
                return reply;
            }
        }
        let bytes = self.0.call(method, params).await?;
        let fault = *self.2.read_fault.lock().unwrap();
        let edit = match (fault, method) {
            (Some(ReadFault::WrongAgent), "cut.takeover")
            | (Some(ReadFault::HubAuthor | ReadFault::MissingPlan), "cut.read") => fault,
            _ => None,
        };
        let Some(edit) = edit else {
            return Ok(bytes);
        };
        let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
        match edit {
            ReadFault::WrongAgent => reply["result"]["agentId"] = json!("agent_0000000000000043"),
            ReadFault::HubAuthor => reply["result"]["author"] = json!(A),
            ReadFault::MissingPlan => reply["result"]["items"] = json!([]),
        }
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

struct OwnParticipant(SessionMove, Arc<Gates>);

#[async_trait]
impl LogTransport for OwnParticipant {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        self.1.pause(method).await;
        let reply = execute_participant(&self.0, method, params)
            .await
            .map_err(|error| TransportError::Refusal {
                code: error.code,
                detail: error.detail,
                message: Some(error.message),
            })?;
        Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
    }
}

type Releases = Arc<Mutex<Vec<(String, Value)>>>;

struct PeerParticipant(
    &'static str,
    Arc<FakeParticipant>,
    Option<Formats>,
    Arc<Gates>,
    Releases,
);

#[async_trait]
impl LogTransport for PeerParticipant {
    async fn call(&self, method: &str, mut params: Value) -> Result<Vec<u8>, TransportError> {
        self.3.pause(method).await;
        if method == "agent_data.release" {
            let Request::Release(request) = Request::decode(method, &params).unwrap() else {
                unreachable!()
            };
            if let ReleaseTarget::Archive { archive } = request.target {
                self.4.lock().unwrap().push((self.0.into(), params.clone()));
                // The fake uses holder tombstones. Give archives a tombstone
                // keyed by the archive ID instead of the receiving computer.
                let params = params.as_object_mut().unwrap();
                params.remove("archive");
                params.insert("holder".into(), json!(archive));
            }
        }
        let bytes = self.1.call(method, params).await?;
        if let ("agent_data.describe", Some(formats)) = (method, &self.2) {
            let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
            // Formats a test set on the participant win over the module's usual ones.
            if reply["result"].get("formats").is_none() {
                reply["result"]["formats"] = json!(formats);
            }
            return Ok(serde_json::to_vec(&reply).unwrap());
        }
        Ok(bytes)
    }
}

struct Discovery(FakeDaemon, BTreeMap<String, Arc<dyn LogTransport>>);

#[async_trait]
impl ParticipantDiscovery for Discovery {
    async fn supervisor_list(
        &self,
    ) -> Result<subc_client_rs::SupervisorListResponse, TransportError> {
        self.0.supervisor_list().await
    }

    async fn catalog_list(&self) -> Result<subc_client_rs::CatalogList, TransportError> {
        self.0.catalog_list().await
    }

    async fn open_participant(
        &self,
        module: &str,
    ) -> Result<Arc<dyn LogTransport>, TransportError> {
        self.0.open_participant(module).await?;
        Ok(self.1[module].clone())
    }
}

pub(super) struct ArchiveMachine {
    pub machine: Machine,
    pub hub: Arc<Residence>,
    broker: Arc<Broker>,
    log: Arc<IdentityLog<LinkTransport, TestKeys>>,
    pub progress: watch::Receiver<Option<usize>>,
    pub participants: BTreeMap<&'static str, Arc<FakeParticipant>>,
    /// The daemon's module lists: replace them to install or remove a module.
    pub daemon: FakeDaemon,
    pub door: FakeDoor,
    pub gates: Arc<Gates>,
    pub releases: Releases,
    pub edits: Arc<DoorEdits>,
    pub box_id: &'static str,
}

impl ArchiveMachine {
    pub(super) async fn refresh_catalog_roster(&self) {
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        let head = self.log.log_head(deadline).await.unwrap();
        self.log
            .discover_bootstrap_membership(head, deadline)
            .await
            .unwrap();
    }

    pub(super) async fn restart_catalog_log(
        &mut self,
        keys: &Arc<TestKeys>,
        peers: Arc<ChangingRoster>,
    ) {
        let door = self.machine.handler.door_client.clone();
        let discovery = self.machine.handler.participant_discovery.clone();
        let resolver = self.machine.handler.provider_resolver.clone();
        self.machine.restart().await;
        let handler = self.machine.hub_handler();
        handler.door_client = door;
        handler.participant_discovery = discovery;
        handler.provider_resolver = resolver;
        handler.route_admissions().insert(
            RELAY,
            RouteAdmission::from_bind(Some(reserved("prefrontal")), None),
        );
        self.log = Arc::new(
            handler
                .activate_hub_identity_log(
                    self.box_id.parse().unwrap(),
                    Link {
                        transport: Arc::new(LinkTransport(
                            self.broker.clone(),
                            handler.health.clone(),
                            self.box_id,
                        )),
                        trust: keys.clone(),
                        signer: Arc::new(signer(keys)),
                        vault: keys.clone(),
                        peers,
                    },
                )
                .unwrap(),
        );
        self.restart_residence_with_latest();
        self.enable_catalog_log();
    }

    pub(super) fn enable_catalog_log(&self) {
        *self.machine.handler.hub_shared_log.lock().unwrap() = Some(self.log.clone());
    }

    pub(super) async fn catch_up_catalog_log(&self) {
        use crate::hub_identity_log::SharedLog;
        self.log
            .catch_up(Instant::now() + std::time::Duration::from_secs(10))
            .await
            .unwrap();
    }

    /// Wait until `hub_membership` is marked ready. `catch_up_catalog_log`
    /// checks the SQLite cursor, which becomes visible before `committed()`
    /// flips `hub_membership` to 2.
    pub(super) async fn wait_for_membership_ready(&self) {
        use std::sync::atomic::Ordering;
        let health = &self.machine.handler.health;
        loop {
            let notified = self.log.commits.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if health.hub_membership.load(Ordering::Acquire) == 2 {
                return;
            }
            notified.await;
        }
    }

    pub(super) async fn append_catalog_fixture(&self, key: &str, body: Value) {
        self.try_append_catalog_fixture(key, body).await.unwrap();
    }

    pub(super) async fn try_append_catalog_fixture(
        &self,
        key: &str,
        body: Value,
    ) -> Result<(), crate::HandlerError> {
        use crate::hub_identity_log::{PlannedAppend, SharedLog};
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        self.log.catch_up(deadline).await?;
        self.log
            .append(
                PlannedAppend {
                    request_key: key,
                    params_digest: key,
                    writer_ep: self.log.writer_episode(deadline).await?,
                    expected: self.log.applied(deadline).await?,
                    body,
                },
                |_, _| unreachable!("fixture appends do not race"),
                deadline,
            )
            .await?;
        self.log.catch_up(deadline).await
    }

    pub(super) fn new(
        box_id: &'static str,
        broker: &Arc<Broker>,
        keys: &Arc<TestKeys>,
        door: &FakeDoor,
        peers: Arc<ChangingRoster>,
        modules: &[&'static str],
    ) -> Self {
        let mut machine = Machine::new(&format!("archive-{}", &box_id[..1]));
        machine.store().apply_entry("agent.cutover", "{}", "fixture", None, |tx| {
            tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Archive me','test','assistant',1,1)", [AGENT])?;
            tx.execute("INSERT INTO member_name(author,display_name) VALUES(?1,'Computer A')", [A])?;
            tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=0,last_seen_head=0 WHERE id=1", [])?;
            Ok(())
        }).unwrap();
        let handler = machine.hub_handler();
        handler.clock = clock;
        let door = door.for_author(author(box_id));
        let gates = Arc::new(Gates::default());
        let releases = Releases::default();
        let edits = Arc::new(DoorEdits::default());
        handler.door_client = crate::door_client::DoorClient::new(Arc::new(RecordingDoor(
            door.clone(),
            gates.clone(),
            edits.clone(),
        )));
        let resolver = FakeResolver::new();
        resolver.set(
            ORCHESTRATOR_CAPABILITY,
            ProviderResolution::Provider("prefrontal".into()),
        );
        handler.provider_resolver = resolver;
        for (route, principal) in [
            (RELAY, reserved("prefrontal")),
            (ENGRAM, reserved("engram")),
            (AGENT_ROUTE, reserved(AGENT)),
            (SCOPED, reserved("prefrontal")),
        ] {
            let stamp = flow_stamp(Some("flow_archive"));
            handler.route_admissions().insert(
                route,
                RouteAdmission::from_bind(Some(principal), (route == SCOPED).then_some(&stamp)),
            );
        }

        let daemon = FakeDaemon::new(snapshot(modules));
        let mut participants = BTreeMap::new();
        let mut routes: BTreeMap<String, Arc<dyn LogTransport>> = BTreeMap::new();
        for (index, &module) in modules.iter().enumerate() {
            if module == "entorhinal" {
                routes.insert(
                    module.into(),
                    Arc::new(OwnParticipant(
                        handler.session_move_context(),
                        gates.clone(),
                    )),
                );
            } else {
                let kind = if module == "runner" {
                    &["agent", "session"][..]
                } else {
                    &["agent"][..]
                };
                let held = if box_id == A {
                    vec![AgentRef::new("agent", AGENT)]
                } else {
                    vec![]
                };
                let peer = Arc::new(FakeParticipant::new(kind, held));
                peer.set_archive(true);
                if module == "optional" {
                    peer.set_optional();
                }
                if box_id == A {
                    let item = CutItem {
                        session_ref: format!("{:032x}", index + 16),
                        stream: format!("reserved:{module}"),
                        end_offset: 42,
                        digest: "a".repeat(64),
                        floor: None,
                    };
                    door.set_stream(item.clone());
                    peer.set_prepare(serde_json::from_value(json!({"items":[{"ref_kind":"agent","ref":AGENT,"sessionRef":item.session_ref,"stream":item.stream,"endOffset":42,"digest":item.digest,"format":"test/v1","frozen":true}],"external":[]})).unwrap());
                }
                routes.insert(
                    module.into(),
                    Arc::new(PeerParticipant(
                        module,
                        peer.clone(),
                        formats(module),
                        gates.clone(),
                        releases.clone(),
                    )),
                );
                participants.insert(module, peer);
            }
        }
        handler.participant_discovery = Arc::new(Discovery(daemon.clone(), routes));

        // The real admission handler starts a driver if none is registered.
        // Register it with neither a store nor a hub, then drive the actual
        // checkpoints one tick at a time through the restored store slot.
        let store = std::mem::take(&mut handler.store);
        handler.start_move_driver();
        handler.store = store;
        handler.move_wake = Arc::default();

        let log = Arc::new(
            handler
                .activate_hub_identity_log(
                    box_id.parse().unwrap(),
                    Link {
                        transport: Arc::new(LinkTransport(
                            broker.clone(),
                            handler.health.clone(),
                            box_id,
                        )),
                        trust: keys.clone(),
                        signer: Arc::new(signer(keys)),
                        vault: keys.clone(),
                        peers,
                    },
                )
                .unwrap(),
        );
        let (feed, progress) = broker.watch(handler.health.clone(), box_id, false);
        let hub = handler
            .activate_hub_residence(log.clone(), feed, Arc::new(Image))
            .unwrap();
        Self {
            machine,
            hub,
            broker: broker.clone(),
            log,
            progress,
            participants,
            daemon,
            door,
            gates,
            releases,
            edits,
            box_id,
        }
    }

    pub(super) async fn close_all(machines: impl IntoIterator<Item = Self>) {
        for machine in machines {
            machine.machine.close().await;
        }
    }

    pub(super) fn restart_residence_with_latest(&mut self) {
        let handler = &self.machine.handler;
        let (feed, progress) = self.broker.watch(handler.health.clone(), self.box_id, true);
        self.hub = handler
            .activate_hub_residence(self.log.clone(), feed, Arc::new(Image))
            .unwrap();
        self.progress = progress;
    }

    pub(super) async fn residence_caught_up(&self) {
        let handler = &self.machine.handler;
        // The offline refusal deliberately has no residence runtime to await.
        if handler.residence().is_none() {
            return;
        }
        let head = self.broker.head();
        let mut progress = self.progress.clone();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                // Membership can finish after the KV watch has drained its feed.
                let committed = handler.commits.notified();
                tokio::pin!(committed);
                committed.as_mut().enable();
                if progress
                    .borrow_and_update()
                    .is_some_and(|seen| seen >= head)
                    && self.hub.ready()
                {
                    return;
                }
                tokio::select! {
                    result = progress.changed() => result.expect("residence feed closed"),
                    () = &mut committed => {},
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{} residence did not catch up to broker revision {head}: processed {:?}, ready {}",
                self.box_id,
                *progress.borrow(),
                self.hub.ready()
            )
        });
    }

    pub(super) async fn read_watched<T, F: Future<Output = Result<T, HandlerError>>>(
        &self,
        subject: impl std::fmt::Debug,
        mut read: impl FnMut() -> F,
    ) -> Result<T, HandlerError> {
        let handler = &self.machine.handler;
        if handler.residence().is_none() {
            return read().await;
        }
        let mut changes = handler.move_wake.subscribe();
        let mut progress = self.progress.clone();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                // Arm the waits before probing so updates during the read are not lost.
                changes.handled();
                let _ = progress.borrow_and_update();
                let committed = handler.commits.notified();
                tokio::pin!(committed);
                committed.as_mut().enable();

                self.residence_caught_up().await;
                // Broker delivery can be caught up before the residence watch confirms a key.
                match read().await {
                    Err(error) if error.code == "hub_not_ready" => {}
                    result => return result,
                }
                self.gates.pause("move.catch_up").await;
                tokio::select! {
                    () = changes.notified() => {},
                    result = progress.changed() => result.expect("residence feed closed"),
                    () = &mut committed => {},
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} watch did not catch up: {subject:?}", self.box_id))
    }

    pub(super) async fn watched_node(&self, id: &str) -> Option<Node> {
        self.read_watched(id, || self.hub.watched_node(id))
            .await
            .unwrap()
    }

    pub(super) async fn move_member(&self, id: &str) -> Option<u64> {
        self.read_watched(id, || self.hub.move_member(id))
            .await
            .unwrap()
    }

    pub(super) async fn advertise_node(&self, participants: Vec<Participant>) {
        self.residence_caught_up().await;
        self.hub.advertise_node(participants, true).await.unwrap();
    }

    pub(super) async fn publish_node(&self) {
        let participants = std::iter::once(Participant {
            module: "entorhinal".into(),
            ref_kinds: vec!["session-bindings".into()],
            optional: false,
            formats: formats("entorhinal"),
        })
        .chain(self.participants.keys().map(|&name| Participant {
            module: name.into(),
            ref_kinds: if name == "runner" {
                vec!["agent".into(), "session".into()]
            } else {
                vec!["agent".into()]
            },
            optional: name == "optional",
            formats: formats(name),
        }))
        .collect::<Vec<_>>();
        // Readers refuse a record whose participants aren't sorted by module.
        let mut participants = participants;
        participants.sort_by(|a, b| a.module.cmp(&b.module));
        self.advertise_node(participants).await;
    }

    /// Replace the daemon's lists: exactly these modules run here.
    pub(super) fn set_running(&self, modules: &[&str]) {
        self.daemon.restart(snapshot(modules));
    }

    /// Like `set_running`, with each module reporting this build version.
    pub(super) fn set_running_build(&self, modules: &[&str], build: &str) {
        let mut snapshot = snapshot(modules);
        for entry in &mut snapshot.catalog.modules {
            entry.module_version = Some(build.into());
        }
        self.daemon.restart(snapshot);
    }

    pub(super) async fn call(
        &self,
        route: RouteKey,
        method: &str,
        params: Value,
    ) -> HandlerOutcome {
        self.residence_caught_up().await;
        Box::pin(
            self.machine
                .handler
                .handle_served_request(&body(method, params), route),
        )
        .await
    }

    pub(super) fn row(&self, cut: &str) -> AgentMove {
        self.machine.store().agent_move(cut).unwrap().unwrap()
    }

    pub(super) fn worker(&self) -> Worker {
        let handler = &self.machine.handler;
        Worker {
            store: Arc::downgrade(&handler.store),
            sql_operations: Arc::new(SqlOperations::default()),
            door: handler.door_client.clone(),
            discovery: handler.participant_discovery.clone(),
            health: handler.health.clone(),
            clock: driver_clock,
            wake: handler.move_wake.clone(),
        }
    }

    pub(super) async fn tick(&self, cut: &str) {
        self.residence_caught_up().await;
        advance_driver_clock(60_000);
        let worker = self.worker();
        let handler = &self.machine.handler;
        let row = self.row(cut);
        match (row.kind, row.side) {
            (Some(MoveKind::Archive), _) | (None, MoveSide::Source) => {
                if row.step == MoveStep::WaitingForTurn {
                    crate::archive_ops::run_wait(worker.clone(), cut, handler.liveness.clone())
                        .await;
                }
                Box::pin(Source::new(worker, cut.into()).tick())
                    .await
                    .unwrap();
            }
            (Some(MoveKind::Restore), _) | (None, MoveSide::Receiver) => {
                Box::pin(Receiver::new(worker, cut.into(), handler.liveness.clone()).tick())
                    .await
                    .unwrap();
            }
        }
    }

    async fn move_caught_up(&self, row: &AgentMove) {
        if self.machine.handler.residence().is_none() {
            return;
        }
        // Only hub_not_ready delays the next tick; the driver handles other outcomes.
        let _ = self
            .read_watched(row, || async {
                let move_pending = if row.kind.is_none() {
                    self.hub
                        .watched_move(&row.cut_id)
                        .await
                        .err()
                        .filter(|error| error.code == "hub_not_ready")
                } else {
                    None
                };
                let origin = self.hub.move_origin(&row.agent_id).await;
                move_pending.map_or(origin.map(|_| ()), Err)
            })
            .await;
    }

    pub(super) async fn drive_to(&self, cut: &str, step: MoveStep) {
        for _ in 0..12 {
            let row = self.row(cut);
            if row.step == step {
                return;
            }
            assert!(!row.step.is_terminal(), "expected {step:?}, got {row:?}");
            if row.hold.as_ref().and_then(|hold| hold["code"].as_str()) == Some("hub_not_ready") {
                self.move_caught_up(&row).await;
            }
            self.tick(cut).await;
        }
        panic!("expected {step:?}, got {:?}", self.row(cut));
    }
}

fn snapshot(modules: &[&str]) -> DaemonSnapshot {
    DaemonSnapshot::new(
        1,
        modules.iter().map(|module| json!({"module_id":module,"state":"running","enabled":true,"live":true,"health":"ok"})).collect(),
        modules.iter().map(|module| json!({"module_id":module,"ready":true,"roles":[provider_role()],"control_ops":[],"capabilities":{"provides":["agent-data/v1"],"requires":[]}})).collect(),
    )
}

fn formats(module: &str) -> Option<Formats> {
    let (writes, reads): (&[(&str, &str)], &[&str]) = match module {
        "runner" => (
            &[("agent", "test/v1"), ("session", "test/v1")],
            &["test/v1"],
        ),
        "optional" => (&[("agent", "test/v1")], &["test/v1"]),
        "entorhinal" => (
            &[("session-bindings", "session-bindings/v2")],
            &["session-bindings/v1", "session-bindings/v2"],
        ),
        _ => return None,
    };
    Some(Formats {
        writes: writes
            .iter()
            .map(|(kind, format)| ((*kind).into(), (*format).into()))
            .collect(),
        reads: reads.iter().map(|format| (*format).into()).collect(),
    })
}

pub(super) async fn hang_guard<F: Future>(subject: impl std::fmt::Debug, future: F) -> F::Output {
    // Paused-clock tests can wait on real SQL, but their Tokio timers cannot
    // measure a hang. Use a separate thread only to report a stuck test.
    let (done, pending) = std::sync::mpsc::channel::<()>();
    let (expire, expired) = oneshot::channel();
    let guard = std::thread::spawn(move || {
        if pending.recv_timeout(std::time::Duration::from_secs(30))
            == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        {
            let _ = expire.send(());
        }
    });
    let result = tokio::select! {
        result = future => Some(result),
        _ = expired => None,
    };
    drop(done);
    guard.join().unwrap();
    result.unwrap_or_else(|| panic!("archive fixture hung waiting for {subject:?}"))
}

pub(super) async fn until<F, Fut>(mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !condition().await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("condition not reached");
}
