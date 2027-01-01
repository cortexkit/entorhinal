use super::{broker::*, machine::*, vectors::*, *};
use crate::{
    door_client::Request as DoorRequest,
    hub_membership::tests::{anchor, ChangingRoster},
    hub_moves::{self, Participant},
    move_driver::RefusalLog,
    session_move::restore_plan::plan_session_ref,
    watches::WatchTransport,
};
use async_trait::async_trait;
use entorhinal_core::move_store::MoveStep;
use tokio::sync::{mpsc, oneshot};

mod agent_waiting;
mod catalog_auto_updates;
pub(crate) use catalog_auto_updates::fleet_switch_samples;
mod catalog_connect_ref;
mod catalog_cutover;
mod catalog_github;
mod catalog_remove;
mod catalog_use;
mod failures;
mod hub_members;
mod install_readiness;
mod keep_copy;
mod legacy_archive;
mod member_name_sync;
mod move_record_gone;
mod move_samples;
mod move_watch_lag;
mod paired_app_actions;
mod project_computers;
mod project_register_many;
mod project_removal_receipt;
mod project_remove;
mod project_unplace;
pub(crate) use project_computers::fleet_project_computers;
mod race;
mod readiness_discovery;
mod review;
pub(crate) use project_unplace::unplace_project_fleet_outcome;
mod project_rootless;
pub(crate) use project_rootless::rootless_fleet_outcomes;

fn archive_request(key: &str) -> Value {
    json!({"agent_id":AGENT,"request_key":key,"protection":{"ticket":TICKET}})
}

fn restore_request(archive: &str, key: &str) -> Value {
    json!({"agent_id":AGENT,"archive_id":archive,"request_key":key,"protection":{"ticket":TICKET}})
}

const ARCHIVE: &str = "agent.archive";
const ARCHIVE_STATUS: &str = "agent.archive_status";
const ARCHIVE_WATCH: &str = "agent.archive_watch";
const ARCHIVE_CANCEL: &str = "agent.archive_cancel";
const TARGETS: &str = "agent.archive_targets";
const RESTORE: &str = "agent.restore";
const RESTORE_STATUS: &str = "agent.restore_status";
const RESTORE_WATCH: &str = "agent.restore_watch";
const RESTORE_CANCEL: &str = "agent.restore_cancel";
const SOURCE: &[&str] = &["entorhinal", "runner", "optional"];
const TARGET: &[&str] = &["entorhinal", "runner"];

struct World {
    broker: Arc<Broker>,
    keys: Arc<TestKeys>,
    door: FakeDoor,
    peers: Arc<ChangingRoster>,
}

impl World {
    async fn new() -> Self {
        let world = Self::unseeded();
        world.broker.seed(&world.keys).await;
        world
    }

    fn unseeded() -> Self {
        let keys = Arc::new(TestKeys::new());
        let members = [A, B, C, D].map(|id| anchor(id, &keys)).to_vec();
        let peers = Arc::new(ChangingRoster(tokio::sync::watch::Sender::new(members)));
        Self {
            broker: Arc::new(Broker::default()),
            keys,
            door: FakeDoor::new(author(A)),
            peers,
        }
    }

    fn machine(&self, id: &'static str, modules: &[&'static str]) -> ArchiveMachine {
        ArchiveMachine::new(
            id,
            &self.broker,
            &self.keys,
            &self.door,
            self.peers.clone(),
            modules,
        )
    }
}

async fn call(
    records: &mut Records,
    machine: &ArchiveMachine,
    route: RouteKey,
    op: &str,
    request: Value,
) -> Value {
    let response = machine.call(route, op, request.clone()).await;
    records.call(machine, route, op, request, response)
}

async fn status(
    records: &mut Records,
    machine: &ArchiveMachine,
    op: &str,
    cut: &str,
    kind: &str,
) -> Value {
    let reply = call(records, machine, DIRECT, op, json!({"cut_id":cut})).await;
    assert_eq!(
        reply["result"]["state"]["kind"],
        kind,
        "{reply}, checkpoint: {:?}",
        machine.row(cut)
    );
    reply["result"]["state"].clone()
}

async fn refuse(
    records: &mut Records,
    machine: &ArchiveMachine,
    route: RouteKey,
    op: &str,
    request: Value,
    code: &str,
) -> Value {
    let reply = call(records, machine, route, op, request).await;
    assert_eq!(reply["code"], code, "{op}: {reply}");
    reply
}

async fn admit(
    records: &mut Records,
    machine: &ArchiveMachine,
    route: RouteKey,
    op: &str,
    request: Value,
    alias: &str,
) -> String {
    let reply = call(records, machine, route, op, request).await;
    let cut = reply["result"]["cut_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{op}: {reply}"))
        .to_owned();
    records.alias(&cut, alias);
    cut
}

async fn gate(
    machine: &ArchiveMachine,
    cut: &str,
    method: &str,
    inspect: impl Future<Output = ()>,
) {
    let (entered, resume) = machine.gates.hold(method);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(machine.tick(cut), async {
            entered.await.unwrap();
            inspect.await;
            resume.send(()).unwrap();
        });
    })
    .await
    .unwrap_or_else(|_| panic!("driver did not reach {method}: {:?}", machine.row(cut)));
}

struct Wire(
    mpsc::UnboundedSender<Value>,
    Mutex<Option<oneshot::Receiver<()>>>,
);

#[async_trait]
impl WatchTransport for Wire {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.0.send(serde_json::from_slice(&body).unwrap()).unwrap();
        let waiting = self.1.lock().unwrap().take();
        if let Some(waiting) = waiting {
            waiting.await.unwrap();
        }
        Ok(())
    }

    async fn ended(&self) {
        std::future::pending().await
    }
}

struct Watch<'a> {
    sent: mpsc::UnboundedReceiver<Value>,
    resume: oneshot::Sender<()>,
    task: std::pin::Pin<Box<dyn Future<Output = HandlerOutcome> + 'a>>,
    initial: Value,
}

impl<'a> Watch<'a> {
    async fn start(machine: &'a ArchiveMachine, op: &str, cut: &str, kind: &str) -> Self {
        machine.residence_caught_up().await;
        let (send, mut sent) = mpsc::unbounded_channel();
        let (resume, wait) = oneshot::channel();
        let handler = &machine.machine.handler;
        let body = body(op, json!({"cut_id":cut}));
        let mut task = Box::pin(async move {
            handler
                .serve_watch(&Wire(send, Mutex::new(Some(wait))), &body, DIRECT)
                .await
        });
        let initial = tokio::select! {
            frame = tokio::time::timeout(std::time::Duration::from_secs(5), sent.recv()) => frame.unwrap().unwrap(),
            outcome = &mut task => panic!("watch {op} refused: {outcome:?}"),
        };
        assert_eq!(initial["state"]["kind"], kind);
        Self {
            sent,
            resume,
            task,
            initial,
        }
    }

    async fn finish(
        self,
        records: &mut Records,
        machine: &ArchiveMachine,
        op: &str,
        cut: &str,
        kind: &str,
    ) {
        let Self {
            mut sent,
            resume,
            task,
            initial,
        } = self;
        // Release the first frame's backpressure only once the driver is
        // terminal. Coalescing between these observations is deliberate.
        resume.send(()).unwrap();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .unwrap();
        assert!(matches!(outcome, HandlerOutcome::Streamed));
        let final_frame = sent.recv().await.unwrap();
        assert_eq!(final_frame["state"]["kind"], kind);
        assert!(sent.recv().await.is_none());
        records.push(machine, DIRECT, op, json!({"cut_id":cut}), "frames", json!([
            {"type":"StreamData","body":initial}, {"type":"StreamData","body":final_frame}, {"type":"StreamEnd"}
        ]));
    }
}

fn assert_no_ticket(machine: &ArchiveMachine, cut: &str) {
    let row = machine.row(cut);
    assert!(row.protection_ticket.is_none());
    assert!(row
        .request_body
        .as_ref()
        .unwrap()
        .get("protection")
        .is_none());
    for table in ["agent_move", "registry_journal"] {
        for cells in machine.machine.rows(table) {
            for (column, cell) in cells.iter().enumerate() {
                let bytes = match cell {
                    Cell::Text(text) => text.as_bytes(),
                    Cell::Blob(blob) => blob,
                    _ => continue,
                };
                assert!(
                    !bytes
                        .windows(TICKET.len())
                        .any(|window| window == TICKET.as_bytes()),
                    "ticket in {table} column {column} of row {:?}, checking {:?} {} at {:?}",
                    cells[0],
                    row.kind,
                    row.request_key.as_deref().unwrap_or("no key"),
                    row.step
                );
            }
        }
    }
}

fn read_claim(machine: &ArchiveMachine) -> Value {
    let bytes = machine
        .machine
        .handler
        .agent_where(json!({"agent_id":AGENT}))
        .unwrap();
    let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
    reply["result"].take()
}

async fn claim_ready(machine: &ArchiveMachine, expected: &str) {
    let claim = hang_guard(
        (machine.box_id, "current claim", expected),
        machine.read_watched(AGENT, || async {
            let claim = read_claim(machine);
            if claim["stale"] == true {
                return Err(HandlerError::new(
                    "hub_not_ready",
                    "claim revision has not been verified by the residence watch",
                ));
            }
            Ok(claim)
        }),
    )
    .await
    .unwrap();
    assert_eq!(claim["status"], expected, "{claim}");
    assert_eq!(claim["stale"], false, "{claim}");
    assert!(
        claim["epoch"].as_i64().is_some_and(|epoch| epoch > 0),
        "{claim}"
    );
}

async fn where_(records: &mut Records, machine: &ArchiveMachine, expected: &str) -> Value {
    claim_ready(machine, expected).await;
    let reply = call(
        records,
        machine,
        DIRECT,
        "agent.where",
        json!({"agent_id":AGENT}),
    )
    .await;
    assert_eq!(reply["result"]["status"], expected);
    reply["result"].clone()
}

async fn archive_to_disk(records: &mut Records, a: &ArchiveMachine) -> String {
    let cut = admit(
        records,
        a,
        RELAY,
        ARCHIVE,
        archive_request("archive"),
        "11111111111111111111111111111111",
    )
    .await;
    let watch = Watch::start(a, ARCHIVE_WATCH, &cut, "freezing").await;
    status(records, a, ARCHIVE_STATUS, &cut, "freezing").await;
    gate(a, &cut, "agent_data.export", async {
        status(records, a, ARCHIVE_STATUS, &cut, "saving").await;
    })
    .await;
    a.drive_to(&cut, MoveStep::Exported).await;
    status(records, a, ARCHIVE_STATUS, &cut, "sealing").await;
    a.tick(&cut).await;
    status(records, a, ARCHIVE_STATUS, &cut, "writing").await;
    assert_no_ticket(a, &cut);
    a.tick(&cut).await;
    status(records, a, ARCHIVE_STATUS, &cut, "written").await;
    assert_eq!(where_(records, a, "held_here").await["epoch"], 1);
    a.tick(&cut).await;
    status(records, a, ARCHIVE_STATUS, &cut, "moving_location").await;
    refuse(
        records,
        a,
        DIRECT,
        ARCHIVE_CANCEL,
        json!({"cut_id":cut,"request_key":"late"}),
        "cancel_too_late",
    )
    .await;
    a.tick(&cut).await;
    status(records, a, ARCHIVE_STATUS, &cut, "releasing").await;
    a.tick(&cut).await;
    gate(a, &cut, "cut.release", async {
        assert_eq!(
            status(records, a, ARCHIVE_STATUS, &cut, "releasing").await["waiting_on"],
            json!(["engram"])
        );
    })
    .await;
    status(records, a, ARCHIVE_STATUS, &cut, "done").await;
    watch.finish(records, a, ARCHIVE_WATCH, &cut, "done").await;
    assert_no_ticket(a, &cut);
    assert_eq!(a.row(&cut).archive_id.as_deref(), Some(cut.as_str()));
    let releases = a.releases.lock().unwrap();
    assert_eq!(
        releases
            .iter()
            .map(|(module, _)| module.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        ["optional", "runner"].into()
    );
    for (module, request) in releases.iter() {
        assert_eq!(request["archive"], cut.as_str(), "{module}");
        assert_eq!(request["cutId"], cut.as_str(), "{module}");
    }
    let seal = a
        .door
        .calls()
        .into_iter()
        .find_map(|call| match call.request {
            DoorRequest::Seal(seal) if seal.cut_id == cut => Some(seal),
            _ => None,
        })
        .unwrap();
    let archive = seal.archive.unwrap();
    assert_eq!(archive.ticket.unwrap().0, TICKET);
    let label = a.edits.emitted_label.lock().unwrap().take().unwrap();
    assert_eq!(
        label,
        json!({"agentId":AGENT,"name":"Archive me","computerName":"Computer A","participants":[
            {"module":"entorhinal","format":"session-bindings/v2"},{"module":"optional","format":"test/v1"},{"module":"runner","format":"test/v1"}
        ]})
    );
    records.push(
        a,
        RELAY,
        ARCHIVE,
        json!({"cut_id":cut}),
        "file_label",
        label,
    );
    let plan_ref = plan_session_ref(AGENT, &cut);
    let item = seal
        .items
        .iter()
        .find(|item| item.session_ref == plan_ref)
        .unwrap();
    assert_eq!(item.stream, "reserved:entorhinal");
    let door_calls = a.door.session_calls();
    let (_, admitted) = door_calls
        .iter()
        .find(|(method, params)| method == "session.admit" && params["sessionRef"] == plan_ref)
        .unwrap();
    let hex = admitted["bytes"].as_str().unwrap();
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    assert_eq!(item.digest, entorhinal_catalog::sha256_hex(&bytes));
    let plan: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        plan,
        json!({"v":1,"agentId":AGENT,"participants":[
            {"module":"entorhinal","optional":false,"refs":[{"refKind":"session-bindings","ref":AGENT}],"formats":{"session-bindings":"session-bindings/v2"}},
            {"module":"optional","optional":true,"refs":[{"refKind":"agent","ref":AGENT}],"formats":{"agent":"test/v1"}},
            {"module":"runner","optional":false,"refs":[{"refKind":"agent","ref":AGENT}],"formats":{"agent":"test/v1"}}
        ]})
    );
    records.push(
        a,
        RELAY,
        ARCHIVE,
        json!({"cut_id":cut}),
        "sealed_plan",
        plan,
    );
    cut
}

async fn roundtrip() -> (Vec<u8>, Vec<u8>) {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    let b = world.machine(B, TARGET);
    let c = world.machine(C, &[]);
    claim_ready(&a, "held_here").await;
    claim_ready(&b, "held_elsewhere").await;
    claim_ready(&c, "held_elsewhere").await;
    a.publish_node().await;
    b.publish_node().await;
    c.advertise_node(vec![Participant {
        module: "runner".into(),
        ref_kinds: vec!["agent".into()],
        optional: false,
        formats: None,
    }])
    .await;
    for id in [A, B, C] {
        assert!(a.watched_node(id).await.is_some());
    }
    let mut records = Records::default();
    let display = json!({"agentId":AGENT,"name":"Different display name","computerName":"Different computer","participants":[{"module":"display-only","format":"display/v9"}]});
    *a.edits.display_label.lock().unwrap() = Some(display.clone());
    let archive = archive_to_disk(&mut records, &a).await;
    assert_eq!(
        json!(a.door.archive(&archive).unwrap().archive.label),
        display
    );
    records.push(
        &a,
        RELAY,
        ARCHIVE,
        json!({"cut_id":archive}),
        "restore_display_label",
        display,
    );
    let archived = where_(&mut records, &b, "archived").await;
    assert_eq!(archived["archive_id"], archive.as_str());
    assert_eq!(archived["cut_id"], archive.as_str());
    assert_eq!(archived["epoch"], 2);
    claim_ready(&a, "archived").await;
    refuse(
        &mut records,
        &a,
        DIRECT,
        ARCHIVE,
        archive_request("already-archived"),
        "agent_archived",
    )
    .await;
    let targets = call(&mut records, &a, DIRECT, TARGETS, json!({"agent_id":AGENT})).await;
    let targets = targets["result"]["targets"].as_array().unwrap();
    let target = |id| targets.iter().find(|target| target["box"] == id).unwrap();
    assert_eq!(target(B)["can_take"], true);
    assert!(target(B)["reasons"]
        .as_array()
        .unwrap()
        .contains(&json!({"kind":"different_runner","module":"optional"})));
    assert_eq!(target(C)["can_take"], false);
    assert!(target(C)["reasons"].as_array().unwrap().contains(&json!({"kind":"version_pair_untested","module":"runner","ref_kind":"agent","writes":"test/v1","reads":null})));
    assert_eq!(target(D)["reasons"], json!([{"kind":"unknown"}]));
    claim_ready(&c, "archived").await;
    assert!(a.move_member(E).await.is_none());
    world
        .peers
        .0
        .send_modify(|members| members.push(anchor(E, &world.keys)));
    let late = world.machine(E, &[]);
    claim_ready(&late, "archived").await;
    until(|| async { a.move_member(E).await.is_some() }).await;
    // Use a separate target store for negative checks so its failed row
    // cannot satisfy the archive-target label lookup.
    let missing = world.machine(C, &["entorhinal"]);
    claim_ready(&missing, "archived").await;
    let failing = world.machine(B, TARGET);
    claim_ready(&failing, "archived").await;
    let restore_failures = Box::pin(failures::restore(&archive, &failing, &missing)).await;

    let cut = admit(
        &mut records,
        &b,
        DIRECT,
        RESTORE,
        restore_request(&archive, "restore"),
        "22222222222222222222222222222222",
    )
    .await;
    let watch = Watch::start(&b, RESTORE_WATCH, &cut, "taking_over").await;
    status(&mut records, &b, RESTORE_STATUS, &cut, "taking_over").await;
    b.tick(&cut).await;
    assert_no_ticket(&b, &cut);
    b.tick(&cut).await;
    assert_eq!(
        b.row(&cut).plan["formats"],
        json!({"entorhinal":{"session-bindings":"session-bindings/v2"},"optional":{"agent":"test/v1"},"runner":{"agent":"test/v1"}})
    );
    assert_eq!(
        b.row(&cut).plan["participants"],
        a.row(&archive).plan["participants"]
    );
    status(&mut records, &b, RESTORE_STATUS, &cut, "checking").await;
    let (checked, resume_check) = b.gates.hold("agent_data.diverged");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(b.tick(&cut), async {
            checked.await.unwrap();
            let checking = status(&mut records, &b, RESTORE_STATUS, &cut, "checking").await;
            assert_eq!(
                checking["missing"],
                json!([{"module":"optional","optional":true,"reason":"absent"}])
            );
            let (importing, resume_import) = b.gates.hold("agent_data.import");
            resume_check.send(()).unwrap();
            importing.await.unwrap();
            status(&mut records, &b, RESTORE_STATUS, &cut, "importing").await;
            resume_import.send(()).unwrap();
        });
    })
    .await
    .expect("restore did not reach checking or importing");
    status(&mut records, &b, RESTORE_STATUS, &cut, "claiming").await;
    b.tick(&cut).await;
    refuse(
        &mut records,
        &b,
        DIRECT,
        RESTORE_CANCEL,
        json!({"cut_id":cut,"request_key":"late"}),
        "cancel_too_late",
    )
    .await;
    b.tick(&cut).await;
    assert_eq!(b.row(&cut).step, MoveStep::Claimed);
    status(&mut records, &b, RESTORE_STATUS, &cut, "activating").await;
    b.tick(&cut).await;
    b.tick(&cut).await;
    status(&mut records, &b, RESTORE_STATUS, &cut, "releasing").await;
    b.tick(&cut).await;
    status(&mut records, &b, RESTORE_STATUS, &cut, "done").await;
    watch
        .finish(&mut records, &b, RESTORE_WATCH, &cut, "done")
        .await;
    for (method, source) in [
        ("agent_data.diverged", Value::Null),
        ("agent_data.import", json!(archive)),
        ("agent_data.activate", json!(archive)),
    ] {
        let calls = b.participants["runner"].wire_calls();
        let (_, params) = calls.iter().find(|(op, _)| op == method).unwrap();
        assert_eq!(params["cutId"], cut.as_str());
        assert_eq!(params["sourceCutId"], source, "{method}");
    }
    assert_no_ticket(&b, &cut);
    for validator in [&a, &c, &late] {
        let observed = where_(&mut records, validator, "held_elsewhere").await;
        assert_eq!(observed["holder"], B);
        assert_eq!(observed["epoch"], 3);
        assert_eq!(observed["cut_id"], cut.as_str());
    }
    refuse(
        &mut records,
        &a,
        DIRECT,
        RESTORE,
        restore_request(&archive, "second-restore"),
        "archive_superseded",
    )
    .await;
    ArchiveMachine::close_all([a, b, c, late, missing, failing]).await;
    (records.bytes(), restore_failures)
}

#[tokio::test]
#[should_panic(expected = "call close().await before dropping a hub-connected Machine")]
async fn hub_connected_machine_requires_close_even_after_tasks_stop() {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    // Drain the tasks first so a scratch-folder deletion error cannot mask the guard.
    crate::tests::stop_store_tasks(&a.machine.handler).await;
    drop(a);
}

#[tokio::test]
async fn recorder_waits_for_hub_residence_catch_up() {
    let world = World::new().await;
    let b = world.machine(B, TARGET);
    b.publish_node().await;

    let (held, resume) = world.broker.residence_delivery.hold(A);
    let a = world.machine(A, SOURCE);
    tokio::time::timeout(std::time::Duration::from_secs(10), held)
        .await
        .expect("A did not reach the residence delivery gate")
        .unwrap();
    assert!(!a.hub.ready());

    // Give the recorder's node lookup a turn while A cannot finish its replay.
    let mut lookup = Box::pin(a.watched_node(B));
    assert!(futures_util::poll!(&mut lookup).is_pending());
    resume.send(()).unwrap();
    assert_eq!(lookup.await.unwrap().box_id, B);
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn recorder_wakes_when_membership_retry_confirms_a_node() {
    // Another delivery could wake the recorder and hide the missing node wake.
    let world = World::unseeded();
    let b = world.machine(B, TARGET);
    b.publish_node().await;

    let (log_head, resume_log) = world.broker.log_head.hold(A);
    let a = world.machine(A, SOURCE);
    let health = &a.machine.handler.health;
    health
        .park_residence_periodic_retry
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let apply = &health.hub.movement.residence_apply;
    let delivery = apply.try_lock().unwrap();
    let head = world.broker.head();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        // Get the tail to the head gate before the KV verifier can read the head.
        log_head.await.unwrap();
        drop(delivery);
        a.progress
            .clone()
            .wait_for(|seen| *seen == Some(head))
            .await
            .unwrap();
        assert!(!a.hub.ready());
        assert!(a.hub.kv_delivery_held(&hub_moves::node_key(B)));

        // Let membership become ready but hold the node retry until the lookup
        // needs a new notification. There will be no further broker deliveries.
        let retry = apply.lock().await;
        resume_log.send(()).unwrap();
        a.residence_caught_up().await;
        let (waiting, resume_lookup) = a.gates.hold("move.catch_up");
        let mut lookup = Box::pin(a.watched_node(B));
        tokio::select! {
            _ = &mut lookup => panic!("node lookup returned before its retry"),
            result = waiting => result.unwrap(),
        }
        resume_lookup.send(()).unwrap();
        assert!(futures_util::poll!(&mut lookup).is_pending());
        drop(retry);
        lookup.await
    })
    .await;

    let confirmed = a.hub.watched_node(B).await;
    ArchiveMachine::close_all([a, b]).await;
    assert_eq!(confirmed.unwrap().unwrap().box_id, B);
    assert_eq!(
        result
            .expect("node retry confirmed B without waking the recorder")
            .unwrap()
            .box_id,
        B
    );
}

#[tokio::test]
async fn recorder_waits_for_the_node_watch_after_residence_is_ready() {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    a.residence_caught_up().await;
    let b = world.machine(B, TARGET);
    // Publish after A's membership is ready so the setup doesn't depend on
    // when the watch retries a node it deferred during startup.
    b.publish_node().await;
    a.residence_caught_up().await;

    let key = hub_moves::node_key(B);
    let store = a.machine.store();
    let cached = store.hub_kv_cached(&key).unwrap().unwrap();
    let bytes = cached.value.unwrap();
    let revision = world.broker.head() as u64 + 1;
    // Let SQLite see the next revision of B's node before its watch does.
    assert!(store
        .record_hub_kv(&key, revision, Some((&bytes, cached.body.as_ref())), 700)
        .unwrap());
    drop(store);
    assert!(a.hub.ready());

    let (waiting, resume) = a.gates.hold("move.catch_up");
    let mut lookup = Box::pin(a.watched_node(B));
    tokio::select! {
        _ = &mut lookup => panic!("node lookup returned before its watch caught up"),
        result = waiting => result.unwrap(),
    }

    resume.send(()).unwrap();
    assert_eq!(
        world.broker.write(&key, cached.revision, bytes).unwrap(),
        revision
    );
    assert_eq!(lookup.await.unwrap().box_id, B);
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn served_agent_archive_v1_records_match_published_files() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let log = trace.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || Trace(log.clone()))
        .finish();
    let _capture = tracing::subscriber::set_default(subscriber);
    tracing::info!("archive recorder started");
    // Another test can cause tracing to skip the seal warning, so also check
    // the fields the driver chose to log before tracing applies its filters.
    let ((), refusals) = RefusalLog::capture(Box::pin(async {
        let (roundtrip, restore_failures) = Box::pin(roundtrip()).await;
        verify(BTreeMap::from([
            ("roundtrip.json", roundtrip),
            ("admission.json", Box::pin(failures::admission()).await),
            ("source-failures.json", Box::pin(failures::source()).await),
            ("restore-failures.json", restore_failures),
            ("race.json", Box::pin(race::run()).await),
            ("kept-chat-copy.json", Box::pin(keep_copy::record()).await),
        ]));
    }))
    .await;
    assert!(
        refusals
            .iter()
            .any(|line| line.contains("op=\"cut.seal\";code=\"archive_ticket_unknown\";")),
        "expected the sample's seal refusal warning"
    );
    assert!(
        refusals.iter().all(|line| !line.contains(TICKET)),
        "archive ticket reached a move refusal warning"
    );

    let log = trace.lock().unwrap();
    let log = String::from_utf8_lossy(&log);
    assert!(log.contains("archive recorder started"));
    assert!(
        !log.contains(TICKET),
        "archive ticket reached tracing output"
    );
}

struct Trace(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Trace {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
