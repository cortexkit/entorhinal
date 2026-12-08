use super::*;
use crate::{
    fleet_record::UnverifiedRecord,
    hub_identity_log::{IdentityLog, Link, LogTransport, PlannedAppend},
    hub_write::{self, tests::TestKeys, KvEntry, Replanned, Transport},
    ProjectsHandler,
};
use cortexkit_claustrum_client::ClaustrumCredentialResolver;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_core::{hub_store::HubAttemptWrite, RegistryStore};
use std::{future::pending, sync::Mutex as StdMutex};
use subc_client_rs::HandlerOutcome;
use tokio::sync::{oneshot, Barrier};

const A: &str = "0123456789abcdef0123456789abcdef";
const B: &str = "fedcba9876543210fedcba9876543210";
const C: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BASE: i64 = 17;

#[tokio::test]
async fn hub_reader_regression_epoch_feed_only_receives_epoch_and_join_keys() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let leaf = rig.a.leaf.clone();
    let mut feed = Feed::epoch(leaf.health.clone(), move |_| {
        let leaf = leaf.clone();
        async move {
            Binding {
                session: leaf.session(),
                changes: None,
            }
            .epoch_watch(A)
            .await
        }
    });
    assert!(matches!(
        within(feed.next_event()).await,
        FeedEvent::Connected
    ));
    for key in [
        "role.connector_home",
        "residence.agent_0000000000000042",
        "epoch",
    ] {
        rig.kv.put(key, "record".into()).await.unwrap();
    }
    let request = format!("wrapreq.{B}");
    rig.kv.put(&request, "request".into()).await.unwrap();
    for key in [
        format!("wrap.2.mint.{B}"),
        format!("wrapjoin.{B}.request"),
        format!("wrap.2.mint.{A}"),
        format!("wrapjoin.{A}.request"),
    ] {
        rig.kv.put(&key, "wrap".into()).await.unwrap();
    }
    assert!(matches!(within(feed.next()).await, KvDelivery::CaughtUp));
    for key in [
        "epoch".into(),
        request,
        format!("wrap.2.mint.{A}"),
        format!("wrapjoin.{A}.request"),
    ] {
        assert!(matches!(within(feed.next()).await, KvDelivery::Entry(entry) if entry.key == key));
    }
}

struct Leaf {
    box_id: BoxId,
    client: async_nats::Client,
    health: Arc<HealthGauges>,
    gate: StdMutex<Option<Gate>>,
    refuse_log_kind_after: StdMutex<Option<(&'static str, usize)>>,
    sends: StdMutex<Vec<(u64, String, Vec<u8>)>>,
    reads: StdMutex<Vec<u64>>,
    requests: StdMutex<Vec<String>>,
    refuse_kv: std::sync::atomic::AtomicBool,
    epoch_gate: StdMutex<Option<(String, Gate)>>,
    head_gate: StdMutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

enum Gate {
    Race(Arc<Barrier>),
    LoseAck(oneshot::Sender<()>, oneshot::Receiver<()>),
    HoldKv {
        held: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
        settled: oneshot::Sender<Result<u64, String>>,
    },
}

impl Leaf {
    fn session(&self) -> Session {
        Session::new(self.client.clone(), self.health.clone())
    }
}

impl LogTransport for Leaf {
    async fn seed_session(&self, _deadline: Instant) -> Result<Option<Session>, HandlerError> {
        Ok(Some(self.session()))
    }

    async fn kv_published_at(
        &self,
        key: &str,
        revision: u64,
        deadline: Instant,
    ) -> Result<Option<i64>, HandlerError> {
        self.session()
            .kv_published_at(key, revision, deadline)
            .await
    }
    fn tail(self: &Arc<Self>, applied: u64) -> Feed<LogDelivery> {
        let leaf = self.clone();
        Feed::log(self.health.clone(), applied, move |cursor| {
            Binding {
                session: leaf.session(),
                changes: None,
            }
            .tail(cursor.unwrap())
        })
    }

    async fn join_keys(
        &self,
        prefix: &str,
        deadline: Instant,
    ) -> Result<Vec<String>, HandlerError> {
        self.requests.lock().unwrap().push(format!("keys:{prefix}"));
        self.session().join_keys(prefix, deadline).await
    }
}

impl Transport for Leaf {
    async fn log_entry(
        &self,
        position: u64,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        self.reads.lock().unwrap().push(position);
        self.requests
            .lock()
            .unwrap()
            .push(format!("log:{position}"));
        self.session().log_entry(position, deadline).await
    }

    async fn log_head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.requests.lock().unwrap().push("head".into());
        let gate = self.head_gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            let _ = release.await;
        }
        self.session().log_head(deadline).await
    }

    async fn kv_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<KvEntry>, HandlerError> {
        self.requests.lock().unwrap().push(format!("read:{key}"));
        Transport::kv_entry(&self.session(), key, deadline).await
    }

    async fn kv_fence_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<KvEntry>, HandlerError> {
        self.requests.lock().unwrap().push(format!("fence:{key}"));
        self.session().kv_fence_entry(key, deadline).await
    }

    async fn send(
        &self,
        write: &HubAttemptWrite,
        id: &str,
        deadline: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        self.requests
            .lock()
            .unwrap()
            .push(format!("write:{}", write.key));
        if write.key != LOG_SUBJECT {
            if self.refuse_kv.load(Ordering::Acquire) {
                return Err(unavailable("fixture stopped residence before send"));
            }
            if write.value.is_empty() {
                self.session()
                    .delete(&write.key, write.expected, id, deadline)
                    .await?;
                return Ok(None);
            }
            let gate = {
                let mut configured = self.epoch_gate.lock().unwrap();
                if configured.as_ref().is_some_and(|(key, _)| {
                    write.key.starts_with(key) || write.request_key.starts_with(key)
                }) {
                    configured.take().map(|(_, gate)| gate)
                } else {
                    None
                }
            };
            if let Some(Gate::Race(barrier)) = &gate {
                barrier.wait().await;
            }
            if let Some(Gate::HoldKv {
                held,
                release,
                settled,
            }) = gate
            {
                let (reply, waiting) = oneshot::channel();
                let session = self.session();
                let write = write.clone();
                let id = id.to_owned();
                tokio::spawn(async move {
                    held.send(()).unwrap();
                    release.await.unwrap();
                    let outcome = session
                        .update(
                            &write.key,
                            write.value,
                            write.expected,
                            &id,
                            Instant::now() + Duration::from_secs(5),
                        )
                        .await;
                    settled
                        .send(outcome.as_ref().copied().map_err(|e| e.code.clone()))
                        .unwrap();
                    let _ = reply.send(outcome.map(Some));
                });
                return waiting.await.unwrap();
            }
            let revision = self
                .session()
                .update(
                    &write.key,
                    write.value.clone(),
                    write.expected,
                    id,
                    deadline,
                )
                .await?;
            if let Some(Gate::LoseAck(committed, release)) = gate {
                committed.send(()).unwrap();
                release.await.unwrap();
            }
            return Ok(Some(revision));
        }
        let record = UnverifiedRecord::parse(LOG_SUBJECT, &write.value).unwrap();
        assert_eq!(record.header().writer, self.box_id.to_string());
        assert_eq!(record.header().entry_id, id);
        if self
            .refuse_log_kind_after
            .lock()
            .unwrap()
            .is_some_and(|(kind, remaining)| record.header().kind == kind && remaining == 0)
        {
            return Err(HandlerError::new(
                "hub_write_refused",
                "fixture refused the next entry",
            ));
        }
        self.sends
            .lock()
            .unwrap()
            .push((write.expected, id.into(), write.value.clone()));
        let gate = self.gate.lock().unwrap().take();
        if let Some(Gate::Race(barrier)) = &gate {
            barrier.wait().await;
        }
        let position = self
            .session()
            .append(write.value.clone(), write.expected, id, deadline)
            .await?;
        // Count successful appends, not attempts that must be retried at a new head.
        if let Some((kind, remaining)) = self.refuse_log_kind_after.lock().unwrap().as_mut() {
            if record.header().kind == *kind {
                *remaining = remaining.saturating_sub(1);
            }
        }
        if let Some(Gate::LoseAck(committed, release)) = gate {
            // The real hub committed the publish. Withhold its acknowledgement
            // until the other computer has appended at the next position.
            committed.send(()).unwrap();
            release.await.unwrap();
            return Err(unsettled(id));
        }
        Ok(Some(position))
    }
}

#[async_trait::async_trait]
impl crate::agent_reads::FeedClock for FrozenFeedClock {
    async fn sleep(&self, _: Duration) {
        pending::<()>().await;
    }
}

struct FrozenFeedClock;

async fn leaf(
    rig: &mut Rig,
    hub_port: u16,
    name: &str,
    id: &str,
    health: Arc<HealthGauges>,
) -> Arc<Leaf> {
    let prefix = format!("ckdel.{id}.entorhinal");
    let ports = rig
        .start(
            name,
            &format!(
                r#"
        server_name: {name}
        leafnodes {{ remotes: [{{ url: "nats-leaf://127.0.0.1:{hub_port}" }}] }}
        authorization {{ users: [{{ user: test, pass: test, permissions: {{
            publish: ["$JS.hub.API.>", "ck.fleet.idlog", "$JS.FC.>"],
            subscribe: ["{prefix}.>"]
        }} }}] }}
    "#
            ),
            false,
        )
        .await;
    let client = async_nats::ConnectOptions::new()
        .user_and_password("test".into(), "test".into())
        .custom_inbox_prefix(prefix)
        .connect(format!("127.0.0.1:{}", ports.client))
        .await
        .unwrap();
    let leaf = Arc::new(Leaf {
        box_id: id.parse().unwrap(),
        client,
        health,
        gate: StdMutex::default(),
        refuse_log_kind_after: StdMutex::default(),
        sends: StdMutex::default(),
        reads: StdMutex::default(),
        head_gate: StdMutex::default(),
        requests: StdMutex::default(),
        refuse_kv: std::sync::atomic::AtomicBool::new(false),
        epoch_gate: StdMutex::default(),
    });
    within(async {
        while leaf.session().log().await.is_err() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    leaf
}

fn store(rig: &Rig, name: &str) -> RegistryStore {
    RegistryStore::open(&store_descriptor(rig, name)).unwrap()
}

fn store_descriptor(rig: &Rig, name: &str) -> StorageDescriptor {
    let dir = rig.dir.join(name);
    fs::create_dir_all(&dir).unwrap();
    StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: format!("{}-{name}", rig.dir.file_name().unwrap().to_string_lossy()),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.join("store.db").to_str().unwrap().into(),
        },
    }
}

fn handler(store: RegistryStore, id: &str) -> ProjectsHandler {
    store.apply_entry("agent.cutover", "{}", "test", None, |tx| {
        tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=?1,last_applied_position=?1,last_seen_head=?1", [BASE])?;
        Ok(())
    }).unwrap();
    let mut handler = ProjectsHandler::with_runtime(id.into(), || 700);
    handler.feed_clock = Arc::new(FrozenFeedClock);
    *handler.store.lock().unwrap() = Some(store);
    handler
}

fn activate(
    handler: &ProjectsHandler,
    leaf: Arc<Leaf>,
    keys: &Arc<TestKeys>,
) -> Arc<IdentityLog<Leaf, TestKeys>> {
    activate_with_members(handler, leaf, keys, &[A, B, C])
}

fn activate_with_members(
    handler: &ProjectsHandler,
    leaf: Arc<Leaf>,
    keys: &Arc<TestKeys>,
    members: &[&str],
) -> Arc<IdentityLog<Leaf, TestKeys>> {
    Arc::new(
        handler
            .activate_hub_identity_log(
                leaf.box_id.clone(),
                Link {
                    transport: leaf,
                    trust: keys.clone(),
                    signer: Arc::new(ClaustrumCredentialResolver::with_target(keys.clone(), 0)),
                    vault: keys.clone(),
                    peers: Arc::new(crate::hub_membership::tests::Roster(
                        members
                            .iter()
                            .map(|id| crate::hub_membership::tests::anchor(id, keys))
                            .collect(),
                    )),
                },
            )
            .unwrap(),
    )
}

fn body(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":method,"params":params})).unwrap()
}

fn result(outcome: HandlerOutcome) -> Value {
    let HandlerOutcome::Response(bytes) = outcome else {
        panic!("identity read did not succeed: {outcome:?}")
    };
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
}

async fn through(handler: &ProjectsHandler, sequence: u64) {
    let position = BASE + sequence as i64;
    loop {
        let notified = handler.commits.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if handler
            .with_store(RegistryStore::identity_log_status)
            .unwrap()
            .last_applied_position
            >= position
        {
            return;
        }
        notified.await;
    }
}

#[derive(Clone)]
struct AgentOperation {
    method: &'static str,
    params: Value,
    time: i64,
    new_id: Option<String>,
}

impl AgentOperation {
    fn create(index: u64, name: String) -> Self {
        Self {
            method: "agent.create",
            params: json!({"name":name,"role":"assistant","tag":"test","request_key":format!("request-{index}")}),
            time: 700 + index as i64,
            new_id: Some(format!("agent_{index:016x}")),
        }
    }

    fn key(&self) -> &str {
        self.params["request_key"].as_str().unwrap()
    }

    fn preview(
        &self,
        store: &RegistryStore,
        time: i64,
        id: Option<&str>,
    ) -> Result<Value, HandlerError> {
        // Run the real mutation against this replica's store. Capture its
        // serialized log entry, then roll back without committing or publishing.
        let captured = Arc::new(StdMutex::new(None));
        let slot = captured.clone();
        let response = store.preview_hub_write(
            format!("test-preview-{}", self.key()),
            move |bytes, _| *slot.lock().unwrap() = Some(bytes),
            || {
                store
                    .with_principal("test")
                    .agent_mutation_with_id(self.method, self.params.clone(), time, id)
                    .map_err(HandlerError::from)
            },
        );
        let error = response.expect_err("preview must not commit");
        if error.code != "hub_write_preview" {
            return Err(error);
        }
        let bytes = captured.lock().unwrap().take().unwrap();
        Ok(serde_json::from_slice(&bytes).unwrap())
    }

    fn plan<'a>(&'a self, node: &'a Node) -> Invocation<'a> {
        let expected = node
            .log
            .sql
            .test_store()
            .identity_log_status()
            .map(|status| {
                crate::hub_identity_log::hub_sequence(node.log.base, status.last_applied_position)
                    .unwrap()
            })
            .unwrap();
        let store = node.handler.with_store(|store| Ok(store.clone())).unwrap();
        let body = self
            .preview(&store, self.time, self.new_id.as_deref())
            .unwrap();
        Invocation {
            operation: self,
            expected,
            body,
            log: &node.log,
        }
    }
}

struct Invocation<'a> {
    operation: &'a AgentOperation,
    expected: u64,
    body: Value,
    log: &'a IdentityLog<Leaf, TestKeys>,
}

impl Invocation<'_> {
    async fn append(&self) -> Result<hub_write::Landed, HandlerError> {
        self.append_before(Instant::now() + Duration::from_secs(5))
            .await
    }

    async fn append_before(&self, deadline: Instant) -> Result<hub_write::Landed, HandlerError> {
        let operation = self.operation.clone();
        let request_key = operation.key().to_owned();
        let digest = hub_write::params_digest(operation.method, &operation.params).unwrap();
        self.log
            .append(
                PlannedAppend {
                    request_key: &request_key,
                    params_digest: &digest,
                    writer_ep: 0,
                    expected: self.expected,
                    body: self.body.clone(),
                },
                move |store, saved| {
                    let time = saved["row"]["updated_at_ms"].as_i64().unwrap();
                    let id = operation
                        .new_id
                        .as_ref()
                        .map(|_| saved["agent_id"].as_str().unwrap());
                    match operation.preview(store, time, id) {
                        Ok(body) => Ok(Replanned::Body(body)),
                        Err(error) if error.code == "name_conflict" => {
                            Ok(Replanned::Refused(error))
                        }
                        Err(error) => Err(error),
                    }
                },
                deadline,
            )
            .await
    }
}

struct Node {
    handler: ProjectsHandler,
    leaf: Arc<Leaf>,
    log: Arc<IdentityLog<Leaf, TestKeys>>,
}

struct IdentityRig {
    a: Node,
    b: Node,
    keys: Arc<TestKeys>,
    stream: jetstream::stream::Stream,
    kv: kv::Store,
    hub_port: u16,
    leaf_port: u16,
    _processes: Rig,
}

impl IdentityRig {
    fn arm_race(&self) {
        let race = Arc::new(Barrier::new(2));
        for leaf in [&self.a.leaf, &self.b.leaf] {
            *leaf.gate.lock().unwrap() = Some(Gate::Race(race.clone()));
        }
    }

    async fn advertise_shared_ops(&self, box_id: &str, ops: Option<&[&str]>, id: String) {
        use crate::fleet_record::{self, Header};

        let key = crate::hub_moves::node_key(box_id);
        let body = json!(crate::hub_moves::Node {
            v: 1,
            box_id: box_id.into(),
            participants: vec![],
            engram_hub_cuts: false,
            shared_ops: ops.map(|ops| ops.iter().map(|op| (*op).to_owned()).collect()),
            install_pin_digest: None,
            install_incarnation_digest: None,
            install_trust_waiting: None,
            written_at: 100,
        });
        let signer = ClaustrumCredentialResolver::with_target(self.keys.clone(), 0);
        let node = if box_id == A { &self.a } else { &self.b };
        let deadline = Instant::now() + Duration::from_secs(8);
        let bytes = fleet_record::prepare(
            &signer,
            self.keys.as_ref(),
            &Header {
                kind: "node".into(),
                key: key.clone(),
                writer: box_id.into(),
                writer_ep: node.log.writer_episode(deadline).await.unwrap(),
                entry_id: id,
            },
            &body,
        )
        .await
        .unwrap();
        self.kv
            .put(key.clone(), bytes.into_bytes().into())
            .await
            .unwrap();
        let read = self
            .a
            .log
            .kv_fence_entry(&key, deadline)
            .await
            .unwrap()
            .unwrap();
        let accepted = self
            .a
            .log
            .verify_kv(
                &key,
                &read.value.unwrap(),
                crate::hub_membership::Sight::FirstOrAfterGap,
                deadline,
            )
            .await
            .unwrap();
        assert_eq!(accepted.body, body);
    }

    async fn new() -> Option<Self> {
        Self::new_with_members(&[A, B, C]).await
    }

    async fn new_with_members(members: &[&str]) -> Option<Self> {
        match Command::new("nats-server").arg("-v").output() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                eprintln!("nats-server not installed; skipping live hub identity-log rig");
                return None;
            }
            result => {
                let version = result.unwrap();
                assert!(version.status.success());
                eprintln!(
                    "identity-log rig: {}",
                    String::from_utf8_lossy(&version.stdout).trim()
                );
            }
        }
        let mut rig = Rig::new();
        let hub_ports = rig
            .start(
                "hub",
                &format!(
                    r#"
        server_name: hub
        jetstream {{ domain: hub, store_dir: {:?} }}
        leafnodes {{ listen: "127.0.0.1:-1", no_advertise: true }}
    "#,
                    rig.dir.join("log").to_string_lossy()
                ),
                true,
            )
            .await;
        let admin = admin_context(hub_ports.client).await;
        let stream = admin
            .create_stream(jetstream::stream::Config {
                name: LOG_STREAM.into(),
                subjects: vec![LOG_SUBJECT.into()],
                allow_direct: true,
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .unwrap();
        let kv = admin
            .create_key_value(kv::Config {
                bucket: BUCKET.into(),
                history: 1,
                max_value_size: MAX_KV_VALUE,
                max_bytes: MAX_KV_BYTES,
                ..Default::default()
            })
            .await
            .unwrap();

        let a = handler(store(&rig, "box-a"), A);
        let b = handler(store(&rig, "box-b"), B);
        let leaf_port = hub_ports.leaf.unwrap();
        let leaf_a = leaf(&mut rig, leaf_port, "leaf-a", A, a.health.clone()).await;
        let leaf_b = leaf(&mut rig, leaf_port, "leaf-b", B, b.health.clone()).await;
        let keys = Arc::new(TestKeys::new());
        let log_a = activate_with_members(&a, leaf_a.clone(), &keys, members);
        let log_b = activate_with_members(&b, leaf_b.clone(), &keys, members);
        // Finish the empty-log startup scan before recording exact reads spent
        // on contention and lost acknowledgments below.
        within(async {
            while !log_a.membership_ready() || !log_b.membership_ready() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        Some(Self {
            a: Node {
                handler: a,
                leaf: leaf_a,
                log: log_a,
            },
            b: Node {
                handler: b,
                leaf: leaf_b,
                log: log_b,
            },
            keys,
            stream,
            kv,
            hub_port: hub_ports.client,
            leaf_port,
            _processes: rig,
        })
    }
}

mod avatar_manifest;
mod epochs;
mod hub_join;
mod hub_move;
mod residence;
mod retirement;

async fn catalog_agent_fixture(rig: &IdentityRig) -> String {
    *rig.a.handler.hub_shared_log.lock().unwrap() = Some(rig.a.log.clone());
    let agent = AgentOperation::create(44, "Catalog assistant".into());
    let landed = agent.plan(&rig.a).append().await.unwrap().position.unwrap();
    within(async {
        tokio::join!(
            through(&rig.a.handler, landed),
            through(&rig.b.handler, landed)
        );
    })
    .await;
    residence::residence(&rig.a, Arc::default());
    within(async {
        while !rig.a.handler.residence().unwrap().ready() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    agent.new_id.unwrap()
}

#[tokio::test]
async fn hub_catalog_agent_install_preserves_local_generation() {
    use entorhinal_core::agent::consent::{
        Authorization, ConsentCommit, ConsentRequest, RequestIdentity, RequestState,
    };
    use entorhinal_core::catalog_agent::{
        CatalogSpec, CatalogTarget, PreparedPackage, PreparedPlan,
    };
    use entorhinal_core::catalog_grants::{Operation, PublisherGrant};
    let Some(rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let agent = catalog_agent_fixture(&rig).await;
    let store = rig.a.log.sql.test_store();
    let peer = rig.b.log.sql.test_store();
    let pin = crate::catalog_agent::tests::removal_fixture_pin(
        &store,
        "@example/hub-skill",
        "1.0.0",
        true,
        &[],
    );
    let plan_id = "plan:hub-install";
    store
        .catalog_create_plan(
            plan_id,
            &agent,
            CatalogTarget::Agent(agent.clone()),
            "install",
            CatalogSpec {
                package: pin.name.clone(),
                range: "^1.0.0".into(),
            },
            100,
        )
        .unwrap();
    store
        .catalog_save_prepared(
            plan_id,
            &agent,
            &PreparedPlan {
                packages: vec![PreparedPackage {
                    pin: pin.clone(),
                    trust: "trusted".into(),
                    capabilities: vec![],
                    has_scripts: false,
                    root_certified: false,
                }],
                moves: json!({}),
                connect_ref: None,
                checks: vec![],
            },
        )
        .unwrap();
    store
        .catalog_plan_ready(plan_id, &agent, vec![pin.clone()], 200)
        .unwrap();
    store
        .insert_publisher_grant(
            &PublisherGrant {
                id: "hub-grant".into(),
                publisher_fingerprint: pin.publisher_fingerprint.clone(),
                operation: Operation::Install,
                placement_agent_id: agent.clone(),
                ceiling: vec![],
                card_ref: None,
                granted_at_ms: 100,
                revoked_at_ms: None,
            },
            &json!("fixture"),
        )
        .unwrap();
    let target = store.catalog_install_target(plan_id, &agent).unwrap();
    let commit = ConsentCommit {
        request: ConsentRequest {
            identity: RequestIdentity {
                agent_id: agent.clone(),
                tool: "catalog_install".into(),
                request_key: plan_id.into(),
            },
            args_digest: "install-args".into(),
            scope_ref: "scope".into(),
            scope_epoch: 1,
            created_at_ms: 700,
            elicitation_id: None,
            settlement: None,
            state: RequestState::Awaiting,
            outcome: None,
        },
        authorization: Authorization::PublisherGrants {
            ids: vec!["hub-grant".into()],
        },
        action: "catalog_install".into(),
        target: json!({"target":target}),
        granted: None,
        now_ms: 700,
    };
    let bytes = rig
        .a
        .handler
        .catalog_install_write_wait(
            plan_id.into(),
            commit,
            Instant::now() + Duration::from_secs(8),
        )
        .await
        .unwrap();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    let id = reply["result"]["generation_id"].as_str().unwrap();
    let generation = store
        .catalog_generation(id, &agent)
        .expect("returned install generation must exist on writer");
    assert_eq!(generation.closure.as_slice(), std::slice::from_ref(&pin));
    assert_eq!(generation.installed_by.as_deref(), Some("grant"));
    within(async {
        while peer.catalog_pins(&agent).unwrap().as_slice() != std::slice::from_ref(&pin) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(peer.catalog_agent_generations(&agent).unwrap().is_empty());
}

#[tokio::test]
async fn hub_catalog_agent_proposals_require_each_card_and_keep_approval_on_writer() {
    use crate::catalog_agent::tests::{serve_script_free_skill, target_for_fleet_test};
    use crate::fake_cingulate::{Effect, FakeCingulate};
    use crate::tool_provider::tests::tool_result;
    use entorhinal_core::catalog_grants::{Operation, PublisherGrant};
    use entorhinal_core::catalog_install_target::{InstalledBy, CUTOVER, INSTALL_SET};

    const FIRST: &str = "@example/hello-skill";
    const SECOND: &str = "@example/second-skill";

    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let agent = catalog_agent_fixture(&rig).await;
    let store = rig.a.log.sql.test_store();
    let peer = rig.b.log.sql.test_store();
    rig.advertise_shared_ops(A, Some(&[CUTOVER, INSTALL_SET]), "31".repeat(16))
        .await;
    rig.advertise_shared_ops(B, Some(&[CUTOVER, INSTALL_SET]), "32".repeat(16))
        .await;
    let cingulate = FakeCingulate::new();
    cingulate.set_now(700);
    let handler = &mut rig.a.handler;
    let registry = target_for_fleet_test(handler).await;
    let second = serve_script_free_skill(&registry, SECOND, "1.0.0");
    let fingerprint = second["status"]["record"]["publisher_key"]
        .as_str()
        .unwrap();
    let grant = PublisherGrant {
        id: "legacy-grant".into(),
        publisher_fingerprint: fingerprint.into(),
        operation: Operation::Install,
        placement_agent_id: agent.clone(),
        ceiling: vec!["cap/example.read@1".into()],
        card_ref: None,
        granted_at_ms: 100,
        revoked_at_ms: None,
    };
    store
        .insert_publisher_grant(&grant, &json!("fixture"))
        .unwrap();
    crate::agent_requests::apply_for_test(handler, json!({"agent_requests":"ask_allow_always"}))
        .await;
    handler.consent_connector = Arc::new(cingulate.clone());
    let stamp = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":"prefrontal"},
        "ref":format!("head:{agent}"),"scope_epoch":1,"kind":"head",
        "attributes":{"agent_id":agent},"owner_authorized":true,
    }))
    .unwrap();
    const ROUTE: crate::RouteKey = (141, 1);
    handler.route_admissions().insert(
        ROUTE,
        crate::RouteAdmission::from_bind(
            Some(subc_protocol::Principal::Reserved {
                module_id: "prefrontal".into(),
            }),
            Some(&stamp),
        ),
    );

    for (index, package) in [FIRST, SECOND].into_iter().enumerate() {
        cingulate.script("consent.await", Effect::AnswerWithPresence);
        let body =
            json!({"name":"catalog_install","arguments":{"package":package,"version":"1.0.0"}})
                .to_string();
        let reply = tool_result(handler.handle_served_request(body.as_bytes(), ROUTE).await);
        assert_eq!(reply["state"], "installed");
        assert_eq!(reply["package"], package);
        let selection = store.catalog_install_selection().unwrap();
        assert_eq!(selection.pins.len(), index + 1);
        let root = selection
            .pins
            .iter()
            .find(|pin| pin.name == package)
            .unwrap();
        assert_eq!(root.publisher_fingerprint, fingerprint);
        assert_eq!(root.installed_by, InstalledBy::AgentRequest);
        assert_eq!(
            root.card_id.as_deref(),
            Some(format!("el_{}", index + 1).as_str())
        );
        assert_eq!(
            cingulate.card_count(),
            index + 1,
            "a legacy publisher grant must not suppress a presence card"
        );
        let card = cingulate
            .calls()
            .into_iter()
            .rfind(|call| call.method == "consent.request")
            .unwrap();
        assert_eq!(card.params["require_presence"], true);
        let options: Vec<_> = card.params["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|option| option["id"].as_str().unwrap())
            .collect();
        assert_eq!(options, ["approve_once", "deny"]);
        assert_eq!(json!(store.publisher_grants().unwrap()), json!([&grant]));
        within(async {
            while peer.catalog_install_selection().unwrap() != selection {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        for pin in &selection.closure {
            assert!(store.catalog_install_has_local_approval(pin).unwrap());
            assert!(!peer.catalog_install_has_local_approval(pin).unwrap());
        }
        for computer in [&store, &peer] {
            assert!(computer.catalog_pins(&agent).unwrap().is_empty());
        }
        assert!(peer.publisher_grants().unwrap().is_empty());
    }
}

#[tokio::test]
async fn hub_catalog_agent_remove_replicates_pins_and_preserves_local_generation() {
    use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
    use crate::catalog_agent::{REMOVE, REMOVE_PREVIEW};
    use entorhinal_core::catalog_agent::PinWriteRequest;
    struct Approve;
    #[async_trait::async_trait]
    impl OperatorConfirmer for Approve {
        async fn confirm_operator(
            &self,
            summary: &str,
            _: crate::RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            assert_eq!(
                summary,
                "Remove @example/hub-skill 1.0.0 from Catalog assistant"
            );
            Ok(())
        }
    }
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let agent = catalog_agent_fixture(&rig).await;
    let store = rig.a.log.sql.test_store();
    let peer = rig.b.log.sql.test_store();
    const ROUTE: crate::RouteKey = (140, 1);
    rig.a.handler.operator_confirmer = Arc::new(Approve);
    rig.a.handler.route_admissions().insert(
        ROUTE,
        crate::RouteAdmission::from_bind(Some(subc_protocol::Principal::Direct), None),
    );
    let pin = crate::catalog_agent::tests::removal_fixture_pin(
        &store,
        "@example/hub-skill",
        "1.0.0",
        true,
        &[],
    );
    rig.a
        .handler
        .catalog_pins_write_wait(
            PinWriteRequest {
                agent_id: agent.clone(),
                pins: vec![pin.clone()],
                request_key: None,
            },
            ROUTE,
            Instant::now(),
        )
        .await
        .unwrap();
    within(async {
        while peer.catalog_pins(&agent).unwrap().as_slice() != std::slice::from_ref(&pin) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let preview = result(
        rig.a
            .handler
            .handle_served_request(
                &body(REMOVE_PREVIEW, json!({"agent_id":agent,"package":pin.name})),
                ROUTE,
            )
            .await,
    );
    let reply = result(rig.a.handler.handle_served_request(&body(REMOVE,
        json!({"agent_id":agent,"package":pin.name,"digest":preview["digest"],"request_key":"hub-remove"})), ROUTE).await);
    let id = reply["generation_id"].as_str().unwrap();
    let generation = store
        .catalog_generation(id, &agent)
        .expect("returned remove generation must exist on writer");
    assert_eq!(generation.state, "ready");
    assert!(generation.closure.is_empty());
    assert_eq!(
        store
            .catalog_plan(&generation.plan_id, &agent)
            .unwrap()
            .operation,
        "remove"
    );
    within(async {
        while !peer.catalog_pins(&agent).unwrap().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(peer.catalog_agent_generations(&agent).unwrap().is_empty());
}

#[tokio::test]
async fn hub_catalog_install_target_waits_for_both_live_computers() {
    use entorhinal_core::catalog_install_target::{
        InstallPin, InstallSelection, InstalledBy, INSTALL_SET, SET_OP,
    };
    let Some(rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let a_store = rig.a.handler.with_store(|store| Ok(store.clone())).unwrap();
    let b_store = rig.b.handler.with_store(|store| Ok(store.clone())).unwrap();
    a_store
        .set_member_name(
            entorhinal_core::shared_entry::MemberName {
                author: B.into(),
                display_name: "Second computer".into(),
            },
            "fixture",
        )
        .unwrap();
    rig.advertise_shared_ops(A, Some(&[INSTALL_SET, SET_OP]), "21".repeat(16))
        .await;
    rig.advertise_shared_ops(B, Some(&[SET_OP]), "22".repeat(16))
        .await;
    let pin = InstallPin {
        name: "@example/plugin-test".into(),
        version: "1.0.0".into(),
        kind: entorhinal_catalog::Kind::Plugin,
        role: None,
        manifest_sha256: "a1".repeat(32),
        archive_sha256: "a2".repeat(32),
        publisher_fingerprint: "a3".repeat(32),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    };
    let selection = InstallSelection {
        incarnations: [(pin.name.clone(), "legacy".into())].into(),
        closure: vec![pin.exact_pin()],
        pins: vec![pin],
    };
    let body = json!({"op":SET_OP,"selection":selection});
    let append = || async {
        let deadline = Instant::now() + Duration::from_secs(8);
        let expected = rig.a.log.log_head(deadline).await.unwrap();
        rig.a
            .log
            .append(
                PlannedAppend {
                    request_key: "computer-install-fixture",
                    params_digest: "computer-install-fixture",
                    expected,
                    writer_ep: rig.a.log.writer_episode(deadline).await.unwrap(),
                    body: body.clone(),
                },
                |_, saved| Ok(Replanned::Body(saved.clone())),
                deadline,
            )
            .await
    };
    let deadline = Instant::now() + Duration::from_secs(8);
    let head = rig.a.log.log_head(deadline).await.unwrap();
    let error = append().await.unwrap_err();
    assert_eq!(error.code, "peer_build_too_old");
    assert_eq!(
        error.detail,
        Some(json!({"op":INSTALL_SET,"computers":["Second computer"]}))
    );
    assert_eq!(rig.a.log.log_head(deadline).await.unwrap(), head);
    assert!(a_store.catalog_install_selection().unwrap().pins.is_empty());
    rig.advertise_shared_ops(B, Some(&[INSTALL_SET, SET_OP]), "23".repeat(16))
        .await;
    let landed = append().await.unwrap().position.unwrap();
    within(async {
        while b_store.catalog_install_selection().unwrap() != selection {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(landed, head + 1);
    assert!(b_store.catalog_install_generations().unwrap().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn hub_agent_supervisor_waits_for_fleet_and_revalidates_lost_race() {
    use entorhinal_core::agent::SET_SUPERVISOR_OP as SET;

    const ROUTE: crate::RouteKey = (142, 1);
    const ALICE: &str = "agent_1010101010101010";
    const BOB: &str = "agent_2020202020202020";
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        assert_ne!(
            std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref(),
            Ok("1"),
            "nats-server is required to record the fleet readiness refusal"
        );
        return;
    };
    for node in [&rig.a, &rig.b] {
        *node.handler.hub_shared_log.lock().unwrap() = Some(node.log.clone());
        residence::residence(node, Arc::default());
        node.handler.route_admissions().insert(
            ROUTE,
            crate::RouteAdmission::from_bind(
                Some(subc_protocol::Principal::Reserved {
                    module_id: "prefrontal".into(),
                }),
                None,
            ),
        );
        let store = node.log.sql.test_store();
        let writer = store.with_principal("test");
        writer
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: "W".into(),
                    name: "Workspace".into(),
                },
                700,
            )
            .unwrap();
        for (id, name) in [(ALICE, "Alice"), (BOB, "Bob")] {
            writer
                .agent_mutation_with_id(
                    "agent.create",
                    json!({
                        "role":"workspace_head","name":name,"tag":"Workspace lead",
                        "workspace_id":"W","request_key":name,
                    }),
                    700,
                    Some(id),
                )
                .unwrap();
        }
    }
    let a_store = rig.a.log.sql.test_store();
    within(async {
        while ![&rig.a, &rig.b]
            .into_iter()
            .all(|node| node.handler.residence().unwrap().ready())
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    a_store
        .set_member_name(
            entorhinal_core::shared_entry::MemberName {
                author: B.into(),
                display_name: "Second computer".into(),
            },
            "fixture",
        )
        .unwrap();
    rig.advertise_shared_ops(A, Some(&[SET]), "21".repeat(16))
        .await;
    rig.advertise_shared_ops(B, None, "22".repeat(16)).await;
    let params = json!({"agent_id":ALICE,"supervisor_agent_id":BOB,"request_key":"alice-to-bob"});
    let request = body(SET, params.clone());
    let refused =
        crate::served_vectors::refusal(rig.a.handler.handle_served_request(&request, ROUTE).await);
    assert_eq!(refused["code"], "fleet_not_ready", "{refused}");
    assert_eq!(refused["detail"]["computers"], json!(["Second computer"]));
    assert!(a_store
        .agent_row(ALICE)
        .unwrap()
        .unwrap()
        .supervisor_agent_id
        .is_none());
    assert_eq!(rig.stream.info().await.unwrap().state.last_sequence, 0);
    let principal = json!({"kind":"reserved","moduleId":"prefrontal"});
    crate::served_vectors::published_file(
        "agent-supervisor-v1",
        "fleet-not-ready.json",
        vec![format!(
            "  {{\"op\":{},\"request\":{params},\"principal\":{principal},\"reply\":{refused}}}",
            json!(SET)
        )],
    );

    rig.advertise_shared_ops(B, Some(&[SET]), "23".repeat(16))
        .await;
    rig.arm_race();
    let inverse = body(
        SET,
        json!({"agent_id":BOB,"supervisor_agent_id":ALICE,"request_key":"bob-to-alice"}),
    );
    let (a, b) = within(async {
        tokio::join!(
            rig.a.handler.handle_served_request(&request, ROUTE),
            rig.b.handler.handle_served_request(&inverse, ROUTE),
        )
    })
    .await;
    let (winner, loser, report, supervisor) = if matches!(a, HandlerOutcome::Response(_)) {
        (a, b, ALICE, BOB)
    } else {
        (b, a, BOB, ALICE)
    };
    assert_eq!(result(winner)["supervisor_agent_id"], supervisor);
    assert_eq!(
        crate::served_vectors::refusal(loser)["code"],
        "supervisor_cycle"
    );
    assert_eq!(rig.stream.info().await.unwrap().state.last_sequence, 1);
    within(async {
        tokio::join!(through(&rig.a.handler, 1), through(&rig.b.handler, 1));
    })
    .await;
    for store in [a_store, rig.b.log.sql.test_store()] {
        assert_eq!(
            store
                .agent_row(report)
                .unwrap()
                .unwrap()
                .supervisor_agent_id
                .as_deref(),
            Some(supervisor)
        );
        assert!(store
            .agent_row(supervisor)
            .unwrap()
            .unwrap()
            .supervisor_agent_id
            .is_none());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn hub_tail_sql_does_not_delay_runtime_timer() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let node = &rig.a;
    let operation = AgentOperation::create(42, "Timer".into());
    let invocation = operation.plan(node);
    let entry_id = "00000000000000000000000000000042";
    let signer = ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0);
    let bytes = crate::fleet_record::prepare(
        &signer,
        rig.keys.as_ref(),
        &crate::fleet_record::Header {
            kind: operation.method.into(),
            key: LOG_SUBJECT.into(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: entry_id.into(),
        },
        &invocation.body,
    )
    .await
    .unwrap()
    .into_bytes();

    let path = rig._processes.dir.join("box-a/store.db");
    let (locked, waiting) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        locked.send(()).unwrap();
        // Always release, even if an inline SQL apply stalls the runtime.
        let _ = released.recv_timeout(Duration::from_millis(750));
        conn.execute_batch("ROLLBACK").unwrap();
    });
    waiting.await.unwrap();
    let (read, read_started) = oneshot::channel();
    let read = StdMutex::new(Some(read));
    let store = node.handler.with_store(|store| Ok(store.clone())).unwrap();
    store.set_read_hook(Some(Arc::new(move || {
        if let Some(read) = read.lock().unwrap().take() {
            let _ = read.send(Instant::now());
        }
    })));
    node.leaf
        .session()
        .append(bytes, 0, entry_id, Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    let started = within(read_started).await.unwrap();
    tokio::time::sleep_until(started + Duration::from_millis(50)).await;
    let elapsed = started.elapsed();
    let _ = release.send(());
    writer.join().unwrap();
    store.set_read_hook(None);
    assert!(
        elapsed < Duration::from_millis(300),
        "50 ms timer took {elapsed:?} while the hub tail applied an entry"
    );
    within(through(&node.handler, 1)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn hub_tail_network_wait_does_not_keep_handler_store_open() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let node = handler(store(&rig._processes, "drop-during-head"), A);
    let descriptor = store_descriptor(&rig._processes, "drop-during-head");
    let (entered, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *rig.a.leaf.head_gate.lock().unwrap() = Some((entered, released));
    let log = activate(&node, rig.a.leaf.clone(), &rig.keys);
    within(waiting).await.unwrap();
    drop(node);
    // No yield between drop and open: an abort has not yet dropped the tail future.
    let reopened = RegistryStore::open(&descriptor)
        .expect("the parked hub tail must not hold the writer lease");
    drop(release);
    drop(log);
    drop(reopened);
}

#[tokio::test]
async fn hub_move_backfill_retains_applied_wire_bytes_and_fences_a_mismatch() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    AgentOperation::create(1, "Retained".into())
        .plan(&rig.a)
        .append()
        .await
        .unwrap();
    let position = BASE + 1;
    let bytes = rig.stream.direct_get(1).await.unwrap().payload;
    for node in [&rig.a, &rig.b] {
        through(&node.handler, 1).await;
        assert_eq!(
            node.handler
                .with_store(|store| store.hub_log_wire(position))
                .unwrap()
                .as_deref(),
            Some(bytes.as_ref()),
        );
        node.handler.stop_hub_tail().await;
    }

    for name in ["box-a", "box-b"] {
        let path = rig._processes.dir.join(name).join("store.db");
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute("DELETE FROM hub_log_entry", []).unwrap();
        if name == "box-b" {
            conn.execute("UPDATE hub_log_writer SET box=?1", [B])
                .unwrap();
        }
    }
    let a = activate(&rig.a.handler, rig.a.leaf.clone(), &rig.keys);
    let b = activate(&rig.b.handler, rig.b.leaf.clone(), &rig.keys);
    within(async {
        while !a.membership_ready() || rig.b.handler.health.log_state.load(Ordering::Relaxed) != 6 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!b.membership_ready());
    assert_eq!(
        rig.a
            .handler
            .with_store(|store| store.hub_log_wire(position))
            .unwrap()
            .as_deref(),
        Some(bytes.as_ref()),
    );
    assert!(rig
        .b
        .handler
        .with_store(|store| store.hub_log_wire(position))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn hub_identity_log_two_leaf_rig_applies_and_wakes_then_rebases_and_settles_lost_ack() {
    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let (a, b, leaf_a, leaf_b, keys) = (
        &rig.a.handler,
        &rig.b.handler,
        &rig.a.leaf,
        &rig.b.leaf,
        &rig.keys,
    );
    let operations = (1..=5)
        .map(|index| AgentOperation::create(index, format!("Agent-{index}")))
        .collect::<Vec<_>>();

    let cursor = b.with_store(RegistryStore::generation).unwrap();
    let changes = body(
        "agent.changes",
        json!({"cursor":cursor,"incarnation":b.incarnation}),
    );
    let mut waiter1 = std::pin::pin!(b.handle_request_wait(&changes, (41, 1)));
    let mut waiter2 = std::pin::pin!(b.handle_request_wait(&changes, (42, 1)));
    assert!(futures_util::poll!(waiter1.as_mut()).is_pending());
    assert!(futures_util::poll!(waiter2.as_mut()).is_pending());
    let first_plan = operations[0].plan(&rig.a);
    let landed = first_plan.append().await.unwrap();
    assert_eq!(landed.position, Some(1));
    let first = rig.stream.direct_get(1).await.unwrap();
    assert_eq!(first.subject.as_str(), LOG_SUBJECT);
    assert_eq!(
        first
            .headers
            .get(NATS_EXPECTED_LAST_SEQUENCE)
            .unwrap()
            .as_str(),
        "0"
    );
    assert_eq!(
        first.headers.get(NATS_MESSAGE_ID).unwrap().as_str(),
        landed.op_id
    );
    let (one, two) = within(async { tokio::join!(waiter1, waiter2) }).await;
    let page = result(one);
    assert_eq!(page, result(two));
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["entries"][0]["agent_id"], first_plan.body["agent_id"]);
    assert_eq!(page["entries"][0]["row"]["created_at_ms"], 701);
    assert_eq!(
        b.with_store(|store| store.journal_log_position(&landed.op_id))
            .unwrap(),
        Some(BASE + 1)
    );
    assert_eq!(
        result(b.handle_request(&body("agent.fleet_identity", json!({})), (41, 1)))["logPosition"],
        BASE + 1
    );
    within(through(a, 1)).await;

    let left_plan = operations[1].plan(&rig.a);
    let right_plan = operations[2].plan(&rig.b);
    rig.arm_race();
    let (left, right) =
        within(async { tokio::join!(left_plan.append(), right_plan.append()) }).await;
    let (left, right) = (left.unwrap(), right.unwrap());
    let mut positions = [left.position.unwrap(), right.position.unwrap()];
    positions.sort();
    assert_eq!(positions, [2, 3]);
    let (loser, plan) = if left.position == Some(3) {
        (leaf_a, left_plan.body)
    } else {
        (leaf_b, right_plan.body)
    };
    let sends: Vec<_> = loser
        .sends
        .lock()
        .unwrap()
        .iter()
        .filter(|send| send.0 > 0)
        .cloned()
        .collect();
    assert_eq!(sends.iter().map(|send| send.0).collect::<Vec<_>>(), [1, 2]);
    assert_ne!(sends[0].1, sends[1].1);
    for (i, (_, _, bytes)) in sends.into_iter().enumerate() {
        let signed = UnverifiedRecord::parse(LOG_SUBJECT, &bytes).unwrap();
        let key = hub_write::Trust::verification_key(keys.as_ref(), &signed)
            .await
            .unwrap();
        let plaintext = signed
            .verify(&key)
            .unwrap()
            .open(keys.as_ref())
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&plaintext).unwrap();
        assert_eq!(body["agent_id"], plan["agent_id"]);
        assert_eq!(body["row"]["created_at_ms"], plan["row"]["created_at_ms"]);
        if i == 0 {
            assert_eq!(body, plan);
        } else {
            assert_ne!(body["claims"][0]["claim_id"], plan["claims"][0]["claim_id"]);
        }
    }
    assert!(leaf_a.reads.lock().unwrap().is_empty() && leaf_b.reads.lock().unwrap().is_empty());
    within(async { tokio::join!(through(a, 3), through(b, 3)) }).await;

    let (committed_tx, committed_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    *leaf_a.gate.lock().unwrap() = Some(Gate::LoseAck(committed_tx, release_rx));
    let lost_plan = operations[3].plan(&rig.a);
    let (lost, later) = within(async {
        tokio::join!(lost_plan.append(), async {
            committed_rx.await.unwrap();
            tokio::join!(through(a, 4), through(b, 4));
            // With its ACK still withheld, only the tail can settle A's row.
            // Wait for that settlement separately from the journal apply.
            while a
                .with_store(|store| store.hub_attempt("request-4"))
                .unwrap()
                .unwrap()
                .outcome
                .is_none()
            {
                sleep(Duration::from_millis(10)).await;
            }
            let later = operations[4].plan(&rig.b).append().await.unwrap();
            release_tx.send(()).unwrap();
            later
        })
    })
    .await;
    let lost = lost.unwrap();
    assert_eq!((lost.position, later.position), (Some(4), Some(5)));
    assert_eq!(*leaf_a.reads.lock().unwrap(), [4]);
    assert_eq!(lost_plan.append().await.unwrap(), lost);
    let info = rig.stream.info().await.unwrap();
    assert_eq!((info.state.messages, info.state.last_sequence), (5, 5));
    within(async { tokio::join!(through(a, 5), through(b, 5)) }).await;
    for handler in [a, b] {
        let feed = handler
            .with_store(|store| Ok(store.agent_changes(0, None)?))
            .unwrap();
        let mut ids = feed
            .entries
            .into_iter()
            .map(|entry| entry.agent_id)
            .collect::<Vec<_>>();
        ids.sort();
        assert_eq!(
            ids,
            (1..=5)
                .map(|i| format!("agent_{i:016x}"))
                .collect::<Vec<_>>()
        );
        assert_eq!(handler.health.log_applied.load(Ordering::Relaxed), BASE + 5);
    }
}

#[tokio::test]
async fn hub_identity_log_replans_same_name_create_as_terminal_name_conflict() {
    let Some(mut rig) = IdentityRig::new().await else {
        return;
    };
    let left = AgentOperation::create(1, "One Name".into());
    let right = AgentOperation::create(2, "One Name".into());
    let left_plan = left.plan(&rig.a);
    let right_plan = right.plan(&rig.b);
    assert_eq!(left_plan.expected, right_plan.expected);
    rig.arm_race();
    let (left_result, right_result) =
        within(async { tokio::join!(left_plan.append(), right_plan.append()) }).await;
    let (winner, loser, refusal, loser_node) = match (left_result, right_result) {
        (Ok(_), Err(refusal)) => (&left, &right_plan, refusal, &rig.b),
        (Err(refusal), Ok(_)) => (&right, &left_plan, refusal, &rig.a),
        results => panic!("expected exactly one landed create and one name_conflict: {results:?}"),
    };
    assert_eq!(refusal.code, "name_conflict", "{refusal:?}");
    assert_eq!(
        refusal.message,
        "name 'One Name' is claimed in assistant/global"
    );
    let row = loser_node
        .handler
        .with_store(|store| store.hub_attempt(loser.operation.key()))
        .unwrap()
        .unwrap();
    assert_eq!(row.op_ids.len(), 1);
    assert!(
        row.outcome.is_some(),
        "the validation refusal must close the attempt"
    );
    let replay = loser.append().await.unwrap_err();
    assert_eq!(
        (replay.code, replay.message, replay.detail),
        (refusal.code, refusal.message, refusal.detail)
    );
    for node in [&rig.a, &rig.b] {
        assert_eq!(node.leaf.sends.lock().unwrap().len(), 1);
        within(through(&node.handler, 1)).await;
        let snapshot = node
            .handler
            .with_store(|store| Ok(store.agent_snapshot()?))
            .unwrap();
        assert_eq!(snapshot.agents.len(), 1);
        assert_eq!(
            snapshot.agents[0].agent_id,
            winner.new_id.as_deref().unwrap()
        );
        assert_eq!(snapshot.claims.len(), 1);
    }
    let info = rig.stream.info().await.unwrap();
    assert_eq!((info.state.messages, info.state.last_sequence), (1, 1));
}

#[tokio::test]
async fn hub_identity_log_replans_concurrent_edits_to_keep_both_agent_fields() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let create = AgentOperation::create(1, "Edited Agent".into());
    let id = create.new_id.as_deref().unwrap();
    assert_eq!(
        create.plan(&rig.a).append().await.unwrap().position,
        Some(1)
    );
    within(async { tokio::join!(through(&rig.a.handler, 1), through(&rig.b.handler, 1)) }).await;
    let tag = AgentOperation {
        method: "agent.update_tag",
        params: json!({"agent_id":id,"tag":"new tag","request_key":"tag"}),
        time: 710,
        new_id: None,
    };
    let labels = AgentOperation {
        method: "agent.set_labels",
        params: json!({"agent_id":id,"labels":["new label"],"request_key":"labels"}),
        time: 711,
        new_id: None,
    };
    let tag = tag.plan(&rig.a);
    let labels = labels.plan(&rig.b);
    assert_eq!(tag.body["row"]["labels"], json!([]));
    assert_eq!(labels.body["row"]["tag"], "test");
    rig.arm_race();
    let (tag, labels) = within(async { tokio::join!(tag.append(), labels.append()) }).await;
    let mut positions = [
        tag.unwrap().position.unwrap(),
        labels.unwrap().position.unwrap(),
    ];
    positions.sort();
    assert_eq!(positions, [2, 3]);
    for node in [&rig.a, &rig.b] {
        within(through(&node.handler, 3)).await;
        let snapshot = node
            .handler
            .with_store(|store| Ok(store.agent_snapshot()?))
            .unwrap();
        assert_eq!(snapshot.agents.len(), 1);
        let agent = &snapshot.agents[0];
        assert_eq!(agent.tag, "new tag");
        assert_eq!(agent.labels, ["new label"]);
        assert_eq!(agent.agent_generation, 3);
    }
}

#[tokio::test]
async fn hub_identity_log_rebase_deadline_leaves_attempt_open_without_a_second_send() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let a = &rig.a;
    let catch_up = a.handler.hub_tail_task.lock().unwrap().take().unwrap();
    catch_up.abort();
    assert!(catch_up.await.unwrap_err().is_cancelled());

    let competing = AgentOperation::create(1, "Landed on B".into());
    let stale = AgentOperation::create(2, "Stale on A".into());
    assert_eq!(
        competing.plan(&rig.b).append().await.unwrap().position,
        Some(1)
    );
    let stale = stale.plan(a);
    assert_eq!(stale.expected, 0);
    let error = stale
        .append_before(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(error.code, "hub_unavailable", "{error:?}");
    assert_eq!(error.message, "hub tail did not apply through sequence 1");
    assert_eq!(a.leaf.sends.lock().unwrap().len(), 1);
    let row = a
        .handler
        .with_store(|store| store.hub_attempt(stale.operation.key()))
        .unwrap()
        .unwrap();
    assert_eq!(row.write.expected, 0);
    assert_eq!(row.op_ids.len(), 1);
    assert!(row.outcome.is_none());
}
