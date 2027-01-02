use super::{hub_move::*, *};
use crate::{
    fleet_record::{
        self,
        join_keys::VaultJoinKeys,
        vault::{EpochControl, EpochStatus, EpochVault, Imported, Minted, PendingMint, VaultCall},
        Header, SealedBody,
    },
    hub_epoch::Controller,
    hub_join,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

mod agent_names;
mod log_cache;
mod package_losses;
mod placement;

const DIRECT: crate::RouteKey = (81, 1);

fn direct(handler: &ProjectsHandler) {
    handler.route_admissions().insert(
        DIRECT,
        crate::RouteAdmission::from_bind(Some(subc_protocol::Principal::Direct), None),
    );
}

async fn served(handler: &ProjectsHandler, op: &str, params: Value) -> HandlerOutcome {
    handler
        .handle_served_request(&body(op, params), DIRECT)
        .await
}

async fn sample(
    handler: &ProjectsHandler,
    op: &str,
    params: Value,
    refusal: Option<&str>,
    records: &mut Vec<String>,
) -> Value {
    let outcome = served(handler, op, params.clone()).await;
    crate::served_vectors::hub_join_vector(op, params, outcome, refusal, records)
}

fn code(outcome: HandlerOutcome) -> String {
    match outcome {
        HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn hub_join_report_rejects_stale_completed_join() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    start_on_old_hub(&rig).await;
    let node = &rig.a;
    node.handler.stop_hub_tail().await;
    direct(&node.handler);
    let store = node.handler.hub_sql().test_store();
    let installed = store.installed_hub_id().unwrap().unwrap();
    store.record_empty_hub_join(&installed, 1).unwrap();
    let report = result(served(&node.handler, hub_join::REPORT, json!({})).await);
    assert_eq!(report["hub_id"], installed);

    for state in 4..=6 {
        node.handler
            .health
            .log_state
            .store(state, Ordering::Release);
        assert_eq!(move_status(node)["state"], "fenced");
        assert_eq!(
            code(served(&node.handler, hub_join::REPORT, json!({})).await),
            "no_join_pending"
        );
    }
    node.handler.health.log_state.store(0, Ordering::Release);
    store.record_empty_hub_join("older-hub", 2).unwrap();
    assert_eq!(
        code(served(&node.handler, hub_join::REPORT, json!({})).await),
        "no_join_pending"
    );
}

fn outsider_keys() -> TestKeys {
    TestKeys::with_seed(73)
}

async fn ready_report(
    handler: &ProjectsHandler,
    server: &Controller<Leaf, TestKeys>,
) -> HandlerOutcome {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        assert!(
            Instant::now() < deadline,
            "join stayed at join_keys_pending with the target computer serving"
        );
        Box::pin(server.joins(Instant::now() + Duration::from_secs(3)))
            .await
            .unwrap();
        let report = served(handler, hub_join::REPORT, json!({})).await;
        if !matches!(&report, HandlerOutcome::Error { code, .. } if code == "join_keys_pending") {
            return report;
        }
        sleep(Duration::from_millis(50)).await;
    }
}

struct ScopedKeys {
    old: String,
    new: String,
    old_keys: Arc<TestKeys>,
    new_keys: Arc<TestKeys>,
    state: StdMutex<Scope>,
}

#[derive(Default)]
struct Scope {
    named: bool,
    requested: bool,
    adopted: bool,
    old_dropped: bool,
    interrupt_drop: bool,
    interrupt_adopt: bool,
    /// Refuse every key import as an unavailable vault while set.
    interrupt_import: bool,
    /// Hold the next adoption: signal the first sender, then wait for the
    /// receiver before answering.
    pause_adopt: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    drops: Vec<String>,
    imports: Vec<String>,
    calls: std::collections::BTreeMap<&'static str, usize>,
    /// The target fleet's epochs the held scope has keys for.
    held: Vec<u64>,
    /// `held` when the target fleet was adopted.
    held_at_adopt: Option<Vec<u64>>,
}

impl Scope {
    fn held(&self) -> Vec<u64> {
        if self.held.is_empty() && self.adopted {
            vec![1]
        } else {
            self.held.clone()
        }
    }
}

impl ScopedKeys {
    fn current(&self) -> &TestKeys {
        if self.state.lock().unwrap().adopted {
            &self.new_keys
        } else {
            &self.old_keys
        }
    }
}

/// A stand-in for the vault's fleet operations, answering in the shapes of the
/// published fleet-scope samples. It opens the target fleet's records with that
/// fleet's test keys, which check the associated data as the vault does.
#[async_trait::async_trait]
impl VaultCall for ScopedKeys {
    async fn send(&self, method: &'static str, request: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        *self.state.lock().unwrap().calls.entry(method).or_default() += 1;
        let request: Value = serde_json::from_slice(&request).unwrap();
        assert_eq!(request["method"], method);
        let params = &request["params"];
        let fleet = params["fleet"].as_str().unwrap();
        let refused = |code: &str| json!({"error":{"code":code,"class":"permanent"}});
        if method == "fleet.adopt" {
            let pause = self.state.lock().unwrap().pause_adopt.take();
            if let Some((reached, release)) = pause {
                let _ = reached.send(());
                let _ = release.await;
            }
        }
        let result = match method {
            "fleet.name_current" => {
                let mut state = self.state.lock().unwrap();
                let current = if state.adopted { &self.new } else { &self.old };
                assert_eq!(fleet, current);
                let named = !std::mem::replace(&mut state.named, true);
                json!({"fleet":fleet,"named":named})
            }
            "fleet.epoch_import" => {
                assert_eq!(fleet, self.new);
                let wrap = &params["wrap"];
                assert_eq!(wrap["to"], format!("fed-computer:{A}"));
                let sender = wrap["from"].as_str().unwrap();
                // Both computers are paired, even if only one is a fleet member.
                assert!([B, C].contains(&sender));
                let ct = URL_SAFE_NO_PAD
                    .decode(wrap["ct"].as_str().unwrap())
                    .unwrap();
                let epochs: Vec<(u64, String)> = serde_json::from_slice(&ct).unwrap();
                let epochs: Vec<u64> = epochs.iter().map(|(e, _)| *e).collect();
                assert_eq!(epochs, (1..=epochs.len() as u64).collect::<Vec<_>>());
                let mut state = self.state.lock().unwrap();
                if state.interrupt_import {
                    return Err(HandlerError::new(
                        "vault_unavailable",
                        "fleet epoch route unavailable",
                    ));
                }
                if state.named {
                    state.imports.push(sender.into());
                    state.requested = true;
                    let new: Vec<u64> = epochs
                        .into_iter()
                        .filter(|epoch| !state.held.contains(epoch))
                        .collect();
                    state.held.extend(&new);
                    json!({"epochs":new,"already_held":new.is_empty()})
                } else {
                    refused("fleet_unnamed")
                }
            }
            "fleet.epoch_status" => {
                assert_eq!(fleet, self.new);
                let state = self.state.lock().unwrap();
                if state.requested || state.adopted {
                    let held = state.held();
                    json!({"current":held.iter().max(),"held":held,"pending":null,"sealing_blocked_by":[]})
                } else {
                    refused("fleet_not_held")
                }
            }
            "fleet.epoch_open" => {
                assert_eq!(fleet, self.new);
                let held = {
                    let state = self.state.lock().unwrap();
                    (state.requested || state.adopted).then(|| state.held())
                };
                if let Some(held) = held {
                    assert!(held.contains(&params["epoch"].as_u64().unwrap()));
                    let aad = URL_SAFE_NO_PAD
                        .decode(params["aad"].as_str().unwrap())
                        .unwrap();
                    let body: SealedBody = serde_json::from_value(json!({
                        "epoch":params["epoch"],"nonce":params["nonce"],"ciphertext":params["ciphertext"]
                    }))
                    .unwrap();
                    let plaintext = self.new_keys.open(&aad, &body).await?;
                    json!({"plaintext":URL_SAFE_NO_PAD.encode(plaintext)})
                } else {
                    refused("fleet_not_held")
                }
            }
            "fleet.adopt" => {
                assert_eq!(fleet, self.new);
                let mut state = self.state.lock().unwrap();
                if std::mem::take(&mut state.interrupt_adopt) {
                    return Err(HandlerError::new(
                        "vault_unavailable",
                        "fleet epoch route unavailable",
                    ));
                }
                if state.named {
                    assert!(state.requested || state.adopted);
                    let adopted = !std::mem::replace(&mut state.adopted, true);
                    if adopted {
                        state.held_at_adopt = Some(state.held.clone());
                    }
                    json!({"fleet":fleet,"adopted":adopted})
                } else {
                    refused("fleet_unnamed")
                }
            }
            "fleet.drop" => {
                let mut state = self.state.lock().unwrap();
                if fleet == self.old {
                    if std::mem::take(&mut state.interrupt_drop) {
                        return Err(HandlerError::new(
                            "vault_unavailable",
                            "fleet epoch route unavailable",
                        ));
                    }
                    assert!(state.adopted);
                    state.old_dropped = true;
                } else {
                    assert_eq!(fleet, self.new);
                    state.requested = false;
                    state.held.clear();
                }
                state.drops.push(fleet.into());
                json!({"fleet":fleet,"dropped":true})
            }
            other => panic!("the join does not send {other}"),
        };
        Ok(serde_json::to_vec(&json!({ "result": result })).unwrap())
    }
}

#[async_trait::async_trait]
impl EpochVault for ScopedKeys {
    fn control(&self) -> Option<&dyn EpochControl> {
        // The adopted log must use the real epoch writer fence. The old test
        // hub has fixed keys and does not have an epoch register.
        self.state.lock().unwrap().adopted.then_some(self)
    }

    async fn seal(&self, aad: &[u8], plain: &[u8]) -> Result<SealedBody, HandlerError> {
        self.current().seal(aad, plain).await
    }

    async fn open(&self, aad: &[u8], body: &SealedBody) -> Result<Vec<u8>, HandlerError> {
        self.current().open(aad, body).await
    }
}

#[async_trait::async_trait]
impl EpochControl for ScopedKeys {
    async fn status(&self) -> Result<EpochStatus, HandlerError> {
        let state = self.state.lock().unwrap();
        assert!(state.adopted);
        let held = state.held();
        Ok(EpochStatus {
            current: held.iter().max().copied(),
            held,
            pending: None,
            sealing_blocked_by: vec![],
        })
    }

    async fn mint(&self, _: &[String], _: &[String]) -> Result<Minted, HandlerError> {
        panic!("applying a join must not mint a key")
    }

    async fn commit(&self, _: &PendingMint) -> Result<(), HandlerError> {
        panic!("the joining computer did not mint the epoch")
    }

    async fn discard(&self, _: &PendingMint) -> Result<(), HandlerError> {
        panic!("the joining computer has no pending mint")
    }

    async fn import(&self, _: &Value) -> Result<Imported, HandlerError> {
        panic!("applying a join must not import through the unscoped vault")
    }

    async fn wrap_for(&self, _: &str) -> Result<Value, HandlerError> {
        panic!("applying a join must not serve wraps")
    }
}

fn activate_scoped(handler: &ProjectsHandler, leaf: Arc<Leaf>, keys: &Arc<ScopedKeys>) {
    activate_with_vault(handler, leaf, keys, keys.clone());
}

/// Activate the hub log with the vault-backed join key source talking to
/// `vault` for fleet operations, and `keys` for sealing and opening records.
fn activate_with_vault(
    handler: &ProjectsHandler,
    leaf: Arc<Leaf>,
    keys: &Arc<ScopedKeys>,
    vault: Arc<dyn VaultCall>,
) {
    handler
        .health
        .hub
        .movement
        .join_keys
        .set(Arc::new(VaultJoinKeys::new(vault)));
    let auth = keys.old_keys.clone();
    let log = handler
        .activate_hub_identity_log(
            leaf.box_id.clone(),
            Link {
                transport: leaf,
                trust: auth.clone(),
                signer: Arc::new(ClaustrumCredentialResolver::with_target(auth.clone(), 0)),
                vault: keys.clone(),
                peers: Arc::new(crate::hub_membership::tests::Roster(vec![
                    crate::hub_membership::tests::anchor(A, &auth),
                    crate::hub_membership::tests::anchor(B, &auth),
                    crate::hub_membership::tests::anchor(C, &outsider_keys()),
                ])),
            },
        )
        .unwrap();
    *handler.hub_shared_log.lock().unwrap() = Some(Arc::new(log));
}

async fn append(node: &Node, body: Value) {
    let operation = body["op"].clone();
    let deadline = Instant::now() + Duration::from_secs(5);
    let expected = node.log.log_head(deadline).await.unwrap();
    let key = format!("join-fixture-{expected}");
    let writer_ep = node.log.writer_episode(deadline).await.unwrap();
    let landed = node
        .log
        .append(
            PlannedAppend {
                request_key: &key,
                params_digest: &key,
                expected,
                writer_ep,
                body,
            },
            |_, body| Ok(Replanned::Body(body.clone())),
            deadline,
        )
        .await
        .unwrap();
    assert_eq!(landed.position, Some(expected + 1));
    tokio::time::timeout(Duration::from_secs(5), through(&node.handler, expected + 1))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{operation} at sequence {} did not apply; log_state={}",
                expected + 1,
                node.handler.health.log_state.load(Ordering::Relaxed)
            )
        });
}

fn project(id: &str, name: &str, workspace: &str, root_key: &str) -> Value {
    json!({"op":"project.shared","tables":{
        "project":{"upsert":[{"project_id":id,"name":name,"implicit":0,"seed_identity":null,"created_at":700,"updated_at":700}],"delete":[]},
        "project_workspace":{"upsert":[{"project_id":id,"workspace_id":workspace}],"delete":[]},
        "project_root_key":{"upsert":[{"project_id":id,"kind":"remote","root_key":root_key,"created_at":700}],"delete":[]}
    }})
}

async fn add_agent(node: &Node, id: u64, name: &str, extra: Value) -> String {
    let mut operation = AgentOperation::create(id, name.into());
    operation
        .params
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let new = operation.new_id.clone().unwrap();
    let body = node
        .handler
        .with_store(|store| {
            Ok(operation
                .preview(store, operation.time, Some(&new))
                .unwrap())
        })
        .unwrap();
    append(node, body).await;
    new
}

/// Record the old fleet's verified residence for `agent`, held by `holder`,
/// in the joining computer's claim cache, as its residence watch does while
/// the old hub is served. A join review reads this cache.
fn residence_on_old_hub(node: &Node, agent: &str, holder: &str, revision: u64) {
    let body = json!({"v":1,"gen":1,"holder":holder,"holder_ep":1,"writer":holder,"forced":false});
    cache_residence(&node.handler.hub_sql().test_store(), agent, revision, &body);
}

fn cache_residence(store: &RegistryStore, agent: &str, revision: u64, body: &Value) {
    store
        .record_hub_kv(
            &format!("residence.{agent}"),
            revision,
            Some((b"verified", Some(body))),
            700,
        )
        .unwrap();
}

/// The residence record of an agent that `writer` archived.
fn archive_body(writer: &str) -> Value {
    json!({"v":1,"gen":2,"holder":{"kind":"archive","archive_id":"ab".repeat(16)},"holder_ep":0,"writer":writer,"forced":false})
}

async fn pin(node: &Node, agent_id: &str) {
    use entorhinal_core::catalog_agent::{pin_digest, CatalogPin, CatalogPinSet};
    let pin: CatalogPin = serde_json::from_value(json!({
        "name":"@example/item","version":"1.0.0","kind":"skill","manifest_sha256":"a".repeat(64),
        "archive_sha256":"b".repeat(64),"publisher_fingerprint":"c".repeat(64),"root":true,"range":"^1.0.0"
    })).unwrap();
    let pins = vec![pin];
    append(
        node,
        json!(CatalogPinSet {
            op: "catalog.pin".into(),
            agent_id: agent_id.into(),
            pin_digest: pin_digest(&pins).unwrap(),
            pins
        }),
    )
    .await;
}

async fn first_id(rig: &IdentityRig) -> String {
    let first = rig.stream.direct_get(1).await.unwrap();
    UnverifiedRecord::parse(LOG_SUBJECT, &first.payload)
        .unwrap()
        .header()
        .entry_id
        .clone()
}

use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};

struct Prompt {
    answer: StdMutex<Result<(), OperatorConfirmError>>,
    questions: StdMutex<Vec<String>>,
    writer: Arc<tokio::sync::Mutex<()>>,
}

#[async_trait::async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert_eq!(route, DIRECT);
        assert!(
            self.writer.try_lock().is_ok(),
            "writer is held across presence confirmation"
        );
        self.questions.lock().unwrap().push(summary.into());
        *self.answer.lock().unwrap()
    }
}

const OLD_PROJECT: &str = "pj-0000000000000001";
const FLEET_PROJECT: &str = "pj-0000000000000002";
const SIDE_PROJECT: &str = "pj-0000000000000003";

async fn seed_registry(node: &Node, box_id: &str, computer: &str) {
    append(
        node,
        json!({"op":"member.set_name","author":box_id,"display_name":computer}),
    )
    .await;
    // Both fleets have a historical workspace document record that joining must ignore.
    append(node, json!({"op":"project.shared","tables":{
        "workspace":{"upsert":[{"workspace_id":"Work","name":"Work","created_at":700,"updated_at":700}],"delete":[]},
        "workspace_document":{"upsert":[{"workspace_id":"Work","revision":1,"charter":"Build carefully.\n","document":"Initial policy\n","sha256":"98fa1e4f30b35465a40719902ccbe2c5c8d0879df84f09c901c63c9559f794ad","accepted_at_ms":700,"accepted_via":"direct"}],"delete":[]}
    }})).await;
    append(
        node,
        json!({"op":"user.set","field":"name","value":computer,"principal":"direct"}),
    )
    .await;
}

async fn chosen_leaf(fleet: &mut IdentityRig, handler: &ProjectsHandler, name: &str) -> Arc<Leaf> {
    leaf(
        &mut fleet._processes,
        fleet.leaf_port,
        name,
        A,
        handler.health.clone(),
    )
    .await
}

async fn pending(node: &Node) {
    within(async {
        loop {
            let state = move_status(node)["state"].clone();
            assert_ne!(state, "fenced");
            if state == "join_pending" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn leave_unsettled(node: &Node) -> u64 {
    node.handler.stop_hub_tail().await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let expected = node.log.log_head(deadline).await.unwrap();
    let writer_ep = node.log.writer_episode(deadline).await.unwrap();
    let (sent, seen) = oneshot::channel();
    let (_release, held) = oneshot::channel();
    *node.leaf.gate.lock().unwrap() = Some(Gate::LoseAck(sent, held));
    let body = json!({"op":"member.set_name","author":A,"display_name":"Workshop"});
    let append = node.log.append(
        PlannedAppend {
            request_key: "held-for-join",
            params_digest: "held-for-join",
            expected,
            writer_ep,
            body,
        },
        |_, body| Ok(Replanned::Body(body.clone())),
        deadline,
    );
    tokio::pin!(append);
    within(async {
        tokio::select! {
            sent = seen => sent.unwrap(),
            reply = &mut append => panic!("write settled before switch: {reply:?}"),
        }
    })
    .await;
    expected + 1
}

#[test]
fn hub_join_live_report_digest_decline_and_resume() {
    // The whole scenario is one future. Without optimization, polling it takes
    // more than the 2 MiB stack of a test thread, which a release build doesn't.
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(live_report_digest_decline_and_resume());
        })
        .unwrap()
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn live_report_digest_decline_and_resume() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    let (mut reports, mut applies, mut statuses) = (vec![], vec![], vec![]);
    direct(&local.a.handler);
    sample(
        &local.a.handler,
        hub_join::REPORT,
        json!({}),
        Some("no_join_pending"),
        &mut reports,
    )
    .await;
    sample(
        &local.a.handler,
        hub_join::APPLY,
        json!({"report_digest":"0".repeat(64)}),
        Some("no_join_pending"),
        &mut applies,
    )
    .await;
    assert_eq!(
        sample(
            &local.a.handler,
            hub_join::STATUS,
            json!({}),
            None,
            &mut statuses
        )
        .await,
        json!({"state":"none","hub_id":null,"id_changes":[]})
    );
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop").await;
    seed_registry(&fleet.b, B, "Studio").await;
    append(&fleet.b, json!({"op":"project.shared","tables":{"workspace":{"upsert":[{"workspace_id":"Other","name":"Other","created_at":700,"updated_at":700}],"delete":[]}}})).await;
    let remote = "github.com/example/work";
    append(
        &local.a,
        project(OLD_PROJECT, "Local project", "Work", remote),
    )
    .await;
    append(
        &fleet.b,
        project(FLEET_PROJECT, "Fleet project", "Other", remote),
    )
    .await;
    append(
        &local.a,
        project(
            SIDE_PROJECT,
            "Side project",
            "Work",
            "github.com/example/side",
        ),
    )
    .await;
    let old_head = add_agent(
        &local.a,
        10,
        "Local head",
        json!({"role":"head","project_id":OLD_PROJECT}),
    )
    .await;
    let chosen_head = add_agent(
        &fleet.b,
        20,
        "Fleet head",
        json!({"role":"head","project_id":FLEET_PROJECT}),
    )
    .await;
    let renamed = add_agent(
        &local.a,
        11,
        "Robin",
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await;
    add_agent(
        &fleet.b,
        21,
        "Robin",
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await;
    add_agent(
        &fleet.b,
        22,
        "Robin-Workshop",
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await;
    let retired = add_agent(&local.a, 12, "Retired", json!({})).await;
    // Wren runs on another computer of the old fleet and stays there.
    let wren = add_agent(
        &local.a,
        13,
        "Wren",
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await;
    residence_on_old_hub(&local.a, &old_head, A, 1);
    residence_on_old_hub(&local.a, &renamed, A, 2);
    residence_on_old_hub(&local.a, &wren, B, 3);
    pin(&local.a, &old_head).await;
    pin(&local.a, &renamed).await;
    let retire = AgentOperation {
        method: "agent.dispose",
        params: json!({"agent_id":retired,"request_key":"retire"}),
        time: 701,
        new_id: None,
    };
    let row = retire
        .preview(&local.a.log.sql.test_store(), 701, None)
        .unwrap();
    append(&local.a, row).await;
    local.a.handler.with_store(|store| store.apply_entry("fixture.root", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO project_root(canonical_root,project_id,added_at) VALUES('/local/checkout',?1,700)", [OLD_PROJECT])?;
        Ok(())
    })).unwrap();
    let prompt = Arc::new(Prompt {
        answer: StdMutex::new(Err(OperatorConfirmError::Declined)),
        questions: StdMutex::default(),
        writer: local.a.handler.writer.clone(),
    });
    local.a.handler.operator_confirmer = prompt.clone();
    let node = &local.a;
    direct(&node.handler);
    let keys = Arc::new(ScopedKeys {
        old: first_id(&local).await,
        new: first_id(&fleet).await,
        old_keys: local.keys.clone(),
        new_keys: fleet.keys.clone(),
        state: StdMutex::default(),
    });
    let settlement = leave_unsettled(node).await;
    let landed = chosen_leaf(&mut fleet, &node.handler, "joining-review").await;
    observe_hub(node, "cd", 2);
    activate_scoped(&node.handler, landed.clone(), &keys);
    pending(node).await;
    sample(
        &node.handler,
        hub_join::STATUS,
        json!({}),
        None,
        &mut statuses,
    )
    .await;
    let ledger = sample(
        &node.handler,
        hub_join::REPORT,
        json!({}),
        Some("pending_writes"),
        &mut reports,
    )
    .await;
    assert_eq!(ledger["detail"]["count"], 1);
    sample(
        &node.handler,
        hub_join::APPLY,
        json!({"report_digest":"0".repeat(64)}),
        Some("pending_writes"),
        &mut applies,
    )
    .await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, "ab", 3);
    activate_scoped(&node.handler, node.leaf.clone(), &keys);
    within(through(&node.handler, settlement)).await;
    within(async {
        while node
            .handler
            .with_store(RegistryStore::require_hub_join_settled)
            .is_err()
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, "cd", 4);
    let production_log = activate(&node.handler, landed.clone(), &local.keys);
    *node.handler.hub_shared_log.lock().unwrap() = Some(production_log);
    node.handler.health.hub.movement.join_keys.reset();
    pending(node).await;
    sample(
        &node.handler,
        hub_join::REPORT,
        json!({}),
        Some("join_keys_pending"),
        &mut reports,
    )
    .await;
    let log = node.handler.hub_shared_log.lock().unwrap().take();
    sample(
        &node.handler,
        hub_join::REPORT,
        json!({}),
        Some("hub_unavailable"),
        &mut reports,
    )
    .await;
    *node.handler.hub_shared_log.lock().unwrap() = log;
    node.handler.stop_hub_tail().await;
    activate_scoped(&node.handler, landed, &keys);
    pending(node).await;
    keys.state.lock().unwrap().drops.clear();
    assert!(keys.state.lock().unwrap().imports.is_empty());
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = crate::served_vectors::hub_join_vector(
        hub_join::REPORT,
        json!({}),
        Box::pin(ready_report(&node.handler, &server)).await,
        None,
        &mut reports,
    );
    assert_eq!(keys.state.lock().unwrap().imports, [B]);
    assert_eq!(report["state"], "review");
    assert_eq!(report["fleet_computers"], json!(["Studio"]));
    assert_eq!(
        report["summary"][0],
        "Sync this computer's 3 Fonsos and 2 projects with Studio? 1 Fonso stays where it is now."
    );
    assert_eq!(
        report["staying"],
        json!([{"agent_id":wren,"name":"Wren","holder":B,"holder_name":null}])
    );
    assert_eq!(report["residence"], json!({"revision":3,"read_at_ms":700}));
    assert_eq!(
        report["workspaces"],
        json!([{"workspace_id":"Work","merged":true}])
    );
    assert_eq!(
        report["projects"],
        json!([
            {"old_id":OLD_PROJECT,"new_id":FLEET_PROJECT,"name":"Local project","matched":true,"placement_changed":true},
            {"old_id":SIDE_PROJECT,"new_id":SIDE_PROJECT,"name":"Side project","matched":false,"placement_changed":false},
        ])
    );
    assert_eq!(report["agents"][0]["merged_into"], chosen_head);
    assert_eq!(report["agents"][1]["renamed_to"], "Robin-Workshop-2");
    assert_eq!(report["profile_differs"], true);
    assert_eq!(report["dropped_pins"], json!([]));
    crate::served_vectors::published_file(
        "hub-join-v1",
        "join-report-no-document.json",
        vec![reports.pop().unwrap()],
    );
    let mut structured = report.clone();
    for field in ["state", "summary", "report_digest"] {
        structured.as_object_mut().unwrap().remove(field);
    }
    let actual = report["report_digest"].clone();
    assert_eq!(
        actual,
        entorhinal_catalog::sha256_hex(entorhinal_core::shared_entry::canonical_bytes(&structured))
    );
    sample(
        &node.handler,
        hub_join::APPLY,
        json!({"report_digest":"0".repeat(64)}),
        Some("join_report_changed"),
        &mut applies,
    )
    .await;
    assert!(prompt.questions.lock().unwrap().is_empty());
    let request = json!({"report_digest":actual});
    let before = node.handler.with_store(RegistryStore::generation).unwrap();
    sample(
        &node.handler,
        hub_join::APPLY,
        request.clone(),
        Some("operator_declined"),
        &mut applies,
    )
    .await;
    assert_eq!(
        node.handler.with_store(RegistryStore::generation).unwrap(),
        before
    );
    assert_eq!(move_status(node)["state"], "join_pending");
    assert!(!keys.state.lock().unwrap().adopted);
    assert_eq!(
        keys.state.lock().unwrap().drops,
        std::slice::from_ref(&keys.new)
    );
    assert_eq!(prompt.questions.lock().unwrap()[0], report["summary"][0]);
    // Declining released the preview keys, so the next review needs them again.
    assert!(!keys.state.lock().unwrap().requested);
    assert_eq!(
        result(Box::pin(ready_report(&node.handler, &server)).await),
        report
    );
    assert_eq!(keys.state.lock().unwrap().imports, [B, B]);
    *prompt.answer.lock().unwrap() = Err(OperatorConfirmError::PresenceUnavailable);
    sample(
        &node.handler,
        hub_join::APPLY,
        request.clone(),
        Some("operator_presence_unavailable"),
        &mut applies,
    )
    .await;

    *prompt.answer.lock().unwrap() = Ok(());
    keys.state.lock().unwrap().interrupt_drop = true;
    let interrupted = served(&node.handler, hub_join::APPLY, request.clone()).await;
    let checkpoint = node
        .handler
        .with_store(|store| store.pending_hub_join())
        .unwrap()
        .unwrap()
        .step;
    assert_eq!(
        code(interrupted),
        "vault_unavailable",
        "apply stopped at checkpoint {checkpoint} instead of reaching the old fleet's key drop"
    );
    assert_eq!(
        sample(
            &node.handler,
            hub_join::STATUS,
            json!({}),
            None,
            &mut statuses
        )
        .await["state"],
        "applying"
    );
    assert!(checkpoint > 0, "the join has not passed checkpoint 0");
    let mut cancels = vec![];
    Box::pin(sample(
        &node.handler,
        hub_join::CANCEL,
        json!({}),
        Some("join_not_cancellable"),
        &mut cancels,
    ))
    .await;
    let applied = node
        .handler
        .with_store(|store| store.identity_log_status())
        .unwrap()
        .last_applied_position;
    node.handler.stop_hub_tail().await;
    *node.handler.store.lock().unwrap() = None;
    let descriptor = store_descriptor(&local._processes, "box-a");
    let restarted = ProjectsHandler::with_runtime(A.into(), || 700);
    let store = RegistryStore::open(&descriptor).unwrap();
    *restarted.store.lock().unwrap() = Some(store);
    direct(&restarted);
    let leaf = chosen_leaf(&mut fleet, &restarted, "joining-restart").await;
    restarted
        .health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState {
            hub: Some(crate::hub_move::HubRef {
                id: "cd".repeat(32),
                generation: 4,
            }),
            moving: false,
        });
    activate_scoped(&restarted, leaf, &keys);
    let changes = json!([
        {"kind":"project","old_id":OLD_PROJECT,"new_id":FLEET_PROJECT},
        {"kind":"agent","old_id":old_head,"new_id":chosen_head},
    ]);
    assert_eq!(
        sample(&restarted, hub_join::APPLY, request, None, &mut applies).await,
        json!({"id_changes":changes})
    );
    assert_eq!(
        restarted
            .with_store(|store| store.identity_log_status())
            .unwrap()
            .last_applied_position,
        applied
    );
    assert!(keys.state.lock().unwrap().old_dropped);
    let store = restarted.hub_sql().test_store();
    let alias = store.resolve_project_id(OLD_PROJECT).unwrap();
    assert_eq!(
        (alias.project_id.as_str(), alias.via.as_str()),
        (FLEET_PROJECT, "alias")
    );
    assert_eq!(
        store.resolve("/local/checkout").unwrap().project_id,
        FLEET_PROJECT
    );
    crate::catalog_agent::tests::assert_agent_pin_tables_dropped(&store);
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    assert!(store.verify().unwrap().ok);
    let status = sample(&restarted, hub_join::STATUS, json!({}), None, &mut statuses).await;
    assert_eq!(
        status,
        json!({"state":"done","hub_id":"cd".repeat(32),"id_changes":changes,"done_at_ms":700})
    );
    assert!(fleet
        .kv
        .get(format!("residence.{renamed}"))
        .await
        .unwrap()
        .is_some());
    assert!(fleet
        .kv
        .get(format!("residence.{old_head}"))
        .await
        .unwrap()
        .is_none());
    // The agent another old-fleet computer holds is neither added nor claimed.
    assert!(fleet
        .kv
        .get(format!("residence.{wren}"))
        .await
        .unwrap()
        .is_none());
    assert_eq!(store.agent_where(&wren).unwrap_err().code, "unknown_agent");
    restarted.stop_hub_tail().await;
    let mut moved = Replacement::new().await;
    let moved_leaf = moved.leaf_for(&restarted, "joined-move", A).await;
    restarted
        .health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState {
            hub: Some(crate::hub_move::HubRef {
                id: "ef".repeat(32),
                generation: 5,
            }),
            moving: false,
        });
    activate_scoped(&restarted, moved_leaf, &keys);
    within(async {
        loop {
            let status =
                result(restarted.handle_request(&body(crate::hub_move::STATUS, json!({})), DIRECT));
            assert_ne!(status["state"], "join_pending");
            assert_ne!(status["state"], "fenced");
            if status["installed_hub_id"] == "ef".repeat(32) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        result(served(&restarted, hub_join::STATUS, json!({})).await),
        status
    );
    restarted.stop_hub_tail().await;
    drop(store);
    drop(restarted);
    let after = ProjectsHandler::with_runtime(A.into(), || 900);
    *after.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    assert_eq!(
        result(served(&after, hub_join::STATUS, json!({})).await),
        status
    );
    for (name, records) in [
        ("join-status.json", statuses),
        ("join-cancel-not-cancellable.json", cancels),
    ] {
        crate::served_vectors::published_file("hub-join-v1", name, records);
    }
}

#[tokio::test]
async fn hub_join_empty_registry_completes_without_a_review() {
    let Some(local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    start_on_old_hub(&local).await;
    append(
        &local.a,
        json!({"op":"member.set_name","author":A,"display_name":"Empty computer"}),
    )
    .await;
    add_agent(&fleet.b, 42, "Fleet agent", json!({})).await;
    let keys = Arc::new(ScopedKeys {
        old: first_id(&local).await,
        new: first_id(&fleet).await,
        old_keys: local.keys.clone(),
        new_keys: fleet.keys.clone(),
        state: StdMutex::default(),
    });
    let node = &local.a;
    direct(&node.handler);
    let selected = chosen_leaf(&mut fleet, &node.handler, "empty-join").await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, "cd", 2);
    activate_scoped(&node.handler, selected, &keys);
    pending(node).await;
    let mut records = vec![];
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = crate::served_vectors::hub_join_vector(
        hub_join::REPORT,
        json!({}),
        Box::pin(ready_report(&node.handler, &server)).await,
        None,
        &mut records,
    );
    assert_eq!(report["state"], "done");
    for key in [
        "summary",
        "agents",
        "projects",
        "workspaces",
        "dropped_pins",
        "dropped_packages",
    ] {
        assert_eq!(report[key], json!([]));
    }
    assert!(keys.state.lock().unwrap().old_dropped);
    assert_eq!(
        result(served(&node.handler, hub_join::STATUS, json!({})).await)["state"],
        "done"
    );
    crate::served_vectors::published_file("hub-join-v1", "join-report-empty.json", records);
}

async fn select_fleet(local: &IdentityRig, fleet: &mut IdentityRig, name: &str) -> Arc<ScopedKeys> {
    start_on_old_hub(local).await;
    seed_registry(&local.a, A, "Workshop").await;
    switch_to_fleet(local, fleet, name).await
}

/// Point the joining computer's bus at `fleet`, leaving the old hub.
async fn switch_to_fleet(
    local: &IdentityRig,
    fleet: &mut IdentityRig,
    name: &str,
) -> Arc<ScopedKeys> {
    switch_to_fleet_with_leaf(local, fleet, name).await.0
}

async fn switch_to_fleet_with_leaf(
    local: &IdentityRig,
    fleet: &mut IdentityRig,
    name: &str,
) -> (Arc<ScopedKeys>, Arc<Leaf>) {
    let node = &local.a;
    let keys = Arc::new(ScopedKeys {
        old: first_id(local).await,
        new: first_id(fleet).await,
        old_keys: local.keys.clone(),
        new_keys: fleet.keys.clone(),
        state: StdMutex::default(),
    });
    direct(&node.handler);
    let selected = chosen_leaf(fleet, &node.handler, name).await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, "cd", 2);
    activate_scoped(&node.handler, selected.clone(), &keys);
    pending(node).await;
    (keys, selected)
}

#[tokio::test]
async fn hub_leave_finalizes_only_after_standalone_tail_returns_to_origin() {
    Box::pin(standalone_return(false)).await;
    Box::pin(standalone_return(true)).await;
}

async fn standalone_return(confirmed: bool) {
    use crate::hub_leave::{FINALIZE, PREPARE, PREVIEW};

    let Some(local) = IdentityRig::new_with_members(&[A]).await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    let node = &local.a;
    seed_registry(node, A, "Standalone").await;
    seed_registry(&fleet.b, B, "Selected fleet").await;
    start_on_old_hub(&local).await;

    let public = local.keys.public_hex();
    let version = local.keys.key_version();
    let key = json!({"box_id":A,"fingerprint":A,"version":version,"pub":public,
        "history":[{"version":version,"pub":public}]});
    let (entry, bytes) = signed(local.keys.clone(), A, LOG_SUBJECT, "member.key", key).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let head = node.leaf.log_head(deadline).await.unwrap();
    node.leaf
        .session()
        .append(bytes, head, &entry, deadline)
        .await
        .unwrap();
    through(&node.handler, head + 1).await;

    let keys = switch_to_fleet(&local, &mut fleet, "leave-selected").await;
    let movement = &node.handler.health.hub.movement;
    node.handler.health.origin.set_daemon(Some(A.into()));
    let configure_hub = || {
        let hub = movement.connection().hub.unwrap();
        *movement.leave_hub_status.lock().unwrap() = Some(json!({
            "hub":{"id":hub.id,"generation":hub.generation.to_string()},"linked":true,
        }));
    };
    configure_hub();
    let callosum = (82, 1);
    node.handler.route_admissions().insert(
        callosum,
        crate::RouteAdmission::from_bind(Some(crate::tests::reserved("callosum")), None),
    );
    let handler = &node.handler;
    let call = |op, params| async move {
        handler
            .handle_served_request(&body(op, params), callosum)
            .await
    };
    let unconfirmed = result(call(PREVIEW, json!({})).await);
    if confirmed {
        let store = node.handler.hub_sql().test_store();
        assert!(store
            .begin_hub_join(&"cd".repeat(32), &keys.new, &keys.old, &json!({}))
            .unwrap());
        movement.join_applying.store(true, Ordering::Release);
    }
    let mut prepare = result(call(PREVIEW, json!({})).await);
    assert_eq!(prepare["join_id"] != unconfirmed["join_id"], confirmed);
    let key = "ad".repeat(16);
    prepare["request_key"] = json!(key);
    let reservation = result(call(PREPARE, prepare.clone()).await);
    assert_eq!(reservation, result(call(PREPARE, prepare).await));
    assert_eq!(reservation["installed_hub_id"], "ab".repeat(32));
    assert_eq!(
        code(
            served(
                &node.handler,
                hub_join::APPLY,
                json!({"report_digest":"unused"})
            )
            .await
        ),
        "hub_move_held"
    );
    let finalize = json!({"request_key":key,"reservation_id":reservation["reservation_id"]});

    // Reconnect the original tail while the reservation is still durable.
    // The target's preview keys must not be dropped by reconnect itself.
    node.handler.stop_hub_tail().await;
    keys.state.lock().unwrap().held = vec![1];
    keys.state.lock().unwrap().drops.clear();
    observe_hub(node, "ab", 3);
    configure_hub();
    activate_scoped(&node.handler, node.leaf.clone(), &keys);
    assert_eq!(result(call(FINALIZE, finalize.clone()).await), json!({}));
    assert_eq!(result(call(FINALIZE, finalize).await), json!({}));
    assert_eq!(
        keys.state.lock().unwrap().drops.as_slice(),
        std::slice::from_ref(&keys.new)
    );
    assert!(keys.state.lock().unwrap().held.is_empty());
    assert!(node
        .handler
        .with_store(|store| store.pending_hub_join())
        .unwrap()
        .is_none());
    assert!(!movement.join_applying.load(Ordering::Acquire));

    // Publish through the origin's bus, then wait for the reconnected reader
    // to apply the entry. The original writer handle belongs to the old tail.
    let (entry, bytes) = signed(
        local.keys.clone(),
        A,
        LOG_SUBJECT,
        "member.set_name",
        json!({"op":"member.set_name","author":A,"display_name":"Back on origin"}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let head = node.leaf.log_head(deadline).await.unwrap();
    node.leaf
        .session()
        .append(bytes, head, &entry, deadline)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), through(&node.handler, head + 1))
        .await
        .expect("the original hub's tail must apply the new member name");
    let status = move_status(node);
    assert_eq!(status["installed_hub_id"], "ab".repeat(32));
    assert_eq!(status["moves_held"], false);
}

async fn signed(
    keys: Arc<TestKeys>,
    writer: &str,
    key: &str,
    kind: &str,
    body: Value,
) -> (String, Vec<u8>) {
    let id = hub_write::new_op_id().unwrap();
    let signed = fleet_record::prepare(
        &ClaustrumCredentialResolver::with_target(keys.clone(), 0),
        keys.as_ref(),
        &Header {
            kind: kind.into(),
            key: key.into(),
            writer: writer.into(),
            writer_ep: 0,
            entry_id: id.clone(),
        },
        &body,
    )
    .await
    .unwrap();
    (id, signed.into_bytes())
}

#[tokio::test]
async fn hub_join_refuses_a_computer_removed_from_the_target_log() {
    let Some(local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    let _server = Box::pin(super::epochs::join_server(&fleet)).await;
    let removal = json!({"box_id":A,"epoch":1,"removal_id":"removed-before-join","key_history":[]});
    let (id, bytes) = signed(
        fleet.keys.clone(),
        B,
        LOG_SUBJECT,
        "member.removed",
        removal,
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let head = fleet.b.leaf.log_head(deadline).await.unwrap();
    fleet
        .b
        .leaf
        .session()
        .append(bytes, head, &id, deadline)
        .await
        .unwrap();

    let keys = select_fleet(&local, &mut fleet, "removed-join").await;
    let handler = &local.a.handler;
    let outcome = within(async {
        loop {
            let report = served(handler, hub_join::REPORT, json!({})).await;
            if !matches!(&report, HandlerOutcome::Error { code, .. } if code == "join_keys_pending")
            {
                break report;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let mut records = vec![];
    crate::served_vectors::hub_join_vector(
        hub_join::REPORT,
        json!({}),
        outcome,
        Some("join_member_removed"),
        &mut records,
    );
    assert!(fleet
        .kv
        .get(format!("wrapreq.{A}"))
        .await
        .unwrap()
        .is_none());
    assert!(keys.state.lock().unwrap().imports.is_empty());
    crate::served_vectors::published_file("hub-join-v1", "join-report-removed.json", records);
}

async fn request_id(fleet: &IdentityRig) -> Option<String> {
    let key = format!("wrapreq.{A}");
    let bytes = fleet.kv.get(&key).await.unwrap()?;
    Some(
        UnverifiedRecord::parse(&key, &bytes)
            .unwrap()
            .unsealed()
            .unwrap()["request_id"]
            .as_str()
            .unwrap()
            .into(),
    )
}

#[tokio::test]
async fn hub_join_rejects_a_paired_responder_absent_from_the_target_log() {
    let Some(local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    let _server = Box::pin(super::epochs::join_server(&fleet)).await;
    let keys = select_fleet(&local, &mut fleet, "outsider-join").await;
    // The fetcher must write the request on detection, without a report call.
    let first = within(async {
        loop {
            if let Some(id) = request_id(&fleet).await {
                break id;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let outsider = Arc::new(outsider_keys());
    let wrap = json!({"v":"ck-fleet-epoch-wrap/v1","from":C,"to":format!("fed-computer:{A}"),"enc":"fixture","ct":URL_SAFE_NO_PAD.encode(br#"[[1,"fixture"]]"#)});
    let bytes = serde_json::to_vec(&wrap).unwrap();
    let sha256 = entorhinal_catalog::sha256_hex(&bytes);
    let manifest = format!("wrapjoin.{A}.{first}");
    let part = format!("{manifest}.{C}.0");
    for (key, body) in [
        (
            &part,
            json!({"v":1,"count":1,"sha256":sha256,"data":URL_SAFE_NO_PAD.encode(bytes)}),
        ),
        (
            &manifest,
            json!({"v":1,"responder":C,"parts":1,"sha256":sha256,"through_epoch":1}),
        ),
    ] {
        let (_, wire) = signed(outsider.clone(), C, key, "wrapjoin", body).await;
        fleet.kv.put(key, wire.into()).await.unwrap();
    }
    within(async {
        // A fresh request means the earlier manifest was read and rejected.
        while request_id(&fleet).await.as_deref() == Some(&first)
            && keys.state.lock().unwrap().imports.is_empty()
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(keys.state.lock().unwrap().imports.is_empty());
    assert_eq!(
        code(served(&local.a.handler, hub_join::REPORT, json!({})).await),
        "join_keys_pending"
    );
}

/// A vault from before fleet scopes: it does not know the new fleet operations
/// and cannot decode the `fleet` selector on the ones it does know.
#[derive(Default)]
struct OlderVault(StdMutex<Vec<&'static str>>);

#[async_trait::async_trait]
impl VaultCall for OlderVault {
    async fn send(&self, method: &'static str, _: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        self.0.lock().unwrap().push(method);
        let code = match method {
            "fleet.name_current" | "fleet.adopt" | "fleet.drop" => "unknown_method",
            _ => "invalid_params",
        };
        Err(HandlerError::new(code, "transport error frame"))
    }
}

#[tokio::test]
async fn hub_join_with_an_older_vault_waits_for_keys_and_changes_nothing() {
    let Some(local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    start_on_old_hub(&local).await;
    append(
        &local.a,
        json!({"op":"member.set_name","author":A,"display_name":"Older vault"}),
    )
    .await;
    add_agent(&fleet.b, 43, "Fleet agent", json!({})).await;
    let keys = Arc::new(ScopedKeys {
        old: first_id(&local).await,
        new: first_id(&fleet).await,
        old_keys: local.keys.clone(),
        new_keys: fleet.keys.clone(),
        state: StdMutex::default(),
    });
    let older = Arc::new(OlderVault::default());
    let node = &local.a;
    direct(&node.handler);
    let selected = chosen_leaf(&mut fleet, &node.handler, "older-vault-join").await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, "cd", 2);
    activate_with_vault(&node.handler, selected, &keys, older.clone());
    // Reconnecting names the fleet first. The older vault refuses that, and
    // the tail still goes on to find the other fleet's hub.
    pending(node).await;
    let generation = node.handler.with_store(RegistryStore::generation).unwrap();
    assert_eq!(older.0.lock().unwrap()[0], "fleet.name_current");
    assert!(!matches!(
        node.handler.health.log_state.load(Ordering::Acquire),
        4..=6
    ));
    for (op, params) in [
        (hub_join::REPORT, json!({})),
        (hub_join::APPLY, json!({"report_digest":"0".repeat(64)})),
    ] {
        assert_eq!(
            code(served(&node.handler, op, params).await),
            "join_keys_pending",
            "{op}"
        );
    }
    assert_eq!(
        node.handler.with_store(RegistryStore::generation).unwrap(),
        generation
    );
    assert!(node
        .handler
        .with_store(|store| store.pending_hub_join())
        .unwrap()
        .is_none());
    assert_eq!(move_status(node)["state"], "join_pending");
    assert_eq!(
        result(served(&node.handler, hub_join::STATUS, json!({})).await)["state"],
        "join_pending"
    );
    let state = keys.state.lock().unwrap();
    assert!(!state.named && !state.requested && !state.adopted && state.drops.is_empty());
    assert!(!older.0.lock().unwrap().contains(&"fleet.adopt"));
}

fn move_status(node: &Node) -> Value {
    result(
        node.handler
            .handle_request(&body(crate::hub_move::STATUS, json!({})), (99, 1)),
    )
}

#[tokio::test]
async fn hub_join_detection_fences_writes_without_seeding_and_can_switch_back() {
    let Some(local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    start_on_old_hub(&local).await;
    for (node, index, name) in [(&local.a, 1, "Local"), (&fleet.b, 2, "Fleet")] {
        AgentOperation::create(index, name.into())
            .plan(node)
            .append()
            .await
            .unwrap();
        through(&node.handler, 1).await;
    }
    let node = &local.a;
    let generation = node.handler.with_store(RegistryStore::generation).unwrap();
    let fleet_first = fleet.stream.direct_get(1).await.unwrap().payload;
    let landed = leaf(
        &mut fleet._processes,
        fleet.leaf_port,
        "joining-leaf",
        A,
        node.handler.health.clone(),
    )
    .await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, "cd", 2);
    let log = activate(&node.handler, landed, &local.keys);
    within(async {
        loop {
            let state = move_status(node)["state"].clone();
            assert_ne!(
                state, "fenced",
                "independent logs are not a shared-prefix breach"
            );
            if state == "join_pending" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(move_status(node)["installed_hub_id"], "ab".repeat(32));
    assert_eq!(move_status(node)["moves_held"], true);
    let error = log
        .writer_episode(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap_err();
    assert_eq!(error.code, "hub_not_ready");
    assert_eq!(error.message, "joining another hub");
    let gauges = &node.handler.health.hub;
    let target = gauges.movement.join_target().unwrap();
    assert!(gauges
        .require_join_request(&target, A, &format!("wrapreq.{A}"))
        .is_ok());
    for key in [
        LOG_SUBJECT.into(),
        "epoch".into(),
        "residence.agent".into(),
        format!("wrapreq.{B}"),
        format!("wrapreq.{A}.extra"),
        format!("wrapjoin.{A}.request"),
    ] {
        assert_eq!(
            gauges
                .require_join_request(&target, A, &key)
                .unwrap_err()
                .code,
            "hub_not_ready",
            "{key}"
        );
    }
    assert_eq!(
        node.handler.with_store(RegistryStore::generation).unwrap(),
        generation
    );
    assert_eq!(
        fleet.stream.direct_get(1).await.unwrap().payload,
        fleet_first
    );
    assert!(fleet.stream.direct_get(2).await.is_err());
    assert!(fleet.kv.get("epoch").await.unwrap().is_none());

    node.handler.stop_hub_tail().await;
    observe_hub(node, "ab", 3);
    let log = activate(&node.handler, node.leaf.clone(), &local.keys);
    within(async {
        while !log.membership_ready() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // This rig has fixed epoch keys and no committed epoch register to backfill.
    assert_eq!(move_status(node)["state"], "backfill_incomplete");
    assert_eq!(
        log.writer_episode(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap(),
        0
    );
}

/// Serve the selected fleet's join key requests until `done` resolves.
async fn while_serving<T>(
    server: &Controller<Leaf, TestKeys>,
    done: impl std::future::Future<Output = T>,
) -> T {
    tokio::pin!(done);
    loop {
        tokio::select! {
            result = &mut done => return result,
            _ = sleep(Duration::from_millis(50)) => {
                let _ = Box::pin(server.joins(Instant::now() + Duration::from_secs(3))).await;
            }
        }
    }
}

fn confirm(handler: &mut ProjectsHandler) -> Arc<Prompt> {
    let prompt = Arc::new(Prompt {
        answer: StdMutex::new(Ok(())),
        questions: StdMutex::default(),
        writer: handler.writer.clone(),
    });
    handler.operator_confirmer = prompt.clone();
    prompt
}

// A confirmed join at checkpoint 0 has changed nothing, so the operator can
// withdraw it. A join resumed at checkpoint 0 in a new process names the
// vault's current fleet from the saved plan when the vault has lost its name.
#[tokio::test]
async fn hub_join_cancels_at_checkpoint_zero_and_resumes_with_an_unnamed_vault() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop").await;
    let (keys, selected) = switch_to_fleet_with_leaf(&local, &mut fleet, "cancel-join").await;
    let node = &mut local.a;
    let prompt = confirm(&mut node.handler);
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest":report["report_digest"]});

    let movement = &node.handler.health.hub.movement;
    let target = movement.join_target().unwrap();
    let previous_cache = movement.join_log(&target);
    keys.state.lock().unwrap().interrupt_adopt = true;
    let interrupted = served(&node.handler, hub_join::APPLY, request.clone()).await;
    assert_eq!(code(interrupted), "vault_unavailable");
    let pending = node.handler.with_store(|s| s.pending_hub_join()).unwrap();
    assert_eq!(pending.map(|p| p.step), Some(0));
    assert!(!keys.state.lock().unwrap().adopted);

    let mut cancels = vec![];
    sample(
        &node.handler,
        hub_join::CANCEL,
        json!({"unexpected":true}),
        Some("invalid_params"),
        &mut cancels,
    )
    .await;
    for (answer, refusal) in [
        (OperatorConfirmError::Declined, "operator_declined"),
        (
            OperatorConfirmError::PresenceUnavailable,
            "operator_presence_unavailable",
        ),
    ] {
        *prompt.answer.lock().unwrap() = Err(answer);
        sample(
            &node.handler,
            hub_join::CANCEL,
            json!({}),
            Some(refusal),
            &mut cancels,
        )
        .await;
    }

    *prompt.answer.lock().unwrap() = Ok(());
    keys.state.lock().unwrap().drops.clear();
    let cancelled = sample(
        &node.handler,
        hub_join::CANCEL,
        json!({}),
        None,
        &mut cancels,
    )
    .await;
    let hub_id = "cd".repeat(32);
    assert_eq!(cancelled, json!({"cancelled":true,"hub_id":hub_id}));
    let summary = prompt.questions.lock().unwrap().last().unwrap().clone();
    assert!(
        !summary.contains(&hub_id),
        "prompt exposes the hub id: {summary}"
    );
    assert_eq!(
        summary,
        "Don't sync with Studio after all? Nothing on this computer has changed yet."
    );
    assert!(node
        .handler
        .with_store(|s| s.pending_hub_join())
        .unwrap()
        .is_none());
    assert_eq!(
        keys.state.lock().unwrap().drops,
        std::slice::from_ref(&keys.new)
    );
    assert_eq!(move_status(node)["state"], "join_pending");
    assert!(!Arc::ptr_eq(&previous_cache, &movement.join_log(&target)));
    let mut statuses = vec![];
    assert_eq!(
        sample(
            &node.handler,
            hub_join::STATUS,
            json!({}),
            None,
            &mut statuses
        )
        .await,
        json!({"state":"join_pending","hub_id":hub_id,"id_changes":[]})
    );
    sample(
        &node.handler,
        hub_join::CANCEL,
        json!({}),
        Some("no_join_pending"),
        &mut cancels,
    )
    .await;

    // Confirm again and stop at checkpoint 0 once more.
    selected.join.reads.lock().unwrap().clear();
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let head = fleet
        .b
        .log
        .log_head(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(*selected.join.reads.lock().unwrap(), vec![head]);
    let request = json!({"report_digest":report["report_digest"]});
    keys.state.lock().unwrap().interrupt_adopt = true;
    let interrupted = served(&node.handler, hub_join::APPLY, request.clone()).await;
    assert_eq!(code(interrupted), "vault_unavailable");

    // A new key source knows no fleet name, and the vault forgot its own.
    node.handler.stop_hub_tail().await;
    let leaf = chosen_leaf(&mut fleet, &node.handler, "cancel-join-restart").await;
    activate_scoped(&node.handler, leaf, &keys);
    keys.state.lock().unwrap().named = false;
    let applied = Box::pin(while_serving(
        &server,
        served(&node.handler, hub_join::APPLY, request),
    ))
    .await;
    result(applied);
    assert!(keys.state.lock().unwrap().adopted);
    assert_eq!(
        result(served(&node.handler, hub_join::STATUS, json!({})).await)["state"],
        "done"
    );
    crate::served_vectors::published_file("hub-join-v1", "join-cancel.json", cancels);
    crate::served_vectors::published_file("hub-join-v1", "join-status-after-cancel.json", statuses);
}

// The selected fleet changes its key after the review, here while a confirmed
// join waits at checkpoint 0. Apply must fetch the new key before it adopts
// the fleet and resets the old registry, or the replay would wait for a key
// with this computer's registry already erased.
#[tokio::test]
async fn hub_join_apply_fetches_a_key_committed_after_the_review() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    let keys = select_fleet(&local, &mut fleet, "rotated-join").await;
    let node = &mut local.a;
    confirm(&mut node.handler);
    let (server, target) = Box::pin(super::epochs::join_server_with(&fleet, &[B, A, C])).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest":report["report_digest"]});
    assert_eq!(keys.state.lock().unwrap().held, [1]);
    keys.state.lock().unwrap().interrupt_adopt = true;
    let interrupted = served(&node.handler, hub_join::APPLY, request.clone()).await;
    assert_eq!(code(interrupted), "vault_unavailable");

    // The fleet removes a computer and commits epoch 2 for the others.
    super::epochs::roster(&target, &fleet, &[B, A]);
    server
        .deliver(
            &super::epochs::event(C, "100:permanent:7"),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(super::epochs::register(&fleet).await["e"], 2);
    // Records from now on are sealed under the new key.
    fleet.keys.set_epoch(2);

    let applied = Box::pin(while_serving(
        &server,
        served(&node.handler, hub_join::APPLY, request),
    ))
    .await;
    result(applied);
    let state = keys.state.lock().unwrap();
    assert_eq!(
        state.held_at_adopt.as_deref(),
        Some(&[1, 2][..]),
        "the fleet was adopted without the key it committed after the review"
    );
}

// The selected fleet changes its key after this computer adopts it, while the
// join replays the fleet's log with the old registry already reset. The replay
// meets a record sealed with the new key and must fetch that key through the
// verified join fetch, now into the vault's current fleet, instead of waiting
// for it forever.
#[tokio::test]
async fn hub_join_replay_fetches_a_key_committed_after_adoption() {
    Box::pin(key_committed_after_adoption(false)).await;
}

// As above, but the first fetch of the new key fails and the process restarts
// with the join at checkpoint 2. The resumed replay fetches the key itself.
#[tokio::test]
async fn hub_join_resumed_replay_fetches_a_key_committed_after_adoption() {
    Box::pin(key_committed_after_adoption(true)).await;
}

async fn key_committed_after_adoption(restart: bool) {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    let keys = select_fleet(&local, &mut fleet, "adopted-rotation").await;
    let node = &mut local.a;
    confirm(&mut node.handler);
    let (server, target) = Box::pin(super::epochs::join_server_with(&fleet, &[B, A, C])).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest":report["report_digest"]});
    let (reached, adopting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    {
        let mut state = keys.state.lock().unwrap();
        assert_eq!(state.held, [1]);
        state.pause_adopt = Some((reached, released));
        state.interrupt_import = restart;
    }
    let apply = served(&node.handler, hub_join::APPLY, request.clone());
    tokio::pin!(apply);
    within(async {
        tokio::select! {
            _ = adopting => {},
            outcome = &mut apply => panic!("apply ended before adopting the fleet: {outcome:?}"),
        }
    })
    .await;

    // While the adoption is in flight, the fleet removes a computer, commits
    // epoch 2 and writes a record sealed with it.
    super::epochs::roster(&target, &fleet, &[B, A]);
    server
        .deliver(
            &super::epochs::event(C, "100:permanent:7"),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(super::epochs::register(&fleet).await["e"], 2);
    fleet.keys.set_epoch(2);
    let renamed =
        json!({"op":"member.set_name","author":B,"display_name":"Studio after the key change"});
    let (entry_id, bytes) = signed(
        fleet.keys.clone(),
        B,
        LOG_SUBJECT,
        "member.set_name",
        renamed,
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let head = fleet.b.leaf.log_head(deadline).await.unwrap();
    fleet
        .b
        .leaf
        .session()
        .append(bytes, head, &entry_id, deadline)
        .await
        .unwrap();
    release.send(()).unwrap();
    let applied = Box::pin(while_serving(&server, apply)).await;

    let restarted = if restart {
        assert_eq!(code(applied), "vault_unavailable");
        let step = node
            .handler
            .with_store(|store| store.pending_hub_join())
            .unwrap()
            .unwrap()
            .step;
        assert_eq!(step, 2, "the key fetch failed during the replay");
        keys.state.lock().unwrap().interrupt_import = false;
        node.handler.stop_hub_tail().await;
        *node.handler.store.lock().unwrap() = None;
        let descriptor = store_descriptor(&local._processes, "box-a");
        let restarted = ProjectsHandler::with_runtime(A.into(), || 700);
        *restarted.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        direct(&restarted);
        let leaf = chosen_leaf(&mut fleet, &restarted, "adopted-rotation-restart").await;
        restarted
            .health
            .hub
            .movement
            .observe(crate::hub_move::ConnectionState {
                hub: Some(crate::hub_move::HubRef {
                    id: "cd".repeat(32),
                    generation: 3,
                }),
                moving: false,
            });
        activate_scoped(&restarted, leaf, &keys);
        let resumed = Box::pin(while_serving(
            &server,
            served(&restarted, hub_join::APPLY, request),
        ))
        .await;
        result(resumed);
        Some(restarted)
    } else {
        result(applied);
        None
    };
    let joined = restarted.as_ref().unwrap_or(&node.handler);
    assert_eq!(
        result(served(joined, hub_join::STATUS, json!({})).await)["state"],
        "done"
    );
    assert!(
        joined
            .with_store(|store| store.journal_log_position(&entry_id))
            .unwrap()
            .is_some(),
        "the record sealed with epoch 2 was not replayed"
    );
    let state = keys.state.lock().unwrap();
    assert_eq!(
        state.held_at_adopt.as_deref(),
        Some(&[1][..]),
        "the fleet committed epoch 2 only after it was adopted"
    );
    assert_eq!(state.held, [1, 2]);
}

fn refused(outcome: HandlerOutcome) -> (String, String) {
    match outcome {
        HandlerOutcome::Error { code, message } => (code, message),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } if matches!(
            code.as_str(),
            "join_archived_agents_present" | "join_agent_archived_in_fleet"
        ) =>
        {
            let agents = detail["agents"].as_array().expect("archived Fonso list");
            assert!(!agents.is_empty());
            for agent in agents {
                assert!(agent["agent_id"]
                    .as_str()
                    .is_some_and(entorhinal_core::agent::valid_agent_id));
                assert!(message.contains(agent["name"].as_str().unwrap()));
            }
            (code, message)
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn archived_here(name: &str) -> (String, String) {
    (
        "join_archived_agents_present".into(),
        format!("{name} is archived on this computer. Restore {name} first, then sync."),
    )
}

fn archived_there(name: &str) -> (String, String) {
    (
        "join_agent_archived_in_fleet".into(),
        format!("{name} is archived on the computers you want to sync with. Restore {name} on one of them first, then sync."),
    )
}

/// What a refused join must leave alone: the registry, the pending join's
/// checkpoint, the vault's fleets, and the selected fleet's log.
async fn join_state(node: &Node, fleet: &IdentityRig, keys: &ScopedKeys) -> Value {
    let head = fleet
        .b
        .leaf
        .log_head(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    let (generation, step) = node
        .handler
        .with_store(|store| {
            Ok((
                store.generation()?,
                store.pending_hub_join()?.map(|pending| pending.step),
            ))
        })
        .unwrap();
    let state = keys.state.lock().unwrap();
    json!({
        "generation":generation,"step":step,"head":head,"held":state.held,
        "adopted":state.adopted,"drops":state.drops,"imports":state.imports,
    })
}

async fn add_workspace_head(node: &Node, id: u64, name: &str) -> String {
    add_agent(
        node,
        id,
        name,
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await
}

/// Put a residence record signed by the selected fleet's other computer, which
/// archived `agent`, in that fleet. Returns the stored revision and bytes.
async fn archive_in_fleet(fleet: &IdentityRig, agent: &str) -> (u64, Vec<u8>) {
    let key = format!("residence.{agent}");
    let (_, bytes) = signed(fleet.keys.clone(), B, &key, "residence", archive_body(B)).await;
    let revision = fleet.kv.put(&key, bytes.clone().into()).await.unwrap();
    (revision, bytes)
}

async fn fleet_residence(fleet: &IdentityRig, agent: &str) -> Option<(u64, Vec<u8>)> {
    fleet
        .kv
        .entry(format!("residence.{agent}"))
        .await
        .unwrap()
        .map(|entry| (entry.revision, entry.value.to_vec()))
}

#[tokio::test]
async fn hub_join_report_refuses_an_agent_archived_by_this_computer() {
    let Some(local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop").await;
    let node = &local.a;
    let robin = add_workspace_head(node, 11, "Robin").await;
    cache_residence(
        &node.handler.hub_sql().test_store(),
        &robin,
        1,
        &archive_body(A),
    );
    let keys = switch_to_fleet(&local, &mut fleet, "archived-here-report").await;
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let refusal = Box::pin(ready_report(&node.handler, &server)).await;
    assert_eq!(refused(refusal), archived_here("Robin"));
    let before = join_state(node, &fleet, &keys).await;
    assert_eq!(
        (&before["step"], &before["adopted"]),
        (&Value::Null, &json!(false))
    );
    for (op, params) in [
        (hub_join::REPORT, json!({})),
        (hub_join::APPLY, json!({"report_digest":"0".repeat(64)})),
    ] {
        assert_eq!(
            refused(served(&node.handler, op, params).await),
            archived_here("Robin"),
            "{op}"
        );
    }
    assert_eq!(join_state(node, &fleet, &keys).await, before);
    assert_eq!(move_status(node)["state"], "join_pending");
    assert!(fleet_residence(&fleet, &robin).await.is_none());
}

/// Approves the join after archiving `agent` on this computer, as if another
/// window did it while the question was open.
struct ArchiveWhileAsked {
    store: RegistryStore,
    agent: String,
    revision: u64,
}

#[async_trait::async_trait]
impl OperatorConfirmer for ArchiveWhileAsked {
    async fn confirm_operator(
        &self,
        _: &str,
        _: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        cache_residence(&self.store, &self.agent, self.revision, &archive_body(A));
        Ok(())
    }
}

#[tokio::test]
async fn hub_join_apply_refuses_an_agent_archived_here_after_the_review() {
    Box::pin(archived_here_after_the_review()).await;
}

async fn archived_here_after_the_review() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop").await;
    let robin = add_workspace_head(&local.a, 11, "Robin").await;
    residence_on_old_hub(&local.a, &robin, A, 1);
    let keys = switch_to_fleet(&local, &mut fleet, "archived-here-apply").await;
    let node = &mut local.a;
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest":report["report_digest"]});
    let store = node.handler.hub_sql().test_store();
    let before = join_state(node, &fleet, &keys).await;

    // Archived before apply starts: the operator is not even asked.
    let prompt = confirm(&mut node.handler);
    cache_residence(&store, &robin, 2, &archive_body(A));
    let outcome = served(&node.handler, hub_join::APPLY, request.clone()).await;
    assert_eq!(refused(outcome), archived_here("Robin"));
    assert!(prompt.questions.lock().unwrap().is_empty());
    assert_eq!(join_state(node, &fleet, &keys).await, before);

    // Archived while the operator is being asked.
    residence_on_old_hub(node, &robin, A, 3);
    let report = result(served(&node.handler, hub_join::REPORT, json!({})).await);
    let request = json!({"report_digest":report["report_digest"]});
    node.handler.operator_confirmer = Arc::new(ArchiveWhileAsked {
        store: store.clone(),
        agent: robin.clone(),
        revision: 4,
    });
    let outcome = served(&node.handler, hub_join::APPLY, request).await;
    assert_eq!(refused(outcome), archived_here("Robin"));
    assert_eq!(join_state(node, &fleet, &keys).await, before);
    assert_eq!(move_status(node)["state"], "join_pending");

    // Archived while a confirmed join waits at checkpoint 0.
    residence_on_old_hub(node, &robin, A, 5);
    let report = result(served(&node.handler, hub_join::REPORT, json!({})).await);
    let request = json!({"report_digest":report["report_digest"]});
    confirm(&mut node.handler);
    keys.state.lock().unwrap().interrupt_adopt = true;
    let outcome = served(&node.handler, hub_join::APPLY, request.clone()).await;
    assert_eq!(code(outcome), "vault_unavailable");
    let waiting = join_state(node, &fleet, &keys).await;
    assert_eq!(waiting["step"], 0);
    cache_residence(&store, &robin, 6, &archive_body(A));
    let outcome = served(&node.handler, hub_join::APPLY, request.clone()).await;
    assert_eq!(refused(outcome), archived_here("Robin"));
    assert_eq!(join_state(node, &fleet, &keys).await, waiting);
    assert!(fleet_residence(&fleet, &robin).await.is_none());

    // Restoring the agent lets the saved join finish.
    residence_on_old_hub(node, &robin, A, 7);
    drop(store);
    let outcome = Box::pin(while_serving(
        &server,
        served(&node.handler, hub_join::APPLY, request),
    ))
    .await;
    result(outcome);
    assert!(fleet_residence(&fleet, &robin).await.is_some());
}

/// Robin was carried out of the selected fleet earlier: both fleets know the
/// same live agent, and this computer holds it in the old one.
async fn returning_robin(local: &IdentityRig, fleet: &IdentityRig) -> String {
    seed_registry(&fleet.b, B, "Studio").await;
    start_on_old_hub(local).await;
    seed_registry(&local.a, A, "Workshop").await;
    let robin = add_workspace_head(&local.a, 11, "Robin").await;
    assert_eq!(add_workspace_head(&fleet.b, 11, "Robin").await, robin);
    residence_on_old_hub(&local.a, &robin, A, 1);
    robin
}

#[tokio::test]
async fn hub_join_review_refuses_an_agent_archived_in_the_selected_fleet() {
    Box::pin(archived_in_the_selected_fleet()).await;
}

async fn archived_in_the_selected_fleet() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    let robin = returning_robin(&local, &fleet).await;
    let keys = switch_to_fleet(&local, &mut fleet, "archived-there-review").await;
    let node = &mut local.a;
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    assert_eq!(report["agents"][0]["returning"], true);
    let request = json!({"report_digest":report["report_digest"]});
    let prompt = confirm(&mut node.handler);
    let before = join_state(node, &fleet, &keys).await;

    let archive = archive_in_fleet(&fleet, &robin).await;
    for (op, params) in [(hub_join::REPORT, json!({})), (hub_join::APPLY, request)] {
        assert_eq!(
            refused(served(&node.handler, op, params).await),
            archived_there("Robin"),
            "{op}"
        );
    }
    assert!(prompt.questions.lock().unwrap().is_empty());
    assert_eq!(join_state(node, &fleet, &keys).await, before);
    assert_eq!(move_status(node)["state"], "join_pending");
    assert_eq!(fleet_residence(&fleet, &robin).await, Some(archive));
}

// The selected fleet archives the agent after the last review, here while the
// adoption is in flight. The join can no longer be withdrawn, but its residence
// claim must still leave the archive alone.
#[tokio::test]
async fn hub_join_claim_never_overwrites_an_archive_in_the_selected_fleet() {
    Box::pin(archived_before_the_claim()).await;
}

async fn archived_before_the_claim() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    let robin = returning_robin(&local, &fleet).await;
    let keys = switch_to_fleet(&local, &mut fleet, "archived-there-claim").await;
    let node = &mut local.a;
    confirm(&mut node.handler);
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest":report["report_digest"]});
    let (reached, adopting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    keys.state.lock().unwrap().pause_adopt = Some((reached, released));
    let apply = served(&node.handler, hub_join::APPLY, request);
    tokio::pin!(apply);
    within(async {
        tokio::select! {
            _ = adopting => {},
            outcome = &mut apply => panic!("apply ended before adopting the fleet: {outcome:?}"),
        }
    })
    .await;
    let archive = archive_in_fleet(&fleet, &robin).await;
    release.send(()).unwrap();
    let outcome = Box::pin(while_serving(&server, apply)).await;
    assert_eq!(refused(outcome), archived_there("Robin"));
    assert_eq!(fleet_residence(&fleet, &robin).await, Some(archive));
    let pending = node
        .handler
        .with_store(|store| store.pending_hub_join())
        .unwrap()
        .unwrap();
    // Checkpoints: adoption, reset and replay, then every write, then the roots.
    let claim_step = pending.plan["writes"].as_array().unwrap().len() as i64 + 4;
    assert_eq!(pending.step, claim_step);
}

#[tokio::test]
async fn hub_join_leaves_agents_held_or_archived_by_another_computer() {
    Box::pin(leaves_agents_of_another_computer()).await;
}

async fn leaves_agents_of_another_computer() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    seed_registry(&fleet.b, B, "Studio").await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop").await;
    let robin = add_workspace_head(&local.a, 11, "Robin").await;
    let wren = add_workspace_head(&local.a, 12, "Wren").await;
    let finch = add_workspace_head(&local.a, 13, "Finch").await;
    residence_on_old_hub(&local.a, &robin, A, 1);
    residence_on_old_hub(&local.a, &wren, B, 2);
    cache_residence(
        &local.a.handler.hub_sql().test_store(),
        &finch,
        3,
        &archive_body(B),
    );
    let _keys = switch_to_fleet(&local, &mut fleet, "archived-elsewhere").await;
    let node = &mut local.a;
    confirm(&mut node.handler);
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    assert_eq!(
        report["staying"],
        json!([
            {"agent_id":wren,"name":"Wren","holder":B,"holder_name":null},
            {"agent_id":finch,"name":"Finch","holder":B,"holder_name":null},
        ])
    );
    let outcome = Box::pin(while_serving(
        &server,
        served(
            &node.handler,
            hub_join::APPLY,
            json!({"report_digest":report["report_digest"]}),
        ),
    ))
    .await;
    result(outcome);
    assert_eq!(
        result(served(&node.handler, hub_join::STATUS, json!({})).await)["state"],
        "done"
    );
    assert!(fleet_residence(&fleet, &robin).await.is_some());
    for agent in [&wren, &finch] {
        assert!(fleet_residence(&fleet, agent).await.is_none());
    }
}

const INSTALL_GEN_ROUTE: crate::RouteKey = (177, 1);

fn consumer_admission() -> crate::RouteAdmission {
    crate::RouteAdmission::from_bind(
        Some(subc_protocol::Principal::Reserved {
            module_id: crate::WRITER_MODULE.into(),
        }),
        None,
    )
}

async fn read_install_generation(handler: &ProjectsHandler) -> HandlerOutcome {
    handler
        .handle_served_request(
            &body(crate::catalog_install_target::GENERATION, json!({})),
            INSTALL_GEN_ROUTE,
        )
        .await
}

fn install_locked_names(reply: &Value) -> Vec<String> {
    reply["locked"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap().to_owned())
        .collect()
}

fn live_skill_pin(name: &str) -> entorhinal_core::catalog_agent::CatalogPin {
    entorhinal_core::catalog_install_target::InstallPin {
        name: name.into(),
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
        installed_by: entorhinal_core::catalog_install_target::InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    }
    .exact_pin()
}

#[tokio::test]
async fn hub_join_live_initial_catch_up_refuses_install_generation_until_head_and_offline_restart()
{
    Box::pin(live_initial_catch_up_install_generation_guard()).await;
}

async fn live_initial_catch_up_install_generation_guard() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let _registry = crate::catalog_agent::tests::target_for_fleet_test(&mut rig.a.handler).await;
    {
        let a_store = rig.a.handler.with_store(|s| Ok(s.clone())).unwrap();
        crate::catalog_agent::tests::install_target::replace_pins(
            &a_store,
            vec![
                live_skill_pin("@example/hello-skill"),
                live_skill_pin("@example/second-skill"),
            ],
            "live-initial-skills",
        );
        // Put the store back below after stopping a's tail.
        drop(a_store);
    }
    rig.a
        .handler
        .route_admissions()
        .insert(INSTALL_GEN_ROUTE, consumer_admission());

    // Stop a's tail and hold hub_ready at 0 while hub head advances on b.
    rig.a.handler.stop_hub_tail().await;
    {
        let a_store = rig.a.handler.with_store(|s| Ok(s.clone())).unwrap();
        a_store
            .apply_entry("fixture.unready", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET hub_ready=0 WHERE id=1", [])?;
                Ok(())
            })
            .unwrap();
    }
    append(
        &rig.b,
        json!({"op":"member.set_name","author":B,"display_name":"Bee"}),
    )
    .await;

    // Initial snapshot present (state = 'enabled', hub_ready = 0), catch-up not at head.
    assert_eq!(
        code(read_install_generation(&rig.a.handler).await),
        "store_unavailable"
    );

    // Restart a's tail: it catches up to head and marks hub_ready on its own.
    *rig.a.handler.hub_tail_task.lock().unwrap() =
        Some(rig.a.log.start_installed_tail_for_test().unwrap());
    within(async {
        while !rig
            .a
            .handler
            .with_store(|s| {
                s.catalog_install_generation_snapshot()
                    .map(|snap| snap.hub.hub_ready)
            })
            .unwrap_or(false)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let caught_up = result(read_install_generation(&rig.a.handler).await);
    assert_eq!(
        install_locked_names(&caught_up),
        ["@example/hello-skill", "@example/second-skill"]
    );
    assert!(caught_up.get("active").is_some());

    // Reopen the store on a fresh handler with no hub connection and no tail
    // running: a settled hub computer answers immediately even with the hub offline.
    rig.a.handler.stop_hub_tail().await;
    *rig.a.handler.store.lock().unwrap() = None;
    let descriptor = store_descriptor(&rig._processes, "box-a");
    let reopened = RegistryStore::open(&descriptor).unwrap();
    assert!(
        reopened
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .hub_ready
    );
    let mut offline = ProjectsHandler::with_runtime(A.into(), || 700);
    offline.health.hub_setup_state.store(
        crate::HealthGauges::HUB_SETUP_PROBING,
        std::sync::atomic::Ordering::Relaxed,
    );
    *offline.store.lock().unwrap() = Some(reopened);
    offline.catalog_agent.consumers = rig.a.handler.catalog_agent.consumers.clone();
    offline
        .route_admissions()
        .insert(INSTALL_GEN_ROUTE, consumer_admission());
    let after_offline_restart = result(read_install_generation(&offline).await);
    assert_eq!(
        install_locked_names(&after_offline_restart),
        ["@example/hello-skill", "@example/second-skill"]
    );
    *offline.store.lock().unwrap() = None;
}

#[tokio::test]
async fn hub_join_live_join_apply_open_refuses_install_generation_across_restart() {
    Box::pin(join_apply_open_install_generation_guard()).await;
}

async fn join_apply_open_install_generation_guard() {
    let Some(mut local) = IdentityRig::new().await else {
        return;
    };
    let mut fleet = IdentityRig::new().await.unwrap();
    let _registry = crate::catalog_agent::tests::target_for_fleet_test(&mut local.a.handler).await;
    seed_registry(&fleet.b, B, "Studio").await;
    let keys = select_fleet(&local, &mut fleet, "guard-join").await;
    let node = &mut local.a;
    confirm(&mut node.handler);
    node.handler
        .route_admissions()
        .insert(INSTALL_GEN_ROUTE, consumer_admission());
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest":report["report_digest"]});

    // Interrupt hub.join_apply at the old fleet's key drop, after adoption and
    // registry reset: the join stops with pending_join still on disk.
    keys.state.lock().unwrap().interrupt_drop = true;
    let interrupted = Box::pin(while_serving(
        &server,
        served(&node.handler, hub_join::APPLY, request.clone()),
    ))
    .await;
    assert_eq!(code(interrupted), "vault_unavailable");
    assert!(node
        .handler
        .with_store(|s| s.pending_hub_join())
        .unwrap()
        .is_some());
    assert_eq!(
        code(read_install_generation(&node.handler).await),
        "store_unavailable"
    );

    // Restart on the on-disk store with pending_join still open: still refused.
    node.handler.stop_hub_tasks().await;
    *node.handler.hub_shared_log.lock().unwrap() = None;
    *node.handler.store.lock().unwrap() = None;
    let descriptor = store_descriptor(&local._processes, "box-a");
    let mut restarted = ProjectsHandler::with_runtime(A.into(), || 700);
    let reopened = within(async {
        loop {
            match RegistryStore::open(&descriptor) {
                Ok(store) => break store,
                Err(_) => sleep(Duration::from_millis(25)).await,
            }
        }
    })
    .await;
    *restarted.store.lock().unwrap() = Some(reopened);
    restarted.catalog_agent.consumers = node.handler.catalog_agent.consumers.clone();
    restarted
        .route_admissions()
        .insert(INSTALL_GEN_ROUTE, consumer_admission());
    direct(&restarted);
    assert!(restarted
        .with_store(|s| s.pending_hub_join())
        .unwrap()
        .is_some());
    assert_eq!(
        code(read_install_generation(&restarted).await),
        "store_unavailable"
    );

    // Resume the join to completion. The installed tail catches up and marks
    // hub_ready, after which catalog.install_generation answers normally.
    keys.state.lock().unwrap().interrupt_drop = false;
    let leaf = chosen_leaf(&mut fleet, &restarted, "guard-join-restart").await;
    restarted
        .health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState {
            hub: Some(crate::hub_move::HubRef {
                id: "cd".repeat(32),
                generation: 2,
            }),
            moving: false,
        });
    activate_scoped(&restarted, leaf, &keys);
    let resumed = Box::pin(while_serving(
        &server,
        served(&restarted, hub_join::APPLY, request),
    ))
    .await;
    result(resumed);
    assert!(restarted
        .with_store(|s| s.pending_hub_join())
        .unwrap()
        .is_none());
    within(async {
        while !restarted
            .with_store(|s| {
                s.catalog_install_generation_snapshot()
                    .map(|snap| snap.hub.hub_ready)
            })
            .unwrap_or(false)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let reply = result(read_install_generation(&restarted).await);
    assert!(
        reply["locked"].is_array(),
        "complete install generation reply: {reply}"
    );
}

fn rootless_project(id: &str, name: &str, workspace: &str) -> Value {
    json!({"op":"project.shared","tables":{
        "project":{"upsert":[{"project_id":id,"name":name,"implicit":0,"rootless":1,"seed_identity":null,"created_at":700,"updated_at":700}],"delete":[]},
        "project_workspace":{"upsert":[{"project_id":id,"workspace_id":workspace}],"delete":[]}
    }})
}

#[tokio::test]
async fn hub_join_carries_rootless_project_past_unjoined_peer_and_own_missing_node() {
    Box::pin(join_rootless_past_unjoined_peer()).await;
}

async fn join_rootless_past_unjoined_peer() {
    let Some(mut local) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    // Target fleet has B (Quay, joined and advertising `project.rootless`),
    // C (Moss, paired in roster but never joined: no `member.key`, no `node.<C>`),
    // and A (Thyme, joining now with no `node.<A>` yet).
    let mut fleet = IdentityRig::new_with_members(&[A, B, C]).await.unwrap();
    seed_registry(&fleet.b, B, "Quay").await;
    fleet
        .advertise_shared_ops(
            B,
            Some(&[entorhinal_core::PROJECT_ROOTLESS_OP]),
            "31".repeat(16),
        )
        .await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Thyme").await;
    local
        .advertise_shared_ops(
            A,
            Some(&[entorhinal_core::PROJECT_ROOTLESS_OP]),
            "32".repeat(16),
        )
        .await;
    local
        .advertise_shared_ops(
            B,
            Some(&[entorhinal_core::PROJECT_ROOTLESS_OP]),
            "33".repeat(16),
        )
        .await;
    append(&local.a, rootless_project(OLD_PROJECT, "Rover", "Work")).await;
    let rover = add_agent(
        &local.a,
        21,
        "Rover",
        json!({"role":"head","project_id":OLD_PROJECT}),
    )
    .await;
    residence_on_old_hub(&local.a, &rover, A, 1);

    let _keys = switch_to_fleet(&local, &mut fleet, "rootless-unjoined-peer").await;
    let node = &mut local.a;
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let request = json!({"report_digest": report["report_digest"]});
    confirm(&mut node.handler);
    let applied = Box::pin(while_serving(
        &server,
        served(&node.handler, hub_join::APPLY, request),
    ))
    .await;
    result(applied);
    assert!(node
        .handler
        .with_store(|s| s.pending_hub_join())
        .unwrap()
        .is_none());
    let local_projects = result(served(&node.handler, "enumerate", json!({})).await);
    assert!(
        local_projects["projects"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == "Rover" && p["rootless"] == true),
        "carried rootless project should survive join: {local_projects}"
    );
    assert!(
        fleet_residence(&fleet, &rover).await.is_some(),
        "carried Fonso should be claimed on target fleet"
    );
}

#[tokio::test]
async fn hub_join_report_refuses_old_fleet_member_before_wiping_local_store() {
    Box::pin(join_report_refuses_old_fleet_member()).await;
}

async fn join_report_refuses_old_fleet_member() {
    let Some(mut local) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    let mut fleet = IdentityRig::new_with_members(&[A, B]).await.unwrap();
    seed_registry(&fleet.b, B, "Quay").await;
    fleet
        .advertise_shared_ops(B, Some(&[]), "34".repeat(16))
        .await;
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Thyme").await;
    local
        .advertise_shared_ops(
            A,
            Some(&[entorhinal_core::PROJECT_ROOTLESS_OP]),
            "35".repeat(16),
        )
        .await;
    local
        .advertise_shared_ops(
            B,
            Some(&[entorhinal_core::PROJECT_ROOTLESS_OP]),
            "36".repeat(16),
        )
        .await;
    append(&local.a, rootless_project(OLD_PROJECT, "Rover", "Work")).await;
    let rover = add_agent(
        &local.a,
        22,
        "Rover",
        json!({"role":"head","project_id":OLD_PROJECT}),
    )
    .await;
    residence_on_old_hub(&local.a, &rover, A, 1);

    let keys = switch_to_fleet(&local, &mut fleet, "rootless-old-peer").await;
    let node = &mut local.a;
    let server = Box::pin(super::epochs::join_server(&fleet)).await;
    let before = join_state(node, &fleet, &keys).await;
    let outcome = Box::pin(ready_report(&node.handler, &server)).await;
    match outcome {
        HandlerOutcome::ErrorWithDetail {
            ref code,
            ref detail,
            ..
        } => {
            assert_eq!(code, "peer_build_too_old");
            assert_eq!(detail["op"], entorhinal_core::PROJECT_ROOTLESS_OP);
        }
        other => panic!("expected peer_build_too_old during join report, got {other:?}"),
    }
    let after = join_state(node, &fleet, &keys).await;
    assert_eq!(after["adopted"], false);
    assert_eq!(after["drops"], json!([]));
    assert_eq!(after["generation"], before["generation"]);
    assert_eq!(after["head"], before["head"]);
    assert_eq!(after["step"], Value::Null);
    assert!(node
        .handler
        .with_store(|store| store.enumerate(None))
        .unwrap()
        .projects
        .iter()
        .any(|project| project.name == "Rover" && project.rootless));
}
