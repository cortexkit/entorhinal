use super::{hub_move::*, *};
use crate::{
    fleet_record::{self, vault::EpochVault, Header},
    hub_move::{ConnectionState, HubRef},
    hub_reconcile::{
        callosum::{HoldOutcome, PermissionRecoveryClient, PermissionRecoveryStatus},
        APPLY, REPORT, STATUS,
    },
    RouteAdmission, RouteKey,
};
use entorhinal_core::hub_reconcile::{Incident, IncidentIdentity};
use subc_protocol::Principal;

const DIRECT: RouteKey = (451, 1);
const CALLOSUM: RouteKey = (451, 2);
const ALDER: &str = "ab";
const FERN: &str = "cd";
const THIRD: &str = "ef";
type ActiveLog = Arc<StdMutex<Option<Arc<IdentityLog<Leaf, TestKeys>>>>>;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(8)
}

async fn served(handler: &ProjectsHandler, method: &str, params: Value, route: RouteKey) -> Value {
    result(
        handler
            .handle_served_request(&body(method, params), route)
            .await,
    )
}

#[derive(Default)]
struct Recovery {
    holds: StdMutex<Vec<IncidentIdentity>>,
    starts: StdMutex<Vec<String>>,
}

#[async_trait::async_trait]
impl PermissionRecoveryClient for Recovery {
    async fn advertises_permission_recovery(&self, _: Instant) -> Result<bool, HandlerError> {
        Ok(true)
    }

    async fn hold(&self, id: &IncidentIdentity, _: Instant) -> Result<HoldOutcome, HandlerError> {
        self.holds.lock().unwrap().push(id.clone());
        Ok(HoldOutcome::Held)
    }

    async fn start(
        &self,
        id: &IncidentIdentity,
        _: &str,
        _: &[String],
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        self.starts.lock().unwrap().push(id.incident_id.clone());
        Ok(HoldOutcome::Held)
    }

    async fn status(
        &self,
        id: &str,
        _: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        let started = self.starts.lock().unwrap().iter().any(|seen| seen == id);
        let reply = if started {
            json!({"phase":"complete","done":"acknowledged","blockers":[],"more_blockers":false})
        } else {
            json!({"phase":"holding","done":"none","blockers":[],"more_blockers":false})
        };
        Ok(Some(serde_json::from_value(reply).unwrap()))
    }
}

struct VaultKeys {
    keys: Arc<TestKeys>,
    fleet: String,
    drops: StdMutex<Vec<String>>,
}

#[async_trait::async_trait]
impl crate::hub_join::JoinKeys for VaultKeys {
    async fn name_current(&self, fleet: &str) -> Result<(), HandlerError> {
        assert_eq!(fleet, self.fleet);
        Ok(())
    }
    async fn request(&self, _: &str, _: u64) -> Result<(), HandlerError> {
        Ok(())
    }
    async fn status(&self, _: &str) -> Result<Vec<u64>, HandlerError> {
        Ok(vec![1])
    }
    async fn import(&self, _: &str, _: &Value) -> Result<(), HandlerError> {
        unreachable!()
    }
    async fn open(
        &self,
        _: &str,
        _: u64,
        sealed: crate::hub_join::Sealed<'_>,
    ) -> Result<Vec<u8>, HandlerError> {
        self.keys.open(sealed.aad, sealed.body).await
    }
    async fn adopt(&self, _: &str) -> Result<(), HandlerError> {
        unreachable!()
    }
    async fn drop(&self, fleet: &str) -> Result<(), HandlerError> {
        self.drops.lock().unwrap().push(fleet.into());
        Ok(())
    }
}

fn admit(handler: &ProjectsHandler) {
    handler.health.origin.set_daemon(Some(B.into()));
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    handler.route_admissions().insert(
        CALLOSUM,
        RouteAdmission::from_bind(
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
            None,
        ),
    );
}

fn project(id: &str) -> Value {
    json!({"op":"project.shared","tables":{"project":{"upsert":[{
        "project_id":id,"name":id,"implicit":0,"seed_identity":null,"created_at":1,"updated_at":1
    }],"delete":[]}},"agents":[]})
}

async fn write(log: &IdentityLog<Leaf, TestKeys>, id: &str) -> u64 {
    let expected = log.log_head(deadline()).await.unwrap();
    let landed = log
        .append(
            PlannedAppend {
                request_key: id,
                params_digest: id,
                writer_ep: log.writer_episode(deadline()).await.unwrap(),
                expected,
                body: project(id),
            },
            |_, saved| Ok(Replanned::Body(saved.clone())),
            deadline(),
        )
        .await
        .unwrap();
    landed.position.unwrap()
}

async fn seed(
    leaf: &Leaf,
    keys: &Arc<TestKeys>,
    writer: &str,
    sequence: u64,
    id: u64,
    kind: &str,
    body: Value,
) {
    let id = format!("{id:032x}");
    let signer = ClaustrumCredentialResolver::with_target(keys.clone(), 0);
    let bytes = fleet_record::prepare(
        &signer,
        keys.as_ref(),
        &Header {
            kind: kind.into(),
            key: LOG_SUBJECT.into(),
            writer: writer.into(),
            writer_ep: 0,
            entry_id: id.clone(),
        },
        &body,
    )
    .await
    .unwrap()
    .into_bytes();
    assert_eq!(
        leaf.session()
            .seed_append(bytes, sequence - 1, &id, deadline())
            .await
            .unwrap(),
        sequence
    );
}

fn member_key(keys: &TestKeys, writer: &str) -> Value {
    let key = crate::hub_membership::tests::anchor(writer, keys).fleet_record_ed25519;
    json!({"box_id":writer,"fingerprint":writer,"version":key.version,"pub":key.public,"history":[key]})
}

struct Split {
    rig: IdentityRig,
    fern: Replacement,
    fern_leaf: Arc<Leaf>,
    selected: Arc<Leaf>,
    recovery: Arc<Recovery>,
    vault: Arc<VaultKeys>,
}

impl Split {
    async fn new() -> Option<Self> {
        Self::with_lost(None).await
    }

    /// `lost` is one more entry that only Fern's own hub has.
    async fn with_lost(lost: Option<(&str, Value)>) -> Option<Self> {
        let mut rig = IdentityRig::new_with_members(&[A, B]).await?;
        let recovery = Arc::new(Recovery::default());
        rig.b.handler.permission_recovery = recovery.clone();
        rig.b.handler.operator_confirmer = Arc::new(crate::served_vectors::Approve {
            summaries: StdMutex::default(),
        });
        admit(&rig.b.handler);
        start_on_old_hub(&rig).await;
        seed(
            &rig.a.leaf,
            &rig.keys,
            A,
            1,
            101,
            "member.key",
            member_key(&rig.keys, A),
        )
        .await;
        seed(
            &rig.b.leaf,
            &rig.keys,
            B,
            2,
            102,
            "member.key",
            member_key(&rig.keys, B),
        )
        .await;
        for n in 3..=7 {
            seed(
                &rig.a.leaf,
                &rig.keys,
                A,
                n,
                100 + n,
                "project.shared",
                project(&format!("pj-shared-{n}")),
            )
            .await;
        }
        within(through(&rig.b.handler, 7)).await;
        within(through(&rig.a.handler, 7)).await;

        let mut fern = Replacement::new().await;
        let fern_leaf = fern.leaf(&rig.b, "fern-own", B).await;
        rig.b.handler.stop_hub_tail().await;
        observe_hub(&rig.b, FERN, 2);
        rig.b.log = activate_with_members(&rig.b.handler, fern_leaf.clone(), &rig.keys, &[A, B]);
        installed(&rig.b, FERN).await;
        for n in 8..=9 {
            seed(
                &rig.a.leaf,
                &rig.keys,
                A,
                n,
                100 + n,
                "project.shared",
                project(&format!("pj-alder-{n}")),
            )
            .await;
            seed(
                &fern_leaf,
                &rig.keys,
                B,
                n,
                200 + n,
                "project.shared",
                project(&format!("pj-fern-{n}")),
            )
            .await;
        }
        if let Some((kind, body)) = lost {
            seed(&fern_leaf, &rig.keys, B, 10, 210, kind, body).await;
            within(through(&rig.b.handler, 10)).await;
        }
        within(through(&rig.b.handler, 9)).await;
        within(through(&rig.a.handler, 9)).await;

        let store = rig.b.handler.hub_sql().test_store();
        // The fixed test keys do not use epoch recovery; only move admission
        // needs a committed epoch in this fixture.
        store
            .record_hub_kv(
                "epoch",
                1,
                Some((b"fixture", Some(&json!({"state":"committed"})))),
                700,
            )
            .unwrap();
        assert!(matches!(
            store
                .admit_hub_move(
                    entorhinal_core::hub_move::MoveRequest {
                        key: "join-alder",
                        target: Some(None),
                        own: Some(B),
                        target_must_be_member: false,
                        hub_offline: false,
                        own_lists: None,
                    },
                    700,
                    Some(vec![])
                )
                .unwrap(),
            entorhinal_core::hub_move::HubMoveAdmission::Persistent
        ));
        store
            .commit_hub_move("join-alder", Some(&ALDER.repeat(32)), 700, None)
            .unwrap();
        store
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute("DELETE FROM hub_committed_epoch", [])?;
                Ok(())
            })
            .unwrap();
        assert!(store.hub_move_held(700).unwrap());
        let vault = Arc::new(VaultKeys {
            keys: rig.keys.clone(),
            fleet: format!("{:032x}", 101),
            drops: StdMutex::default(),
        });
        rig.b
            .handler
            .health
            .hub
            .movement
            .join_keys
            .set(vault.clone());

        let selected = leaf(
            &mut rig._processes,
            rig.leaf_port,
            "fern-on-alder",
            B,
            rig.b.handler.health.clone(),
        )
        .await;
        rig.b.handler.stop_hub_tail().await;
        configure(&rig.b.handler, ALDER, 3);
        rig.b.log = activate_with_members(&rig.b.handler, selected.clone(), &rig.keys, &[A, B]);
        *rig.b.handler.hub_shared_log.lock().unwrap() = Some(rig.b.log.clone());
        let split = Self {
            rig,
            fern,
            fern_leaf,
            selected,
            recovery,
            vault,
        };
        let open = split.wait_for_incident(|_| true).await;
        assert_eq!(open.identity.hub_id, ALDER.repeat(32));
        split.wait_for_incident(|open| open.hold_acknowledged).await;
        Some(split)
    }

    fn handler(&self) -> &ProjectsHandler {
        &self.rig.b.handler
    }

    fn store(&self) -> RegistryStore {
        self.handler().hub_sql().test_store()
    }

    async fn wait_for_incident(&self, ready: impl Fn(&Incident) -> bool) -> Incident {
        within(async {
            loop {
                if let Some(open) = self
                    .store()
                    .hub_reconcile_incident()
                    .unwrap()
                    .filter(|open| ready(open))
                {
                    return open;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
    }

    fn select(&self, leaf: &Leaf, tag: &str, generation: u64) {
        let client = leaf.client.lock().unwrap().clone();
        *self.selected.client.lock().unwrap() = client;
        configure(self.handler(), tag, generation);
    }

    async fn resume_on(&mut self, tag: &str) -> (ProjectsHandler, ActiveLog) {
        self.handler().stop_hub_tasks().await;
        self.handler().store.lock().unwrap().take();
        let mut restarted = ProjectsHandler::with_runtime("reconcile-restart".into(), || 700);
        admit(&restarted);
        let descriptor = store_descriptor(&self.rig._processes, "box-b");
        *restarted.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        restarted.permission_recovery = self.recovery.clone();
        let leaf = if tag == FERN {
            self.fern.leaf_for(&restarted, "fern-start", B).await
        } else {
            leaf(
                &mut self.rig._processes,
                self.rig.leaf_port,
                "alder-start",
                B,
                restarted.health.clone(),
            )
            .await
        };
        configure(&restarted, tag, 4);
        let probe = Startup {
            leaf,
            keys: self.rig.keys.clone(),
            active: Arc::default(),
        };
        let active = probe.active.clone();
        let runtime = crate::hub_switch::Runtime::new(&restarted);
        let base = restarted
            .hub_sql()
            .test_store()
            .hub_log_base()
            .unwrap()
            .unwrap_or(0);
        *restarted.hub_shared_log.lock().unwrap() = Some(probe.log(&runtime, base));
        restarted.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(probe)));
        restarted.start_catch_up();
        (restarted, active)
    }
}

fn configure(handler: &ProjectsHandler, tag: &str, generation: u64) {
    let movement = &handler.health.hub.movement;
    let id = tag.repeat(32);
    *movement.leave_hub_status.lock().unwrap() =
        Some(json!({"hub":{"id":id,"generation":generation.to_string()}}));
    movement.observe(ConnectionState {
        hub: Some(HubRef { id, generation }),
        moving: false,
    });
}

struct Startup {
    leaf: Arc<Leaf>,
    keys: Arc<TestKeys>,
    active: ActiveLog,
}

impl Startup {
    fn log(
        &self,
        runtime: &crate::hub_switch::Runtime,
        base: i64,
    ) -> Arc<IdentityLog<Leaf, TestKeys>> {
        let log = Arc::new(
            IdentityLog::new(
                runtime.sql.clone(),
                runtime.health.clone(),
                runtime.writer.clone(),
                runtime.commits.clone(),
                B.parse().unwrap(),
                base,
                Link {
                    transport: self.leaf.clone(),
                    trust: self.keys.clone(),
                    vault: self.keys.clone(),
                    signer: Arc::new(ClaustrumCredentialResolver::with_target(
                        self.keys.clone(),
                        0,
                    )),
                    peers: Arc::new(crate::hub_membership::tests::Roster(
                        [A, B]
                            .into_iter()
                            .map(|id| crate::hub_membership::tests::anchor(id, &self.keys))
                            .collect(),
                    )),
                },
            )
            .with_permission_recovery(runtime.permission_recovery.clone()),
        );
        *self.active.lock().unwrap() = Some(log.clone());
        log
    }
}

#[async_trait::async_trait]
impl crate::hub_switch::Probe for Startup {
    fn activate(&self) {}
    async fn head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.leaf.log_head(deadline).await
    }
    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        Ok(B.into())
    }
    async fn start_installed(
        &self,
        runtime: &crate::hub_switch::Runtime,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        let base = runtime.sql.test_store().hub_log_base().unwrap().unwrap();
        let log = self.log(runtime, base);
        Some(log.start_installed_tail(deadline).await.map(|tail| {
            *runtime.tail.lock().unwrap() = Some(tail);
            *runtime.shared.lock().unwrap() = Some(log);
        }))
    }
}

async fn ready(handler: &ProjectsHandler) {
    within(async {
        loop {
            let log = handler.hub_shared_log.lock().unwrap().clone();
            if log.is_some_and(|log| log.linked()) {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn hub_reconcile_live_cross_hub_report_and_apply_resume_after_reset() {
    let Some(mut f) = Split::new().await else {
        return;
    };
    let open = f.store().hub_reconcile_incident().unwrap().unwrap();
    assert_eq!(open.identity.hub_id, ALDER.repeat(32));
    let old = result(
        f.handler()
            .handle_request(&body(crate::hub_move::STATUS, json!({})), DIRECT),
    );
    assert_eq!(old["installed_hub_id"], FERN.repeat(32));
    assert_eq!(old["cause"], "lists_parted");
    let report = served(f.handler(), REPORT, json!({}), DIRECT).await;
    assert_eq!(report["hub_id"], ALDER.repeat(32));
    assert_eq!(report["common_prefix"], 7);
    assert_eq!(report["items"][0]["subject"]["id"], "pj-fern-8");
    assert_eq!(report["hub_added"]["total"], 2);
    assert!(report["hub_added"].to_string().contains("pj-alder-8"));
    let running = served(
        f.handler(),
        APPLY,
        json!({"report_digest":report["report_digest"]}),
        DIRECT,
    )
    .await;
    assert_eq!(running["state"], "running");
    assert_eq!(
        f.store().installed_hub_id().unwrap(),
        Some(ALDER.repeat(32))
    );
    assert!(!f.store().hub_move_held(700).unwrap());
    assert_eq!(f.store().pending_hub_reconcile().unwrap().unwrap().step, 0);

    let (restarted, active) = f.resume_on(ALDER).await;
    ready(&restarted).await;
    assert_eq!(
        served(&restarted, STATUS, json!({}), DIRECT).await["state"],
        "done"
    );
    let store = restarted.hub_sql().test_store();
    assert!(store.hub_reconcile_incident().unwrap().is_none());
    assert_eq!(store.installed_hub_id().unwrap(), Some(ALDER.repeat(32)));
    for id in ["pj-alder-8", "pj-alder-9", "pj-fern-8", "pj-fern-9"] {
        assert!(!store.resolve_project_id(id).unwrap().gone, "missing {id}");
    }
    let active = active.lock().unwrap().clone().unwrap();
    assert_eq!(write(&active, "pj-after-reconcile").await, 12);
    within(through_base(&restarted, 0, 12)).await;
    assert!(f.rig.stream.direct_get(12).await.is_ok());
    assert!(f.fern.stream.direct_get(10).await.is_err());
}

/// A computer writes where its folders are after nearly every project change,
/// and the journal doesn't name the key that signed such an entry.
#[tokio::test]
async fn hub_reconcile_live_folder_records_need_no_choice_and_do_not_stop_the_join() {
    let op = entorhinal_core::folder_presence::OP;
    let lost = json!({"op":op,"machine":B,"subjects":[
        {"subject_kind":"project","subject_id":"pj-fern-9","keys":[null]}]});
    let Some(mut f) = Split::with_lost(Some((op, lost))).await else {
        return;
    };
    let report = served(f.handler(), REPORT, json!({}), DIRECT).await;
    assert_eq!(report["local_applied"], 10);
    let items = report["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(items.iter().all(|item| !item["choices"].is_null()));
    assert_eq!(report["automatic"].as_array().unwrap().len(), 1);
    assert_eq!(report["automatic"][0]["op"], op);
    let running = served(
        f.handler(),
        APPLY,
        json!({"report_digest":report["report_digest"]}),
        DIRECT,
    )
    .await;
    assert_eq!(running["state"], "running");
    let (restarted, _) = f.resume_on(ALDER).await;
    ready(&restarted).await;
    assert_eq!(
        served(&restarted, STATUS, json!({}), DIRECT).await["state"],
        "done"
    );
    let store = restarted.hub_sql().test_store();
    for id in ["pj-alder-9", "pj-fern-8", "pj-fern-9"] {
        assert!(!store.resolve_project_id(id).unwrap().gone, "missing {id}");
    }
}

/// Alder has never said that it can read a project without a folder. Found only
/// while replaying, that would leave this computer without a usable registry.
#[tokio::test]
async fn hub_reconcile_live_names_a_computer_that_is_too_old_before_the_reset() {
    let mut lost = project("pj-fern-rootless");
    lost["tables"]["project"]["upsert"][0]["rootless"] = json!(1);
    let Some(f) = Split::with_lost(Some(("project.shared", lost))).await else {
        return;
    };
    let report = served(f.handler(), REPORT, json!({}), DIRECT).await;
    let blocker = &report["blockers"][0];
    assert_eq!(blocker["kind"], "computers_too_old");
    assert_eq!(blocker["computers"].as_array().unwrap().len(), 1);
    assert!(blocker["message"]
        .as_str()
        .unwrap()
        .starts_with("Update CortexKit first on: "));
    let digest = json!({"report_digest":report["report_digest"]});
    let refused = f
        .handler()
        .handle_served_request(&body(APPLY, digest), DIRECT)
        .await;
    assert!(
        matches!(refused, crate::HandlerOutcome::Error { ref code, .. } | crate::HandlerOutcome::ErrorWithDetail { ref code, .. } if code == "reconcile_blocked")
    );
    assert_eq!(f.store().installed_hub_id().unwrap(), Some(FERN.repeat(32)));
    assert!(f.store().pending_hub_reconcile().unwrap().is_none());
}

#[tokio::test]
async fn hub_reconcile_live_cross_hub_leave_preserves_origin_and_vault() {
    let Some(f) = Split::new().await else { return };
    let entries: Vec<_> = f
        .store()
        .reconcile_retained_entries()
        .unwrap()
        .into_iter()
        .map(|entry| entry.bytes)
        .collect();
    assert_eq!(entries.len(), 9);
    assert!(f.store().hub_move_held(700).unwrap());
    let mut preview = served(f.handler(), crate::hub_leave::PREVIEW, json!({}), CALLOSUM).await;
    assert_eq!(preview["installed_hub_id"], FERN.repeat(32));
    assert!(preview.get("fleet_id").is_none());
    let request = "aa".repeat(16);
    preview["request_key"] = json!(request);
    let receipt = served(f.handler(), crate::hub_leave::PREPARE, preview, CALLOSUM).await;
    f.select(&f.fern_leaf, FERN, 4);
    served(
        f.handler(),
        crate::hub_leave::FINALIZE,
        json!({"request_key":request,"reservation_id":receipt["reservation_id"]}),
        CALLOSUM,
    )
    .await;
    ready(f.handler()).await;
    assert!(f.vault.drops.lock().unwrap().is_empty());
    assert!(f.store().hub_reconcile_incident().unwrap().is_none());
    assert!(!f.store().hub_move_held(700).unwrap());
    for (offset, bytes) in entries.iter().enumerate() {
        assert_eq!(
            &f.fern
                .stream
                .direct_get(offset as u64 + 1)
                .await
                .unwrap()
                .payload[..],
            bytes
        );
    }
    assert_eq!(write(&f.rig.b.log, "pj-after-leave").await, 10);
    assert!(f.fern.stream.direct_get(10).await.is_ok());
    assert!(f.rig.stream.direct_get(10).await.is_err());
}

#[tokio::test]
async fn hub_reconcile_live_cross_hub_return_by_hand_restarts_the_tail() {
    let Some(f) = Split::new().await else { return };
    f.select(&f.fern_leaf, FERN, 4);
    ready(f.handler()).await;
    assert!(f.store().hub_reconcile_incident().unwrap().is_none());
    assert_eq!(write(&f.rig.b.log, "pj-after-live-return").await, 10);
}

#[tokio::test]
async fn hub_reconcile_live_saved_incident_rechecks_hub_on_startup() {
    let Some(mut f) = Split::new().await else {
        return;
    };
    let (restarted, active) = f.resume_on(FERN).await;
    ready(&restarted).await;
    assert!(restarted
        .hub_sql()
        .test_store()
        .hub_reconcile_incident()
        .unwrap()
        .is_none());
    let active = active.lock().unwrap().clone().unwrap();
    assert_eq!(write(&active, "pj-after-restart").await, 10);
    within(through(&restarted, 10)).await;
    assert!(f.fern.stream.direct_get(10).await.is_ok());
}

#[tokio::test]
async fn hub_reconcile_live_acknowledged_same_hub_replays_empty_repair() {
    let Some(mut f) = Split::new().await else {
        return;
    };
    let mut repaired = Replacement::new().await;
    let target = repaired.leaf(&f.rig.b, "restored-alder", B).await;
    for sequence in 1..=9 {
        let bytes = f.fern.stream.direct_get(sequence).await.unwrap().payload;
        let id = UnverifiedRecord::parse(LOG_SUBJECT, &bytes)
            .unwrap()
            .header()
            .entry_id
            .clone();
        target
            .session()
            .seed_append(bytes.to_vec(), sequence - 1, &id, deadline())
            .await
            .unwrap();
    }
    let old = f.store().hub_reconcile_incident().unwrap().unwrap();
    f.select(&target, ALDER, 4);
    let report = served(f.handler(), REPORT, json!({}), DIRECT).await;
    assert_eq!(report["incident_id"], old.identity.incident_id);
    assert_eq!(report["common_prefix"], 9);
    assert_eq!(report["items"], json!([]));
    served(
        f.handler(),
        APPLY,
        json!({"report_digest":report["report_digest"]}),
        DIRECT,
    )
    .await;
    // Resume against the restored instance of the same selected hub.
    let probe = Startup {
        leaf: f.selected.clone(),
        keys: f.rig.keys.clone(),
        active: Arc::default(),
    };
    f.rig.b.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(probe)));
    f.handler().schedule_catch_up();
    ready(f.handler()).await;
    assert_eq!(
        served(f.handler(), STATUS, json!({}), DIRECT).await["state"],
        "done"
    );
    assert!(f.store().hub_reconcile_incident().unwrap().is_none());
    assert!(repaired.stream.direct_get(10).await.is_err());
}

#[tokio::test]
async fn hub_reconcile_live_different_fleet_goes_to_ordinary_join() {
    let Some(f) = Split::new().await else { return };
    let mut third = IdentityRig::new_with_members(&[A, B]).await.unwrap();
    let _server = super::epochs::join_server_with(&third, &[B]).await;
    let bytes = third.stream.direct_get(1).await.unwrap().payload;
    let other_fleet = UnverifiedRecord::parse(LOG_SUBJECT, &bytes)
        .unwrap()
        .header()
        .entry_id
        .clone();
    let target = leaf(
        &mut third._processes,
        third.leaf_port,
        "other-fleet",
        B,
        f.handler().health.clone(),
    )
    .await;
    f.select(&target, THIRD, 4);
    within(async {
        while f.handler().health.hub.movement.join_target().is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(f.store().hub_reconcile_incident().unwrap().is_none());
    let report = within(async {
        loop {
            let reply = f
                .handler()
                .handle_served_request(&body(crate::hub_join::REPORT, json!({})), DIRECT)
                .await;
            match reply {
                HandlerOutcome::Error { ref code, .. }
                | HandlerOutcome::ErrorWithDetail { ref code, .. }
                    if code == "join_keys_pending" =>
                {
                    sleep(Duration::from_millis(10)).await
                }
                other => return result(other),
            }
        }
    })
    .await;
    assert_eq!(report["hub_id"], THIRD.repeat(32));
    let target = f.handler().health.hub.movement.join_target().unwrap();
    assert_eq!(target.fleet, other_fleet);
    assert_eq!(f.store().installed_hub_id().unwrap(), Some(FERN.repeat(32)));
}

#[tokio::test]
async fn hub_reconcile_live_replaces_incident_without_sending_old_intent() {
    let Some(f) = Split::new().await else { return };
    let prior = f.store().hub_reconcile_incident().unwrap().unwrap();
    assert_eq!(f.store().hub_recovery_intents(B).unwrap().len(), 1);
    let mut third = Replacement::new().await;
    let target = third.leaf(&f.rig.b, "other-branch", B).await;
    for sequence in 1..=7 {
        let bytes = f.rig.stream.direct_get(sequence).await.unwrap().payload;
        let id = UnverifiedRecord::parse(LOG_SUBJECT, &bytes)
            .unwrap()
            .header()
            .entry_id
            .clone();
        target
            .session()
            .seed_append(bytes.to_vec(), sequence - 1, &id, deadline())
            .await
            .unwrap();
    }
    seed(
        &target,
        &f.rig.keys,
        A,
        8,
        308,
        "project.shared",
        project("pj-third-8"),
    )
    .await;
    f.select(&target, THIRD, 4);
    let next = f
        .wait_for_incident(|open| {
            open.identity.hub_id == THIRD.repeat(32) && open.hold_acknowledged
        })
        .await;
    assert_ne!(next.identity.incident_id, prior.identity.incident_id);
    let holds = f.recovery.holds.lock().unwrap().clone();
    assert_eq!(
        holds.as_slice(),
        &[prior.identity.clone(), next.identity.clone()]
    );
    let intents = f.store().hub_recovery_intents(B).unwrap();
    assert_eq!(intents.len(), 1);
    assert!(intents[0].0.contains(&next.identity.incident_id));
    assert!(third
        .kv
        .get(format!(
            "recovery.hold.{}.{}",
            prior.identity.incident_id, B
        ))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn hub_reconcile_live_moving_or_unknown_hub_leaves_the_incident_unchanged() {
    let Some(f) = Split::new().await else { return };
    let prior = f.store().hub_reconcile_incident().unwrap().unwrap();
    f.handler().stop_hub_tail().await;
    let client = f.fern_leaf.client.lock().unwrap().clone();
    *f.selected.client.lock().unwrap() = client;
    f.selected.requests.lock().unwrap().clear();
    for connection in [
        ConnectionState {
            hub: None,
            moving: false,
        },
        ConnectionState {
            hub: Some(HubRef {
                id: FERN.repeat(32),
                generation: 4,
            }),
            moving: true,
        },
    ] {
        f.handler().health.hub.movement.observe(connection);
        let selected = f.rig.b.log.clone() as Arc<dyn crate::hub_identity_log::SharedLog>;
        selected.follow_reconcile_fence(deadline()).await.unwrap();
        assert_eq!(
            f.store().hub_reconcile_incident().unwrap(),
            Some(prior.clone())
        );
        assert!(f.selected.requests.lock().unwrap().is_empty());
    }
    // The same server could resolve the fence, but not until the bus is stable.
    configure(f.handler(), FERN, 5);
    let selected = f.rig.b.log.clone() as Arc<dyn crate::hub_identity_log::SharedLog>;
    selected.follow_reconcile_fence(deadline()).await.unwrap();
    assert!(f.store().hub_reconcile_incident().unwrap().is_none());
}
