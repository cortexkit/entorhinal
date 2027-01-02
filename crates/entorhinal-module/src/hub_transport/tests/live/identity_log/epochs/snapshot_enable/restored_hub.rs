use super::*;
use crate::{
    hub_move::{ConnectionState, HubRef},
    hub_restore::{Fleets, Reason, RenewClient, Renewed, RestoreVault},
    hub_switch::{Probe, Runtime, Switch},
};
use std::sync::atomic::AtomicUsize;
use tokio::sync::Notify;

mod own_start;

const RUN: &str = "fixture-restore-run";

fn hub(index: usize) -> HubRef {
    HubRef {
        id: format!("{:02x}", index + 10).repeat(32),
        generation: index as u64 + 1,
    }
}

#[derive(Default)]
struct Bus {
    slot: AtomicUsize,
    /// The hub that an open connection names.
    connected: AtomicUsize,
    forgotten: AtomicUsize,
    requests: StdMutex<Vec<(String, String, &'static str)>>,
    requested: Notify,
    capability_checks: AtomicUsize,
    calls: AtomicUsize,
    unsupported: AtomicUsize,
    own_refusal: AtomicUsize,
}

#[async_trait::async_trait]
impl RenewClient for Bus {
    async fn configured(&self, _: Instant) -> Result<HubRef, HandlerError> {
        Ok(hub(self.slot.load(Ordering::Acquire)))
    }

    async fn require_capability(
        &self,
        module: &str,
        cap: &str,
        _: Instant,
    ) -> Result<bool, HandlerError> {
        assert!(matches!(
            (module, cap),
            ("ckbus", "bus-hub-renew/v1") | ("claustrum", "vault-fleet-begin/v1")
        ));
        self.capability_checks.fetch_add(1, Ordering::Relaxed);
        Ok(!matches!(
            (module, self.unsupported.load(Ordering::Acquire)),
            ("ckbus", 1) | ("claustrum", 2)
        ))
    }

    async fn renew(
        &self,
        key: &str,
        expected: &str,
        reason: Reason,
        _: Instant,
    ) -> Result<Renewed, HandlerError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        match self.own_refusal.load(Ordering::Acquire) {
            1 => return Err(HandlerError::new("hub_elsewhere", "fixture")),
            2 => return Err(HandlerError::new("hub_in_use", "fixture")),
            3 if matches!(reason, Reason::Unpaired) => {
                return Err(HandlerError::new("bad request", "fixture"))
            }
            _ => (),
        }
        let current = self.configured(deadline()).await?;
        let mut requests = self.requests.lock().unwrap();
        if let Some((_, previous, _)) = requests.iter().find(|(seen, _, _)| seen == key) {
            assert_eq!(previous, expected);
            return Ok(if current.id == expected {
                Renewed::Renewing
            } else {
                Renewed::Renewed { hub_id: current.id }
            });
        }
        assert_eq!(current.id, expected);
        requests.push((key.into(), expected.into(), reason.wire()));
        self.requested.notify_one();
        Ok(Renewed::Renewing)
    }
}

#[derive(Default)]
struct Scope {
    name: Option<String>,
    held: Option<(String, KeyState)>,
    begins: Vec<String>,
    adopts: Vec<String>,
    block_drop: bool,
}

#[derive(Clone)]
struct ScopedVault {
    keys: Arc<Vault>,
    scope: Arc<StdMutex<Scope>>,
}

#[async_trait::async_trait]
impl RestoreVault for ScopedVault {
    async fn fleets(&self) -> Result<Fleets, HandlerError> {
        let scope = self.scope.lock().unwrap();
        Ok(Fleets {
            current: scope.name.clone(),
            held: scope.held.as_ref().map(|(id, _)| id.clone()),
        })
    }

    async fn begin(&self, expected: &str, key: &str) -> Result<(), HandlerError> {
        let mut scope = self.scope.lock().unwrap();
        if scope.begins.iter().any(|seen| seen == key) {
            return Ok(());
        }
        let mut keys = self.keys.state.lock().unwrap();
        match scope.name.as_deref() {
            None if keys.held.is_empty() && keys.pending.is_none() => return Ok(()),
            None if scope
                .held
                .as_ref()
                .is_some_and(|(name, _)| name == expected) =>
            {
                return Ok(())
            }
            None => {
                return Err(HandlerError::new(
                    "fleet_unnamed",
                    "Fixture current keys have no fleet name.",
                ))
            }
            Some(name) if name != expected => {
                return Err(HandlerError::new(
                    "fleet_name_conflict",
                    "Fixture current fleet does not match the request.",
                ))
            }
            Some(_) => (),
        }
        if keys.pending.is_some() {
            return Err(HandlerError::new(
                "fleet_epoch_pending",
                "Fixture epoch mint is pending.",
            ));
        }
        if scope.held.is_some() {
            return Err(HandlerError::new(
                "fleet_epoch_capacity",
                "Fixture already holds another fleet.",
            ));
        }
        scope.begins.push(key.into());
        scope.name = None;
        scope.held = Some((expected.into(), std::mem::take(&mut *keys)));
        Ok(())
    }

    async fn drop_held(&self, fleet: &str) -> Result<(), HandlerError> {
        let mut scope = self.scope.lock().unwrap();
        if scope.block_drop {
            return Err(HandlerError::new("vault_unavailable", "fixture"));
        }
        assert_eq!(scope.held.take().unwrap().0, fleet);
        Ok(())
    }

    async fn adopt(&self, fleet: &str) -> Result<(), HandlerError> {
        let mut scope = self.scope.lock().unwrap();
        let mut current = self.keys.state.lock().unwrap();
        if scope.name.is_some() && current.pending.is_some() {
            return Err(HandlerError::new(
                "fleet_epoch_pending",
                "Fixture epoch mint is pending.",
            ));
        }
        let (id, keys) = scope.held.take().unwrap();
        assert_eq!(id, fleet);
        let previous = std::mem::replace(&mut *current, keys);
        let new_name = scope.name.replace(id);
        scope.held = new_name.map(|name| (name, previous));
        scope.adopts.push(fleet.into());
        Ok(())
    }

    async fn discard_pending(&self, fleet: &str) -> Result<(), HandlerError> {
        assert_eq!(self.scope.lock().unwrap().name.as_deref(), Some(fleet));
        if let Some(mint) = self.keys.status().await?.pending {
            self.keys.discard(&mint).await?;
        }
        Ok(())
    }
}

struct RestoreProbe {
    runtime: Runtime,
    bus: Arc<Bus>,
    leaves: Vec<Arc<Leaf>>,
    signer: Arc<TestKeys>,
    vault: ScopedVault,
    postpone_transfer: bool,
    transferring: Notify,
    probed: Notify,
}

impl RestoreProbe {
    fn leaf(&self) -> Arc<Leaf> {
        let index = self.bus.slot.load(Ordering::Acquire);
        let leaf = self.leaves[index].clone();
        for health in [&leaf.health, &self.runtime.health] {
            health.hub.movement.observe(ConnectionState {
                hub: Some(hub(index)),
                moving: false,
            });
        }
        leaf
    }

    fn log(&self, leaf: Arc<Leaf>, base: i64) -> Arc<IdentityLog<Leaf, TestKeys>> {
        Arc::new(IdentityLog::new(
            self.runtime.sql.clone(),
            self.runtime.health.clone(),
            self.runtime.writer.clone(),
            self.runtime.commits.clone(),
            leaf.box_id.clone(),
            base,
            Link {
                peers: Arc::new(Peers {
                    own: leaf.box_id.to_string(),
                    current: self.vault.keys.fleet.current.clone(),
                }),
                transport: leaf,
                trust: self.signer.clone(),
                signer: Arc::new(ClaustrumCredentialResolver::with_target(
                    self.signer.clone(),
                    0,
                )),
                vault: self.vault.keys.clone(),
            },
        ))
    }
}

#[async_trait::async_trait]
impl Probe for RestoreProbe {
    fn activate(&self) {}

    async fn head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        let result = self.leaf().log_head(deadline).await;
        self.probed.notify_one();
        result
    }

    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        Ok(self.leaf().box_id.to_string())
    }

    fn renew_client(&self) -> Option<&dyn RenewClient> {
        Some(self.bus.as_ref())
    }

    async fn restore_vault(&self, _: Instant) -> Result<Box<dyn RestoreVault>, HandlerError> {
        Ok(Box::new(self.vault.clone()))
    }

    async fn restore_session(&self, _: Instant) -> Result<Session, HandlerError> {
        let mut session = self.leaf().session();
        session.hub = Some(hub(self.bus.connected.load(Ordering::Acquire)));
        Ok(session)
    }

    async fn forget_connection(&self) {
        let slot = self.bus.slot.load(Ordering::Acquire);
        self.bus.connected.store(slot, Ordering::Release);
        self.bus.forgotten.fetch_add(1, Ordering::Relaxed);
    }

    async fn restore_owns_log(
        &self,
        session: &Session,
        head: u64,
        deadline: Instant,
    ) -> Option<bool> {
        Some(
            self.log(self.leaf(), 0)
                .owns_hub_log(session, head, deadline)
                .await,
        )
    }

    async fn restore_undo_seed(
        &self,
        old: &str,
        hub: &HubRef,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        Some(
            self.log(self.leaf(), 0)
                .seed_after_restore_undo(old, hub, deadline)
                .await,
        )
    }

    async fn transfer_snapshot(
        &self,
        image: Option<&HubSnapshot>,
        deadline: Instant,
    ) -> Option<Result<bool, HandlerError>> {
        self.transferring.notify_one();
        if self.postpone_transfer && image.is_some() {
            return Some(Err(HandlerError::new(
                "hub_unavailable",
                "Fixture stops before publishing the list.",
            )));
        }
        Some(transfer(&self.log(self.leaf(), 0), image, deadline).await)
    }

    async fn start_installed(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        let leaf = self.leaf();
        let log = self.log(leaf.clone(), 0);
        let image = log.sql.test_store().installed_hub_snapshot().unwrap().image;
        let feed = Feed::kv(runtime.health.clone(), move |_| {
            Binding {
                session: leaf.session(),
                changes: None,
            }
            .residence_watch()
        })
        .with_durable_cursor();
        Some(
            runtime
                .install_consumers(log, feed, Arc::new(Seeds::new(image)), deadline)
                .await,
        )
    }
}

struct Machine {
    handler: ProjectsHandler,
    probe: Arc<RestoreProbe>,
}

impl Machine {
    fn new(
        rig: &IdentityRig,
        store: RegistryStore,
        leaves: Vec<Arc<Leaf>>,
        bus: Arc<Bus>,
        vault: &ScopedVault,
        postpone_transfer: bool,
    ) -> Self {
        let (mut handler, _, _) = bootstrap(
            rig,
            store,
            leaves[0].clone(),
            vault.keys.fleet.clone(),
            Some(vault.keys.clone()),
            0,
        );
        let probe = Arc::new(RestoreProbe {
            runtime: Runtime::new(&handler),
            bus,
            leaves,
            signer: rig.keys.clone(),
            vault: vault.clone(),
            postpone_transfer,
            transferring: Notify::new(),
            probed: Notify::new(),
        });
        handler.hub_switch = Some(Switch::with_probe(probe.clone()));
        Self { handler, probe }
    }

    async fn stop(self) {
        let task = self.handler.catch_up_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.handler.stop_hub_tail().await;
        self.handler.hub_sql.wait().await;
    }

    async fn held_here(&self) {
        within(async {
            loop {
                let reply = self
                    .handler
                    .handle_request(&body("agent.where", json!({"agent_id":agent(1)})), ROUTE);
                if matches!(reply, HandlerOutcome::Response(_))
                    && result(reply)["status"] == "held_here"
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }

    async fn start_original_list(&self) {
        let switch = self.handler.hub_switch.as_ref().unwrap();
        {
            let _writer = self.handler.writer.lock().await;
            switch
                .prepare_enable(&self.probe.runtime, deadline())
                .await
                .unwrap();
            Box::pin(switch.finish(&self.probe.runtime, deadline()))
                .await
                .unwrap();
        }
        self.handler.start_catch_up();
        self.held_here().await;
    }

    async fn finish_probe(&self) {
        within(self.probe.probed.notified()).await;
        // The worker has the writer when it reads the head. Wait for its
        // decision, not a time interval in which the test hopes it ran.
        drop(self.handler.writer.lock().await);
    }
}

fn vault(rig: &IdentityRig, own: &str) -> ScopedVault {
    let fleet = Arc::new(Fleet::default());
    // Another computer of the account is paired, but hasn't joined this shared
    // list. It never says here what it can read, so it must not hold it up.
    let other = if own == A { B } else { A };
    roster(&fleet, rig, &[own, other]);
    ScopedVault {
        keys: Arc::new(Vault {
            own: own.into(),
            fleet,
            state: StdMutex::default(),
        }),
        scope: Arc::default(),
    }
}

async fn rig() -> Option<IdentityRig> {
    let rig = IdentityRig::new().await?;
    for node in [&rig.a, &rig.b] {
        node.handler.stop_hub_tail().await;
    }
    Some(rig)
}

fn populated(store: RegistryStore) -> RegistryStore {
    add_agents(&store, 4);
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    store
}

fn restored(store: RegistryStore) -> RegistryStore {
    let store = populated(store);
    store
        .apply_replacement_restore("fixture-lost", RUN, false, 700)
        .unwrap();
    store
}

#[tokio::test]
async fn identity_log_restored_empty_hub_starts_without_renewal() {
    let Some(rig) = rig().await else { return };
    let restored = restored(store(&rig._processes, "restored-empty"));
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let machine = Machine::new(
        &rig,
        restored.clone(),
        vec![rig.a.leaf.clone()],
        bus.clone(),
        &vault,
        false,
    );
    machine.handler.start_catch_up();
    machine.finish_probe().await;
    assert_eq!(restored.identity_log_status().unwrap().state, "enabled");
    machine.held_here().await;
    assert!(bus.requests.lock().unwrap().is_empty());
    assert_eq!(bus.calls.load(Ordering::Relaxed), 0);
    assert!(restored.pending_restore_hub_start().unwrap().is_none());
    assert_eq!(vault.keys.state.lock().unwrap().commits, [1]);
    machine.stop().await;
}

#[tokio::test]
async fn identity_log_restored_places_survive_a_stop_before_archive_seeding() {
    let Some(rig) = rig().await else { return };
    let name = "restore-places";
    let copy = populated(store(&rig._processes, name));
    let far = "ff".repeat(16);
    let here_archive = "12".repeat(16);
    let far_archive = "34".repeat(16);
    copy.apply_entry("fixture.name", "{}", "test", None, |tx| {
        tx.execute(
            "INSERT INTO member_name(author,display_name) VALUES(?1,'Far')",
            [&far],
        )?;
        for n in 3..=4 {
            tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
               VALUES(?1,?1,'tag','assistant',0,0)", [agent(n)])?;
            tx.execute("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms)
               VALUES(?1,'assistant','global',?1,?1,0)", [agent(n)])?;
        }
        Ok(())
    })
    .unwrap();
    for (n, holder, generation, writer, cut) in [
        (1, json!(B), 4, B, None),
        (2, json!(far), 7, B, None),
        (
            3,
            json!({"kind":"archive","archive_id":here_archive}),
            8,
            B,
            Some(&here_archive),
        ),
        (
            4,
            json!({"kind":"archive","archive_id":far_archive}),
            9,
            far.as_str(),
            Some(&far_archive),
        ),
    ] {
        let mut record = json!({"v":1,"holder":holder,"holder_ep":0,"gen":generation,
            "forced":false,"writer":writer});
        if let Some(cut) = cut {
            record["cut_id"] = json!(cut);
        }
        copy.record_hub_kv(
            &format!("residence.{}", agent(n)),
            1,
            Some((&[1], Some(&record))),
            10,
        )
        .unwrap();
    }
    copy.apply_replacement_restore(B, RUN, false, 700).unwrap();

    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let leaves = vec![rig.a.leaf.clone()];
    let first = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &vault,
        false,
    );
    let switch = first.handler.hub_switch.as_ref().unwrap();
    let read = |handler: &ProjectsHandler, n| {
        result(handler.handle_request(&body("agent.where", json!({"agent_id":agent(n)})), ROUTE))
    };
    for n in 2..=4 {
        assert_ne!(read(&first.handler, n)["status"], "held_here");
    }
    {
        let _writer = first.handler.writer.lock().await;
        crate::hub_restore::Attempt::default()
            .start(switch, &first.probe.runtime, RUN, 0, deadline())
            .await
            .unwrap();
    }
    let ready = |store: &RegistryStore| {
        rusqlite::Connection::open(store.store_folder().join("store.db"))
            .unwrap()
            .query_row("SELECT hub_ready FROM identity_log_state", [], |row| {
                row.get::<_, bool>(0)
            })
            .unwrap()
    };
    assert!(!ready(&copy));
    for n in 2..=4 {
        assert_ne!(read(&first.handler, n)["status"], "held_here");
    }
    assert!(rig
        .kv
        .get(format!("residence.{}", agent(3)))
        .await
        .unwrap()
        .is_none());
    first.stop().await;
    drop(copy);

    let copy = store(&rig._processes, name);
    let resumed = Machine::new(&rig, copy.clone(), leaves, bus, &vault, false);
    {
        let _writer = resumed.handler.writer.lock().await;
        Box::pin(
            resumed
                .handler
                .hub_switch
                .as_ref()
                .unwrap()
                .start_installed(&resumed.probe.runtime, 0, deadline()),
        )
        .await
        .unwrap();
    }
    within(async {
        loop {
            if (1..=4).all(|n| read(&resumed.handler, n)["stale"] == false) && ready(&copy) {
                break;
            }
            for n in 2..=4 {
                assert_ne!(read(&resumed.handler, n)["status"], "held_here");
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let here = read(&resumed.handler, 1);
    assert_eq!(here["holder"], A);
    assert_eq!(here["epoch"], 4);
    let away = read(&resumed.handler, 2);
    assert_eq!(away["status"], "held_elsewhere");
    assert_eq!(away["holder"], far);
    assert_eq!(away["holder_name"], "Far");
    assert_eq!(away["holder_box"], Value::Null);
    assert_eq!(away["epoch"], 7);
    for (n, archive, epoch) in [(3, here_archive.as_str(), 8), (4, far_archive.as_str(), 9)] {
        let archived = read(&resumed.handler, n);
        assert_eq!(archived["status"], "archived");
        assert_eq!(archived["archive_id"], archive);
        assert_eq!(archived["cut_id"], archive);
        assert_eq!(archived["epoch"], epoch);
        assert_eq!(archived["archived_on"], A);
    }
    assert!(copy.first_list_archives().unwrap().is_empty());
    assert!(ready(&copy));
    let residence = resumed.handler.residence().unwrap();
    let cut = "56".repeat(16);
    let (version, claim) = residence
        .plan_restore(&agent(3), 8, &cut, &here_archive)
        .await
        .unwrap();
    assert!(matches!(
        residence
            .transfer_restore(&agent(3), &cut, version, &claim, &here_archive)
            .await
            .unwrap(),
        crate::hub_residence::RestoreTransfer::Landed(_)
    ));
    let take = resumed
        .handler
        .handle_active_request(
            &body(
                "agent.take",
                json!({"agent_id":agent(2),"request_key":"restore-take"}),
            ),
            ROUTE,
        )
        .await;
    assert_eq!(result(take)["agent_id"], agent(2));
    within(async {
        loop {
            let taken = read(&resumed.handler, 2);
            let restored = read(&resumed.handler, 3);
            if taken["status"] == "held_here" && restored["status"] == "held_here" {
                assert_eq!(taken["epoch"], 8);
                assert_eq!(restored["epoch"], 9);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    resumed.stop().await;
}

#[tokio::test]
async fn identity_log_restored_owned_hub_restarts_and_mints_a_new_first_key() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let leaves = vec![rig.a.leaf.clone()];
    let old = populated(store(&rig._processes, "restore-previous"));
    let former = Machine::new(&rig, old.clone(), leaves, bus.clone(), &vault, false);
    former.start_original_list().await;
    let prior = rig.a.leaf.log_entry(1, deadline()).await.unwrap().unwrap();
    let old_epoch = rig.kv.get("epoch").await.unwrap().unwrap();
    let former_fleet = crate::hub_identity_log::fleet_id(&prior).unwrap();
    vault.scope.lock().unwrap().name = Some(former_fleet.clone());
    former.stop().await;

    let mut next = super::super::super::hub_move::Replacement::new().await;
    let leaf = next.leaf(&rig.a, "renewed-restore", A).await;
    let leaves = vec![rig.a.leaf.clone(), leaf.clone()];
    let backup = restored(store(&rig._processes, "restored-owned"));
    let first = Machine::new(
        &rig,
        backup.clone(),
        leaves.clone(),
        bus.clone(),
        &vault,
        false,
    );
    first.handler.start_catch_up();
    within(bus.requested.notified()).await;
    assert_eq!(backup.identity_log_status().unwrap().state, "disabled");
    assert!(backup.hub_enable_plan().unwrap().is_none());
    first.stop().await;

    bus.slot.store(1, Ordering::Release);
    let second = Machine::new(
        &rig,
        backup.clone(),
        leaves.clone(),
        bus.clone(),
        &vault,
        true,
    );
    second.handler.start_catch_up();
    within(second.probe.transferring.notified()).await;
    assert!(backup.hub_enable_plan().unwrap().is_some());
    assert_eq!(leaf.log_head(deadline()).await.unwrap(), 0);
    second.stop().await;

    let third = Machine::new(
        &rig,
        backup.clone(),
        leaves.clone(),
        bus.clone(),
        &vault,
        false,
    );
    third.handler.start_catch_up();
    third.held_here().await;
    let input = format!("restored\n{RUN}\n{}", hub(0).id);
    let digest = format!("{:x}", sha2::Sha256::digest(input));
    assert_eq!(
        *bus.requests.lock().unwrap(),
        [(
            format!("restore-hub:{}", &digest[..32]),
            hub(0).id,
            "restored"
        )]
    );
    // Asking again with the same key is harmless, so only the renewals count.
    assert_eq!(bus.requests.lock().unwrap().len(), 1);
    let installed = leaf.log_entry(1, deadline()).await.unwrap().unwrap();
    assert_ne!(
        crate::hub_identity_log::fleet_id(&installed),
        Some(former_fleet.clone())
    );
    assert_eq!(
        UnverifiedRecord::parse(LOG_SUBJECT, &installed)
            .unwrap()
            .epoch(),
        Some(1)
    );
    let new_epoch = next.kv.get("epoch").await.unwrap().unwrap();
    let mint_id = |wire: &[u8]| {
        UnverifiedRecord::parse("epoch", wire)
            .unwrap()
            .unsealed()
            .unwrap()["mint_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_ne!(mint_id(&old_epoch), mint_id(&new_epoch));
    {
        let mut scope = vault.scope.lock().unwrap();
        let (held, old_keys) = scope.held.as_ref().unwrap();
        assert_eq!(held, &former_fleet);
        assert_eq!(old_keys.commits, [1]);
        let input = format!("restored\n{RUN}\n{}", hub(1).id);
        let digest = format!("{:x}", sha2::Sha256::digest(input));
        assert_eq!(scope.begins, [format!("restore-vault:{}", &digest[..32])]);
        scope.name = crate::hub_identity_log::fleet_id(&installed);
    }
    assert_eq!(vault.keys.state.lock().unwrap().commits, [1]);
    // The computer goes on publishing its own records after the first one.
    within(async {
        while leaf.log_head(deadline()).await.unwrap()
            != backup.identity_log_status().unwrap().last_applied_position as u64
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    third.stop().await;

    let restored_fleet = crate::hub_identity_log::fleet_id(&installed).unwrap();
    let pending = vault
        .keys
        .mint(&[A, B].map(|id| format!("fed-computer:{id}")), &[])
        .await
        .unwrap();

    let mut undo_hub = super::super::super::hub_move::Replacement::new().await;
    let final_leaf = undo_hub.leaf(&rig.a, "undo-restore", A).await;
    let mut leaves = leaves;
    leaves.push(final_leaf.clone());
    mark_undo(&old);
    let undone = Machine::new(&rig, old.clone(), leaves, bus.clone(), &vault, false);
    undone.handler.start_catch_up();
    within(bus.requested.notified()).await;
    assert!(
        entorhinal_core::store_restore::read_restore_undone(old.store_folder())
            .unwrap()
            .is_some()
    );
    assert!(undone.handler.health.hub.movement.join_target().is_none());
    assert_eq!(bus.requests.lock().unwrap()[1].2, "restore_undone");
    bus.slot.store(2, Ordering::Release);
    undone.handler.catch_up_wake.notify_one();
    undone.held_here().await;
    assert_eq!(old.installed_hub_id().unwrap(), Some(hub(2).id));
    assert_eq!(
        entorhinal_core::store_restore::read_restore_undone(old.store_folder()).unwrap(),
        None
    );
    assert_eq!(
        final_leaf.log_entry(1, deadline()).await.unwrap(),
        Some(prior)
    );
    {
        let scope = vault.scope.lock().unwrap();
        assert_eq!(scope.adopts.as_slice(), std::slice::from_ref(&former_fleet));
        assert_eq!(scope.name.as_deref(), Some(former_fleet.as_str()));
        let (held_fleet, held_keys) = scope.held.as_ref().unwrap();
        assert_eq!(held_fleet, &restored_fleet);
        assert!(held_keys.pending.is_none());
        assert_eq!(held_keys.discards, [pending.mint_id]);
        assert_eq!(held_keys.held, BTreeSet::from([1]));
        let keys = vault.keys.state.lock().unwrap();
        assert_eq!(keys.held, BTreeSet::from([1]));
        assert_eq!(keys.commits, [1]);
        assert!(keys.discards.is_empty());
    }
    // Asking again with the same key is harmless, so only the renewals count.
    assert_eq!(bus.requests.lock().unwrap().len(), 2);
    undone.stop().await;
}

#[tokio::test]
async fn identity_log_restored_hub_goes_on_by_itself_after_the_renewal() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let old = populated(store(&rig._processes, "renewed-previous"));
    let leaves = vec![rig.a.leaf.clone()];
    let former = Machine::new(&rig, old, leaves, bus.clone(), &vault, false);
    former.start_original_list().await;
    let prior = rig.a.leaf.log_entry(1, deadline()).await.unwrap().unwrap();
    vault.scope.lock().unwrap().name = crate::hub_identity_log::fleet_id(&prior);
    former.stop().await;

    let mut next = super::super::super::hub_move::Replacement::new().await;
    let leaf = next.leaf(&rig.a, "renewed-in-place", A).await;
    let backup = restored(store(&rig._processes, "renewed-restored"));
    let machine = Machine::new(
        &rig,
        backup.clone(),
        vec![rig.a.leaf.clone(), leaf.clone()],
        bus.clone(),
        &vault,
        false,
    );
    machine.handler.start_catch_up();
    within(bus.requested.notified()).await;
    assert_eq!(bus.forgotten.load(Ordering::Relaxed), 0);
    // The bus now serves the new hub, but the open connection names the old one.
    bus.slot.store(1, Ordering::Release);
    machine.held_here().await;
    assert_eq!(backup.installed_hub_id().unwrap(), Some(hub(1).id));
    assert_eq!(bus.forgotten.load(Ordering::Relaxed), 1);
    // Asking again with the same key is harmless, so only the renewals count.
    assert_eq!(bus.requests.lock().unwrap().len(), 1);
    machine.stop().await;
}

fn mark_undo(store: &RegistryStore) {
    std::fs::write(
        store.store_folder().join("restore-undone.json"),
        json!({"v":1,"restore_run":RUN}).to_string(),
    )
    .unwrap();
}

#[tokio::test]
async fn identity_log_restore_never_replaces_someone_elses_list() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let owner = vault(&rig, A);
    let source = populated(store(&rig._processes, "restore-other-source"));
    let first = Machine::new(
        &rig,
        source,
        vec![rig.a.leaf.clone()],
        bus.clone(),
        &owner,
        false,
    );
    first.start_original_list().await;
    first.stop().await;
    let head = rig.a.leaf.log_head(deadline()).await.unwrap();
    let other = vault(&rig, B);
    let backup = restored(store(&rig._processes, "restore-other-target"));
    let second = Machine::new(
        &rig,
        backup.clone(),
        vec![rig.b.leaf.clone()],
        bus.clone(),
        &other,
        false,
    );
    second.handler.start_catch_up();
    second.finish_probe().await;
    assert_eq!(backup.identity_log_status().unwrap().state, "disabled");
    assert!(backup.hub_enable_plan().unwrap().is_none());
    assert_eq!(rig.b.leaf.log_head(deadline()).await.unwrap(), head);
    assert_eq!(bus.calls.load(Ordering::Relaxed), 0);
    second.stop().await;
}

#[tokio::test]
async fn identity_log_restore_leaves_ordinary_and_kept_starts_alone() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    for (name, kept) in [("not-restored", false), ("kept-not-restored", true)] {
        let store = store(&rig._processes, name);
        if kept {
            store
                .apply_entry(
                    "store.adopt",
                    r#"{"restoreMode":"same_computer"}"#,
                    "replacement",
                    None,
                    |_| Ok(()),
                )
                .unwrap();
        }
        let machine = Machine::new(
            &rig,
            store.clone(),
            vec![rig.a.leaf.clone()],
            bus.clone(),
            &vault,
            false,
        );
        machine.handler.start_catch_up();
        machine.finish_probe().await;
        assert_eq!(store.identity_log_status().unwrap().state, "disabled");
        assert!(store.hub_enable_plan().unwrap().is_none());
        assert_eq!(bus.capability_checks.load(Ordering::Relaxed), 0);
        assert_eq!(bus.calls.load(Ordering::Relaxed), 0);
        assert_eq!(rig.a.leaf.log_head(deadline()).await.unwrap(), 0);
        machine.stop().await;
    }
}

#[tokio::test]
async fn identity_log_restore_undo_without_a_new_list_does_not_renew() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let old = populated(store(&rig._processes, "undo-previous"));
    let leaves = vec![rig.a.leaf.clone()];
    let initial = Machine::new(
        &rig,
        old.clone(),
        leaves.clone(),
        bus.clone(),
        &vault,
        false,
    );
    initial.start_original_list().await;
    let prior = rig.a.leaf.log_entry(1, deadline()).await.unwrap().unwrap();
    vault.scope.lock().unwrap().name = crate::hub_identity_log::fleet_id(&prior);
    initial.stop().await;

    mark_undo(&old);
    let unchanged = Machine::new(&rig, old.clone(), leaves, bus.clone(), &vault, false);
    unchanged.handler.start_catch_up();
    unchanged.held_here().await;
    assert_eq!(
        entorhinal_core::store_restore::read_restore_undone(old.store_folder()).unwrap(),
        None
    );
    assert_eq!(old.installed_hub_id().unwrap(), Some(hub(0).id));
    unchanged.stop().await;

    let mut next = super::super::super::hub_move::Replacement::new().await;
    let leaf = next.leaf(&rig.a, "undo-before-new-list", A).await;
    bus.slot.store(1, Ordering::Release);
    mark_undo(&old);
    let empty = Machine::new(
        &rig,
        old.clone(),
        vec![rig.a.leaf.clone(), leaf.clone()],
        bus.clone(),
        &vault,
        false,
    );
    empty.handler.start_catch_up();
    empty.held_here().await;
    assert_eq!(old.installed_hub_id().unwrap(), Some(hub(1).id));
    assert_eq!(leaf.log_entry(1, deadline()).await.unwrap(), Some(prior));
    assert_eq!(
        entorhinal_core::store_restore::read_restore_undone(old.store_folder()).unwrap(),
        None
    );
    assert_eq!(bus.calls.load(Ordering::Relaxed), 0);
    assert!(vault.scope.lock().unwrap().adopts.is_empty());
    empty.stop().await;
}
