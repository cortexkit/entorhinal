use super::*;
use entorhinal_core::{
    hub_move::{HubMoveAdmission, MoveRequest, OwnLists},
    hub_own_start::{PREPARING_KEYS, RENEWING, WAITING, WRITING_SNAPSHOT},
};

const KEY: &str = "51515151515151515151515151515151";

fn admit(store: &RegistryStore) {
    assert_eq!(
        store
            .admit_hub_move(
                MoveRequest {
                    target: Some(Some(A)),
                    own: Some(A),
                    own_lists: Some(OwnLists {
                        join_id: None,
                        selected: None,
                        observed: false
                    }),
                    ..MoveRequest::from(KEY)
                },
                10,
                None
            )
            .unwrap(),
        HubMoveAdmission::Persistent
    );
}

async fn advance(machine: &Machine) -> Result<(), HandlerError> {
    let _writer = machine.handler.writer.lock().await;
    let store = machine.probe.runtime.sql.test_store();
    crate::hub_restore::start_own(
        machine.handler.hub_switch.as_ref().unwrap(),
        &machine.probe.runtime,
        store.pending_hub_own_start().unwrap().unwrap(),
        deadline(),
    )
    .await
}

#[tokio::test]
async fn hub_own_start_waits_for_the_bus_even_on_an_empty_computer() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let name = "own-start-empty";
    let copy = populated(store(&rig._processes, name));
    admit(&copy);
    copy.commit_hub_move(KEY, None, 10, None).unwrap();
    assert_eq!(copy.pending_hub_own_start().unwrap().unwrap().step, WAITING);
    let mut next = super::super::super::super::hub_move::Replacement::new().await;
    let leaf = next.leaf(&rig.a, "own-start-empty-renewed", A).await;
    let machine = Machine::new(
        &rig,
        copy.clone(),
        vec![rig.a.leaf.clone(), leaf],
        bus.clone(),
        &vault,
        false,
    );
    use entorhinal_core::computer_removal::{RemovalObservation, RemovedBy};
    copy.record_removal(
        RemovalObservation::Removed {
            at_ms: 10,
            by: RemovedBy::OtherDevice,
            box_id: Some(A.into()),
        },
        true,
    )
    .unwrap();
    assert_eq!(
        advance(&machine).await.unwrap_err().code,
        "computer_removed"
    );
    assert_eq!(copy.pending_hub_own_start().unwrap().unwrap().step, WAITING);
    assert!(bus.requests.lock().unwrap().is_empty());
    copy.record_removal(RemovalObservation::InAccount, true)
        .unwrap();
    for (unsupported, code) in [
        (1, crate::hub_restore::BUS_UPDATE),
        (2, crate::hub_restore::VAULT_UPDATE),
    ] {
        bus.unsupported.store(unsupported, Ordering::Release);
        assert_eq!(advance(&machine).await.unwrap_err().code, code);
        assert_eq!(copy.pending_hub_own_start().unwrap().unwrap().step, WAITING);
        assert!(copy.hub_enable_plan().unwrap().is_none());
        assert!(bus.requests.lock().unwrap().is_empty());
    }
    bus.unsupported.store(0, Ordering::Release);
    bus.own_refusal.store(1, Ordering::Release);
    assert_eq!(
        advance(&machine).await.unwrap_err().code,
        crate::hub_restore::RENEWING
    );
    assert_eq!(copy.pending_hub_own_start().unwrap().unwrap().step, WAITING);
    assert!(copy.hub_enable_plan().unwrap().is_none());
    assert!(copy.hub_move_held(i64::MAX).unwrap());
    assert_eq!(copy.identity_log_status().unwrap().state, "disabled");
    assert!(vault.scope.lock().unwrap().begins.is_empty());
    assert_eq!(rig.a.leaf.log_head(deadline()).await.unwrap(), 0);
    bus.own_refusal.store(2, Ordering::Release);
    assert_eq!(advance(&machine).await.unwrap_err().code, "hub_in_use");
    assert_eq!(copy.pending_hub_own_start().unwrap().unwrap().step, WAITING);
    assert!(copy.hub_move_held(i64::MAX).unwrap());
    assert!(copy.cancel_hub_move(20, Some(KEY), true).unwrap());
    assert!(copy.pending_hub_own_start().unwrap().is_none());
    assert!(!copy.hub_move_held(i64::MAX).unwrap());
    assert!(copy.hub_enable_plan().unwrap().is_none());
    machine.stop().await;
}

#[tokio::test]
async fn hub_own_start_always_renews_and_retries_the_old_bus_reason() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let vault = vault(&rig, A);
    let copy = populated(store(&rig._processes, "own-start-old-reason"));
    admit(&copy);
    copy.commit_hub_move(KEY, None, 10, None).unwrap();
    let mut next = super::super::super::super::hub_move::Replacement::new().await;
    let leaf = next.leaf(&rig.a, "own-start-old-reason-renewed", A).await;
    let machine = Machine::new(
        &rig,
        copy.clone(),
        vec![rig.a.leaf.clone(), leaf],
        bus.clone(),
        &vault,
        false,
    );
    bus.own_refusal.store(3, Ordering::Release);
    assert_eq!(
        advance(&machine).await.unwrap_err().code,
        crate::hub_restore::RENEWING
    );
    bus.slot.store(1, Ordering::Release);
    assert_eq!(
        advance(&machine).await.unwrap_err().code,
        crate::hub_restore::RENEWING
    );
    advance(&machine).await.unwrap();
    assert_eq!(copy.identity_log_status().unwrap().state, "enabled");
    assert!(copy.pending_hub_own_start().unwrap().is_none());
    assert!(!copy.hub_move_held(i64::MAX).unwrap());
    assert_eq!(bus.requests.lock().unwrap().len(), 1);
    assert_eq!(bus.requests.lock().unwrap()[0].2, "restored");
    assert_eq!(bus.calls.load(Ordering::Acquire), 4);
    assert_eq!(copy.installed_hub_snapshot().unwrap().image.claims.len(), 2);
    machine.stop().await;
}

#[tokio::test]
async fn hub_own_start_renews_a_list_written_by_another_computer_and_resumes() {
    let Some(rig) = rig().await else { return };
    let bus = Arc::new(Bus::default());
    let previous_vault = vault(&rig, B);
    let old = populated(store(&rig._processes, "own-start-older-writer"));
    let previous = Machine::new(
        &rig,
        old.clone(),
        vec![rig.b.leaf.clone()],
        bus.clone(),
        &previous_vault,
        false,
    );
    previous.start_original_list().await;
    let first = rig.b.leaf.log_entry(1, deadline()).await.unwrap().unwrap();
    let former_fleet = crate::hub_identity_log::fleet_id(&first).unwrap();
    previous.stop().await;

    let mut next = super::super::super::super::hub_move::Replacement::new().await;
    let leaf = next.leaf(&rig.a, "renewed-own-start", A).await;
    let leaves = vec![rig.a.leaf.clone(), leaf.clone()];
    let own_vault = vault(&rig, A);
    let older_fleet = "dd".repeat(16);
    {
        let mut scope = own_vault.scope.lock().unwrap();
        scope.name = Some(former_fleet.clone());
        scope.held = Some((older_fleet.clone(), KeyState::default()));
        scope.block_drop = true;
    }
    let discarded = own_vault
        .keys
        .mint(&[A, B].map(|id| format!("fed-computer:{id}")), &[])
        .await
        .unwrap();
    let name = "own-start-renewed";
    let copy = populated(store(&rig._processes, name));
    copy.record_first_hub_id(&hub(0).id).unwrap();
    let remote_place = json!({"v":1,"holder":B,"holder_ep":0,"gen":7,"forced":false,"writer":B});
    copy.record_hub_kv(
        &format!("residence.{}", agent(2)),
        1,
        Some((&[1], Some(&remote_place))),
        10,
    )
    .unwrap();
    admit(&copy);
    copy.commit_hub_move(KEY, Some(&hub(0).id), 10, Some(&hub(0).id))
        .unwrap();
    let before = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &own_vault,
        false,
    );
    assert_eq!(
        advance(&before).await.unwrap_err().code,
        crate::hub_restore::RENEWING
    );
    assert_eq!(
        copy.pending_hub_own_start().unwrap().unwrap().step,
        RENEWING
    );
    assert!(copy.hub_move_held(i64::MAX).unwrap());
    assert!(copy.hub_enable_plan().unwrap().is_none());
    before.stop().await;
    drop(copy);

    // The restarted worker still uses the original renewal key until the bus
    // presents the replacement pin, then saves the enable plan before writing.
    let copy = store(&rig._processes, name);
    admit(&copy);
    let same_pin = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &own_vault,
        false,
    );
    assert_eq!(
        advance(&same_pin).await.unwrap_err().code,
        crate::hub_restore::RENEWING
    );
    assert_eq!(bus.requests.lock().unwrap().len(), 1);
    same_pin.stop().await;
    drop(copy);
    bus.slot.store(1, Ordering::Release);

    let copy = store(&rig._processes, name);
    admit(&copy);
    let renewed = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &own_vault,
        false,
    );
    assert_eq!(
        advance(&renewed).await.unwrap_err().code,
        crate::hub_restore::RENEWING
    );
    assert_eq!(
        copy.pending_hub_own_start().unwrap().unwrap().step,
        PREPARING_KEYS
    );
    renewed.stop().await;
    drop(copy);

    let copy = store(&rig._processes, name);
    admit(&copy);
    let pending = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &own_vault,
        false,
    );
    assert_eq!(
        advance(&pending).await.unwrap_err().code,
        "vault_unavailable"
    );
    assert_eq!(
        copy.pending_hub_own_start().unwrap().unwrap().step,
        PREPARING_KEYS
    );
    assert!(own_vault.keys.state.lock().unwrap().pending.is_none());
    assert_eq!(
        own_vault.scope.lock().unwrap().held.as_ref().unwrap().0,
        older_fleet
    );
    assert!(copy.hub_enable_plan().unwrap().is_none());
    pending.stop().await;
    drop(copy);
    own_vault.scope.lock().unwrap().block_drop = false;

    let database = store(&rig._processes, name).store_folder().join("store.db");
    rusqlite::Connection::open(&database).unwrap().execute_batch(
        "CREATE TRIGGER stop_before_own_start_switch BEFORE UPDATE OF state ON identity_log_state
         WHEN NEW.state='disabled' BEGIN SELECT RAISE(ABORT,'stop before switching'); END;",
    ).unwrap();
    let copy = store(&rig._processes, name);
    admit(&copy);
    let before_switch = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &own_vault,
        false,
    );
    assert!(advance(&before_switch)
        .await
        .unwrap_err()
        .message
        .contains("stop before switching"));
    assert_eq!(
        copy.pending_hub_own_start().unwrap().unwrap().step,
        PREPARING_KEYS
    );
    assert_eq!(own_vault.scope.lock().unwrap().begins.len(), 1);
    assert!(copy.hub_enable_plan().unwrap().is_none());
    before_switch.stop().await;
    drop(copy);
    rusqlite::Connection::open(&database)
        .unwrap()
        .execute_batch("DROP TRIGGER stop_before_own_start_switch")
        .unwrap();

    let copy = store(&rig._processes, name);
    admit(&copy);
    let key_changed = Machine::new(
        &rig,
        copy.clone(),
        leaves.clone(),
        bus.clone(),
        &own_vault,
        true,
    );
    assert_eq!(
        advance(&key_changed).await.unwrap_err().code,
        "hub_unavailable"
    );
    assert_eq!(
        copy.pending_hub_own_start().unwrap().unwrap().step,
        WRITING_SNAPSHOT
    );
    assert!(copy.hub_move_held(i64::MAX).unwrap());
    assert_eq!(leaf.log_head(deadline()).await.unwrap(), 0);
    key_changed.stop().await;
    drop(copy);

    let copy = store(&rig._processes, name);
    admit(&copy);
    let resumed = Machine::new(&rig, copy.clone(), leaves, bus.clone(), &own_vault, false);
    advance(&resumed).await.unwrap();
    let installed = leaf.log_entry(1, deadline()).await.unwrap().unwrap();
    assert_ne!(
        crate::hub_identity_log::fleet_id(&installed),
        Some(former_fleet.clone())
    );
    assert_eq!(own_vault.scope.lock().unwrap().begins.len(), 1);
    {
        let scope = own_vault.scope.lock().unwrap();
        let (held_fleet, held_keys) = scope.held.as_ref().unwrap();
        assert_eq!(held_fleet, &former_fleet);
        assert_eq!(held_keys.discards, [discarded.mint_id]);
    }
    assert_eq!(bus.requests.lock().unwrap()[0].2, "unpaired");
    assert!(copy.pending_hub_own_start().unwrap().is_none());
    assert!(!copy.hub_move_held(i64::MAX).unwrap());
    let first = copy.installed_hub_snapshot().unwrap();
    let away = first
        .image
        .claims
        .iter()
        .find(|claim| claim.agent_id == agent(2))
        .unwrap();
    assert_eq!(away.holder.as_deref(), Some(B));
    assert_eq!(away.generation, 7);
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
            let reply = result(
                resumed
                    .handler
                    .handle_request(&body("agent.where", json!({"agent_id":agent(2)})), ROUTE),
            );
            assert_ne!(reply["status"], "held_here");
            if reply["status"] == "held_elsewhere" && reply["stale"] == false {
                assert_eq!(reply["holder"], B);
                assert_eq!(reply["epoch"], 7);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    // The other computer went on without us. Joining it does not offer a
    // write for its Fonso or try to reclaim it at the older generation.
    let remote_place = json!({"v":1,"holder":D,"holder_ep":0,"gen":8,"forced":false,"writer":B});
    old.record_hub_kv(
        &format!("residence.{}", agent(2)),
        1,
        Some((&[1], Some(&remote_place))),
        11,
    )
    .unwrap();
    let merge = entorhinal_core::hub_join::JoinPlan::build(
        &hub(0).id,
        copy.capture_hub_join(true).unwrap(),
        old.capture_hub_join(false).unwrap(),
        A,
        "Home",
        20,
    )
    .unwrap();
    assert!(merge.report["staying"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["agent_id"] == agent(2) && entry["holder"] == B));
    assert!(merge.claims.iter().all(|id| id != &agent(2)));
    assert!(merge
        .writes
        .iter()
        .all(|entry| entry["agent_id"] != agent(2)));
    admit(&copy);
    copy.commit_hub_move(KEY, Some(&hub(0).id), 10, None)
        .unwrap();
    assert!(copy.pending_hub_own_start().unwrap().is_none());
    resumed.stop().await;
}
