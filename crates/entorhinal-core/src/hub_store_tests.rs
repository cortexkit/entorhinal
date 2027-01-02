use std::fs;

use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;

use super::*;
use crate::{mutations::tests::Fixture, MIGRATIONS};

fn descriptor(f: &Fixture, file: &str) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "hub-store-test".into(),
        storage_namespace: f.root.file_name().unwrap().to_str().unwrap().into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: f.root.join(file).to_string_lossy().into_owned(),
        },
    }
}

#[test]
fn hub_move_v78_preserves_a_legacy_hold_without_assigning_an_owner() {
    use crate::hub_move::HubMoveAdmission;

    let f = Fixture::new("hub-move-v78");
    let path = descriptor(&f, "before-v78.db");
    let prior = &MIGRATIONS[..77];
    assert_eq!(prior.last().unwrap().version, 77);
    let old = RegistryStore::open_with_migrations(&path, prior).unwrap();
    set_identity_log_state(
        &old,
        "UPDATE identity_log_state SET hub_move_hold_until_ms=100 WHERE id=1;
         INSERT INTO hub_move_admission VALUES('legacy',100);",
    );
    drop(old);

    let store = RegistryStore::open(&path).unwrap();
    let key: Option<String> = store
        .read(|conn| {
            conn.query_row(
                "SELECT hub_move_hold_key FROM identity_log_state WHERE id=1",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(key, None);
    assert!(!store.cancel_hub_move(0, Some("legacy"), false).unwrap());
    assert_eq!(store.hub_move_status(0).unwrap().hold_until_ms, Some(100));
    assert_eq!(
        store.admit_hub_move("new", 0, None).unwrap(),
        HubMoveAdmission::Held(100)
    );
    assert!(store.cancel_hub_move(0, None, false).unwrap());
    assert_eq!(store.hub_move_status(0).unwrap().hold_until_ms, None);
    assert_eq!(
        store.admit_hub_move("legacy", 0, None).unwrap(),
        HubMoveAdmission::RequestKeyReused
    );
    assert!(matches!(
        store.admit_hub_move("new", 0, None).unwrap(),
        HubMoveAdmission::Admitted(_)
    ));
}

#[test]
fn hub_audit_regression_open_attempts_use_partial_index() {
    let f = Fixture::new("hub-open-attempt-plan");
    let store = RegistryStore::open(&descriptor(&f, "attempt-plan.db")).unwrap();
    let plan = store
        .read(|conn| {
            let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {OPEN_HUB_ATTEMPTS}"))?;
            let rows = stmt.query_map(["continue:agent.create"], |row| row.get::<_, String>(3))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("USING INDEX hub_attempt_open")),
        "open attempts query plan: {plan:?}"
    );
}

#[test]
fn hub_epoch_store_retains_exact_mint_and_join_provenance() {
    let f = Fixture::new("hub-epoch-store");
    let descriptor = descriptor(&f, "provenance.db");
    let store = RegistryStore::open(&descriptor).unwrap();
    let mut own = HubOwnMint {
        epoch: 2,
        mint_id: "winning".into(),
        committed: false,
        revision: 12,
    };
    store.record_hub_own_mint(&own).unwrap();
    store
        .record_hub_held_epochs(HubEpochSource::Mint("old"), &[1])
        .unwrap();
    store
        .record_hub_held_epochs(HubEpochSource::Join("request"), &[1, 2])
        .unwrap();
    drop(store);
    let store = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(store.hub_own_mint().unwrap(), Some(own.clone()));
    store.clear_hub_own_mint(2, "lost").unwrap();
    assert_eq!(store.hub_own_mint().unwrap(), Some(own.clone()));
    own.committed = true;
    own.revision = 13;
    store.record_hub_own_mint(&own).unwrap();
    assert_eq!(store.hub_own_mint().unwrap(), Some(own));
    assert!(store.hub_holds_epoch(2, "winning").unwrap());
    assert!(!store.hub_has_epoch(3).unwrap());
    store
        .record_hub_held_epochs(HubEpochSource::Mint("m3"), &[3])
        .unwrap();
    assert!(store.hub_holds_epoch(3, "m3").unwrap());
    assert!(!store.hub_holds_epoch(3, "other").unwrap());
}

#[test]
fn hub_store_migration_preserves_legacy_progress_and_requires_snapshot_for_downgrade() {
    let f = Fixture::new("hub-migration");
    let live = descriptor(&f, "legacy.db");
    // The chain as shipped before the hub migration, found by its statements
    // so later migrations neither change this test's meaning nor edit it.
    let hub = MIGRATIONS
        .iter()
        .position(|m| m.statements == V26_HUB_STORE)
        .unwrap();
    let legacy_chain = &MIGRATIONS[..hub];
    let (new, old) = (crate::SCHEMA_VERSION, legacy_chain.last().unwrap().version);
    let legacy = RegistryStore::open_with_migrations(&live, legacy_chain).unwrap();
    legacy
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "UPDATE identity_log_state SET last_applied_position=17,last_seen_head=19;
                 INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,
                    seal_sent,attempts,created_at_ms,updated_at_ms)
                 VALUES('old-cut','agent','receiver','source','done','{}',7,0,1,10,20);",
            )
        })
        .unwrap();
    let legacy_status = legacy.identity_log_status().unwrap();
    drop(legacy);

    // The release tool must save this SQLite image before the upgrade opens it.
    let snapshot = f.root.join("pre-upgrade.db");
    Connection::open(f.root.join("legacy.db"))
        .unwrap()
        .execute("VACUUM INTO ?1", [snapshot.to_str().unwrap()])
        .unwrap();

    let store = RegistryStore::open(&live).unwrap();
    assert_eq!(store.identity_log_status().unwrap(), legacy_status);
    assert_eq!(store.hub_log_base().unwrap(), None);
    assert_eq!(store.journal_log_position("unknown").unwrap(), None);
    store
        .read(|conn| {
            let flags = conn.query_row(
                "SELECT hub_log_base,hub_ready,enable_id,enable_snapshot_digest
                 FROM identity_log_state WHERE id=1",
                [],
                |r| {
                    Ok((
                        r.get::<_, Option<i64>>(0)?,
                        r.get::<_, bool>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, Option<String>>(3)?,
                    ))
                },
            )?;
            assert_eq!(flags, (None, false, None, None));
            let move_state = conn.query_row(
                "SELECT record_version,receiver_decision FROM agent_move WHERE cut_id='old-cut'",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
            )?;
            assert_eq!(move_state, (7, None));
            for table in [
                "hub_kv_cache",
                "hub_log_writer",
                "hub_attempt",
                "hub_attempt_send",
                "hub_anchor",
                "hub_membership",
                "hub_held_epoch",
                "hub_epoch_status",
            ] {
                let count = conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                    r.get::<_, i64>(0)
                })?;
                assert_eq!(count, 0, "{table} must start empty");
            }
            Ok(())
        })
        .unwrap();
    drop(store);

    let error = RegistryStore::open_with_migrations(&live, legacy_chain).unwrap_err();
    let expected = format!("schema version {new}, ahead of this binary's highest migration {old}");
    assert!(matches!(error, RegistryError::Database(ref msg) if msg.contains(&expected)));
    let reopened = RegistryStore::open(&live).unwrap();
    assert_eq!(reopened.identity_log_status().unwrap(), legacy_status);
    drop(reopened);

    let restored = descriptor(&f, "restored.db");
    fs::copy(snapshot, f.root.join("restored.db")).unwrap();
    let restored = RegistryStore::open_with_migrations(&restored, legacy_chain).unwrap();
    assert_eq!(restored.identity_log_status().unwrap(), legacy_status);
    assert!(restored
        .read(|conn| conn.query_row(
            "SELECT hub_log_base FROM identity_log_state",
            [],
            |_| Ok(())
        ))
        .is_err());
}

#[test]
fn hub_native_enable_and_join_after_v28_migration() {
    let enable = Fixture::new("hub-enable-after-v28");
    let join = Fixture::new("hub-join-after-v28");
    let migrated = |f: &Fixture| {
        let path = descriptor(f, "v27.db");
        drop(RegistryStore::open_with_migrations(&path, &MIGRATIONS[..27]).unwrap());
        RegistryStore::open(&path).unwrap()
    };
    let leader = migrated(&enable);
    let follower = migrated(&join);
    let leader_box = "ab".repeat(16);
    let follower_box = "cd".repeat(16);
    leader
        .begin_hub_enable(&"ef".repeat(16), &leader_box)
        .unwrap();
    let plan = leader.hub_enable_plan().unwrap().unwrap();
    let snapshot = serde_json::from_str(&plan.preimage).unwrap();
    let parts = [(
        crate::remote_apply::RemoteEntry {
            position: 1,
            entry_id: "11".repeat(16),
            author: leader_box.clone(),
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: "snapshot".into(),
            entry: vec![],
        },
        0,
    )];
    for (store, own) in [(&leader, leader_box), (&follower, follower_box)] {
        store.install_hub_snapshot(&snapshot, &parts, &own).unwrap();
        let status = store.identity_log_status().unwrap();
        assert_eq!(status.state, "enabled");
        assert_eq!(status.last_applied_position, 1);
        assert_eq!(store.hub_log_base().unwrap(), Some(0));
        assert!(store.hub_enable_plan().unwrap().is_none());
        assert!(store.verify().unwrap().ok);
    }
}

fn write(request_key: &str) -> HubAttemptWrite {
    HubAttemptWrite {
        request_key: request_key.into(),
        params_digest: "digest".into(),
        key: "residence.agent".into(),
        expected: 83,
        value: vec![0, 255, 6],
        step: "residence".into(),
    }
}

fn send(op_id: &str, sent_at_ms: u64, process: &str) -> HubAttemptSend {
    HubAttemptSend {
        op_id: op_id.into(),
        sent_at_ms,
        process: process.into(),
    }
}

#[test]
fn hub_store_attempt_reseal_keeps_the_original_send_across_restarts() {
    let f = Fixture::new("hub-reseal");
    let path = descriptor(&f, "attempt.db");
    let store = RegistryStore::open(&path).unwrap();
    let original = write("req");
    let first = send("a", 52, "before-restart");
    assert!(store.persist_hub_attempt(&original, &first, None).unwrap());
    drop(store);

    let store = RegistryStore::open(&path).unwrap();
    let open = store.hub_attempt("req").unwrap().unwrap();
    assert_eq!(open.write, original);
    assert_eq!(open.op_ids, std::slice::from_ref(&first));
    let resend = send("a", 12, "after-restart");
    assert!(store
        .persist_hub_attempt(&original, &resend, Some(&open))
        .unwrap());
    assert_eq!(store.hub_attempt("req").unwrap().unwrap(), open);

    let mut resealed = original.clone();
    resealed.value = vec![255, 0, 7];
    let second = send("b", 13, "after-restart");
    assert!(store
        .persist_hub_attempt(&resealed, &second, Some(&open))
        .unwrap());
    assert!(!store
        .persist_hub_attempt(&original, &first, Some(&open))
        .unwrap());
    let open = store.hub_attempt("req").unwrap().unwrap();
    assert_eq!(open.write, resealed);
    assert_eq!(open.op_ids, [first, second]);

    let different_params = HubAttemptWrite {
        params_digest: "unrelated digest".into(),
        ..resealed
    };
    assert!(!store
        .persist_hub_attempt(&different_params, &resend, Some(&open))
        .unwrap());

    let outcome = HubAttemptOutcome {
        op_id: "a".into(),
        value: json!({"status": "landed"}),
        recorded_at_ms: 1_000,
    };
    assert!(store
        .record_hub_attempt_outcome(&original, &outcome)
        .unwrap());
    let closed = store.hub_attempt("req").unwrap().unwrap();
    assert_eq!(closed.outcome, Some(outcome));
    assert!(!store
        .persist_hub_attempt(&original, &resend, Some(&closed))
        .unwrap());
}

#[test]
fn hub_store_keeps_role_renewals_for_an_hour_and_drops_interrupted_ones() {
    let f = Fixture::new("hub-renewals");
    let store = RegistryStore::open(&descriptor(&f, "attempt.db")).unwrap();
    let now = 1_700_000_000_000;
    let hour = 60 * 60 * 1_000;
    let renew = |id: &str, role: &str, expected, landed_at: Option<i64>| {
        let row = HubAttemptWrite {
            key: format!("role.{role}"),
            expected,
            step: "role.renew".into(),
            ..write(id)
        };
        let sent = send(id, 10, "process");
        assert!(store.persist_hub_attempt(&row, &sent, None).unwrap());
        if let Some(recorded_at_ms) = landed_at {
            let outcome = HubAttemptOutcome {
                op_id: id.into(),
                value: json!({"status": "landed"}),
                recorded_at_ms,
            };
            assert!(store.record_hub_attempt_outcome(&row, &outcome).unwrap());
        }
    };
    renew("interrupted", "one", 5, None);
    renew("old", "one", 6, Some(now - hour));
    renew("recent", "one", 7, Some(now - hour + 1));
    renew("under way", "one", 8, None);
    // No later renewal of this role has landed, so it still might.
    renew("other role", "two", 1, None);
    let other = write("other write");
    let sent = send("other write", 10, "process");
    assert!(store.persist_hub_attempt(&other, &sent, None).unwrap());
    let outcome = HubAttemptOutcome {
        op_id: sent.op_id,
        value: json!({"status": "landed"}),
        recorded_at_ms: now - hour,
    };
    assert!(store.record_hub_attempt_outcome(&other, &outcome).unwrap());

    assert_eq!(store.prune_hub_attempts(now).unwrap(), 2);
    let kept = |id| store.hub_attempt(id).unwrap().is_some();
    assert!(!kept("interrupted") && !kept("old"));
    assert!(kept("recent") && kept("under way") && kept("other role"));
    assert!(kept("other write"));
}

#[test]
fn hub_store_attempt_retention_is_seven_days_after_the_first_outcome() {
    let f = Fixture::new("hub-retention");
    let path = descriptor(&f, "attempt.db");
    let store = RegistryStore::open(&path).unwrap();
    let closed = write("closed");
    let unresolved = write("unresolved");
    let first = send("op", 10, "first-process");
    for write in [&closed, &unresolved] {
        assert!(store.persist_hub_attempt(write, &first, None).unwrap());
    }
    let outcome = HubAttemptOutcome {
        op_id: first.op_id.clone(),
        value: json!({"status": "superseded", "revision": 84}),
        recorded_at_ms: 1_700_000_000_000,
    };
    assert!(store.record_hub_attempt_outcome(&closed, &outcome).unwrap());
    drop(store);

    let store = RegistryStore::open(&path).unwrap();
    let deadline = outcome.recorded_at_ms + 604_800_000;
    assert!(!store
        .record_hub_attempt_outcome(
            &closed,
            &HubAttemptOutcome {
                op_id: first.op_id.clone(),
                value: json!({"status": "landed"}),
                recorded_at_ms: deadline - 1,
            },
        )
        .unwrap());
    assert_eq!(store.prune_hub_attempts(deadline - 1).unwrap(), 0);
    let attempt = store.hub_attempt("closed").unwrap().unwrap();
    assert_eq!(attempt.write, closed);
    assert_eq!(attempt.op_ids, std::slice::from_ref(&first));
    assert_eq!(attempt.outcome, Some(outcome));

    assert_eq!(store.prune_hub_attempts(deadline).unwrap(), 1);
    assert!(store.hub_attempt("closed").unwrap().is_none());
    assert_eq!(store.prune_hub_attempts(deadline + 604_800_000).unwrap(), 0);
    let attempt = store.hub_attempt("unresolved").unwrap().unwrap();
    assert_eq!(attempt.write, unresolved);
    assert_eq!(attempt.outcome, None);
    let new_send = send("op", 40, "different-process");
    assert!(store.persist_hub_attempt(&closed, &new_send, None).unwrap());
    assert_eq!(
        store.hub_attempt("closed").unwrap().unwrap().op_ids,
        [new_send]
    );
}

#[test]
fn hub_store_attempt_advances_once_and_ignores_an_old_target_after_restart() {
    let f = Fixture::new("hub-attempt-step");
    let path = descriptor(&f, "attempt.db");
    let store = RegistryStore::open(&path).unwrap();
    let log = HubAttemptWrite {
        key: "ck.fleet.idlog".into(),
        step: "agent.create".into(),
        expected: 5,
        ..write("request")
    };
    let append = send("log-id", 1, "original-process");
    assert!(store.persist_hub_attempt(&log, &append, None).unwrap());
    let before = store.hub_attempts_by_op("log-id").unwrap().pop().unwrap();
    let residence = write("request");
    let create = send("kv-id", 2, "original-process");
    assert!(!store
        .advance_hub_attempt(&before, "unknown", &residence, &create)
        .unwrap());
    assert!(store
        .advance_hub_attempt(&before, "log-id", &residence, &create)
        .unwrap());
    assert!(!store
        .advance_hub_attempt(&before, "log-id", &residence, &create)
        .unwrap());
    drop(store);

    let store = RegistryStore::open(&path).unwrap();
    let open = store.hub_attempt("request").unwrap().unwrap();
    assert_eq!(open.write, residence);
    assert_eq!(open.outcome, None);
    assert_eq!(open.op_ids, [create, append]);
    assert_eq!(store.hub_attempts_by_op("log-id").unwrap(), [open]);
    let outcome = HubAttemptOutcome {
        op_id: "log-id".into(),
        value: json!({"status":"landed", "position":6}),
        recorded_at_ms: 1_000,
    };
    assert_eq!(
        store
            .record_hub_attempt_outcome_by_op(&log.key, 6, &outcome, |_, _| true)
            .unwrap(),
        0
    );

    let outcome = HubAttemptOutcome {
        op_id: "kv-id".into(),
        value: json!({"status":"landed", "position":84}),
        ..outcome
    };
    let settle = |position| {
        store
            .record_hub_attempt_outcome_by_op(
                &residence.key,
                position,
                &outcome,
                |write, position| position > write.expected,
            )
            .unwrap()
    };
    assert_eq!(settle(83), 0);
    assert_eq!(settle(84), 1);
    assert_eq!(settle(84), 0);
    assert_eq!(
        store.hub_attempt("request").unwrap().unwrap().outcome,
        Some(outcome)
    );
}

fn set_identity_log_state(store: &RegistryStore, sql: &str) {
    store
        .apply_entry("test.hub_ready", "{}", "test", None, |tx| {
            tx.execute_batch(sql)?;
            Ok(())
        })
        .unwrap();
}

fn hub_ready_flag(store: &RegistryStore) -> bool {
    store
        .read(|conn| {
            conn.query_row(
                "SELECT hub_ready != 0 FROM identity_log_state WHERE id=1",
                [],
                |r| r.get(0),
            )
        })
        .unwrap()
}

#[test]
fn hub_store_mark_hub_ready_only_marks_enabled_hub_log_and_resets_on_adoption() {
    let f = Fixture::new("hub-ready-mark");
    let path = descriptor(&f, "ready.db");
    let store = RegistryStore::open(&path).unwrap();
    let box_id = "ab".repeat(16);

    assert!(
        !store.mark_hub_ready().unwrap(),
        "disabled log cannot be hub ready"
    );
    let snapshot = store.catalog_install_generation_snapshot().unwrap();
    assert_eq!(snapshot.hub.log_state, "disabled");
    assert!(!snapshot.hub.hub_ready);
    assert!(snapshot.hub.registry_empty);

    store.begin_hub_enable(&"cd".repeat(16), &box_id).unwrap();
    let snapshot = store.catalog_install_generation_snapshot().unwrap();
    assert_eq!(snapshot.hub.log_state, "enabling");
    assert!(snapshot.hub.hub_enable_plan, "saved enable plan is visible");
    assert!(!snapshot.hub.hub_ready);

    let plan = store.hub_enable_plan().unwrap().unwrap();
    let hub_snapshot: crate::enable_state::HubSnapshot =
        serde_json::from_str(&plan.preimage).unwrap();
    let parts = [(
        crate::remote_apply::RemoteEntry {
            position: 1,
            entry_id: "11".repeat(16),
            author: box_id.clone(),
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: "snapshot".into(),
            entry: plan.preimage.clone().into_bytes(),
        },
        0,
    )];
    store
        .install_hub_snapshot(&hub_snapshot, &parts, &box_id)
        .unwrap();
    let snapshot = store.catalog_install_generation_snapshot().unwrap();
    assert_eq!(snapshot.hub.log_state, "enabled");
    assert!(
        !snapshot.hub.hub_ready,
        "snapshot install starts hub_ready at 0"
    );
    assert!(
        !snapshot.hub.hub_enable_plan,
        "snapshot install clears enable plan"
    );
    assert!(!snapshot.hub.pending_join);

    assert!(store.mark_hub_ready().unwrap());
    assert!(!store.mark_hub_ready().unwrap(), "second mark is a no-op");
    assert!(
        store
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .hub_ready
    );
    drop(store);

    let reopened = RegistryStore::open(&path).unwrap();
    assert!(
        reopened
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .hub_ready
    );
    assert!(!reopened.mark_hub_ready().unwrap());

    // Adoption wipes the hub log state and must leave hub_ready at 0 as well.
    reopened
        .check_store_origin(Some("11111111111111111111111111111111"), 1)
        .unwrap();
    reopened
        .adopt_store("22222222222222222222222222222222", false, 2)
        .unwrap();
    let snapshot = reopened.catalog_install_generation_snapshot().unwrap();
    assert_eq!(snapshot.hub.log_state, "disabled");
    assert!(!snapshot.hub.hub_ready);
    assert!(!hub_ready_flag(&reopened));
}

#[test]
fn hub_store_v74_marks_settled_hub_stores_ready_and_leaves_joining_stores_unready() {
    let v74 = MIGRATIONS
        .iter()
        .position(|m| m.version == 74)
        .expect("migration 74 exists");
    let prior = &MIGRATIONS[..v74];

    let settled = Fixture::new("v74-settled");
    let settled_path = descriptor(&settled, "settled.db");
    let store = RegistryStore::open_with_migrations(&settled_path, prior).unwrap();
    set_identity_log_state(
        &store,
        "UPDATE identity_log_state SET state='enabled', hub_log_base=0, last_applied_position=0, last_seen_head=0, hub_ready=0 WHERE id=1;",
    );
    assert!(!hub_ready_flag(&store));
    drop(store);

    let upgraded = RegistryStore::open(&settled_path).unwrap();
    assert!(
        hub_ready_flag(&upgraded),
        "settled 0.1.184 store becomes ready"
    );
    let hub = upgraded.catalog_install_generation_snapshot().unwrap().hub;
    assert!(hub.hub_ready);
    assert_eq!(hub.log_state, "enabled");
    assert!(!hub.pending_join);
    drop(upgraded);

    let joining = Fixture::new("v74-joining");
    let joining_path = descriptor(&joining, "joining.db");
    let store = RegistryStore::open_with_migrations(&joining_path, prior).unwrap();
    set_identity_log_state(
        &store,
        "UPDATE identity_log_state SET state='enabled', hub_log_base=0, last_applied_position=0, last_seen_head=0, hub_ready=0 WHERE id=1;
         INSERT INTO pending_join(id,hub_id,fleet_id,old_fleet_id,plan,step) VALUES(1,'hub','fleet','old','{}',1);",
    );
    drop(store);

    let upgraded = RegistryStore::open(&joining_path).unwrap();
    assert!(
        !hub_ready_flag(&upgraded),
        "store with pending_join stays unready"
    );
    let hub = upgraded.catalog_install_generation_snapshot().unwrap().hub;
    assert!(!hub.hub_ready);
    assert!(hub.pending_join);
    drop(upgraded);

    let local = Fixture::new("v74-local");
    let local_path = descriptor(&local, "local.db");
    drop(RegistryStore::open_with_migrations(&local_path, prior).unwrap());
    let upgraded = RegistryStore::open(&local_path).unwrap();
    assert!(
        !hub_ready_flag(&upgraded),
        "standalone disabled store stays unready"
    );
    assert_eq!(
        upgraded
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .log_state,
        "disabled"
    );
}
