use super::*;
use crate::{hub_move::MoveRequest, mutations::tests::Fixture};

const OWN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FLEET: &str = "cccccccccccccccccccccccccccccccc";
const OLD_FLEET: &str = "dddddddddddddddddddddddddddddddd";

fn code(err: RegistryError) -> String {
    match err {
        RegistryError::Domain { code, .. } => code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn selection(id: &str) -> SelectedHub {
    SelectedHub {
        id: id.into(),
        generation: 1,
        observed: None,
    }
}

fn origin(store: &RegistryStore) -> String {
    let installed = "01".repeat(32);
    store.record_first_hub_id(&installed).unwrap();
    store.db.with_conn_fenced(|tx| {
        tx.execute_batch("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=1;
            INSERT INTO hub_log_entry VALUES(1,X'00');
            INSERT INTO hub_committed_epoch VALUES(1,X'00','{}');")?;
        member(tx, 1, "member.key", OWN)
    }).unwrap();
    installed
}

fn member(
    tx: &rusqlite::Transaction<'_>,
    position: i64,
    kind: &str,
    machine: &str,
) -> rusqlite::Result<()> {
    crate::hub_store::replay_membership(tx, kind, &serde_json::json!({"box_id":machine}), position)
}

#[test]
fn hub_leave_standalone_requires_applied_membership_and_unapplied_join() {
    let f = Fixture::new("hub-leave-membership");
    let store = &f.store;
    let installed = origin(store);
    let check = |selected: &SelectedHub| store.hub_leave_preview(0, Some(OWN), selected);
    assert_eq!(
        code(check(&selection(&installed)).unwrap_err()),
        "no_join_pending"
    );
    let hub = "02".repeat(32);
    let selected = selection(&hub);
    assert_eq!(code(check(&selected).unwrap_err()), "hub_not_ready");
    store
        .begin_hub_join(&hub, FLEET, OLD_FLEET, &serde_json::json!({}))
        .unwrap();
    let preview = check(&selected).unwrap();
    assert_eq!(preview.binding.installed_hub_id, installed);
    assert_eq!(preview.binding.hub_id, hub);
    assert!(entorhinal_catalog::is_hex(&preview.binding.join_id, 32));

    store
        .db
        .with_conn_fenced(|tx| member(tx, 2, "member.key", OTHER))
        .unwrap();
    assert_eq!(
        check(&selected).unwrap(),
        preview,
        "unapplied records cannot count"
    );
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE identity_log_state SET last_applied_position=2", [])
        })
        .unwrap();
    assert_eq!(code(check(&selected).unwrap_err()), "hub_has_other_members");
    store
        .db
        .with_conn_fenced(|tx| {
            member(tx, 3, "member.removed", OTHER)?;
            tx.execute("UPDATE identity_log_state SET last_applied_position=3", [])
        })
        .unwrap();
    assert_eq!(check(&selected).unwrap(), preview);

    assert!(store.cancel_hub_join().unwrap());
    store
        .begin_hub_join(&hub, FLEET, OLD_FLEET, &serde_json::json!({}))
        .unwrap();
    let replaced = check(&selected).unwrap();
    assert_ne!(replaced.binding.join_id, preview.binding.join_id);
    assert_eq!(
        code(
            store
                .hub_leave_prepare("old", &preview, 0, Some(OWN), &selected)
                .unwrap_err()
        ),
        "join_report_changed"
    );
    store.advance_hub_join(0, 1).unwrap();
    assert_eq!(code(check(&selected).unwrap_err()), "join_not_cancellable");
}

#[test]
fn hub_leave_abort_prepare_and_finalize_serialize_with_moves() {
    let f = Fixture::new("hub-leave-crash-rows");
    let store = &f.store;
    let installed = origin(store);
    let hub = "02".repeat(32);
    assert!(store
        .begin_hub_join(&hub, FLEET, OLD_FLEET, &serde_json::json!({}))
        .unwrap());
    let selected = selection(&hub);
    let expected = store.hub_leave_preview(0, Some(OWN), &selected).unwrap();
    let prepare = |key| store.hub_leave_prepare(key, &expected, 0, Some(OWN), &selected);
    assert!(!store.hub_leave_abort("delayed").unwrap());
    assert_eq!(code(prepare("delayed").unwrap_err()), "request_key_reused");

    store
        .admit_hub_move(
            MoveRequest {
                key: "switch",
                target: Some(None),
                own: Some(OWN),
                target_must_be_member: false,
                hub_offline: false,
                own_lists: None,
            },
            0,
            None,
        )
        .unwrap();
    assert_eq!(code(prepare("leave").unwrap_err()), "hub_move_held");
    store.commit_hub_move("switch", None, 0, None).unwrap();
    let active = prepare("aborted").unwrap();
    assert_eq!(prepare("aborted").unwrap(), active);
    assert!(store.hub_leave_abort("aborted").unwrap());
    assert!(
        store.hub_move_held(i64::MAX).unwrap(),
        "aborting leave preserves the committed move hold"
    );

    let active = prepare("leave").unwrap();
    assert_eq!(active.binding.installed_hub_id, installed);
    assert_eq!(code(prepare("another").unwrap_err()), "hub_move_held");
    assert_eq!(
        code(store.admit_hub_move("another-move", 0, None).unwrap_err()),
        "hub_move_held"
    );
    assert_eq!(code(store.cancel_hub_join().unwrap_err()), "hub_move_held");
    assert_eq!(
        code(store.hub_leave_finalize("leave", "wrong").unwrap_err()),
        "request_key_reused"
    );
    assert!(store
        .hub_leave_finalize("leave", &active.reservation_id)
        .unwrap());
    assert!(!store
        .hub_leave_finalize("leave", &active.reservation_id)
        .unwrap());
    assert!(!store.hub_move_held(i64::MAX).unwrap());
    assert!(store.pending_hub_join().unwrap().is_none());
    assert_eq!(prepare("leave").unwrap(), active);
    assert_eq!(
        code(store.hub_leave_abort("leave").unwrap_err()),
        "join_not_cancellable"
    );
}

#[test]
fn hub_leave_v80_backfills_the_same_join_id_and_keeps_reservations_after_reopen() {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

    let f = Fixture::new("hub-leave-v80-backfill");
    let prior = &crate::MIGRATIONS[..79];
    let selected = selection(&"02".repeat(32));
    let mut ids = Vec::new();
    for path in ["prev1.db", "prev2.db"] {
        let path = f.root.join(path).to_string_lossy().into_owned();
        let descriptor = StorageDescriptor {
            module_id: "registry".into(),
            storage_namespace: "hub-leave-test".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite { path },
        };
        let old = RegistryStore::open_with_migrations(&descriptor, prior).unwrap();
        origin(&old);
        old.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO pending_join VALUES(1,?1,?2,?3,'{}',0)",
                    params!["02".repeat(32), FLEET, OLD_FLEET],
                )
            })
            .unwrap();
        drop(old);

        let store = RegistryStore::open(&descriptor).unwrap();
        let preview = store.hub_leave_preview(0, Some(OWN), &selected).unwrap();
        assert!(entorhinal_catalog::is_hex(&preview.binding.join_id, 32));
        ids.push(preview.binding.join_id.clone());
        let reservation = store
            .hub_leave_prepare("prepare", &preview, 0, Some(OWN), &selected)
            .unwrap();
        drop(store);
        let store = RegistryStore::open(&descriptor).unwrap();
        assert!(store.hub_leave_reserved().unwrap());
        assert_eq!(
            store
                .hub_leave_prepare("prepare", &preview, i64::MAX, Some(OWN), &selected)
                .unwrap(),
            reservation
        );
    }
    assert_eq!(ids[0], ids[1]);
}
