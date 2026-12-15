use super::*;
use crate::{
    enable_state::HubSnapshot, mutations::tests::Fixture, remote_apply::RemoteEntry,
    RegisterRequest, MIGRATIONS,
};

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn register(store: &RegistryStore, roots: Vec<String>) {
    store
        .register(RegisterRequest {
            project_id: Some("pj-notes".into()),
            name: "Notes".into(),
            roots,
            ..Default::default()
        })
        .unwrap();
}

fn row_count(store: &RegistryStore) -> i64 {
    store
        .read(|conn| conn.query_row("SELECT count(*) FROM folder_presence", [], |r| r.get(0)))
        .unwrap()
}

#[test]
fn folder_presence_migration_leaves_existing_folders_for_reconciliation() {
    let f = Fixture::new("presence-migrate");
    let mut descriptor = (*f.store.descriptor).clone();
    descriptor.module_id.push_str("-previous-schema");
    descriptor.backend = cortexkit_store::StorageBackend::Sqlite {
        path: f.root.join("before.db").to_string_lossy().into_owned(),
    };
    let old = RegistryStore::open_with_migrations(&descriptor, &MIGRATIONS[..MIGRATIONS.len() - 1])
        .unwrap();
    old.db
        .with_conn_fenced(|tx| tx.execute("INSERT INTO store_origin VALUES (?1, 1)", [A]))
        .unwrap();
    register(&old, vec![f.dir("first"), f.dir("second")]);
    let generation = old.generation().unwrap();
    drop(old);

    let store = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(store.generation().unwrap(), generation);
    assert_eq!(row_count(&store), 0);
    assert!(store.write_local_folder_presence(B).is_err());
    assert!(store.write_local_folder_presence(A).unwrap());
    assert_eq!(row_count(&store), 1, "two unkeyed roots give one row");
    assert!(!store.write_local_folder_presence(A).unwrap());
    assert_eq!(store.generation().unwrap(), generation + 1);
    assert!(store.verify().unwrap().ok);
    store
        .db
        .with_conn_fenced(|tx| tx.execute("DELETE FROM folder_presence", []))
        .unwrap();
    assert!(!store.verify().unwrap().ok);
    store.rebuild().unwrap();
    assert_eq!(row_count(&store), 1);
    assert!(store.verify().unwrap().ok);
}

#[test]
fn folder_presence_shared_entry_refuses_another_machine_and_replays_own_sets() {
    let f = Fixture::new("presence-remote");
    let store = &f.store;
    let change = |position, machine: &str, keys: Value| {
        RemoteEntry {
        position,
        entry_id: format!("{position:032x}"),
        author: A.into(),
        signer: B.into(),
        key_id: "fixture-version".into(),
        envelope_version: 1,
        kind: "change".into(),
        entry: serde_json::to_vec(&json!({"op":OP,"machine":machine,"subjects":[{"subject_kind":"project","subject_id":"pj-notes","keys":keys}]})).unwrap(),
    }
    };
    assert!(store
        .apply_remote_entry(&change(1, B, json!([null])), None)
        .unwrap_err()
        .to_string()
        .contains("differs from log author"));
    assert!(store
        .apply_remote_entry(&change(1, A, json!([null, null])), None)
        .is_err());
    assert_eq!(store.generation().unwrap(), 0);
    for (position, keys, expected) in [
        (1, json!([null, "", "test"]), 3),
        (2, json!([null, "", "test"]), 3),
        (3, json!([]), 0),
    ] {
        store
            .apply_remote_entry(&change(position, A, keys), None)
            .unwrap();
        assert_eq!(row_count(store), expected);
        assert!(store.verify().unwrap().ok);
        assert!(store.rebuild().unwrap().replay.ok);
    }
}

#[test]
fn folder_presence_never_travels_in_an_aggregated_snapshot() {
    let f = Fixture::new("presence-bootstrap");
    let store = &f.store;
    store.check_store_origin(Some(A), 1).unwrap();
    register(store, vec![f.dir("first")]);
    assert!(store.write_local_folder_presence(A).unwrap());
    assert!(!store
        .read(|conn| Ok(crate::shared_entry::SharedState::capture(conn)?
            .snapshot(vec![])
            .tables
            .contains_key("folder_presence")))
        .unwrap());
    let id = "ab".repeat(16);
    store.begin_hub_enable(&id, A).unwrap();
    let snapshot: HubSnapshot =
        serde_json::from_str(&store.hub_enable_plan().unwrap().unwrap().preimage).unwrap();
    assert!(!snapshot.tables.contains_key("folder_presence"));
    store
        .db
        .with_conn_fenced(|tx| crate::enable_state::restore_hub_snapshot(tx, &snapshot, 1))
        .unwrap();
    assert_eq!(row_count(store), 0);
    assert!(store.folder_presence_changes(A).unwrap().is_some());
}

#[test]
fn folder_presence_batches_complete_subjects() {
    let f = Fixture::new("presence-batch");
    let store = &f.store;
    store.check_store_origin(Some(A), 1).unwrap();
    store.db.with_conn_fenced(|tx| {
        for i in 0..=MAX_SUBJECTS {
            let id = format!("pj-{i:04}");
            tx.execute("INSERT INTO project(project_id,name,created_at,updated_at) VALUES(?1,?1,0,0)", [&id])?;
            for key in ["a", "b"] {
                tx.execute("INSERT INTO project_root(canonical_root,project_id,added_at,root_key,root_key_kind) VALUES(?1,?2,0,?3,'label')", params![format!("/{id}/{key}"), id, key])?;
            }
        }
        Ok(())
    }).unwrap();
    let batch = store.folder_presence_changes(A).unwrap().unwrap();
    assert_eq!(batch.subjects.len(), MAX_SUBJECTS);
    assert!(batch
        .subjects
        .iter()
        .all(|subject| subject.keys == [Some("a".into()), Some("b".into())]));
    assert!(store.write_local_folder_presence(A).unwrap());
    assert_eq!(row_count(store), MAX_SUBJECTS as i64 * 2);
    assert!(store.write_local_folder_presence(A).unwrap());
    assert_eq!(row_count(store), (MAX_SUBJECTS as i64 + 1) * 2);
    assert!(!store.write_local_folder_presence(A).unwrap());
}
