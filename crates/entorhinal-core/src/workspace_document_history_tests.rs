use crate::{
    enable_state::HubSnapshot,
    mutations::tests::Fixture,
    remote_apply::{RemoteEntry, ENVELOPE_VERSION},
    shared_entry::canonical_bytes,
    CreateWorkspaceRequest, RegistryStore, MIGRATIONS,
};
use cortexkit_store_types::StorageBackend;
use serde_json::{json, Value};

fn document_row() -> Value {
    json!({
        "workspace_id":"W","revision":1,"charter":"Build carefully.\n",
        "document":"Initial policy\n","accepted_at_ms":700,"accepted_via":"direct",
        "sha256":"98fa1e4f30b35465a40719902ccbe2c5c8d0879df84f09c901c63c9559f794ad"
    })
}

fn document_table_exists(store: &RegistryStore) -> bool {
    store
        .read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='workspace_document')",
                [],
                |row| row.get(0),
            )
        })
        .unwrap()
}

#[test]
fn workspace_document_migration_drops_populated_table() {
    let f = Fixture::new("document-migration");
    let mut descriptor = f.store.descriptor.as_ref().clone();
    descriptor.storage_namespace = "previous".into();
    descriptor.backend = StorageBackend::Sqlite {
        path: f.root.join("previous.db").to_string_lossy().into_owned(),
    };
    // Stop just before the migration that drops the table; later migrations
    // must not move this test's starting schema.
    let drop_at = MIGRATIONS
        .iter()
        .position(|migration| migration.statements == crate::memory::V60_DROP_WORKSPACE_DOCUMENT)
        .unwrap();
    let prior = &MIGRATIONS[..drop_at];
    let store = RegistryStore::open_with_migrations(&descriptor, prior).unwrap();
    store
        .with_principal("direct")
        .create_workspace_at(
            CreateWorkspaceRequest {
                workspace_id: "W".into(),
                name: "Work".into(),
            },
            500,
        )
        .unwrap();
    let row = document_row();
    store
        .apply_entry(
            "workspace.set_document",
            &row.to_string(),
            "operator",
            None,
            |tx| {
                tx.execute(
                    "INSERT INTO workspace_document VALUES('W',1,?1,?2,?3,700,'direct')",
                    [
                        row["charter"].as_str().unwrap(),
                        row["document"].as_str().unwrap(),
                        row["sha256"].as_str().unwrap(),
                    ],
                )
            },
        )
        .unwrap();
    assert!(document_table_exists(&store));
    drop(store);

    let store = RegistryStore::open(&descriptor).unwrap();
    assert!(!document_table_exists(&store));
    assert!(store.verify().unwrap().ok);
    assert!(store.rebuild().unwrap().replay.ok);
    let page = store.journal_tail(0, 10).unwrap();
    assert_eq!(page.entries.last().unwrap().op, "workspace.set_document");
    assert!(!document_table_exists(&store));
}

fn envelope(position: i64, kind: &str, body: Value) -> RemoteEntry {
    RemoteEntry {
        position,
        entry_id: format!("fixture-{position}"),
        author: "ab".repeat(16),
        signer: "fixture".into(),
        key_id: "fixture".into(),
        envelope_version: ENVELOPE_VERSION,
        kind: kind.into(),
        entry: canonical_bytes(&body),
    }
}

#[test]
fn workspace_document_hub_log_replays_old_document_and_advances() {
    let source = Fixture::new("document-hub-source");
    source
        .store
        .begin_hub_enable(&"cd".repeat(16), &"ab".repeat(16))
        .unwrap();
    let plan = source.store.hub_enable_plan().unwrap().unwrap();
    let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
    let f = Fixture::new("document-hub-catchup");
    let part = envelope(1, "snapshot", json!({}));
    f.store
        .install_hub_snapshot(&snapshot, &[(part, 0)], &"ab".repeat(16))
        .unwrap();

    let document = envelope(
        2,
        "change",
        json!({"op":"project.shared","tables":{
            "workspace_document":{"upsert":[document_row()],"delete":[]}
        }}),
    );
    f.store
        .apply_hub_remote_entry(&document, 0, b"old-document-change")
        .unwrap();
    let next = envelope(
        3,
        "change",
        json!({"op":"project.shared","tables":{
            "workspace":{"upsert":[{"workspace_id":"W","name":"Work","created_at":700,"updated_at":700}],"delete":[]},
            "workspace_document":{"upsert":[],"delete":[{"workspace_id":"W","revision":1}]}
        }}),
    );
    f.store
        .apply_hub_remote_entry(&next, 0, b"next-change")
        .unwrap();
    assert_eq!(
        f.store.identity_log_status().unwrap().last_applied_position,
        3
    );
    assert!(f.store.verify().unwrap().ok);
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert!(!document_table_exists(&f.store));
}

#[test]
fn workspace_document_hub_snapshot_installs_and_rebuilds() {
    let source = Fixture::new("document-snapshot-source");
    source
        .store
        .begin_hub_enable(&"cd".repeat(16), &"ab".repeat(16))
        .unwrap();
    let plan = source.store.hub_enable_plan().unwrap().unwrap();
    let mut snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
    snapshot.tables.insert(
        "workspace_document".into(),
        vec![serde_json::from_value(document_row()).unwrap()],
    );
    snapshot.tables.insert(
        "workspace".into(),
        vec![serde_json::from_value(json!({
            "workspace_id":"W","name":"Work","created_at":700,"updated_at":700
        }))
        .unwrap()],
    );

    let f = Fixture::new("document-snapshot-target");
    let part = envelope(1, "snapshot", json!({}));
    f.store
        .install_hub_snapshot(&snapshot, &[(part, 0)], &"ab".repeat(16))
        .unwrap();
    assert_eq!(
        f.store.installed_hub_snapshot().unwrap().tables,
        snapshot.tables
    );
    assert!(f.store.verify().unwrap().ok);
    assert!(f.store.rebuild().unwrap().replay.ok);
    assert!(!document_table_exists(&f.store));
}
