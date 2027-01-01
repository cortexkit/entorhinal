use std::{collections::BTreeMap, path::Path};

use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{json, Value};

use crate::{
    enable_state::{HubImage, HubSnapshot},
    mutations::{RegisterRequest, RemoveRequest},
    project_removed::RemovedProject,
    remote_apply::{RemoteEntry, ENVELOPE_VERSION},
    shared_entry::{
        canonical_bytes, optional_snapshot_table, SharedRow, SharedState,
        SELF_ATTESTED_SHARED_TABLES,
    },
    RegistryStore, MIGRATIONS,
};

const OLD_MACHINE: &str = "11111111111111111111111111111111";
const NEW_MACHINE: &str = "22222222222222222222222222222222";

fn descriptor(dir: &Path, file: &str) -> StorageDescriptor {
    StorageDescriptor {
        module_id: format!("project-removed-test-{}", std::process::id()),
        storage_namespace: file.replace('.', "-"),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.join(file).to_string_lossy().into_owned(),
        },
    }
}

fn register_at(store: &RegistryStore, id: &str, name: &str, roots: Vec<String>, now: i64) {
    store
        .with_principal("direct")
        .register_at(
            RegisterRequest {
                project_id: Some(id.to_owned()),
                name: name.to_owned(),
                roots,
                ..Default::default()
            },
            now,
        )
        .unwrap();
}

fn remove_at(store: &RegistryStore, id: &str, now: i64) {
    store
        .with_principal("direct")
        .remove_at(
            RemoveRequest {
                project_id: Some(id.to_owned()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
}

fn enable_log(store: &RegistryStore) {
    store
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0",
                [],
            )?;
            Ok(())
        })
        .unwrap();
}

fn project_entry(position: i64, value: &Value) -> RemoteEntry {
    RemoteEntry {
        position,
        entry_id: format!("{position:032x}"),
        author: OLD_MACHINE.to_owned(),
        signer: "test-signer".to_owned(),
        key_id: "test-key".to_owned(),
        envelope_version: ENVELOPE_VERSION,
        kind: "change".to_owned(),
        entry: canonical_bytes(value),
    }
}

fn shared_project_row(id: &str, name: &str, now: i64) -> Value {
    json!({
        "project_id": id,
        "name": name,
        "implicit": 0,
        "seed_identity": null,
        "created_at": now,
        "updated_at": now,
        "domain": null
    })
}

fn assert_verify_and_rebuild_clean(store: &RegistryStore) {
    let expected = store.removed_projects().unwrap();
    let verified = store.verify().unwrap();
    assert!(verified.ok, "verify failed before rebuild: {verified:?}");
    let rebuilt = store.rebuild().unwrap();
    assert!(rebuilt.replay.ok, "rebuild replay failed: {rebuilt:?}");
    assert_eq!(store.removed_projects().unwrap(), expected);
    let after = store.verify().unwrap();
    assert!(after.ok, "verify failed after rebuild: {after:?}");
}

#[test]
fn project_removed_local_rename_remove_merge_and_workspace() {
    let f = crate::mutations::tests::Fixture::new("project-removed-local");
    let store = &f.store;
    let root_a = f.dir("root-a");
    let root_b = f.dir("root-b");
    let root_c = f.dir("root-c");

    register_at(
        store,
        "pj-alpha",
        "Alpha Original",
        vec![root_a.clone()],
        1_000,
    );
    register_at(store, "pj-alpha", "Alpha Renamed", vec![root_a], 1_100);
    register_at(store, "pj-beta", "Beta", vec![root_b.clone()], 1_200);
    register_at(store, "pj-gone", "Gamma", vec![root_c.clone()], 1_300);
    register_at(store, "pj-work", "Workspace Member", vec![], 1_320);
    register_at(
        store,
        "pj-stays",
        "Successor Stays",
        vec![f.dir("root-successor")],
        1_340,
    );

    // Workspace removal unplaces projects; it does not remove registrations.
    store
        .with_principal("direct")
        .assign_workspace_at(
            crate::AssignWorkspaceRequest {
                project_id: "pj-work".to_owned(),
                workspace_id: "wk-keep".to_owned(),
                workspace_name: Some("Keep".to_owned()),
                request_key: None,
                actor: None,
            },
            1_350,
        )
        .unwrap();
    store
        .with_principal("direct")
        .remove_at(
            RemoveRequest {
                workspace_id: Some("wk-keep".to_owned()),
                ..Default::default()
            },
            1_380,
        )
        .unwrap();
    assert!(store.removed_projects().unwrap().is_empty());

    // Merge removes the source registration through remove_in; the successor
    // stays live and is never listed in removed_project.
    store
        .with_principal("direct")
        .remove_at(
            RemoveRequest {
                project_id: Some("pj-gone".to_owned()),
                successor_project_id: Some("pj-stays".to_owned()),
                ..Default::default()
            },
            2_500,
        )
        .unwrap();

    // A tie on removed_at_ms is ordered by project_id ascending.
    remove_at(store, "pj-beta", 2_000);
    remove_at(store, "pj-alpha", 2_000);

    assert_eq!(
        store.removed_projects().unwrap(),
        vec![
            RemovedProject {
                project_id: "pj-gone".to_owned(),
                name: "Gamma".to_owned(),
                removed_at_ms: 2_500,
            },
            RemovedProject {
                project_id: "pj-alpha".to_owned(),
                name: "Alpha Renamed".to_owned(),
                removed_at_ms: 2_000,
            },
            RemovedProject {
                project_id: "pj-beta".to_owned(),
                name: "Beta".to_owned(),
                removed_at_ms: 2_000,
            },
        ]
    );
    assert_verify_and_rebuild_clean(store);
}

#[test]
fn project_removed_legacy_register_replay_clears_tombstone() {
    let f = crate::mutations::tests::Fixture::new("project-removed-legacy-register");
    let store = &f.store;
    register_at(store, "pj-legacy", "Legacy One", vec![], 100);
    remove_at(store, "pj-legacy", 200);
    assert_eq!(store.removed_projects().unwrap().len(), 1);

    // Current register refuses reusing a removed ID, but legacy journals contain
    // register rows that re-registered an old ID. Replaying such a row must
    // restore the live project and remove its removed_project row.
    store
        .apply_entry(
            "register",
            r#"{"projectId":"pj-legacy","name":"Legacy Reborn","roots":[],"rootless":true}"#,
            "legacy",
            None,
            |_| Ok(()),
        )
        .unwrap();
    store.rebuild().unwrap();
    assert!(store.removed_projects().unwrap().is_empty());
    assert_verify_and_rebuild_clean(store);
}

#[test]
fn project_removed_replicated_shared_upsert_and_delete() {
    let f = crate::mutations::tests::Fixture::new("project-removed-shared");
    let store = &f.store;
    enable_log(store);

    let upsert1 = json!({
        "op": "project.shared",
        "tables": {"project": {"upsert": [shared_project_row("pj-rep", "Rep Original", 100)], "delete": []}}
    });
    store
        .apply_remote_entry(&project_entry(1, &upsert1), None)
        .unwrap();
    let upsert2 = json!({
        "op": "project.shared",
        "tables": {"project": {"upsert": [shared_project_row("pj-rep", "Rep Last Name", 150)], "delete": []}}
    });
    store
        .apply_remote_entry(&project_entry(2, &upsert2), None)
        .unwrap();
    assert!(store.removed_projects().unwrap().is_empty());

    let delete = json!({
        "op": "project.shared",
        "tables": {"project": {"upsert": [], "delete": [{"project_id": "pj-rep"}]}}
    });
    let delete_seq = store
        .apply_remote_entry(&project_entry(3, &delete), None)
        .unwrap();
    let entry_created_at: i64 = store
        .read(|conn| {
            conn.query_row(
                "SELECT created_at FROM registry_journal WHERE seq=?1",
                [delete_seq],
                |row| row.get(0),
            )
        })
        .unwrap();

    assert_eq!(
        store.removed_projects().unwrap(),
        vec![RemovedProject {
            project_id: "pj-rep".to_owned(),
            name: "Rep Last Name".to_owned(),
            removed_at_ms: entry_created_at,
        }]
    );
    assert_verify_and_rebuild_clean(store);

    // A later project.shared upsert re-registering the same ID clears the tombstone.
    let reupsert = json!({
        "op": "project.shared",
        "tables": {"project": {"upsert": [shared_project_row("pj-rep", "Rep Returned", 200)], "delete": []}}
    });
    store
        .apply_remote_entry(&project_entry(4, &reupsert), None)
        .unwrap();
    assert!(store.removed_projects().unwrap().is_empty());
    assert_verify_and_rebuild_clean(store);
}

#[test]
fn project_removed_v74_backfill_from_v73_journal() {
    let f = crate::mutations::tests::Fixture::new("project-removed-v73-backfill");
    let desc = descriptor(&f.root, "v73.db");
    let local_removed_ms = 1_700_000_000_000;
    {
        let store = RegistryStore::open_with_migrations(&desc, &MIGRATIONS[..73]).unwrap();
        register_at(&store, "pj-old-local", "Old Name", vec![], 10);
        register_at(&store, "pj-old-local", "Renamed Before Removal", vec![], 20);
        remove_at(&store, "pj-old-local", local_removed_ms);
        register_at(&store, "pj-live", "Still Here", vec![], 30);

        enable_log(&store);
        let upsert = json!({
            "op": "project.shared",
            "tables": {"project": {"upsert": [shared_project_row("pj-old-shared", "Shared Historical", 40)], "delete": []}}
        });
        store
            .apply_remote_entry(&project_entry(1, &upsert), None)
            .unwrap();
        let delete = json!({
            "op": "project.shared",
            "tables": {"project": {"upsert": [], "delete": [{"project_id": "pj-old-shared"}]}}
        });
        let seq = store
            .apply_remote_entry(&project_entry(2, &delete), None)
            .unwrap();
        // The current apply code records wall time even on this old schema.
        // Recreate the zero timestamp written by a historical remote apply.
        store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE registry_journal SET created_at=0 WHERE seq=?1",
                    [seq],
                )?;
                Ok(())
            })
            .unwrap();
        // The V73 database has no removed_project table until migration 74 runs.
        let has_table: bool = store
            .read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='removed_project')",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert!(!has_table);
        drop(store);
    }

    let store = RegistryStore::open(&desc).unwrap();
    let expected = vec![
        RemovedProject {
            project_id: "pj-old-local".to_owned(),
            name: "Renamed Before Removal".to_owned(),
            removed_at_ms: local_removed_ms,
        },
        RemovedProject {
            project_id: "pj-old-shared".to_owned(),
            name: "Shared Historical".to_owned(),
            removed_at_ms: 0,
        },
    ];
    assert_eq!(store.removed_projects().unwrap(), expected);
    assert_verify_and_rebuild_clean(&store);

    // Reopening an already-migrated store does not disturb newer removals.
    remove_at(&store, "pj-live", local_removed_ms + 500);
    drop(store);
    let reopened = RegistryStore::open(&desc).unwrap();
    assert_eq!(
        reopened.removed_projects().unwrap(),
        vec![
            RemovedProject {
                project_id: "pj-live".to_owned(),
                name: "Still Here".to_owned(),
                removed_at_ms: local_removed_ms + 500,
            },
            expected[0].clone(),
            expected[1].clone(),
        ]
    );
    assert_verify_and_rebuild_clean(&reopened);
}

fn hub_tables(conn: &rusqlite::Connection) -> rusqlite::Result<BTreeMap<String, Vec<SharedRow>>> {
    let bytes = SharedState::capture(conn)?
        .canonical_bytes()
        .map_err(crate::shared_entry::decode_error)?;
    let mut tables: BTreeMap<String, Vec<SharedRow>> =
        serde_json::from_slice(&bytes).map_err(crate::shared_entry::decode_error)?;
    tables.remove("member_box");
    for table in SELF_ATTESTED_SHARED_TABLES {
        tables.remove(*table);
    }
    tables.retain(|name, rows| !optional_snapshot_table(name) || !rows.is_empty());
    Ok(tables)
}

#[test]
fn project_removed_adopt_and_hub_snapshot_clear() {
    // Shared-registry adoption (resetShared = true) clears removed_project.
    let adopt_f = crate::mutations::tests::Fixture::new("project-removed-adopt");
    let adopt_store = &adopt_f.store;
    register_at(adopt_store, "pj-adopted", "Adopted Away", vec![], 10);
    remove_at(adopt_store, "pj-adopted", 20);
    assert_eq!(adopt_store.removed_projects().unwrap().len(), 1);
    adopt_store
        .check_store_origin(Some(OLD_MACHINE), 1)
        .unwrap();
    adopt_store
        .check_store_origin(Some(NEW_MACHINE), 2)
        .unwrap();
    adopt_store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])
                .map(|_| ())
        })
        .unwrap();
    adopt_store.adopt_store(NEW_MACHINE, false, 30).unwrap();
    assert!(adopt_store.removed_projects().unwrap().is_empty());
    assert_verify_and_rebuild_clean(adopt_store);

    // A hub snapshot restore resets removed_project to its baseline (empty),
    // and removals after the snapshot are recorded again and rebuild cleanly.
    let source = crate::mutations::tests::Fixture::new("project-removed-snap-source");
    register_at(&source.store, "pj-kept", "Kept Project", vec![], 50);
    let snapshot = HubSnapshot {
        engram_through: 0,
        excluded: Vec::new(),
        image: HubImage::default(),
        migration_id: "ef".repeat(16),
        tables: source.store.read(hub_tables).unwrap(),
    };

    let target = crate::mutations::tests::Fixture::new("project-removed-snap-target");
    let target_store = &target.store;
    register_at(target_store, "pj-prior", "Prior Removal", vec![], 60);
    remove_at(target_store, "pj-prior", 70);
    assert_eq!(target_store.removed_projects().unwrap().len(), 1);

    let entries = [(
        RemoteEntry {
            position: 1,
            entry_id: "11".repeat(16),
            author: NEW_MACHINE.to_owned(),
            signer: "test".to_owned(),
            key_id: "test".to_owned(),
            envelope_version: ENVELOPE_VERSION,
            kind: "snapshot".to_owned(),
            entry: vec![],
        },
        0,
    )];
    target_store
        .install_hub_snapshot(&snapshot, &entries, NEW_MACHINE)
        .unwrap();
    assert!(target_store.removed_projects().unwrap().is_empty());
    assert_verify_and_rebuild_clean(target_store);

    remove_at(target_store, "pj-kept", 1_700_000_000_999);
    assert_eq!(
        target_store.removed_projects().unwrap(),
        vec![RemovedProject {
            project_id: "pj-kept".to_owned(),
            name: "Kept Project".to_owned(),
            removed_at_ms: 1_700_000_000_999,
        }]
    );
    assert_verify_and_rebuild_clean(target_store);
}
