use std::{fs, path::Path};

use cortexkit_restore::folder::{Computer, FolderEntry, Handoff};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use entorhinal_core::{RegisterRequest, RegistryStore, SCHEMA_VERSION};

pub fn descriptor(data_dir: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "entorhinal".into(),
        storage_namespace: "default".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: data_dir.join("store.db").to_str().unwrap().into(),
        },
    }
}

pub fn register(store: &RegistryStore, id: &str, root: &Path) {
    fs::create_dir_all(root).unwrap();
    let canonical = RegistryStore::canonical_mutation_root(root.to_str().unwrap()).unwrap();
    store
        .register(RegisterRequest {
            project_id: Some(id.into()),
            name: format!("Project {id}"),
            roots: vec![canonical],
            ..Default::default()
        })
        .unwrap();
}

pub fn fleet_fixture(
    data: &Path,
    origin: &str,
    fleet: &str,
    members: &[(&str, Option<&str>, bool)],
) -> RegistryStore {
    let store = RegistryStore::open(&descriptor(data)).unwrap();
    store.apply_entry("fixture.fleet", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO store_origin VALUES(?1,10)", [origin])?;
        tx.execute("UPDATE identity_log_state SET state='enabled',installed_hub_id='synthetic-hub',hub_log_base=0,last_applied_position=?1", [(2 * members.len()) as i64])?;
        tx.execute("INSERT INTO registry_journal(op,payload_json,actor,created_at,origin,stream,entry_id,log_position)
                    VALUES('test.log','{}','test',10,'log','shared',?1,1)", [fleet])?;
        for (i, (id, name, removed)) in members.iter().enumerate() {
            if let Some(name) = name {
                tx.execute("INSERT INTO member_name VALUES(?1,?2)", [id, name])?;
            }
            let body = serde_json::json!({"box_id": id}).to_string();
            let position = (i * 2 + 1) as i64;
            tx.execute("INSERT INTO hub_membership VALUES(?1,'member.key',?2)", rusqlite::params![position, body])?;
            if *removed {
                tx.execute("INSERT INTO hub_membership VALUES(?1,'member.removed',?2)", rusqlite::params![position+1, body])?;
            }
        }
        Ok(())
    }).unwrap();
    store
}

pub fn handoff(folder: &Path, undo: &Path, old_root: &Path) -> Handoff {
    handoff_with_source(folder, undo, old_root, Some("synthetic-lost"))
}

pub fn handoff_with_source(
    folder: &Path,
    undo: &Path,
    old_root: &Path,
    source_machine_id: Option<&str>,
) -> Handoff {
    let entry_dir = folder.join("store-entry");
    let store = RegistryStore::open(&descriptor(&entry_dir)).unwrap();
    register(&store, "pj-0123456789abcd01", old_root);
    drop(store);
    // The handoff has only the snapshot file, not any writer lease metadata.
    let bytes = fs::read(entry_dir.join("store.db")).unwrap();
    fs::remove_dir_all(&entry_dir).unwrap();
    fs::create_dir(&entry_dir).unwrap();
    fs::write(entry_dir.join("snapshot.sqlite"), bytes).unwrap();
    fs::create_dir_all(undo).unwrap();
    let mut entry = FolderEntry::new("entorhinal/store", "store-entry");
    entry.to = Some("store.db".into());
    entry.to_is = Some("file".into());
    entry
        .formats
        .insert("store.db".into(), u64::from(SCHEMA_VERSION));
    let mut handoff = Handoff::new("entorhinal", vec![entry]).with_undo(undo.to_str().unwrap());
    if let Some(machine_id) = source_machine_id {
        handoff = handoff.with_computer(Computer {
            machine_id: Some(machine_id.into()),
            ..Default::default()
        });
    }
    handoff.write(folder).unwrap();
    handoff
}
