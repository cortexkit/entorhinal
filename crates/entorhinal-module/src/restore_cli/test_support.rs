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
