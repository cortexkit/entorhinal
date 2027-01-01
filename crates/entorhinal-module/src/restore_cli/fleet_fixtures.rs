pub(crate) use super::test_support::descriptor;
use cortexkit_restore::{
    folder::{Computer, FolderEntry, Handoff},
    run::{Phase, Step},
};
use entorhinal_core::RegistryStore;
use std::{fs, path::Path};

pub(crate) fn snapshot_step(
    folder: &Path,
    undo: &Path,
    target: &Path,
    source: &Path,
    source_id: Option<&str>,
    phase: Phase,
) -> Step {
    let entry = folder.join("store-entry");
    fs::create_dir_all(&entry).unwrap();
    fs::create_dir_all(undo).unwrap();
    let connection =
        rusqlite::Connection::open_with_flags(source, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    connection
        .execute(
            "VACUUM INTO ?1",
            [entry.join("snapshot.sqlite").to_str().unwrap()],
        )
        .unwrap();
    drop(connection);
    let mut store_entry = FolderEntry::new("entorhinal/store", "store-entry");
    store_entry.to = Some("store.db".into());
    store_entry.to_is = Some("file".into());
    let mut handoff =
        Handoff::new("entorhinal", vec![store_entry]).with_undo(undo.to_str().unwrap());
    if let Some(id) = source_id {
        handoff = handoff.with_computer(Computer {
            machine_id: Some(id.into()),
            ..Default::default()
        });
    }
    handoff.write(folder).unwrap();
    Step {
        module: "entorhinal".into(),
        phase,
        folder: Some(folder.to_owned()),
        undo: Some(undo.to_owned()),
        storage: Some(serde_json::json!(descriptor_like(source, target))),
        document_sha256: Some(handoff.document_sha256().unwrap()),
        ..Default::default()
    }
}

/// A descriptor of `target` with the owner that the store at `source` records.
pub(crate) fn descriptor_like(
    source: &Path,
    target: &Path,
) -> cortexkit_store_types::StorageDescriptor {
    let mut descriptor = descriptor(target);
    descriptor.storage_namespace =
        rusqlite::Connection::open_with_flags(source, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row(
                "SELECT storage_namespace FROM cortexkit_owner WHERE id=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
    descriptor
}

pub(crate) fn fleet_fixture(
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

pub(in crate::restore_cli) fn project_fixture(
    store: &RegistryStore,
    id: &str,
    name: &str,
    rootless: bool,
    resident: Option<(&str, serde_json::Value)>,
) {
    store.apply_entry("fixture.project", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO project(project_id,name,rootless) VALUES(?1,?2,?3)", rusqlite::params![id, name, rootless])?;
        if let Some((agent, _)) = &resident {
            tx.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms)
                        VALUES(?1,?2,'test','head',?3,1,1)", rusqlite::params![agent, name, id])?;
        }
        Ok(())
    }).unwrap();
    if let Some((agent, holder)) = resident {
        store
            .record_hub_kv(
                &format!("residence.{agent}"),
                1,
                Some((
                    b"observed claim",
                    Some(&serde_json::json!({"holder":holder})),
                )),
                1,
            )
            .unwrap();
    }
}

pub(in crate::restore_cli) fn folder_fixture(store: &RegistryStore, project: &str, path: &Path) {
    store
        .apply_entry("fixture.project_root", "{}", "test", None, |tx| {
            tx.execute(
                "INSERT INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,1)",
                rusqlite::params![path.to_str().unwrap(), project],
            )?;
            Ok(())
        })
        .unwrap();
}
