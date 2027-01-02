use super::*;

use cortexkit_restore::folder::{Computer, FolderEntry, Handoff};
use entorhinal_core::restored_joins::FILE;
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const PREVIOUS: &[u8] = b"{\"v\":9,\"restored_from\":[]}";

fn history(store: &RegistryStore, seq: i64, done_at_ms: i64) -> Value {
    let changes =
        json!([{"kind":"project","old_id":"pj-0000000000000001","new_id":"pj-0000000000000002"}]);
    let hub = "ab".repeat(32);
    Connection::open(store.store_folder().join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO hub_join_result(seq,hub_id,report,id_changes,done_at_ms) VALUES(?1,?2,'{}',?3,?4)",
            params![seq, hub, changes.to_string(), done_at_ms],
        )
        .unwrap();
    json!({"seq":seq,"hub_id":hub,"id_changes":changes,"done_at_ms":done_at_ms})
}

fn snapshot(store: RegistryStore, folder: &Path, undo: &Path, id: &str, own: bool) -> Handoff {
    let db = store.store_folder().join("store.db");
    drop(store);
    let entry = folder.join("store-entry");
    fs::create_dir_all(&entry).unwrap();
    fs::copy(db, entry.join("snapshot.sqlite")).unwrap();
    fs::create_dir(undo).unwrap();
    let mut store_entry = FolderEntry::new("entorhinal/store", "store-entry");
    store_entry.to = Some("store.db".into());
    store_entry.to_is = Some("file".into());
    let mut handoff = Handoff::new("entorhinal", vec![store_entry])
        .with_undo(undo.to_str().unwrap())
        .with_computer(Computer {
            machine_id: Some(id.into()),
            ..Default::default()
        });
    handoff.this_computer = own;
    handoff.write(folder).unwrap();
    handoff
}

fn placed_history(data: &Path) -> Value {
    let document: Value = serde_json::from_slice(&fs::read(data.join(FILE)).unwrap()).unwrap();
    assert_eq!(document["v"], 1);
    document["restored_from"].clone()
}

fn place(xdg: &Path, folder: &Path) -> Answer {
    invoke(
        xdg,
        [
            folder.as_os_str().into(),
            "--replace".into(),
            "--json".into(),
        ],
    )
    .1
    .answer
}

fn undo(xdg: &Path, folder: &Path) -> Answer {
    invoke(
        xdg,
        ["--undo".into(), folder.as_os_str().into(), "--json".into()],
    )
    .1
    .answer
}

#[test]
fn restore_cli_binary_join_history_whole_store_and_own_backup_undo() {
    for own in [false, true] {
        let scratch = ScratchDir::new("restore-join-history");
        let root = scratch.path();
        let data = root.join("cortexkit/entorhinal");
        let descriptor = support::descriptor(&data);
        let local = RegistryStore::open(&descriptor).unwrap();
        let local_join = history(&local, 1, 150);
        drop(local);
        let original_db = fs::read(data.join("store.db")).unwrap();
        if own {
            fs::write(data.join(FILE), PREVIOUS).unwrap();
        }
        let source = RegistryStore::open(&support::descriptor(&root.join("source"))).unwrap();
        let later = history(&source, 4, 100);
        let earlier = history(&source, 2, 200);
        let folder = root.join("handoff");
        let undo_folder = root.join("undo");
        let id = if own { THIS_BOX } else { PEER_BOX };
        snapshot(source, &folder, &undo_folder, id, own);

        assert_eq!(place(root, &folder).result, AnswerResult::Placed);
        assert_eq!(
            placed_history(&data),
            json!([{"machine_id":id,"joins":[earlier,later]}])
        );
        let adopted = RegistryStore::open(&descriptor).unwrap();
        assert!(adopted.hub_join_history().unwrap().is_empty());
        drop(adopted);
        let placed_bytes = fs::read(data.join(FILE)).unwrap();
        assert_eq!(place(root, &folder).result, AnswerResult::Refused);
        assert_eq!(fs::read(data.join(FILE)).unwrap(), placed_bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(data.join(FILE)).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let check = invoke(
            root,
            [folder.as_os_str().into(), "--check".into(), "--json".into()],
        )
        .1;
        assert_eq!(check.answer.result, AnswerResult::WouldPlace);
        let doctor = Command::new(ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal")))
            .env_clear()
            .env("XDG_DATA_HOME", root)
            .args(["doctor", "check", "--full", "--json"])
            .output()
            .unwrap();
        assert!(doctor.status.success(), "{doctor:?}");
        assert!(!String::from_utf8_lossy(&doctor.stdout).contains(FILE));

        assert_eq!(undo(root, &undo_folder).result, AnswerResult::Undone);
        assert_eq!(fs::read(data.join("store.db")).unwrap(), original_db);
        if own {
            assert_eq!(fs::read(data.join(FILE)).unwrap(), PREVIOUS);
        } else {
            assert!(!data.join(FILE).exists());
        }
        let restored = RegistryStore::open(&descriptor).unwrap();
        assert_eq!(
            serde_json::to_value(restored.hub_join_history().unwrap()).unwrap(),
            json!([local_join])
        );
    }
}

#[test]
fn restore_cli_binary_join_history_rolls_back_after_failed_whole_placement() {
    let scratch = ScratchDir::new("restore-join-rollback");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    drop(RegistryStore::open(&support::descriptor(&data)).unwrap());
    let original_db = fs::read(data.join("store.db")).unwrap();
    fs::write(data.join(FILE), PREVIOUS).unwrap();
    // The restore closes its project-folder watch only after placing the new database.
    fs::write(data.join("restore-takeover.json"), b"not JSON").unwrap();
    let source = RegistryStore::open(&support::descriptor(&root.join("source"))).unwrap();
    history(&source, 1, 150);
    let folder = root.join("handoff");
    snapshot(source, &folder, &root.join("undo"), PEER_BOX, false);

    assert_eq!(place(root, &folder).result, AnswerResult::Refused);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original_db);
    assert_eq!(fs::read(data.join(FILE)).unwrap(), PREVIOUS);
}

#[test]
fn restore_cli_binary_join_history_replaces_a_source_and_keeps_eight_latest() {
    let scratch = ScratchDir::new("restore-join-retain");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    for n in 1..=10 {
        let source =
            RegistryStore::open(&support::descriptor(&root.join(format!("source-{n}")))).unwrap();
        let joins = history(&source, 1, n);
        let folder = root.join(format!("handoff-{n}"));
        let undo_folder = root.join(format!("undo-{n}"));
        let id = format!("{:032x}", if n == 10 { 4 } else { n });
        snapshot(source, &folder, &undo_folder, &id, false);
        let answer = place(root, &folder);
        assert_eq!(answer.result, AnswerResult::Placed, "{answer:?}");
        let entries = placed_history(&data);
        assert_eq!(entries[0], json!({"machine_id":id,"joins":[joins]}));
        assert_eq!(entries.as_array().unwrap().len(), n.min(8) as usize);
        if n == 9 {
            assert_eq!(entries[7]["machine_id"], format!("{:032x}", 2));
        }
        if n == 10 {
            assert_eq!(entries[7]["machine_id"], format!("{:032x}", 2));
            assert_eq!(
                entries
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|entry| entry["machine_id"] == id)
                    .count(),
                1
            );
            assert_eq!(undo(root, &undo_folder).result, AnswerResult::Undone);
            assert_eq!(
                placed_history(&data)[0]["machine_id"],
                format!("{:032x}", 9)
            );
        }
    }
}

#[cfg(unix)]
fn joined_store(data: &Path, origin: &str) -> RegistryStore {
    let store = RegistryStore::open(&support::descriptor(data)).unwrap();
    // A whole-store placement also verifies journal replay. The group must
    // have real membership journal rows, not just projected members.
    store.apply_entry("fixture.fleet", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO store_origin VALUES(?1,10)", [origin])?;
        tx.execute("UPDATE identity_log_state SET state='enabled',installed_hub_id='synthetic-hub',hub_log_base=0,last_applied_position=2", [])?;
        for (position, machine, entry_id) in [(1, THIS_BOX, HERE_GROUP), (2, PEER_BOX, BACKUP_GROUP)] {
            let body = json!({"box_id":machine}).to_string();
            tx.execute("INSERT INTO hub_membership VALUES(?1,'member.key',?2)", params![position, body])?;
            tx.execute("INSERT INTO registry_journal(op,payload_json,actor,created_at,origin,stream,entry_id,log_position,entry)
                        VALUES('member.key','{}','test',10,'log','shared',?1,?2,?3)", params![entry_id, position, body.as_bytes()])?;
        }
        Ok(())
    }).unwrap();
    let verified = store.verify().unwrap();
    assert!(verified.ok, "{verified:?}");
    store
}

#[cfg(unix)]
pub(super) fn verified_group_restores(
    root: &Path,
    conn: &Path,
    mut prepare: impl FnMut(cortexkit_restore::run::Step, bool),
) {
    use cortexkit_restore::run::{Phase, Step};

    for (name, own, can_undo) in [
        ("same-group", false, true),
        ("own-group", true, true),
        ("no-undo", false, false),
    ] {
        let case = root.join(name);
        let data = case.join("data");
        let folder = case.join("handoff");
        let undo_folder = case.join("undo");
        let descriptor = support::descriptor(&data);
        let local = if own {
            RegistryStore::open(&descriptor).unwrap()
        } else {
            joined_store(&data, THIS_BOX)
        };
        let local_join = history(&local, 1, 150);
        drop(local);
        let db_path = data.join("store.db");
        let original_db = fs::read(&db_path).unwrap();
        if !own {
            fs::write(data.join(FILE), PREVIOUS).unwrap();
        }
        let id = if own { THIS_BOX } else { PEER_BOX };
        let source = joined_store(&case.join("source"), id);
        let backed_up_join = history(&source, 2, 100);
        let mut handoff = snapshot(source, &folder, &undo_folder, id, own);
        if !can_undo {
            handoff.undo = None;
            handoff.write(&folder).unwrap();
        }
        let step = |phase| Step {
            phase,
            module: "entorhinal".into(),
            storage: Some(json!(descriptor)),
            folder: Some(folder.canonicalize().unwrap()),
            undo: can_undo.then(|| undo_folder.canonicalize().unwrap()),
            document_sha256: Some(handoff.document_sha256().unwrap()),
            ..Default::default()
        };
        let place = || {
            invoke_with_conn(
                root,
                Some(conn),
                [
                    folder.as_os_str().into(),
                    "--run".into(),
                    "rr_join_history".into(),
                    "--json".into(),
                ],
            )
            .1
            .answer
        };

        prepare(step(Phase::Place), own);
        let answer = place();
        assert_eq!(
            answer.result,
            AnswerResult::Placed,
            "own = {own}: {answer:?}"
        );
        if own {
            assert!(!data.join(FILE).exists());
        } else {
            assert_eq!(fs::read(&db_path).unwrap(), original_db);
            assert_eq!(
                placed_history(&data),
                json!([{"machine_id":id,"joins":[backed_up_join]}])
            );
            let before_retry = fs::read(data.join(FILE)).unwrap();
            assert_eq!(place(), answer);
            assert_eq!(fs::read(data.join(FILE)).unwrap(), before_retry);
        }
        let store = RegistryStore::open(&descriptor).unwrap();
        let want_joins = if own { &backed_up_join } else { &local_join };
        assert_eq!(
            serde_json::to_value(store.hub_join_history().unwrap()).unwrap(),
            json!([want_joins])
        );
        drop(store);

        if !can_undo {
            assert_eq!(fs::read_dir(&undo_folder).unwrap().count(), 0);
            continue;
        }
        prepare(step(Phase::Undo), own);
        let undo = || {
            invoke_with_conn(
                root,
                Some(conn),
                [
                    "--undo".into(),
                    undo_folder.as_os_str().into(),
                    "--run".into(),
                    "rr_join_history".into(),
                    "--json".into(),
                ],
            )
            .1
            .answer
        };
        assert_eq!(undo().result, AnswerResult::Undone);
        assert_eq!(fs::read(db_path).unwrap(), original_db);
        if own {
            assert!(!data.join(FILE).exists());
        } else {
            assert_eq!(fs::read(data.join(FILE)).unwrap(), PREVIOUS);
            fs::write(data.join(FILE), b"new data after undo").unwrap();
            assert_eq!(undo().result, AnswerResult::Undone);
            assert_eq!(fs::read(data.join(FILE)).unwrap(), b"new data after undo");
        }
    }
}
