use super::*;
use crate::{
    mutations::tests::Fixture,
    remote_apply::{RemoteEntry, ENVELOPE_VERSION},
    shared_entry::{canonical_bytes, SharedState},
    RegisterRequest, RegistryStore, RemoveRequest,
};

const PROJECT: &str = "pj-pack-project";

#[test]
fn prompt_text_project_pack_set_and_clear_escape_project_and_pack_names() {
    use crate::prompt_text::fixtures::assert_prompt;
    assert_prompt("Use memory pack @scope/pack 1 for project Sample Name? Memories and end dates stay. Nightly upkeep skips 1 memories in absent categories. New tasks replace old ones.", |name| {
        let pack = PackIdentity { name: "@scope/pack".into(), version: "1".into(), manifest_sha256: String::new(), archive_sha256: String::new(), publisher_fingerprint: String::new() };
        prompt(name, PROJECT, Some(&pack), Some(1)).unwrap()
    });
    assert_prompt("Clear the memory pack for project P? Memories stay. Sample Name takes over; nightly upkeep skips 1 memories.", |name| {
        let preview = ClearPreview { affected: 1, default: ClearDefault::Chosen { name: name.into(), version: "1".into(), selected_by: ClearDefaultSource::DomainDefault } };
        clear_prompt("P", PROJECT, Some(&preview)).unwrap()
    });
}

#[test]
fn project_pack_set_prompt_keeps_both_facts_across_all_tiers() {
    for (pack_name, version, project, affected) in [
        ("@scope/pack", "1.0.0", "Short", Some(3)),
        ("@scope/pack", "1.0.0", "Short", None),
        (
            "@scope/a-fairly-long-memory-pack-name",
            "1.2.3",
            "A moderately long project name",
            Some(12),
        ),
        (
            "@scope/a-fairly-long-memory-pack-name",
            "1.2.3",
            "A moderately long project name",
            None,
        ),
        (
            "@org-with-a-very-long-scope-name/memory-pack-name-that-forces-short-fallback",
            "12.34.56",
            "A very long project name that falls back to project id",
            Some(99),
        ),
        (
            "@org-with-a-very-long-scope-name/memory-pack-name-that-forces-short-fallback",
            "12.34.56",
            "A very long project name that falls back to project id",
            None,
        ),
    ] {
        let pack = PackIdentity {
            name: pack_name.into(),
            version: version.into(),
            manifest_sha256: String::new(),
            archive_sha256: String::new(),
            publisher_fingerprint: String::new(),
        };
        let text = prompt(project, PROJECT, Some(&pack), affected).unwrap();
        assert!(
            text.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT,
            "over limit: {text}"
        );
        assert!(
            text.contains("Memories") && text.contains("stay."),
            "missing memories-stay fact: {text}"
        );
        assert!(
            text.contains("New tasks replace old ones."),
            "missing upkeep-replacement fact: {text}"
        );
    }
}

#[test]
fn project_pack_preview_clear_prompt_keeps_the_full_fallback_name_within_the_limit() {
    let name = format!(
        "@{}/{}",
        "s".repeat(entorhinal_catalog::names::SCOPE_MAX),
        "p".repeat(entorhinal_catalog::names::PACKAGE_NAME_MAX),
    );
    let preview = ClearPreview {
        affected: u64::MAX,
        default: ClearDefault::Chosen {
            name: name.clone(),
            version: "1.0.0".into(),
            selected_by: ClearDefaultSource::DomainDefault,
        },
    };
    let summary = clear_prompt(&"🦊".repeat(200), PROJECT, Some(&preview)).unwrap();
    assert_eq!(
        summary,
        format!(
            "Clear memory pack? {name} takes over; nightly upkeep skips {} memories.",
            u64::MAX
        )
    );
    assert!(summary.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT);
}

#[test]
fn project_pack_preview_clear_prompt_tries_the_project_id_before_omitting_it() {
    let long = "🦊".repeat(200);
    assert_eq!(
        clear_prompt(&long, PROJECT, None).unwrap(),
        "Clear the memory pack for project pj-pack-project? Memories stay. Magic Context can't count affected memories right now."
    );
    assert_eq!(
        clear_prompt(&long, &long, None).unwrap(),
        "Clear memory pack? Memories stay. Magic Context can't count affected memories right now."
    );
}

fn register(store: &RegistryStore) {
    store
        .register(RegisterRequest {
            project_id: Some(PROJECT.into()),
            name: "Pack project".into(),
            ..Default::default()
        })
        .unwrap();
}

fn set(pack: Value) -> Value {
    json!({"op":SET_OP,"project_id":PROJECT,"pack":pack,"set_at_ms":123,"set_by":"operator"})
}

fn identity() -> Value {
    json!({"name":"@example/memory","version":"1.0.0","manifest_sha256":"11".repeat(32),
        "archive_sha256":"22".repeat(32),"publisher_fingerprint":"33".repeat(32)})
}

fn envelope(position: i64, body: &Value, snapshot: bool) -> RemoteEntry {
    RemoteEntry {
        position,
        entry_id: format!("pack-{position}"),
        author: "01".repeat(16),
        signer: "test".into(),
        key_id: "key".into(),
        envelope_version: ENVELOPE_VERSION,
        kind: if snapshot { "snapshot" } else { "change" }.into(),
        entry: canonical_bytes(body),
    }
}

fn row(store: &RegistryStore) -> Option<(Value, i64, String)> {
    store
        .read(|conn| {
            let Some((pack, ms, by)) = held(conn, PROJECT)? else {
                return Ok(None);
            };
            Ok(Some((json!(pack), ms, by)))
        })
        .unwrap()
}

fn verify_rebuild(store: &RegistryStore) {
    let before = row(store);
    let report = store.verify().unwrap();
    assert!(report.ok, "{report:?}");
    store.rebuild().unwrap();
    assert_eq!(row(store), before);
}

#[test]
fn project_pack_resolution_migration_upgrades_v41_and_preserves_legacy_shared_images() {
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    let f = Fixture::new("pack-resolution-migration");
    let folder = f.dir("legacy");
    let descriptor = StorageDescriptor {
        module_id: "entorhinal".into(),
        storage_namespace: "pack-resolution-migration".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: format!("{folder}/store.db"),
        },
    };
    let prior = &crate::MIGRATIONS[..41];
    assert_eq!(prior.last().unwrap().version, 41);
    assert_eq!(
        prior.last().unwrap().statements,
        crate::catalog_install_target::V41_CATALOG_INSTALL_TARGET
    );
    let old = RegistryStore::open_with_migrations(&descriptor, prior).unwrap();
    crate::mutations::tests::seed_project_without_local_checkout(
        &old,
        PROJECT,
        "Pack project",
        None,
    );
    let legacy = identity();
    old.apply_entry(
        SET_OP,
        &json!({"entry":set(legacy.clone())}).to_string(),
        "test",
        None,
        |tx| {
            tx.execute(
                "INSERT INTO project_pack VALUES(?1,?2,?3,?4,?5,?6,123,'operator')",
                params![
                    PROJECT,
                    legacy["name"].as_str(),
                    legacy["version"].as_str(),
                    legacy["manifest_sha256"].as_str(),
                    legacy["archive_sha256"].as_str(),
                    legacy["publisher_fingerprint"].as_str(),
                ],
            )?;
            Ok(())
        },
    )
    .unwrap();
    let before = old.read(SharedState::capture).unwrap();
    let generation = old.generation().unwrap();
    drop(old);

    let store = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(store.catalog_install_revision().unwrap(), 0);
    let pack = store.project_pack_identity(PROJECT).unwrap().unwrap();
    assert_eq!(json!(pack), legacy);
    assert_eq!(store.project_pack_dependencies(&pack).unwrap(), None);
    store
        .record_project_pack_resolution(&pack, false, &[])
        .unwrap();
    assert_eq!(store.generation().unwrap(), generation);
    assert_eq!(store.read(SharedState::capture).unwrap(), before);
    verify_rebuild(&store);
    drop(store);
    let reopened = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(
        reopened.project_pack_dependencies(&pack).unwrap(),
        Some(vec![])
    );
}

#[test]
fn project_pack_journal_sync_snapshot_clear_cascade_and_rebuild() {
    let local = Fixture::new("project-pack-local");
    let remote = Fixture::new("project-pack-remote");
    let join = Fixture::new("project-pack-join");
    register(&local.store);
    register(&remote.store);
    local
        .store
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])
                .map(|_| ())
        })
        .unwrap();
    let write = |value: Value| {
        local
            .store
            .with_principal("test")
            .set_project_pack_for_test(value)
            .unwrap();
        local.store.read(|conn| {
            let bytes: Vec<u8> = conn.query_row("SELECT entry FROM registry_journal WHERE op=?1 AND stream='shared' ORDER BY seq DESC LIMIT 1", [SET_OP], |r| r.get(0))?;
            serde_json::from_slice::<Value>(&bytes).map_err(decode_error)
        }).unwrap()
    };
    let body = set(identity());
    assert_eq!(write(body.clone()), body);
    remote
        .store
        .apply_remote_entry(&envelope(1, &body, false), None)
        .unwrap();
    assert_eq!(
        row(&remote.store),
        Some((identity(), 123, "operator".into()))
    );
    assert_eq!(row(&local.store), row(&remote.store));
    for store in [&local.store, &remote.store] {
        verify_rebuild(store);
    }

    let snapshot = local
        .store
        .read(|conn| Ok(SharedState::capture(conn)?.snapshot(vec![])))
        .unwrap();
    join.store
        .apply_remote_entry(&envelope(1, &json!(snapshot), true), None)
        .unwrap();
    assert_eq!(row(&join.store), row(&local.store));
    verify_rebuild(&join.store);

    let clear = set(Value::Null);
    assert_eq!(write(clear.clone()), clear);
    remote
        .store
        .apply_remote_entry(&envelope(2, &clear, false), None)
        .unwrap();
    join.store
        .apply_remote_entry(&envelope(2, &clear, false), None)
        .unwrap();
    for store in [&local.store, &remote.store, &join.store] {
        assert!(row(store).is_none());
        verify_rebuild(store);
    }

    write(body.clone());
    remote
        .store
        .apply_remote_entry(&envelope(3, &body, false), None)
        .unwrap();
    local
        .store
        .remove(RemoveRequest {
            project_id: Some(PROJECT.into()),
            ..Default::default()
        })
        .unwrap();
    let removal = json!({"op":"project.shared","tables":{"project":{"upsert":[],"delete":[{"project_id":PROJECT}]}}});
    remote
        .store
        .apply_remote_entry(&envelope(4, &removal, false), None)
        .unwrap();
    for store in [&local.store, &remote.store] {
        assert!(row(store).is_none());
        verify_rebuild(store);
    }
}

#[test]
fn project_pack_set_never_appears_in_either_feed() {
    let f = Fixture::new("project-pack-feed");
    register(&f.store);
    let cursor = f.store.generation().unwrap();
    let body = set(identity());
    f.store
        .with_principal("test")
        .set_project_pack_for_test(body.clone())
        .unwrap();
    f.store
        .apply_remote_entry(&envelope(1, &set(Value::Null), false), None)
        .unwrap();
    assert_eq!(f.store.generation().unwrap(), cursor + 2);
    assert!(f
        .store
        .agent_changes(cursor, None)
        .unwrap()
        .entries
        .is_empty());
    assert!(f
        .store
        .journal_tail(cursor, 100)
        .unwrap()
        .entries
        .is_empty());
}

#[test]
fn project_pack_checks_held_manifest_role_on_local_and_remote_apply() {
    let f = Fixture::new("project-pack-role");
    let body = set(identity());
    assert!(f
        .store
        .apply_remote_entry(&envelope(1, &body, false), None)
        .unwrap_err()
        .to_string()
        .contains("project is missing"));
    register(&f.store);
    let blob_dir = crate::catalog_blob::blob_root(f.store.store_folder());
    std::fs::create_dir_all(&blob_dir).unwrap();
    let write_manifest = |role| {
        let bytes = json!({"schema":"ck-package/v1","name":"@example/memory","version":"1.0.0","kind":"memory-profile",
            "summary":"memory","license":"MIT","source":"https://example.invalid/","files":[],
            "requires":{"capabilities":[],"packages":{}},"body":{"role":role}}).to_string();
        let digest = sha256_hex(&bytes);
        std::fs::write(blob_dir.join(&digest), bytes).unwrap();
        let mut pack = identity();
        pack["manifest_sha256"] = json!(digest);
        set(pack)
    };
    let writer = f.store.with_principal("test");
    let cursor = f.store.generation().unwrap();
    for role in ["agent", "base"] {
        let body = write_manifest(role);
        assert!(writer.set_project_pack_for_test(body.clone()).is_err());
        let error = f
            .store
            .apply_remote_entry(&envelope(1, &body, false), None)
            .unwrap_err();
        assert!(error.to_string().contains("have role project"), "{error}");
        assert_eq!(f.store.generation().unwrap(), cursor);
        assert_eq!(
            f.store.identity_log_status().unwrap().last_applied_position,
            0
        );
    }
    let project = write_manifest("project");
    f.store
        .apply_remote_entry(&envelope(1, &project, false), None)
        .unwrap();
    writer.set_project_pack_for_test(project.clone()).unwrap();
    assert_eq!(row(&f.store).unwrap().0, project["pack"]);
    verify_rebuild(&f.store);
}
