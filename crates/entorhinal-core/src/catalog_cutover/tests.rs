use super::*;
use crate::{
    catalog_use::Membership,
    mutations::tests::Fixture,
    remote_apply::{RemoteEntry, ENVELOPE_VERSION},
    shared_entry::{canonical_bytes, SharedState},
};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::params;

const NAME: &str = "@cortexkit/memory-swe";
const BASE: &str = "@cortexkit/memory-base";
const XURL: &str = "xurl";

fn identity(name: &str, version: &str) -> PackIdentity {
    PackIdentity {
        name: name.into(),
        version: version.into(),
        manifest_sha256: "1".repeat(64),
        archive_sha256: "2".repeat(64),
        publisher_fingerprint: "3".repeat(64),
    }
}

fn set(project: &str, pack: &PackIdentity) -> Value {
    json!({"op":"project_pack.set","project_id":project,"pack":pack,"set_at_ms":100,"set_by":"direct"})
}

fn remote(position: i64, body: &Value, snapshot: bool) -> RemoteEntry {
    RemoteEntry {
        position,
        entry_id: format!("cutover-{position}"),
        author: "01".repeat(16),
        signer: "test".into(),
        key_id: "key".into(),
        envelope_version: ENVELOPE_VERSION,
        kind: if snapshot { "snapshot" } else { "change" }.into(),
        entry: canonical_bytes(body),
    }
}

fn selection(pack: &PackIdentity) -> InstallSelection {
    let root = install::InstallPin {
        name: pack.name.clone(),
        version: pack.version.clone(),
        kind: Kind::MemoryProfile,
        role: Some(MemoryRole::Project),
        source: crate::catalog_pin_source::PinSource::Catalog(
            crate::catalog_pin_source::CatalogDigests {
                manifest_sha256: pack.manifest_sha256.clone(),
                archive_sha256: pack.archive_sha256.clone(),
                publisher_fingerprint: pack.publisher_fingerprint.clone(),
            },
        ),
        installed_by: install::InstalledBy::Person,
        card_id: None,
        set_at_ms: 200,
    };
    let mut base = root.exact_pin();
    base.name = BASE.into();
    base.role = Some(MemoryRole::Base);
    base.root = false;
    base.range = None;
    InstallSelection {
        closure: vec![base, root.exact_pin()],
        pins: vec![root],
        ..Default::default()
    }
}

fn rows(store: &RegistryStore) -> Value {
    let state = store.read(SharedState::capture).unwrap();
    json!({"pack":state.rows("project_pack"),"pins":state.rows("catalog_install_pin"),
           "lock":state.rows("catalog_install_lock"),"uses":state.rows("catalog_use")})
}

fn verify(store: &RegistryStore) {
    let report = store.verify().unwrap();
    assert!(report.ok, "{report:?}");
    let before = rows(store);
    store.rebuild().unwrap();
    assert_eq!(rows(store), before);
}

#[test]
fn catalog_cutover_migrates_v50_and_replays_legacy_entries_and_snapshots() {
    let fixture = Fixture::new("catalog-cutover-v50");
    let folder = fixture.dir("pre-cutover");
    let descriptor = StorageDescriptor {
        module_id: "entorhinal".into(),
        storage_namespace: "test".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: format!("{folder}/store.db"),
        },
    };
    let old = RegistryStore::open_with_migrations(&descriptor, &crate::MIGRATIONS[..50]).unwrap();
    crate::mutations::tests::seed_project_without_local_checkout(&old, XURL, "xurl", None);
    let project_only = json!(old.read(SharedState::capture).unwrap().snapshot(vec![]));
    let pack = identity(NAME, "1.2.0");
    old.apply_entry(
        "project_pack.set",
        &json!({"entry":set(XURL, &pack)}).to_string(),
        "test",
        None,
        |tx| {
            tx.execute(
                "INSERT INTO project_pack VALUES (?1,?2,?3,?4,?5,?6,100,'direct')",
                params![
                    XURL,
                    pack.name,
                    pack.version,
                    pack.manifest_sha256,
                    pack.archive_sha256,
                    pack.publisher_fingerprint
                ],
            )?;
            Ok(())
        },
    )
    .unwrap();
    let pins = json!({"op":"catalog.pin","agent_id":"agent_0000000000000001","pins":[],"pin_digest":"historical"});
    old.apply_entry(
        "catalog.pin",
        &json!({"entry":pins}).to_string(),
        "test",
        None,
        |_| Ok(()),
    )
    .unwrap();
    old.db.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO catalog_plan(plan_id,agent_id,operation,spec,state,base_pin_digest,created_at_ms) VALUES('legacy','legacy','install','{}','ready','legacy',1)", [])?;
        tx.execute("INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,publisher_facts) VALUES('legacy','legacy','legacy','installed',?1,'legacy',1,?2)", params![
            json!(selection(&pack).closure).to_string(),
            json!([{"name":NAME,"fingerprint":pack.publisher_fingerprint,"first_party":true}]).to_string(),
        ])?;
        tx.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins) VALUES('install','install','ready','[]','install',1,'{}')", [])?;
        tx.execute("INSERT INTO consent_request(agent_id,tool,request_key,args_digest,scope_ref,scope_epoch,created_at_ms,state) VALUES('legacy','catalog_install','legacy','args','scope',1,1,'awaiting')", [])?;
        Ok(())
    }).unwrap();
    let mut snapshot = json!(old.read(SharedState::capture).unwrap().snapshot(vec![]));
    snapshot["tables"]["catalog_pin_set"] =
        json!({"upsert":[{"agent_id":"historical","pin_digest":"historical"}],"delete":[]});
    snapshot["tables"]["catalog_pin"] = json!({"upsert":[{"agent_id":"historical","name":"@example/old","version":"1.0.0"}],"delete":[]});
    drop(old);

    let upgraded = RegistryStore::open(&descriptor).unwrap();
    upgraded.read(|conn| {
        let tables: i64 = conn.query_row("SELECT count(*) FROM sqlite_schema WHERE name IN ('catalog_pin','catalog_pin_set')", [], |r| r.get(0))?;
        assert_eq!(tables, 0);
        let generations = conn.prepare("SELECT generation_id FROM catalog_generation ORDER BY generation_id")?.query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(generations, ["install"]);
        let publisher = crate::catalog_installed::Certified::read(conn)?.publisher(&pack, "memory-profile");
        assert_eq!(json!(publisher), json!({"scope":"@cortexkit","first_party":true}));
        let refusal: String = conn.query_row("SELECT json_extract(outcome_json,'$.error.code') FROM consent_request WHERE state='refused'", [], |r| r.get(0))?;
        assert_eq!(refusal, "operation_retired");
        Ok(())
    }).unwrap();
    let joined = Fixture::new("catalog-cutover-log-join");
    joined
        .store
        .apply_remote_entry(&remote(1, &project_only, true), None)
        .unwrap();
    joined
        .store
        .apply_remote_entry(&remote(2, &pins, false), None)
        .unwrap();
    joined
        .store
        .apply_remote_entry(&remote(3, &set(XURL, &pack), false), None)
        .unwrap();
    let snapshot_joined = Fixture::new("catalog-cutover-snapshot-join");
    snapshot_joined
        .store
        .apply_remote_entry(&remote(1, &snapshot, true), None)
        .unwrap();
    for store in [&upgraded, &joined.store, &snapshot_joined.store] {
        assert_eq!(
            store.project_pack_identity(XURL).unwrap().as_ref(),
            Some(&pack)
        );
        assert_eq!(store.catalog_legacy_pack_count().unwrap(), 1);
        assert_eq!(rows(store), rows(&upgraded));
        verify(store);
    }

    let plan = upgraded.catalog_cutover_inputs().unwrap();
    upgraded
        .with_principal("entorhinal")
        .write_catalog_cutover(&plan, selection(&pack), &BTreeSet::from([NAME.into()]), 200)
        .unwrap();
    let entry = upgraded
        .read(|conn| {
            conn.query_row(
                "SELECT payload_json FROM registry_journal WHERE op=?1",
                [OP],
                |r| r.get::<_, String>(0),
            )
        })
        .unwrap();
    let entry: Value = serde_json::from_str(&entry).unwrap();
    joined
        .store
        .apply_remote_entry(&remote(4, &entry["entry"], false), None)
        .unwrap();
    snapshot_joined
        .store
        .apply_remote_entry(&remote(2, &entry["entry"], false), None)
        .unwrap();
    for store in [&upgraded, &joined.store, &snapshot_joined.store] {
        assert_eq!(store.catalog_legacy_pack_count().unwrap(), 0);
        assert_eq!(
            store.project_pack_identity(XURL).unwrap().as_ref(),
            Some(&pack)
        );
        assert_eq!(rows(store), rows(&upgraded));
        assert!(rows(store)["pack"][0]["version"].is_null());
        assert_eq!(
            store
                .catalog_used_by(NAME, Membership::Local(None))
                .unwrap()["users"],
            json!([
                {"user":{"kind":"project","id":XURL},"owner":"entorhinal","detach":"auto"}
            ])
        );
        verify(store);
    }
}
