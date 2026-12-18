use super::*;
use super::{project_pack_defaults_tests as cortexkit, project_pack_tests as example};
use crate::{catalog_blob::BlobStore, fake_registry::FakeRegistry};
use entorhinal_core::catalog_agent::CatalogPin;
use std::time::Duration;

const SWE: &str = "@cortexkit/memory-swe";
const BASE: &str = "@cortexkit/memory-base";
const PROJECT: &str = "pj-vector-served-project";

mod cutover;
mod fleet_context;

async fn fixture(label: &str) -> Fixture {
    let f = Fixture::new(label).await;
    let source = f.snapshot();
    seed_agent(&source, HEAD, "Mira", None, false, true);
    drop(source);
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    f
}

fn manifest(name: &str, role: &str) -> Value {
    json!({"schema":"ck-package/v1","kind":"memory-profile","name":name,"version":"1.0.0",
        "summary":"Memory pack","license":"MIT","source":"https://example.invalid/memory","files":[],
        "requires":{"capabilities":[],"packages":{}},"body":{"role":role}})
}

async fn serve_certified(f: &mut Fixture) -> (FakeRegistry, RegistryStore, Value, Value) {
    let fake = FakeRegistry::start().await;
    let store = cortexkit::trust_fixture(f, &fake);
    let mut swe = manifest(SWE, "project");
    swe["requires"]["packages"][BASE] = json!("^1.0.0");
    swe["body"]["extends"] = json!(BASE);
    let pack = cortexkit::serve_cortexkit_pack(&fake, SWE, &swe);
    let base = cortexkit::serve_cortexkit_pack(&fake, BASE, &manifest(BASE, "base"));
    (fake, store, pack, base)
}

fn certified() -> Value {
    json!({"scope":"@cortexkit","first_party":true})
}

async fn set_legacy_pack(f: &Fixture, project: &str, name: &str) -> Value {
    let pack = f.handler.resolve_project_pack(name, None).await.unwrap();
    f.handler
        .with_store(|store| {
            store.with_principal("test").set_project_pack_for_test(json!({
        "op":"project_pack.set","project_id":project,"pack":pack,"set_at_ms":700,"set_by":"direct",
    }))
        })
        .unwrap();
    json!(pack)
}

#[tokio::test]
async fn memory_context_v1_project_pack_for_agentless_project() {
    const PROJECT: &str = "served-project";
    let mut f = Fixture::with_historical_project(
        "context-project-pack",
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    )
    .await;
    let root = crate::tests::canonical_test_path(&f.dir).join("project");
    std::fs::create_dir_all(&root).unwrap();
    f.seed_historical_project(json!({"projectId":PROJECT,"name":"Served project","roots":[root],"workspaceId":"served-workspace"}));
    let (record, reply) = f.record("context.project", json!({"folder":root})).await;
    assert_eq!(
        reply["result"]["project_pack"],
        json!({"project_id":PROJECT,"state":"unset"})
    );
    publish_project_pack("context-project-pack-unset.json", record, &root);

    let (_fake, store, pack, base) = serve_certified(&mut f).await;
    assert_eq!(set_legacy_pack(&f, PROJECT, SWE).await, pack);
    let (record, reply) = f.record("context.project", json!({"folder":root})).await;
    let mut pack = pack;
    pack["publisher"] = certified();
    let mut base = base;
    base["publisher"] = certified();
    base["role"] = json!("base");
    base["local"] = json!(true);
    assert_eq!(
        reply["result"]["project_pack"],
        json!({
            "project_id":PROJECT,"state":"set","pack":pack,"local":true,
            "dependencies":[base],"status":{"state":"available","blocked":false},
        })
    );
    publish_project_pack("context-project-pack-set-certified.json", record, &root);

    let (fake, pack) = example::registry().await;
    example::connect(&mut f.handler, &fake);
    assert_eq!(set_legacy_pack(&f, PROJECT, example::PACK).await, pack);
    let (record, reply) = f.record("context.project", json!({"folder":root})).await;
    let mut pack = pack;
    pack["publisher"] = json!({"scope":"@example"});
    assert_eq!(
        reply["result"]["project_pack"],
        json!({
            "project_id":PROJECT,"state":"set","pack":pack,"local":true,
            "dependencies":[],"status":{"state":"available","blocked":false},
        })
    );
    publish_project_pack("context-project-pack-set-third-party.json", record, &root);

    std::fs::remove_file(
        store
            .store_folder()
            .join("catalog/blobs")
            .join(pack["archive_sha256"].as_str().unwrap()),
    )
    .unwrap();
    rusqlite::Connection::open(f.dir.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE catalog_status SET canonical=?1 WHERE name=?2 AND version='1.0.0'",
            [
                json!({"state":"tombstoned"}).to_string(),
                example::PACK.into(),
            ],
        )
        .unwrap();
    let blocked = f
        .success(READER, "context.project", json!({"folder":root}))
        .await;
    assert_eq!(blocked["project_pack"]["local"], false);
    assert_eq!(
        blocked["project_pack"]["status"],
        json!({"state":"tombstoned","blocked":true})
    );
}

fn publish_project_pack(name: &str, record: String, root: &Path) {
    let stable = record.replace(
        &json_string_contents(&root.to_string_lossy()),
        "/fixture/project",
    );
    published_file("memory-context-v1", name, vec![stable]);
}

#[tokio::test]
async fn memory_pack_v1_4_certified_closure_and_exact_publisher() {
    let mut f = fixture("project-pack-certified-closure").await;
    let (_fake, store, pack, base) = serve_certified(&mut f).await;
    assert_eq!(set_legacy_pack(&f, PROJECT, SWE).await, pack);
    let (record, reply) = f.record("context.session", json!({"agent_id":HEAD})).await;
    let mut expected_pack = pack;
    expected_pack["publisher"] = certified();
    let mut expected_base = base.clone();
    expected_base["publisher"] = certified();
    expected_base["role"] = json!("base");
    expected_base["local"] = json!(true);
    assert_eq!(
        reply["result"]["project_pack"],
        json!({
            "project_id":PROJECT,"state":"set","pack":expected_pack,"local":true,
            "dependencies":[expected_base],"status":{"state":"available","blocked":false},
        })
    );
    assert_eq!(
        f.success(READER, "catalog.installed", json!({})).await["packages"],
        json!([])
    );
    published_file(
        "memory-pack-v1",
        "project-pack-v1.4-certified.json",
        vec![record],
    );

    // The dependency's local bit can change without altering its exact pick or
    // its held publisher fact.
    std::fs::remove_file(
        store
            .store_folder()
            .join("catalog/blobs")
            .join(base["archive_sha256"].as_str().unwrap()),
    )
    .unwrap();
    let reply = f
        .success(READER, "context.session", json!({"agent_id":HEAD}))
        .await;
    assert_eq!(reply["project_pack"]["local"], true);
    expected_base["local"] = json!(false);
    assert_eq!(
        reply["project_pack"]["dependencies"],
        json!([expected_base])
    );

    // Neither a matching scope nor a matching publisher key is proof for a
    // record with different content.
    let mut different = expected_pack;
    different.as_object_mut().unwrap().remove("publisher");
    different["archive_sha256"] = json!("1".repeat(64));
    store.with_principal("test").set_project_pack_for_test(json!({
        "op":"project_pack.set","project_id":PROJECT,"pack":different,"set_at_ms":701,"set_by":"test",
    })).unwrap();
    let reply = f
        .success(READER, "context.session", json!({"agent_id":HEAD}))
        .await;
    assert_eq!(
        reply["project_pack"]["pack"]["publisher"],
        json!({"scope":"@cortexkit"})
    );
    assert!(reply["project_pack"].get("dependencies").is_none());
    assert_eq!(
        f.success(READER, "catalog.installed", json!({})).await["packages"],
        json!([])
    );
}

#[tokio::test]
async fn memory_pack_v1_4_backfills_local_legacy_record() {
    let mut f = fixture("project-pack-backfill-closure").await;
    let (fake, store, pack, base) = serve_certified(&mut f).await;
    let archive_path = example::archive_path(&pack);
    let bytes = fake.replies.lock().unwrap()[&archive_path].body.clone();
    let blobs = BlobStore::new(store.store_folder()).unwrap();
    assert_eq!(blobs.publish(&bytes).unwrap(), pack["archive_sha256"]);
    store.with_principal("test").set_project_pack_for_test(json!({
        "op":"project_pack.set","project_id":PROJECT,"pack":pack,"set_at_ms":701,"set_by":"test",
    })).unwrap();
    let (record, reply) = f.record("context.session", json!({"agent_id":HEAD})).await;
    let initial = &reply["result"]["project_pack"];
    assert_eq!(initial["local"], true);
    assert!(initial.get("dependencies").is_none());
    assert_eq!(initial["pack"]["publisher"], json!({"scope":"@cortexkit"}));
    // Keep this assignment legacy so the background job must backfill its
    // local resolution rather than read the computer's active install graph.
    f.handler.seed_project(json!({"projectId":"pj-version-conflict","name":"Version conflict","roots":[],"workspaceId":"served-workspace"}),"direct").unwrap();
    let mut conflicting = pack.clone();
    conflicting["version"] = json!("9.0.0");
    conflicting["manifest_sha256"] = json!("a".repeat(64));
    conflicting["archive_sha256"] = json!("b".repeat(64));
    store.with_principal("test").set_project_pack_for_test(json!({
        "op":"project_pack.set","project_id":"pj-version-conflict","pack":conflicting,"set_at_ms":701,"set_by":"test",
    })).unwrap();
    let generation = store.generation().unwrap();

    let mut completions = f.handler.health.catalog.pack_completions();
    f.handler.start_catalog_poll();
    let first_pass = tokio::time::timeout(Duration::from_secs(120), completions.recv()).await;
    f.handler.stop_catalog_poll().await;
    first_pass
        .expect("the first project pack pass did not finish")
        .expect("project pack completion channel closed");
    let resolved = f
        .success(READER, "context.session", json!({"agent_id":HEAD}))
        .await;
    assert!(
        resolved["project_pack"].get("dependencies").is_some(),
        "the first background pass must resolve a legacy pack even when its archive is local"
    );
    assert_eq!(resolved["project_pack"]["pack"]["publisher"], certified());
    assert_eq!(
        resolved["project_pack"]["dependencies"][0]["archive_sha256"],
        base["archive_sha256"]
    );
    assert_eq!(resolved["project_pack"]["dependencies"][0]["local"], true);
    assert_eq!(
        store.generation().unwrap(),
        generation,
        "local backfill does not journal"
    );
    assert!(!store
        .project_pack_needs_fetch(&serde_json::from_value(pack).unwrap())
        .unwrap());
    assert_eq!(
        fake.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|path| **path == archive_path)
            .count(),
        1
    );
    published_file(
        "memory-pack-v1",
        "project-pack-v1.4-unresolved.json",
        vec![record],
    );
}

#[tokio::test]
async fn memory_pack_v1_4_third_party_and_ignored_legacy_agent_pin() {
    let mut f = fixture("project-pack-third-party").await;
    let (fake, pack) = example::registry().await;
    example::connect(&mut f.handler, &fake);
    assert_eq!(set_legacy_pack(&f, PROJECT, example::PACK).await, pack);
    f.handler
        .with_store(|store| {
            journal_legacy_pins(
                store,
                HEAD,
                &[CatalogPin {
                    name: "@example/agent-memory".into(),
                    version: "1.0.0".into(),
                    kind: entorhinal_catalog::Kind::MemoryProfile,
                    role: Some(entorhinal_catalog::record::MemoryRole::Agent),
                    source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                        entorhinal_core::catalog_pin_source::CatalogDigests {
                            manifest_sha256: "a".repeat(64),
                            archive_sha256: "b".repeat(64),
                            publisher_fingerprint: "c".repeat(64),
                        },
                    ),
                    root: true,
                    range: Some("^1".into()),
                }],
            );
            Ok(())
        })
        .unwrap();
    let (record, reply) = f.record("context.session", json!({"agent_id":HEAD})).await;
    let result = &reply["result"];
    assert_eq!(result["pins"], json!([]));
    assert_eq!(
        result["project_pack"]["pack"]["publisher"],
        json!({"scope":"@example"})
    );
    assert_eq!(result["project_pack"]["dependencies"], json!([]));
    // Replaces the legacy agent-pin projection in project-pack-v1.4-third-party.json.
    published_file("context-v1", "third-party-legacy-pack.json", vec![record]);
}
