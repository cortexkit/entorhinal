use super::*;
use crate::{
    catalog_network::{Limits, RegistryClient},
    catalog_trust::CatalogTrust,
    ProjectsHandler,
};
use base64::Engine;
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use entorhinal_catalog::registry::RegistryRoot;
use rusqlite::Connection;
use serde_json::{json, Value};
use subc_client_rs::ModuleHandler;

async fn startup(descriptor: &StorageDescriptor, machine: Option<&str>) -> RegistryStore {
    let handler = ProjectsHandler::with_runtime("builtin-registry".into(), || 100);
    let mut ack = crate::tests::hello_ack(descriptor);
    ack.machine_id = machine.map(|id| serde_json::from_value(json!(id)).unwrap());
    handler.on_hello_ack(&ack).await;
    assert!(handler
        .health
        .store_ready
        .load(std::sync::atomic::Ordering::Relaxed));
    crate::tests::stop_store_tasks(&handler).await;
    handler.with_store(|s| Ok(s.clone())).unwrap()
}

fn expected_root() -> RegistryRoot {
    RegistryRoot {
        root_id: "root-1".into(),
        public_key: "1e5d2c254ad14a6c8a05849cf02a6fe31cfeb70910fb637ac4f9ecec62bcd087".into(),
    }
}

#[test]
fn builtin_registry_pins_exact_operator_root() {
    let roots = builtin_roots();
    assert_eq!(roots, [expected_root()]);
    let fingerprint = entorhinal_catalog::key_fingerprint(&roots[0].public_key).unwrap();
    assert_eq!(&fingerprint[..16], "ea3adba201f71fff");
}

fn conn(descriptor: &StorageDescriptor) -> Connection {
    let StorageBackend::Sqlite { path } = &descriptor.backend else {
        unreachable!()
    };
    Connection::open(path).unwrap()
}

fn add(store: &RegistryStore, url: &str, scope: &str, now: i64) {
    store
        .catalog_registry_add(url, &[scope.into()], false, &builtin_roots(), now)
        .unwrap();
}

#[tokio::test]
async fn builtin_registry_fresh_store_reports_compiled_root() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-fresh");
    let store = startup(&descriptor, None).await;
    let rows = store.catalog_registries().unwrap();
    assert_eq!(
        rows.len(),
        1,
        "startup must materialize the built-in registry"
    );
    let row = &rows[0];
    assert_eq!(row.url, "https://catalog.cortexkit.io");
    assert_eq!(row.scopes, ["@cortexkit"]);
    assert!(!row.is_default);
    assert_eq!(row.roots, [expected_root()]);
    let unavailable = AtomicBool::new(true);
    refresh_health(&store, &unavailable);
    assert!(!unavailable.load(Ordering::Relaxed));
    assert!(CatalogTrust::for_scope(store.clone(), "@cortexkit").is_ok());
    assert_eq!(
        CatalogTrust::for_scope(store.clone(), "@other")
            .err()
            .unwrap()
            .code,
        "scope_unmapped"
    );
    assert!(store
        .catalog_registry_for_scope("@other")
        .unwrap()
        .is_none());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn builtin_registry_upgrade_pins_root_on_existing_row() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-upgrade");
    let store = RegistryStore::open(&descriptor).unwrap();
    let builtin = CORTEXKIT_REGISTRY;
    // Older builds stored no root pins for the built-in endpoint.
    store
        .catalog_registry_add(builtin.url, &[builtin.scope.into()], false, &[], 29)
        .unwrap();
    let before = store.catalog_registries().unwrap().remove(0);
    assert!(before.roots.is_empty());
    drop(store);

    let store = startup(&descriptor, None).await;
    let after = store.catalog_registries().unwrap().remove(0);
    assert_eq!(after.roots, [expected_root()]);
    assert_eq!(after.incarnation, before.incarnation);
    assert_eq!(after.scopes, before.scopes);
    assert_eq!(after.added_at_ms, before.added_at_ms);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn builtin_registry_rejects_statements_signed_by_an_unpinned_key() {
    use crate::{
        catalog_trust::tests::signed,
        fake_registry::{key_list, FakeRegistry, Reply},
    };
    use ed25519_dalek::SigningKey;
    use entorhinal_catalog::{defaults, hex, registry};

    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-wrong-signer");
    let store = startup(&descriptor, None).await;
    let pinned = expected_root();
    let seed = [0x73; 32];
    let unrelated = SigningKey::from_bytes(&seed);
    let public_key = hex(unrelated.verifying_key().as_bytes());
    assert_ne!(public_key, pinned.public_key);
    let fake_signer = json!({"seed_hex":hex(&seed),"public_key_hex":public_key});
    let url = CORTEXKIT_REGISTRY.url;
    let key_doc = signed(
        json!({
            "schema": registry::KEY_DOMAIN, "registry":url, "root_id":pinned.root_id,
            "key_id":"online-1", "public_key":crate::fake_registry::root().public_key,
            "valid_from":"2026-12-13T00:00:00Z"
        }),
        &fake_signer,
    );
    let defaults_doc = signed(
        json!({
            "schema": defaults::DOMAIN, "registry":url, "root_id":pinned.root_id,
            "seq":1, "issued_at":"2026-12-13T00:00:00Z", "defaults":{}
        }),
        &fake_signer,
    );
    let fake = FakeRegistry::start().await;
    fake.serve(
        "/v1/registry/keys",
        Reply::bytes(
            key_list(
                url,
                &[json!({"statement":key_doc["record"],"signature":key_doc["signature"]})],
            )
            .to_string(),
        ),
    );
    fake.serve("/v1/registry/defaults", Reply::bytes(json!({
        "schema":defaults::DOMAIN,"statement":defaults_doc["record"],"signature":defaults_doc["signature"]
    }).to_string()));
    let before = store.catalog_registries().unwrap();
    let mut trust = CatalogTrust::with_client(
        store.clone(),
        CORTEXKIT_REGISTRY.scope,
        RegistryClient::loopback(&fake.url, std::slice::from_ref(&fake.url), Limits::MODULE),
    )
    .unwrap();
    assert_eq!(
        trust.refresh_registry_keys().await.unwrap_err().code(),
        "signature_invalid"
    );
    assert_eq!(
        trust.poll_defaults().await.unwrap_err().code(),
        "signature_invalid"
    );
    assert_eq!(store.catalog_registries().unwrap(), before);
    assert!(store.catalog_defaults().unwrap().unwrap().1.is_none());
    drop(trust);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn operator_registry_verifies_package_with_test_roots() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("operator-registry-test-roots");
    let store = RegistryStore::open(&descriptor).unwrap();
    let url = "https://operator.example";
    store
        .catalog_registry_add(
            url,
            &["@cortexkit".into()],
            false,
            &[crate::fake_registry::root()],
            101,
        )
        .unwrap();
    let vectors: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/starter-bundle.json"
    ))
    .unwrap();
    let package = &vectors["valid"]["packages"][1];
    let name = package["name"].as_str().unwrap();
    let record = &package["record_file"]["record"];
    let status = &package["record_file"]["status"];
    let archive = base64::engine::general_purpose::STANDARD
        .decode(package["archive_base64"].as_str().unwrap())
        .unwrap();
    let members = entorhinal_catalog::archive::read(&archive).unwrap();
    let manifest = members.get("ck.json").unwrap().to_vec();
    let fake = crate::fake_registry::FakeRegistry::start().await;
    use crate::fake_registry::Reply;
    fake.serve(
        "/v1/registry/keys",
        Reply::bytes(
            crate::fake_registry::key_list(
                url,
                &[crate::fake_registry::registry_key(
                    url,
                    "test-registry-1",
                    vectors["keys"]["registry_status"]["public_key_hex"]
                        .as_str()
                        .unwrap(),
                    None,
                )],
            )
            .to_string(),
        ),
    );
    fake.serve("/v1/packages/cortexkit/starter-skill", Reply::bytes(json!({"name":name,"versions":[{"version":"1.0.0","record":record["record"],"signature":record["signature"],"status":status}]}).to_string()));
    fake.serve(
        "/v1/packages/cortexkit/starter-skill/1.0.0/ck.json",
        Reply::bytes(manifest),
    );
    fake.serve(
        &format!(
            "/v1/archives/{}",
            package["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(archive),
    );
    let key = &vectors["keys"]["publish"];
    let cert = &vectors["valid"]["certificate"];
    fake.serve("/v1/scopes/cortexkit", Reply::bytes(json!({"scope":"cortexkit","keys":[{"public_key":key["public_key_hex"],"fingerprint":key["fingerprint"],"valid_from":cert["statement"]["valid_from"],"valid_until":cert["statement"]["valid_until"],"revocation":null,"rotation":null,"cert":{"statement":cert["statement"],"signature":cert["signature"]}}]}).to_string()));
    let (verified, first_party) = CatalogTrust::with_client(
        store.clone(),
        "@cortexkit",
        RegistryClient::loopback(&fake.url, std::slice::from_ref(&fake.url), Limits::MODULE),
    )
    .unwrap()
    .with_test_root(
        vectors["keys"]["root"]["public_key_hex"]
            .as_str()
            .unwrap()
            .into(),
    )
    .verify_version_with_provenance(name, "1.0.0")
    .await
    .unwrap();
    assert!(first_party);
    assert_eq!(verified.record.name, name);
    assert_eq!(
        store.catalog_registry_remove(url).unwrap_err().to_string(),
        "registry_has_status"
    );
    drop(fake);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn builtin_registry_updates_only_its_own_roots_without_audit_or_journal() {
    for url in [CORTEXKIT_REGISTRY.url, "https://operator.example"] {
        let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-existing");
        let store = RegistryStore::open(&descriptor).unwrap();
        add(&store, url, "@cortexkit", 29);
        let before = store.catalog_registries().unwrap();
        let journal = store.generation().unwrap();
        let audit = store.catalog_audit().unwrap().len();
        drop(store);
        let store = startup(&descriptor, None).await;
        assert_eq!(store.catalog_registries().unwrap(), before);
        assert_eq!(store.generation().unwrap(), journal);
        assert_eq!(store.catalog_audit().unwrap().len(), audit);
        let mut replacement = crate::fake_registry::root();
        replacement.root_id = "root-replacement".into();
        store.catalog_registry_repin(url, &[replacement]).unwrap();
        let repinned = store.catalog_registries().unwrap();
        drop(store);
        let store = startup(&descriptor, None).await;
        let rows = store.catalog_registries().unwrap();
        if url == CORTEXKIT_REGISTRY.url {
            assert_eq!(rows[0].roots, [expected_root()]);
            assert_eq!(rows[0].incarnation, before[0].incarnation);
        } else {
            assert_eq!(rows, repinned);
        }
        assert_eq!(store.generation().unwrap(), journal);
        assert_eq!(store.catalog_audit().unwrap().len(), audit);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn builtin_registry_remove_restart_and_explicit_add_clears_opt_out() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-opt-out");
    let store = startup(&descriptor, None).await;
    store
        .catalog_registry_remove(CORTEXKIT_REGISTRY.url)
        .unwrap();
    drop(store);
    let store = startup(&descriptor, None).await;
    assert!(store.catalog_registries().unwrap().is_empty());
    assert_eq!(
        conn(&descriptor)
            .query_row(
                "SELECT COUNT(*) FROM catalog_registry_opt_out WHERE scope='@cortexkit'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    add(&store, CORTEXKIT_REGISTRY.url, "@cortexkit", 101);
    assert_eq!(
        conn(&descriptor)
            .query_row("SELECT COUNT(*) FROM catalog_registry_opt_out", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
    let restored = store.catalog_registries().unwrap();
    drop(store);
    let store = startup(&descriptor, None).await;
    assert_eq!(store.catalog_registries().unwrap(), restored);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn builtin_registry_foreign_store_materializes_nothing() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-foreign");
    let store = RegistryStore::open(&descriptor).unwrap();
    store.check_store_origin(Some("old-machine"), 1).unwrap();
    drop(store);
    let store = startup(&descriptor, Some("new-machine")).await;
    assert!(store.is_foreign());
    assert!(store.catalog_registries().unwrap().is_empty());
    assert_eq!(store.generation().unwrap(), 0);
    assert!(store.catalog_audit().unwrap().is_empty());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn builtin_registry_url_collision_preserves_other_scope_and_startup_completes() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-url-collision");
    let store = RegistryStore::open(&descriptor).unwrap();
    add(&store, CORTEXKIT_REGISTRY.url, "@operator", 29);
    let before = store.catalog_registries().unwrap();
    drop(store);
    let store = startup(&descriptor, None).await;
    assert_eq!(store.catalog_registries().unwrap(), before);
    assert!(store
        .catalog_registry_for_scope("@cortexkit")
        .unwrap()
        .is_none());
    assert_eq!(store.generation().unwrap(), 0);
    assert!(store.catalog_audit().unwrap().is_empty());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn builtin_registry_write_failure_keeps_startup_ready_and_retries_next_start() {
    let (dir, descriptor) = crate::tests::scratch_descriptor("builtin-write-failure");
    drop(RegistryStore::open(&descriptor).unwrap());
    conn(&descriptor).execute_batch("CREATE TRIGGER refuse_registry BEFORE INSERT ON catalog_registry BEGIN SELECT RAISE(ABORT,'test storage refusal'); END;").unwrap();
    let store = startup(&descriptor, None).await;
    assert!(store.catalog_registries().unwrap().is_empty());
    drop(store);
    conn(&descriptor)
        .execute_batch("DROP TRIGGER refuse_registry;")
        .unwrap();
    let store = startup(&descriptor, None).await;
    assert_eq!(store.catalog_registries().unwrap().len(), 1);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
