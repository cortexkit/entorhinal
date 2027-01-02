use super::*;
use crate::fake_registry::CatalogTestStore as _;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    fake_daemon::{DaemonSnapshot, FakeDaemon},
    log_client::{LogTransport, TransportError},
    tests::{flow_stamp, reserved, scratch_descriptor},
    RouteAdmission,
};
use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use subc_client_rs::HandlerOutcome;
const ROUTE: RouteKey = (180, 1);
const KEY: &str = "abababababababababababababababababababababababababababababababab";
struct Prompt {
    answer: Result<(), OperatorConfirmError>,
    calls: Mutex<Vec<String>>,
}
#[async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.calls.lock().unwrap().push(summary.into());
        self.answer
    }
}
struct Fixture {
    root: std::path::PathBuf,
    handler: ProjectsHandler,
    prompt: Arc<Prompt>,
}
impl Fixture {
    fn new(answer: Result<(), OperatorConfirmError>) -> Self {
        let (root, descriptor) = scratch_descriptor("catalog-ops");
        let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
        let prompt = Arc::new(Prompt {
            answer,
            calls: Mutex::new(vec![]),
        });
        let mut handler =
            ProjectsHandler::with_runtime("catalog-test".into(), || 1_767_225_600_999);
        handler.operator_confirmer = prompt.clone();
        *handler.store.lock().unwrap() = Some(store);
        handler.route_admissions().insert(
            ROUTE,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        Self {
            root,
            handler,
            prompt,
        }
    }
    fn store(&self) -> entorhinal_core::RegistryStore {
        self.handler.with_store(|s| Ok(s.clone())).unwrap()
    }
    async fn call(&self, method: &str, params: Value) -> HandlerOutcome {
        self.handler
            .handle_served_request(
                &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                ROUTE,
            )
            .await
    }
    fn bind(&self, principal: Option<Principal>, flow: bool) {
        let stamp = flow.then(|| flow_stamp(Some("flow_1")));
        self.handler
            .route_admissions()
            .insert(ROUTE, RouteAdmission::from_bind(principal, stamp.as_ref()));
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn code(outcome: HandlerOutcome) -> String {
    match outcome {
        HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => code,
        other => panic!("expected refusal, got {other:?}"),
    }
}
fn result(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Response(bytes) => {
            serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
        }
        other => panic!("expected response, got {other:?}"),
    }
}
fn add() -> Value {
    json!({"url":"https://a.test","scopes":["@a"],"roots":[{"root_id":"root-1","public_key":KEY}]})
}
#[tokio::test(start_paused = true)]
async fn registry_direct_flow_decline_and_sync_guards() {
    let f = Fixture::new(Err(OperatorConfirmError::Declined));
    for principal in [
        None,
        Some(reserved("prefrontal")),
        Some(Principal::Unverified),
    ] {
        f.bind(principal, false);
        for method in WRITES {
            assert_eq!(code(f.call(method, json!({})).await), "write_not_permitted");
        }
    }
    f.bind(Some(Principal::Direct), true);
    for method in WRITES {
        assert_eq!(
            code(f.call(method, json!({})).await),
            "flow_scope_not_admitted"
        );
    }
    f.bind(Some(Principal::Direct), false);
    assert_eq!(
        code(f.handler.handle_request(
            &serde_json::to_vec(&json!({"method":ADD,"params":add()})).unwrap(),
            ROUTE
        )),
        "served_path_required"
    );
    assert_eq!(code(f.call(ADD, add()).await), "operator_declined");
    assert!(f.store().catalog_registries().unwrap().is_empty());
    f.store()
        .catalog_registry_add_test("https://a.test", &["@a".into()], false, "k1", KEY, 0)
        .unwrap();
    assert_eq!(
        code(
            f.call(
                REPIN,
                json!({"url":"https://a.test","roots":[{"root_id":"root-2","public_key":"cd".repeat(32)}]})
            )
            .await
        ),
        "operator_declined"
    );
    assert_eq!(
        code(f.call(REMOVE, json!({"url":"https://a.test"})).await),
        "operator_declined"
    );
    assert_eq!(f.store().catalog_registries().unwrap()[0].roots.len(), 1);
    assert_eq!(f.store().generation().unwrap(), 0);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 3);
}
#[tokio::test(start_paused = true)]
async fn registry_confirmed_lifecycle_and_prompts() {
    let f = Fixture::new(Ok(()));
    result(f.call(ADD, add()).await);
    let summary = f.prompt.calls.lock().unwrap()[0].clone();
    let fingerprint = sha256_hex(format!(r#"[{{"public_key":"{KEY}","root_id":"root-1"}}]"#));
    assert_eq!(
        summary,
        format!("Add registry https://a.test roots SHA256 {fingerprint}")
    );
    assert!(summary.chars().count() <= 200);
    result(
        f.call(
            REPIN,
            json!({"url":"https://a.test","roots":[{"root_id":"root-2","public_key":"cd".repeat(32)}]}),
        )
        .await,
    );
    let registry = &f.store().catalog_registries().unwrap()[0];
    assert_eq!(registry.keys.len(), 2);
    assert_eq!(registry.keys[0].root_active, Some(false));
    assert_eq!(registry.roots[0].root_id, "root-2");
    result(
        f.call(
            REPIN,
            json!({"url":"https://a.test","roots":[
                {"root_id":"root-3","public_key":"ef".repeat(32)},
                {"root_id":"root-2","public_key":"cd".repeat(32)}
            ]}),
        )
        .await,
    );
    let rows = f.store().catalog_registries().unwrap();
    assert_eq!(
        rows[0]
            .roots
            .iter()
            .map(|root| root.root_id.as_str())
            .collect::<Vec<_>>(),
        ["root-2", "root-3"]
    );
    assert_eq!(
        result(f.call(LIST, json!({})).await)["registries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    result(f.call(REMOVE, json!({"url":"https://a.test"})).await);
    assert!(f
        .prompt
        .calls
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .contains("and mappings; roots SHA256"));
    assert!(f.store().catalog_registries().unwrap().is_empty());
    assert_eq!(f.store().generation().unwrap(), 0);
}
#[test]
fn scope_timestamp_whole_second_boundaries() {
    for good in ["2026-01-01T00:00:00Z", "2024-02-29T23:59:59Z"] {
        whole_second(good).unwrap();
    }
    for bad in [
        "2026-01-01T00:00:00.000Z",
        "2026-01-01T00:00:00+00:00",
        "2026-02-29T00:00:00Z",
        "2026-01-01T00:00:00z",
    ] {
        assert!(whole_second(bad).is_err(), "{bad}");
    }
}
#[tokio::test(start_paused = true)]
async fn registry_invalid_inputs_write_nothing() {
    let f = Fixture::new(Ok(()));
    for p in [
        json!({"url":"http://a.test","scopes":["@a"],"roots":[{"root_id":"root-1","public_key":KEY}]}),
        json!({"url":"https://a.test","scopes":["@A"],"roots":[{"root_id":"root-1","public_key":KEY}]}),
        json!({"url":"https://a.test","default":true,"scopes":["@a"],"roots":[{"root_id":"root-1","public_key":KEY}]}),
        json!({"url":"https://a.test","default":true,"roots":[{"root_id":"x".repeat(200),"public_key":KEY}]}),
        json!({"url":"https://a.test","default":true,"roots":[{"root_id":"root-1","public_key":"xx".repeat(32)}]}),
        json!({"url":"https://a.test","scopes":["@a"],"key_id":"k","public_key":KEY}),
    ] {
        assert!(matches!(
            f.call(ADD, p).await,
            HandlerOutcome::Error { .. } | HandlerOutcome::ErrorWithDetail { .. }
        ));
    }
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(f.store().catalog_registries().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn builtin_registry_rejects_operator_roots_before_confirming() {
    let f = Fixture::new(Ok(()));
    let url = crate::catalog_trust::CORTEXKIT_REGISTRY.url;
    let mut params = add();
    params["url"] = json!(url);
    params["scopes"] = json!(["@cortexkit"]);
    assert_eq!(code(f.call(ADD, params).await), "registry_roots_compiled");
    let roots = json!([{"root_id":"root-1","public_key":KEY}]);
    assert_eq!(
        code(f.call(REPIN, json!({"url":url,"roots":roots})).await),
        "registry_roots_compiled"
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(f.store().catalog_registries().unwrap().is_empty());
}
#[tokio::test(start_paused = true)]
async fn read_blob_requires_daemon_consumer_capability() {
    let mut f = Fixture::new(Ok(()));
    let bytes = b"catalog package bytes";
    let digest = BlobStore::new(&f.root).unwrap().publish(bytes).unwrap();
    let request = json!({"sha256":digest,"offset":0,"length":1048576});
    for principal in [None, Some(Principal::Direct), Some(Principal::Unverified)] {
        f.bind(principal, false);
        assert_eq!(
            code(f.call(READ_BLOB, request.clone()).await),
            "catalog_consumer_required"
        );
    }
    f.bind(Some(reserved("consumer")), false);
    for capabilities in [
        json!({"provides":[],"requires":[]}),
        json!({"provides":["ck-catalog-consumer/v1"],"requires":[]}),
        json!({"provides":["ck-catalog-consumer-skill/v10"],"requires":[]}),
        json!({"provides":["ck-catalog-consumer-plugin/v10"],"requires":[]}),
    ] {
        f.handler.participant_discovery = Arc::new(FakeDaemon::new(DaemonSnapshot::new(
            1,
            vec![],
            vec![
                json!({"module_id":"consumer","ready":true,"roles":[],"control_ops":[],"capabilities":capabilities}),
            ],
        )));
        assert_eq!(
            code(f.call(READ_BLOB, request.clone()).await),
            "catalog_consumer_required"
        );
    }
    for capability in crate::catalog_consumer::CAPABILITIES {
        f.handler.participant_discovery = Arc::new(FakeDaemon::new(DaemonSnapshot::new(
            1,
            vec![],
            vec![
                json!({"module_id":"consumer","ready":true,"roles":[],"control_ops":[],"capabilities":{"provides":[capability],"requires":[]}}),
            ],
        )));
        let reply = result(f.call(READ_BLOB, request.clone()).await);
        use base64::Engine;
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(reply["bytes"].as_str().unwrap())
                .unwrap(),
            bytes
        );
        assert_eq!(reply["total"], bytes.len());
    }
    assert_eq!(f.store().generation().unwrap(), 0);
    // The main database must be readable, or this check would pass without
    // looking. The WAL may legitimately not exist; any other read error fails.
    for (name, required) in [("store.db", true), ("store.db-wal", false)] {
        let database = match std::fs::read(f.root.join(name)) {
            Ok(database) => database,
            Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("reading {name} failed: {error}"),
        };
        assert!(
            !database.windows(bytes.len()).any(|window| window == bytes),
            "package bytes in {name}"
        );
    }
}

const GUIDE_PATH: &str = "guides/brief.md";
const GUIDE: &[u8] = b"Read me.\n";

fn member_consumer_for(capability: &str) -> (Fixture, DaemonSnapshot) {
    let mut f = Fixture::new(Ok(()));
    f.bind(Some(reserved("plexus")), false);
    let daemon = DaemonSnapshot::new(
        1,
        vec![
            json!({"module_id":"plexus","enabled":true,"state":"running","live":true,"health":"ok"}),
        ],
        vec![
            json!({"module_id":"plexus","ready":true,"roles":[crate::catalog_agent::tests::consumer_role()],"control_ops":[],
            "capabilities":{"provides":[capability],"requires":[]}}),
        ],
    );
    f.handler.participant_discovery = Arc::new(FakeDaemon::new(daemon.clone()));
    (f, daemon)
}

fn member_consumer() -> Fixture {
    member_consumer_for(crate::catalog_consumer::PLUGIN).0
}

fn member_archive(bytes: &[u8]) -> Vec<u8> {
    use entorhinal_catalog::{archive, jcs, sha256_hex};
    let manifest = jcs::to_string(&json!({
        "schema":"ck-package/v1", "name":"@example/brief", "version":"1.0.0",
        "kind":"skill", "summary":"Short guide", "license":"MIT",
        "source":"https://example.invalid/brief",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":GUIDE_PATH,"sha256":sha256_hex(GUIDE),"bytes":GUIDE.len()}],
        "body":{"entry":GUIDE_PATH,"audience":"user","scripts":[]}
    }))
    .unwrap();
    archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular(GUIDE_PATH, bytes),
    ])
    .unwrap()
}

#[tokio::test]
async fn catalog_member_v1_records_match_published_files() {
    use crate::served_vectors;
    let f = member_consumer();
    let archive = member_archive(GUIDE);
    // Skill publish rules postdate these member samples; only archive validity is needed here.
    let members = entorhinal_catalog::archive::read(&archive).unwrap();
    assert_eq!(members.get(GUIDE_PATH).copied(), Some(GUIDE));
    let digest = BlobStore::new(&f.root).unwrap().publish(&archive).unwrap();
    // Consumers can inspect the archive before any installation is recorded.
    let mut records = Vec::new();
    for (case, params, expected) in [
        (
            "whole_member",
            json!({"archive_sha256":digest,"path":GUIDE_PATH}),
            json!({"result":{"bytes":"UmVhZCBtZS4K","offset":0,"total":9}}),
        ),
        (
            "member_chunk",
            json!({"archive_sha256":digest,"path":GUIDE_PATH,"offset":5,"length":2}),
            json!({"result":{"bytes":"bWU=","offset":5,"total":9}}),
        ),
        (
            "catalog_consumer_required",
            json!({"archive_sha256":digest,"path":GUIDE_PATH}),
            json!({"code":"catalog_consumer_required","detail":null}),
        ),
    ] {
        if case == "catalog_consumer_required" {
            f.bind(Some(Principal::Direct), false);
        }
        let (record, decoded) = member_record(&f, case, params).await;
        for (key, value) in expected.as_object().unwrap() {
            assert_eq!(decoded[key], *value, "{case}: {key}");
        }
        records.push(record);
    }
    // Keep the historical refusal in the published file. The live handler now
    // serves ck.json; the new manifest vectors exercise that behavior instead.
    let legacy = include_str!("../../../test-vectors/catalog-member-v1/records.json")
        .lines()
        .find(|line| line.starts_with("  {\"case\":\"member_not_found\","))
        .unwrap()
        .trim_end_matches(',');
    records.insert(2, legacy.into());
    served_vectors::published_file("catalog-member-v1", "records.json", records);
}

async fn member_record(f: &Fixture, case: &str, params: Value) -> (String, Value) {
    let request = json!({"method":crate::catalog_member::READ_MEMBER,"params":params}).to_string();
    let outcome = f
        .handler
        .handle_served_request(request.as_bytes(), ROUTE)
        .await;
    let (kind, reply) = match outcome {
        HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
        other => ("error", crate::served_vectors::refusal(other).to_string()),
    };
    let decoded = serde_json::from_str(&reply).unwrap();
    let record = format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
        json!(case),
        json!(request),
        json!(kind),
        json!(reply)
    );
    (record, decoded)
}

struct ManifestCheck {
    fixture: Fixture,
    record: Mutex<Option<String>>,
}

#[async_trait]
impl LogTransport for ManifestCheck {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        use base64::Engine;
        assert_eq!(method, "catalog_consumer.check");
        let package = &params["packages"][0];
        let (record, reply) = member_record(
            &self.fixture,
            "manifest_during_check",
            json!({
                "archive_sha256":package["archive_sha256"],"path":"ck.json",
            }),
        )
        .await;
        let reply = reply
            .get("result")
            .unwrap_or_else(|| panic!("expected ck.json, got {reply}"));
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(reply["bytes"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            entorhinal_catalog::sha256_hex(&bytes),
            package["manifest_sha256"]
        );
        assert_eq!(reply["total"], bytes.len());
        assert_eq!(reply["offset"], 0);
        self.record.lock().unwrap().replace(record);
        Ok(br#"{"result":{"ok":true,"card_section":"Manifest verified."}}"#.to_vec())
    }
}

struct ManifestCheckDiscovery(DaemonSnapshot, Arc<ManifestCheck>);

#[async_trait]
impl crate::catalog_consumer::ConsumerDiscovery for ManifestCheckDiscovery {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(
            self.0.catalog.clone(),
        ))
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        assert_eq!(module, "plexus");
        Ok(self.1.clone())
    }
}

#[tokio::test]
async fn catalog_member_manifest_serves_during_first_check_and_refuses_mismatch() {
    use crate::{catalog_consumer, catalog_member::READ_MEMBER, served_vectors::published_file};
    use entorhinal_catalog::{archive, sha256_hex, Kind};
    use entorhinal_core::catalog_agent::{CatalogPin, PreparedPackage, PreparedPlan};
    let (fixture, daemon) = member_consumer_for(catalog_consumer::SKILL);
    let archive = member_archive(GUIDE);
    let manifest = archive::read(&archive).unwrap()["ck.json"];
    let archive_sha256 = BlobStore::new(&fixture.root)
        .unwrap()
        .publish(&archive)
        .unwrap();
    let package = PreparedPackage {
        pin: CatalogPin {
            name: "@example/brief".into(),
            version: "1.0.0".into(),
            kind: Kind::Skill,
            role: None,
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: sha256_hex(manifest),
                    archive_sha256,
                    publisher_fingerprint: "c".repeat(64),
                },
            ),
            root: true,
            range: Some("*".into()),
        },
        trust: "trusted".into(),
        capabilities: vec![],
        has_scripts: false,
        root_certified: false,
    };
    let route = Arc::new(ManifestCheck {
        fixture,
        record: Mutex::new(None),
    });
    let discovery = ManifestCheckDiscovery(daemon, route.clone());
    let params = json!({"archive_sha256":package.pin.source.catalog().unwrap().archive_sha256,"path":"ck.json"});
    let db = rusqlite::Connection::open(route.fixture.root.join("store.db")).unwrap();
    for table in ["catalog_install_pin", "catalog_prepared", "project_pack"] {
        assert_eq!(
            db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    let packages = std::slice::from_ref(&package);
    let consumers = catalog_consumer::discover(&discovery, packages)
        .await
        .unwrap();
    let checks = catalog_consumer::check(&consumers, "first-plan", None, packages)
        .await
        .unwrap();
    published_file(
        "catalog-member-v1",
        "manifest-check.json",
        vec![route.record.lock().unwrap().take().unwrap()],
    );

    db.execute("INSERT INTO catalog_plan(plan_id,agent_id,operation,spec,state,base_pin_digest,created_at_ms)
        VALUES('prepared','test','install','{}','pending','',0)", []).unwrap();
    let mut detail = PreparedPlan {
        packages: vec![package],
        moves: Value::Null,
        connect_ref: None,
        persona_review: None,
        checks,
    };
    db.execute(
        "INSERT INTO catalog_prepared VALUES('prepared',?1)",
        [serde_json::to_string(&detail).unwrap()],
    )
    .unwrap();
    let slice = result(route.fixture.call(READ_MEMBER, json!({"archive_sha256":params["archive_sha256"],"path":"ck.json","offset":1,"length":4})).await);
    use base64::Engine;
    assert_eq!(
        slice["bytes"],
        base64::engine::general_purpose::STANDARD.encode(&manifest[1..5])
    );
    assert_eq!(slice["total"], manifest.len());

    // Keep the archive and its digest valid, but record a different manifest digest.
    let entorhinal_core::catalog_pin_source::PinSource::Catalog(d) =
        &mut detail.packages[0].pin.source
    else {
        unreachable!()
    };
    d.manifest_sha256 = "f".repeat(64);
    db.execute(
        "UPDATE catalog_prepared SET detail=?1 WHERE plan_id='prepared'",
        [serde_json::to_string(&detail).unwrap()],
    )
    .unwrap();
    let (record, reply) = member_record(&route.fixture, "manifest_digest_mismatch", params).await;
    assert_eq!(reply["code"], "blob_corrupt");
    published_file("catalog-member-v1", "manifest-mismatch.json", vec![record]);
    assert_eq!(code(route.fixture.call(READ_MEMBER, json!({"archive_sha256":detail.packages[0].pin.source.catalog().unwrap().archive_sha256,"path":"not-in-inventory"})).await), "member_not_found");
}

#[tokio::test]
async fn catalog_member_rejects_missing_or_corrupted_blobs() {
    use crate::catalog_member::READ_MEMBER;
    let f = member_consumer();
    let blobs = BlobStore::new(&f.root).unwrap();
    let archive = member_archive(GUIDE);
    let digest = entorhinal_catalog::sha256_hex(&archive);
    let args = json!({"archive_sha256":digest,"path":GUIDE_PATH});
    assert_eq!(
        code(f.call(READ_MEMBER, args.clone()).await),
        "blob_not_found"
    );
    assert_eq!(blobs.publish(&archive).unwrap(), digest);
    // Extra zero padding leaves the members valid but changes the archive digest.
    let mut altered_archive = archive;
    altered_archive.extend([0; 512]);
    entorhinal_catalog::archive::read(&altered_archive).unwrap();
    std::fs::write(
        entorhinal_core::catalog_blob::blob_root(&f.root).join(digest),
        altered_archive,
    )
    .unwrap();
    assert_eq!(code(f.call(READ_MEMBER, args).await), "blob_corrupt");

    // The archive digest can match while an individual inventory digest does not.
    let digest = blobs.publish(&member_archive(b"Read us.\n")).unwrap();
    let args = json!({"archive_sha256":digest,"path":GUIDE_PATH});
    assert_eq!(code(f.call(READ_MEMBER, args).await), "blob_corrupt");
}

#[tokio::test]
async fn catalog_member_respects_range_and_tombstones() {
    use crate::{catalog_member::READ_MEMBER, served_vectors::refusal};
    use entorhinal_core::catalog_trust::{CatalogStatus, TrustWrite};
    let f = member_consumer();
    let digest = BlobStore::new(&f.root)
        .unwrap()
        .publish(&member_archive(GUIDE))
        .unwrap();
    for (offset, expected) in [(7, "Lgo="), (9, "")] {
        let args = json!({"archive_sha256":digest,"path":GUIDE_PATH,"offset":offset,"length":5});
        assert_eq!(
            result(f.call(READ_MEMBER, args).await),
            json!({"bytes":expected,"offset":offset,"total":9})
        );
    }
    let args = json!({"archive_sha256":digest,"path":GUIDE_PATH,"offset":10});
    assert_eq!(
        code(f.call(READ_MEMBER, args).await),
        "blob_request_invalid"
    );

    let store = f.store();
    store
        .catalog_registry_add_test("https://a.test", &["@example".into()], false, "k1", KEY, 1)
        .unwrap();
    let when = "2026-01-01T00:00:00Z";
    let canonical = json!({"name":"@example/brief","version":"1.0.0","state":"tombstoned",
        "reason":"test withdrawal","archive_sha256":digest,"published_at":when})
    .to_string();
    store
        .catalog_trust_transaction::<_, entorhinal_core::catalog::CatalogWriteError>(
            "@example",
            |r, _, _| {
                Ok((
                    (),
                    TrustWrite {
                        statuses: vec![CatalogStatus {
                            name: "@example/brief".into(),
                            version: "1.0.0".into(),
                            registry_url: r.url.clone(),
                            sequence: 1,
                            changed_at: when.into(),
                            published_at: when.into(),
                            signer_index: 0,
                            canonical,
                            signature: "fixture".into(),
                            starter_proof: None,
                        }],
                        ..Default::default()
                    },
                ))
            },
        )
        .unwrap();
    let args = json!({"archive_sha256":digest,"path":GUIDE_PATH});
    let refused = refusal(f.call(READ_MEMBER, args).await);
    assert_eq!(refused["code"], "version_tombstoned");
    assert_eq!(refused["detail"]["reason"], "test withdrawal");
}

#[tokio::test(start_paused = true)]
async fn confirmation_exclusion_survives_dropped_catalog_write() {
    let mut f = Fixture::new(Ok(()));
    let entered = Arc::new(tokio::sync::Notify::new());
    let (release, wait) = std::sync::mpsc::channel();
    let wait = Mutex::new(wait);
    let signal = entered.clone();
    f.handler.shared_commit_hook = Some(Arc::new(move || {
        signal.notify_one();
        wait.lock().unwrap().recv().unwrap();
    }));
    let mut request = Box::pin(f.call(ADD, add()));
    tokio::select! {
        _ = entered.notified() => {},
        outcome = &mut request => panic!("write completed before release: {outcome:?}"),
    }
    drop(request);
    let second = ConfirmationGuard::take(&f.handler.confirmation_slot, ROUTE);
    release.send(()).unwrap();
    let _writer = f.handler.writer.lock().await;
    assert!(matches!(second,Err(error) if error.code == "operator_confirmation_busy"));
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert!(f.handler.confirmation_slot.lock().unwrap().is_none());
    assert_eq!(f.store().catalog_registries().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn registry_repin_removes_live_authority_but_preserves_held_status() {
    use entorhinal_catalog::status::{apply_status, Apply, HeldStatus, Pin};
    let vectors: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/status.json"
    ))
    .unwrap();
    let sample = &vectors["records"][0];
    let pin: Pin = serde_json::from_value(sample["record"].clone()).unwrap();
    let f = Fixture::new(Ok(()));
    let store = f.store();
    store
        .catalog_registry_add_test(
            "https://a.test",
            &["@example".into()],
            false,
            "test-registry-1",
            vectors["registry_keys"]["test-registry-1"]["public_key_hex"]
                .as_str()
                .unwrap(),
            0,
        )
        .unwrap();
    let text = sample["canonical"].as_str().unwrap();
    let signature = sample["signature"].as_str().unwrap();
    let keys = || store.catalog_registries().unwrap()[0].status_keys();
    let held = apply_status(None, text, signature, &keys(), &pin)
        .unwrap()
        .held;
    result(
        f.call(
            REPIN,
            json!({"url":"https://a.test","roots":[{"root_id":"root-2","public_key":KEY}]}),
        )
        .await,
    );
    let keys = keys();
    let restored = HeldStatus::restore(text, signature, &keys, held.signer_index()).unwrap();
    assert_eq!(
        apply_status(Some(&restored), text, signature, &keys, &pin)
            .unwrap()
            .result,
        Apply::Duplicate
    );
    assert_eq!(
        apply_status(None, text, signature, &keys, &pin)
            .unwrap_err()
            .code
            .as_str(),
        "key_unknown"
    );
}

#[tokio::test(start_paused = true)]
async fn catalog_registry_sql_is_off_runtime_and_bounded() {
    use crate::catalog_sql::tests::{finish, poll, responsive, started, tracked, HeldSql};
    let f = Fixture::new(Ok(()));
    let held = HeldSql::new(f.store()).await;
    let (request, entered) = tracked(f.call(ADD, add()));
    let mut request = std::pin::pin!(request);
    started(request.as_mut(), &entered).await;
    assert!(poll(request.as_mut()).is_pending());
    responsive(&f.handler).await;
    tokio::time::advance(std::time::Duration::from_millis(60_001)).await;
    let answer = poll(request.as_mut());
    assert!(f.handler.writer.try_lock().is_err());
    assert!(f.handler.confirmation_slot.lock().unwrap().is_some());
    held.finish().await;
    let _writer = finish(f.handler.writer.lock()).await;
    assert!(
        matches!(answer, std::task::Poll::Ready(outcome) if code(outcome.clone()) == "catalog_timeout")
    );
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.store().catalog_registries().unwrap().len(), 1);
}

#[test]
fn catalog_blob_reply_is_bounded_even_when_blocking_pool_is_full() {
    use crate::catalog_member::READ_MEMBER;
    use crate::catalog_sql::tests::{finish, poll, responsive, HeldSql};
    tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).max_blocking_threads(1).build().unwrap().block_on(async {
        let f = member_consumer();
        let blobs = BlobStore::new(&f.root).unwrap();
        let bytes = b"catalog blob deadline";
        let digest = blobs.publish(bytes).unwrap();
        let archive = blobs.publish(&member_archive(GUIDE)).unwrap();
        for (method, args, size) in [
            (READ_BLOB, json!({"sha256":digest,"offset":0,"length":1048576}), bytes.len()),
            (READ_MEMBER, json!({"archive_sha256":archive,"path":GUIDE_PATH}), GUIDE.len()),
        ] {
            let held = HeldSql::new(f.store()).await;
            let mut request = Box::pin(f.call(method, args.clone()));
            assert!(poll(request.as_mut()).is_pending());
            responsive(&f.handler).await;
            tokio::time::advance(std::time::Duration::from_millis(25_001)).await;
            let answer = poll(request.as_mut());
            held.finish().await;
            assert!(matches!(answer, std::task::Poll::Ready(outcome) if code(outcome.clone()) == "catalog_timeout"), "{method}");
            drop(request);
            assert_eq!(result(finish(f.call(method, args)).await)["total"], size);
        }
    });
}
