use super::*;
use crate::catalog_network::{Limits, RegistryClient};
use crate::catalog_trust::{
    tests::{signed, vectors},
    CatalogTrust,
};
use crate::fake_registry::{FakeRegistry, Reply};
use crate::project_pack::{CLEAR, GET, SET};
use entorhinal_catalog::{archive, sha256_hex};
use entorhinal_core::remote_apply::{RemoteEntry, ENVELOPE_VERSION};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

pub(crate) const PACK: &str = "@example/project-memory";
const URL: &str = "https://registry.example.invalid";

pub(crate) fn archive_path(pack: &Value) -> String {
    format!("/v1/archives/{}", pack["archive_sha256"].as_str().unwrap())
}

pub(crate) async fn registry() -> (FakeRegistry, Value) {
    registry_for(false).await
}

async fn registry_for(with_parents: bool) -> (FakeRegistry, Value) {
    let name = PACK;
    let fake = FakeRegistry::start().await;
    fake.serve_vectors();
    let records = vectors("record");
    let statuses = vectors("status");
    let statements = vectors("statements");
    let status_key = &statements["keys"]["registry_status"][0];
    let feed_status = &statuses["records"][0];
    let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,
        "records":[{"feed_seq":1,"record":feed_status["record"],"signature":feed_status["signature"]}]}).to_string();
    for path in [
        "/v1/scopes/example/status",
        "/v1/scopes/example/status?after=1",
    ] {
        fake.serve(path, Reply::bytes(feed.clone()));
    }

    let versions = [
        ("0.8.0", "project", "untrusted", false),
        ("1.0.0", "project", "trusted", false),
        ("2.0.0", "project", "trusted", true),
        ("0.9.0", "agent", "trusted", false),
    ];
    let mut entries = Vec::new();
    let mut expected = Value::Null;
    for (version, role, key, blocked) in versions {
        let publisher = &records["keys"][key];
        let mut manifest = json!({"schema":"ck-package/v1","kind":"memory-profile","name":name,"version":version,
            "summary":"Project memory","license":"MIT","source":"https://example.invalid/memory","files":[],
            "requires":{"capabilities":[],"packages":{}},"body":{"role":role}});
        if with_parents && role == "project" {
            manifest["body"]["extends"] = json!("@cortexkit/memory-parent");
            manifest["requires"]["packages"]["@cortexkit/memory-parent"] = json!(">=1.0.0 <3.0.0");
        }
        let manifest = manifest.to_string();
        let bytes =
            archive::write(&[archive::Member::regular("ck.json", manifest.as_bytes())]).unwrap();
        let pack = json!({"name":name,"version":version,"manifest_sha256":sha256_hex(&manifest),
            "archive_sha256":sha256_hex(&bytes),"publisher_fingerprint":publisher["fingerprint"]});
        let mut record = records["valid"][0]["record"].clone();
        record["name"] = json!(name);
        record["version"] = json!(version);
        record["public_key"] = publisher["public_key_hex"].clone();
        record["manifest_sha256"] = pack["manifest_sha256"].clone();
        record["archive_sha256"] = pack["archive_sha256"].clone();
        record["archive_bytes"] = json!(bytes.len());
        let signed_record = signed(record, publisher);
        let mut status = feed_status["record"].clone();
        status["name"] = json!(name);
        status["version"] = json!(version);
        status["archive_sha256"] = pack["archive_sha256"].clone();
        status["publisher_key"] = pack["publisher_fingerprint"].clone();
        let signer = if blocked {
            status["state"] = json!("tombstoned");
            status["reason"] = json!("fixture withdrawal");
            status["registry_key_id"] = json!("root-1");
            &statuses["registry_keys"]["root-1"]
        } else {
            status_key
        };
        entries.push(json!({"version":version,"record":signed_record["record"],
            "signature":signed_record["signature"],"status":signed(status, signer)}));
        fake.serve(
            &format!("/v1/packages/{}/{version}/ck.json", &name[1..]),
            Reply::bytes(manifest),
        );
        fake.serve(&archive_path(&pack), Reply::bytes(bytes));
        if version == "1.0.0" {
            expected = pack;
        }
    }
    fake.serve(
        &format!("/v1/packages/{}", &name[1..]),
        Reply::bytes(json!({"name":name,"versions":entries}).to_string()),
    );
    (fake, expected)
}

pub(crate) fn connect(handler: &mut ProjectsHandler, registry: &FakeRegistry) {
    let store = handler.with_store(|s| Ok(s.clone())).unwrap();
    store
        .catalog_registry_add_test(
            URL,
            &["@example".into()],
            false,
            "test-registry-1",
            vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                .as_str()
                .unwrap(),
            100,
        )
        .unwrap();
    let url = registry.url.clone();
    handler.catalog_agent.sources = Arc::new(move |store, scope| {
        CatalogTrust::with_client(
            store,
            scope,
            RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE),
        )
    });
}

async fn head(f: &Fixture) {
    let source = f.snapshot();
    seed_agent(&source, HEAD, "Mira", None, false, true);
    drop(source);
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
}

async fn record(f: &Fixture, sample: &str, op: &str, request: Value) -> Value {
    record_on(f, DIRECT, json!({"kind":"direct"}), sample, op, request).await
}

async fn record_on(
    f: &Fixture,
    route: RouteKey,
    principal: Value,
    sample: &str,
    op: &str,
    request: Value,
) -> Value {
    let reply = match f.outcome(route, op, request.clone()).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        outcome => refusal(outcome).to_string(),
    };
    let sample_text = format!(
        "  {{\"op\":{},\"request\":{request},\"principal\":{principal},\"reply\":{reply}}}",
        json!(op)
    );
    published_file("memory-pack-v1", sample, vec![sample_text]);
    serde_json::from_str(&reply).unwrap()
}

fn set(key: &str, version: Option<&str>) -> Value {
    let mut params = json!({"request_key":key,"project_id":"pj-vector-served-project","name":PACK});
    if let Some(version) = version {
        params["version"] = json!(version);
    }
    params
}

fn clear(key: &str) -> Value {
    json!({"request_key":key,"project_id":"pj-vector-served-project"})
}

pub(crate) fn install_fixture_pack(store: &RegistryStore, pack: &Value) {
    use entorhinal_core::catalog_install_target::InstallPin;
    let mut entry = pack.clone();
    entry["kind"] = json!("memory-profile");
    entry["role"] = json!("project");
    entry["installed_by"] = json!("person");
    entry["set_at_ms"] = json!(700);
    let pin: InstallPin = serde_json::from_value(entry).unwrap();
    let mut selection = store.catalog_install_selection().unwrap();
    selection.closure.push(pin.exact_pin());
    selection.closure.sort_by(|a, b| a.name.cmp(&b.name));
    selection.pins.push(pin);
    selection.pins.sort_by(|a, b| a.name.cmp(&b.name));
    crate::catalog_agent::tests::install_target::replace(
        store,
        selection,
        &format!("fixture-install:{}", pack["name"]),
    );
}

#[tokio::test]
async fn project_pack_write_served_samples_and_context() {
    let (registry, pack) = registry().await;
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let mut f = Fixture::with_confirmer("project-pack-served-writes", confirmer.clone()).await;
    head(&f).await;
    connect(&mut f.handler, &registry);
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    f.handler
        .resolve_project_pack(PACK, Some("1.0.0"))
        .await
        .unwrap();
    install_fixture_pack(&store, &pack);
    let cursor = store.generation().unwrap();
    let request = set("set-pack", None);
    // The name-only write replaces set-pack-reply.json in project-pack-v1/served.json.
    let set_reply = json!({"result":f.success(DIRECT,SET,request.clone()).await});
    assert_eq!(set_reply["result"]["pack"], pack);
    assert_eq!(set_reply["result"]["local"], true);
    assert_eq!(set_reply["result"]["noop"], false);
    assert_eq!(f.success(DIRECT, SET, request).await, set_reply["result"]);
    let network_calls = registry.calls.lock().unwrap().len();
    let repeated = f
        .success(DIRECT, SET, set("set-again", Some("1.0.0")))
        .await;
    assert_eq!(repeated["noop"], true);
    assert_eq!(registry.calls.lock().unwrap().len(), network_calls);
    assert_eq!(store.generation().unwrap(), cursor + 1);
    let session = f
        .success(READER, "context.session", json!({"agent_id":HEAD}))
        .await;
    let read = f
        .success(
            READER,
            GET,
            json!({"project_id":"pj-vector-served-project"}),
        )
        .await;
    let mut expected = read.clone();
    expected["pack"]["publisher"] = json!({"scope":"@example"});
    expected["dependencies"] = json!([]);
    assert_eq!(session["project_pack"], expected);
    assert_eq!(read["local"], true);
    assert_eq!(read["pack"], pack);
    assert!(store.verify().unwrap().ok);

    let reused = refusal(f.outcome(DIRECT, CLEAR, clear("set-pack")).await);
    assert_eq!(reused["code"], "request_key_conflict");
    // An explicit clear replaces clear-pack-reply.json in project-pack-v1/served.json.
    let clear_reply = json!({"result":f.success(DIRECT,CLEAR,clear("clear-pack")).await});
    assert_eq!(clear_reply["result"]["state"], "unset");
    assert_eq!(clear_reply["result"]["noop"], false);
    assert_eq!(
        f.success(DIRECT, CLEAR, clear("clear-again")).await["noop"],
        true
    );
    let session = f
        .success(READER, "context.session", json!({"agent_id":HEAD}))
        .await;
    assert_eq!(
        session["project_pack"],
        json!({"project_id":"pj-vector-served-project","state":"unset"})
    );
    assert_eq!(store.generation().unwrap(), cursor + 2);
    assert!(store.verify().unwrap().ok);
    store.rebuild().unwrap();
    assert_eq!(
        store.project_pack("pj-vector-served-project").unwrap(),
        session["project_pack"]
    );
    assert!(store.journal_tail(cursor, 100).unwrap().entries.is_empty());
    assert!(store
        .agent_changes(cursor, None)
        .unwrap()
        .entries
        .is_empty());

    // The locked-version refusal replaces the historical role/key/status
    // failures for other versions; set_pack no longer fetches them.
    for (key, version) in [
        ("bad-role", "0.9.0"),
        ("unknown-key", "0.8.0"),
        ("blocked", "2.0.0"),
    ] {
        assert_eq!(
            refusal(f.outcome(DIRECT, SET, set(key, Some(version))).await)["code"],
            "pin_conflict"
        );
    }
    let unknown = json!({"request_key":"unknown-project","project_id":"absent","name":PACK});
    assert_eq!(
        record(&f, "set-pack-unknown-project.json", SET, unknown).await["code"],
        "project_unknown"
    );
    assert_eq!(
        refusal(f.outcome(CORE, CLEAR, clear("not-direct")).await)["code"],
        "write_not_permitted"
    );
    let summaries = confirmer.summaries.lock().unwrap();
    assert_eq!(summaries.len(), 2, "only the set and clear should prompt");
    assert!(summaries[0].contains("@example/project-memory 1.0.0 for project Served project"));
    assert!(summaries[0].contains("New tasks replace old ones."));
    assert!(summaries[0].contains("Magic Context can't count affected memories right now"));
    assert!(summaries[1].contains("Magic Context can't count affected memories right now."));
    assert!(summaries[0].to_ascii_lowercase().contains("end dates stay"));
    assert!(summaries[0].chars().count() <= entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT);
}

#[path = "project_pack/phone_tests.rs"]
mod phone_tests;
#[path = "project_pack/served_preview_tests.rs"]
mod served_preview_tests;

struct OutsideChange(std::sync::Weak<std::sync::Mutex<Option<entorhinal_core::RegistryStore>>>);

impl OutsideChange {
    fn change(&self) {
        let store = self.0.upgrade().unwrap().lock().unwrap().clone().unwrap();
        store
            .with_principal("test")
            .set_project_pack_for_test(json!({"op":"project_pack.set",
            "project_id":"pj-vector-served-project","set_at_ms":701,"set_by":"other-computer",
            "pack":{"name":"@example/other","version":"1.0.0","manifest_sha256":"1".repeat(64),
                "archive_sha256":"2".repeat(64),"publisher_fingerprint":"3".repeat(64)}}))
            .unwrap();
    }
}

#[async_trait::async_trait]
impl crate::agent_ops::OperatorConfirmer for OutsideChange {
    async fn confirm_operator(
        &self,
        _: &str,
        _: RouteKey,
    ) -> Result<(), crate::agent_ops::OperatorConfirmError> {
        self.change();
        Ok(())
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: RouteKey,
        operation: &str,
    ) -> Result<(), crate::agent_ops::OperatorConfirmError> {
        panic!("setting a project pack must use plain confirmation, got {operation}");
    }
}

#[tokio::test]
async fn project_pack_operator_approval_rejects_outside_change() {
    let (registry, pack) = registry().await;
    let mut f = Fixture::new("project-pack-stale").await;
    connect(&mut f.handler, &registry);
    install_fixture_pack(
        &f.handler.with_store(|store| Ok(store.clone())).unwrap(),
        &pack,
    );
    f.handler.operator_confirmer = Arc::new(OutsideChange(Arc::downgrade(&f.handler.store)));
    let req = set("stale", Some("1.0.0"));
    let outcome = tokio::time::timeout(Duration::from_secs(5), f.outcome(DIRECT, SET, req))
        .await
        .unwrap();
    assert_eq!(refusal(outcome)["code"], "operator_approval_stale");
    let read = f
        .success(
            READER,
            GET,
            json!({"project_id":"pj-vector-served-project"}),
        )
        .await;
    assert_eq!(read["pack"]["name"], "@example/other");
}

pub(crate) fn hold_archive(registry: &FakeRegistry, pack: &Value) -> (Arc<Notify>, Arc<Notify>) {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let path = archive_path(pack);
    let mut replies = registry.replies.lock().unwrap();
    let archive = replies.get_mut(&path).unwrap();
    archive.entered = Some(entered.clone());
    archive.release = Some(release.clone());
    (entered, release)
}

#[tokio::test]
async fn project_pack_remote_record_triggers_archive_fetch() {
    struct OfflineConsumers;

    #[async_trait::async_trait]
    impl crate::catalog_consumer::ConsumerDiscovery for OfflineConsumers {
        async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
            Err(TransportError::Unavailable)
        }

        async fn open(&self, _: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
            Err(TransportError::Unavailable)
        }
    }

    let (registry, pack) = registry().await;
    let mut f = Fixture::new("project-pack-remote-fetch").await;
    head(&f).await;
    connect(&mut f.handler, &registry);
    // Keep the record on the legacy route: cutover requires a consumer catalog.
    f.handler.catalog_agent.consumers = Arc::new(OfflineConsumers);
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    // Keep the next hourly status poll outside the hang guard so it can't
    // supply another wake if the remote commit fails to wake the pack scan.
    let phase = u64::try_from((f.handler.clock)()).unwrap();
    store.catalog_poll_offset(phase).unwrap();
    let (entered, release) = hold_archive(&registry, &pack);
    let mut completions = f.handler.health.catalog.pack_completions();
    f.handler.start_catalog_poll();
    // The first scan must finish before applying the record, so a successful
    // fetch cannot come from startup discovery instead of the commit wake.
    let result = tokio::time::timeout(Duration::from_secs(120), async {
        assert!(completions.recv().await.unwrap().is_empty());
        let entry = RemoteEntry {
            position: 1,
            entry_id: "other-computer-pack".into(),
            author: "01".repeat(16),
            signer: "test".into(),
            key_id: "key".into(),
            envelope_version: ENVELOPE_VERSION,
            kind: "change".into(),
            entry: serde_json::to_vec(
                &json!({"op":"project_pack.set","project_id":"pj-vector-served-project",
                "pack":pack,"set_at_ms":701,"set_by":"direct"}),
            )
            .unwrap(),
        };
        store.apply_remote_entry(&entry, None).unwrap();
        let missing = f
            .success(READER, "context.session", json!({"agent_id":HEAD}))
            .await;
        entered.notified().await;
        release.notify_one();
        // Ignore queued scans that ran before the remote record was applied.
        while completions.recv().await.unwrap().is_empty() {}
        missing
    })
    .await;
    f.handler.stop_catalog_poll().await;
    let missing =
        result.expect("remote apply must wake the archive fetch before the next status poll");
    let local = f
        .success(READER, "context.session", json!({"agent_id":HEAD}))
        .await;
    assert_eq!(missing["project_pack"]["state"], "set");
    assert_eq!(missing["project_pack"]["local"], false);
    let mut pack = pack;
    pack["publisher"] = json!({"scope":"@example"});
    assert_eq!(local["project_pack"]["pack"], pack);
    assert_eq!(local["project_pack"]["local"], true);
    assert_eq!(local["project_pack"]["dependencies"], json!([]));
}
