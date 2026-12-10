//! Automation-pack samples use verified script-flow bytes and the real served
//! generation, context and held-watch handlers. All identities and clocks are fixed.
use super::*;
use crate::catalog_trust::tests::{signed, vectors};
use crate::HandlerError;
use entorhinal_core::catalog_agent::{CatalogPin, PreparedPackage, PreparedPlan};
use entorhinal_core::catalog_install_target::InstallGenerationGraph;

async fn record(
    f: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    method: &str,
    params: Value,
    route: RouteKey,
) -> Value {
    let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let (outcome, bytes) = match f.handler.handle_served_request(&request, route).await {
        HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
        other => ("error", refusal(other).to_string()),
    };
    records.push(format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
        json!(case),
        json!(String::from_utf8(request).unwrap()),
        json!(outcome),
        json!(bytes)
    ));
    serde_json::from_str(&bytes).unwrap()
}

struct Watch {
    sender: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    cancel: tokio::sync::watch::Sender<bool>,
}
#[async_trait::async_trait]
impl crate::watches::WatchTransport for Watch {
    async fn emit(&self, bytes: Vec<u8>) -> Result<(), HandlerError> {
        self.sender.send(bytes).unwrap();
        Ok(())
    }
    async fn ended(&self) {
        let _ = self.cancel.subscribe().wait_for(|done| *done).await;
    }
}

fn watch_record(records: &mut Vec<String>, case: &str, params: Value, bytes: Vec<u8>) {
    let request = json!({"method":"catalog.status_watch","params":params}).to_string();
    records.push(format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":\"notice\",\"reply_bytes\":{}}}",
        json!(case),
        json!(request),
        json!(String::from_utf8(bytes).unwrap())
    ));
}

#[tokio::test]
async fn catalog_packs_v1_records_match_published_files() {
    use crate::catalog_network::{Limits, RegistryClient};
    use crate::fake_registry::{FakeRegistry, Reply};
    const NAME: &str = "@example/hello-flow";
    const GENERATION: &str = "fleet-flow";
    let f = Fixture::new("catalog-pack-vectors").await;
    let source = f.snapshot();
    seed_agent(
        &source,
        ASSISTANT,
        "Automation assistant",
        None,
        false,
        false,
    );
    drop(source);
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    let registry = FakeRegistry::start().await;
    registry.serve_vectors();
    store
        .catalog_registry_add(
            "https://registry.example.invalid",
            &["@example".into()],
            false,
            "test-registry-1",
            vectors("statements")["keys"]["registry_status"][0]["public_key_hex"]
                .as_str()
                .unwrap(),
            1,
        )
        .unwrap();
    let mut trust = crate::catalog_trust::CatalogTrust::with_client(
        store.clone(),
        "@example",
        RegistryClient::loopback(
            &registry.url,
            std::slice::from_ref(&registry.url),
            Limits::MODULE,
        ),
    )
    .unwrap();
    trust.clock = || 100;
    let verified = trust.verify_version(NAME, "1.0.0").await.unwrap();
    assert_eq!(verified.manifest.kind, entorhinal_catalog::Kind::Flow);
    assert!(verified.manifest.body.get("script").is_some());
    assert!(verified.manifest.body.get("module").is_none());
    let signed_record = vectors("record")["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["record"]["name"] == NAME)
        .unwrap()
        .clone();
    assert_eq!(
        serde_json::to_value(&verified.record).unwrap(),
        signed_record["record"]
    );
    published_file(
        "catalog-packs-v1",
        "flow-record.json",
        vec![format!(
            "  {}",
            json!({"record":verified.record,"signature":signed_record["signature"]})
        )],
    );
    let pin = CatalogPin {
        name: NAME.into(),
        version: "1.0.0".into(),
        kind: entorhinal_catalog::Kind::Flow,
        role: None,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: verified.record.manifest_sha256.clone(),
                archive_sha256: verified.record.archive_sha256.clone(),
                publisher_fingerprint: entorhinal_catalog::record::record_fingerprint(
                    &verified.record,
                )
                .unwrap(),
            },
        ),
        root: true,
        range: Some("^1.0.0".into()),
    };
    crate::catalog_agent::tests::install_target::replace_pins(
        &store,
        vec![pin],
        "flow-status-selection",
    );
    let selection = store.catalog_install_selection().unwrap();
    let order = (
        &selection.digest().unwrap()[..],
        &selection.incarnation_digest()[..],
        None,
    );
    store
        .catalog_ready_install_generation(
            GENERATION,
            order,
            InstallGenerationGraph {
                dependency_of: Default::default(),
                requires: Default::default(),
            },
            &PreparedPlan {
                packages: selection
                    .closure
                    .iter()
                    .map(|pin| PreparedPackage {
                        pin: pin.clone(),
                        trust: "first_contact".into(),
                        capabilities: verified.manifest.requires.capabilities.clone(),
                        has_scripts: true,
                        root_certified: false,
                    })
                    .collect(),
                moves: json!({}),
                connect_ref: None,
                checks: vec![],
            },
            ["basal".into()].into(),
            300,
        )
        .unwrap();
    assert_eq!(
        store
            .catalog_ack_install_generation(GENERATION, "basal", 700)
            .unwrap()
            .state,
        "active"
    );
    let db = Connection::open(store.store_folder().join("store.db")).unwrap();
    db.execute("INSERT INTO catalog_use(package,user_kind,user_id,owner,detach,incarnation) VALUES(?1,'agent',?2,'basal','auto',?3)", params![NAME,ASSISTANT,selection.incarnation(NAME)]).unwrap();
    store
        .catalog_sync_fast_lane(&selection.closure, 100)
        .unwrap();
    assert!(store.catalog_install_generations().unwrap()[0]
        .0
        .pinned_status
        .is_empty());
    let mut context = Vec::new();
    let fresh_context = record(
        &f,
        &mut context,
        "fresh-flow-context",
        "context.session",
        json!({"agent_id":ASSISTANT}),
        READER,
    )
    .await;
    assert_eq!(fresh_context["result"]["pins"][0]["kind"], "flow");
    assert!(fresh_context["result"]["pins"][0]["status"]
        .get("stale_since_ms")
        .is_none());
    f.handler
        .watches
        .observe_catalog(store.catalog_served_statuses().unwrap());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let sink = Watch {
        sender,
        cancel: tokio::sync::watch::channel(false).0,
    };
    let body = json!({"method":"catalog.status_watch","params":{}})
        .to_string()
        .into_bytes();
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    let opening = tokio::select! { biased; _ = &mut watch => panic!("watch ended"), bytes = receiver.recv() => bytes.unwrap() };
    let mut watches = Vec::new();
    watch_record(&mut watches, "opening-resync", json!({}), opening);
    store.catalog_advance_freshness(900_100).unwrap();
    f.handler
        .watches
        .observe_catalog(store.catalog_served_statuses().unwrap());
    let changed = tokio::select! { biased; _ = &mut watch => panic!("watch ended"), bytes = receiver.recv() => bytes.unwrap() };
    watch_record(&mut watches, "stale-pin-changes", json!({}), changed);
    assert_eq!(
        store.catalog_install_generations().unwrap()[0]
            .0
            .pinned_status[0]["stale_since_ms"],
        900_100
    );
    let stale_context = record(
        &f,
        &mut context,
        "stale-flow-context",
        "context.session",
        json!({"agent_id":ASSISTANT}),
        READER,
    )
    .await;
    assert_eq!(
        stale_context["result"]["pins"][0]["status"]["stale_since_ms"],
        900_100
    );
    // A foreign token gets a resync, while the first watch stays open for
    // the clearing and revocation notices that follow.
    let (foreign_sender, mut foreign_receiver) = tokio::sync::mpsc::unbounded_channel();
    let foreign_sink = Watch {
        sender: foreign_sender,
        cancel: tokio::sync::watch::channel(false).0,
    };
    let params = json!({"token":"foreign:2"});
    let body = json!({"method":"catalog.status_watch","params":params})
        .to_string()
        .into_bytes();
    let foreign = f.handler.serve_watch(&foreign_sink, &body, READER);
    tokio::pin!(foreign);
    let bytes = tokio::select! { biased; _ = &mut foreign => panic!("watch ended"), bytes = foreign_receiver.recv() => bytes.unwrap() };
    watch_record(&mut watches, "foreign-token-resync", params, bytes);
    foreign_sink.cancel.send_replace(true);
    assert!(matches!(foreign.await, HandlerOutcome::Streamed));
    // A complete feed with no new records confirms the held status, which
    // clears the stale marker; the open watch reports that as a change.
    registry.serve(
        "/v1/scopes/example/status",
        Reply::bytes(
            json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":1,"records":[]})
                .to_string(),
        ),
    );
    trust.clock = || 950_000;
    trust.apply_scope_feed().await.unwrap();
    f.handler
        .watches
        .observe_catalog(store.catalog_served_statuses().unwrap());
    let cleared = tokio::select! { biased; _ = &mut watch => panic!("watch ended"), bytes = receiver.recv() => bytes.unwrap() };
    watch_record(&mut watches, "stale-cleared-changes", json!({}), cleared);
    let mut status = vectors("status")["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["record"]["name"] == NAME)
        .unwrap()["record"]
        .clone();
    status["state"] = json!("revoked");
    status["sequence"] = json!(2);
    status["reason"] = json!("publisher security notice");
    status["compromise_from"] = status["published_at"].clone();
    let doc = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    let feed = json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":2,"records":[{"feed_seq":2,"record":doc["record"],"signature":doc["signature"]}]});
    registry.serve("/v1/scopes/example/status", Reply::bytes(feed.to_string()));
    trust.clock = || 1_000_000;
    trust.apply_scope_feed().await.unwrap();
    f.handler
        .watches
        .observe_catalog(store.catalog_served_statuses().unwrap());
    let revocation = tokio::select! { biased; _ = &mut watch => panic!("watch ended"), bytes = receiver.recv() => bytes.unwrap() };
    watch_record(&mut watches, "revoked-pin-changes", json!({}), revocation);
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
    let (active, _) = store.catalog_install_generations().unwrap().remove(0);
    assert_eq!(active.state, "degraded");
    assert_eq!(active.error.unwrap()["code"], "pinned_revoked");
    // The fresh/stale legacy flow context is replaced by the fleet flow samples.
    published_file("context-v1", "flow-status.json", context);
    published_file("catalog-packs-v1", "status-watch.json", watches);
    let folder =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/catalog-packs-v1");
    let sums = [
        "context.json",
        "flow-record.json",
        "generations.json",
        "status-watch.json",
    ]
    .map(|name| {
        format!(
            "{}  {name}\n",
            entorhinal_catalog::sha256_hex(std::fs::read(folder.join(name)).unwrap())
        )
    })
    .concat();
    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1") {
        std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}
