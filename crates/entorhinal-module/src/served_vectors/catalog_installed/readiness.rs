use super::*;
use entorhinal_core::{
    catalog_agent::{PreparedPackage, PreparedPlan},
    catalog_install_target::{InstallGenerationGraph, InstallSkipReason, SkippedInstallPackage},
    catalog_pin_source::PinSource,
};

const PERSONA: &str = "@cortexkit/persona";

fn store(f: &Fixture) -> RegistryStore {
    f.handler.with_store(|store| Ok(store.clone())).unwrap()
}

pub(super) fn select(store: &RegistryStore, id: &str, closure: Vec<CatalogPin>) {
    replace(
        store,
        InstallSelection {
            pins: closure.iter().filter(|pin| pin.root).map(root).collect(),
            closure,
            ..Default::default()
        },
        id,
    );
}

pub(super) fn stage(
    store: &RegistryStore,
    id: &str,
    consumers: &[&str],
    skip_flow: bool,
) -> String {
    let selection = store.catalog_install_selection().unwrap();
    let skipped: BTreeMap<_, _> = selection
        .closure
        .iter()
        .filter(|pin| skip_flow && pin.name == FLOW)
        .map(|pin| {
            (
                pin.name.clone(),
                SkippedInstallPackage {
                    version: pin.version.clone(),
                    reason: InstallSkipReason::NoConsumer,
                },
            )
        })
        .collect();
    let packages = selection
        .closure
        .iter()
        .filter(|pin| !skipped.contains_key(&pin.name))
        .map(|pin| PreparedPackage {
            pin: pin.clone(),
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        })
        .collect();
    store
        .catalog_ready_install_generation(
            id,
            (
                &selection.digest().unwrap(),
                &selection.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph {
                skipped,
                ..Default::default()
            },
            &PreparedPlan {
                packages,
                checks: vec![],
                moves: Value::Null,
                connect_ref: None,
                persona_review: None,
            },
            consumers.iter().map(|module| (*module).into()).collect(),
            700,
        )
        .unwrap()
        .state
}

async fn record(f: &Fixture, records: &mut Vec<String>, expected: Value) -> Value {
    let (record, reply) = f.record(METHOD, json!({})).await;
    let packages = &reply["result"]["packages"];
    let readiness: Vec<_> = packages
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            json!([
                row["name"],
                row["version"],
                row["here"],
                row["pinned"],
                row["waiting_for"]
            ])
        })
        .collect();
    assert_eq!(json!(readiness), expected);
    for row in packages.as_array().unwrap() {
        assert_eq!(row.get("waiting_for").is_some(), row["here"] == "waiting");
    }
    records.push(before_approval(&record));
    packages.clone()
}

pub(super) async fn record_readiness() {
    let f = Fixture::new("catalog-installed-readiness").await;
    let store = store(&f);
    let flow = pin(FLOW, Kind::Flow, None, true);
    select(&store, "fresh", vec![flow.clone()]);
    let mut records = vec![];
    record(
        &f,
        &mut records,
        json!([[FLOW, "1.0.0", "unknown", true, null]]),
    )
    .await;
    assert_eq!(
        stage(&store, "fresh-ready", &["automations"], false),
        "ready"
    );
    record(
        &f,
        &mut records,
        json!([[FLOW, "1.0.0", "waiting", true, ["automations"]]]),
    )
    .await;
    store
        .catalog_ack_install_generation("fresh-ready", "automations", 701)
        .unwrap();

    // A replacement may be in the lock before preparation produces a ready row.
    let mut new_flow = flow.clone();
    new_flow.version = "2.0.0".into();
    new_flow.range = Some("=2.0.0".into());
    let PinSource::Catalog(digests) = &mut new_flow.source else {
        unreachable!()
    };
    digests.archive_sha256 = "d".repeat(64);
    select(&store, "update", vec![new_flow.clone()]);
    record(
        &f,
        &mut records,
        json!([
            [FLOW, "1.0.0", "active", false, null],
            [FLOW, "2.0.0", "waiting", true, []],
        ]),
    )
    .await;

    assert_eq!(
        stage(&store, "update-ready", &["automations"], false),
        "ready"
    );
    let selection = store.catalog_install_selection().unwrap();
    store
        .with_principal("prefrontal")
        .catalog_report_uses(
            Request::Set {
                owner: "prefrontal".into(),
                package: FLOW.into(),
                incarnation: selection.incarnation(FLOW).into(),
                user: User {
                    kind: UserKind::Project,
                    id: PROJECT.into(),
                },
            },
            "used-in-update",
            "fixture",
            WriteContext {
                membership: Membership::Local(None),
                claim: None,
                incarnation: "local",
            },
            701,
        )
        .unwrap();
    let rows = record(
        &f,
        &mut records,
        json!([
            [FLOW, "1.0.0", "active", false, null],
            [FLOW, "2.0.0", "waiting", true, ["automations"]],
        ]),
    )
    .await;
    assert_eq!(rows[0]["used_by"]["projects"], json!([PROJECT]));
    assert_eq!(rows[0]["used_by"], rows[1]["used_by"]);
    store
        .catalog_ack_install_generation("update-ready", "automations", 702)
        .unwrap();
    let after = f.success(READER, METHOD, json!({})).await;
    assert_eq!(after["packages"].as_array().unwrap().len(), 1);
    assert_eq!(after["packages"][0]["version"], "2.0.0");
    assert_eq!(after["packages"][0]["here"], "active");

    select(
        &store,
        "add-persona",
        vec![new_flow, pin(PERSONA, Kind::Persona, None, true)],
    );
    assert_eq!(
        stage(
            &store,
            "add-persona-ready",
            &["automations", "basal"],
            false
        ),
        "ready"
    );
    record(
        &f,
        &mut records,
        json!([
            [FLOW, "2.0.0", "active", true, null],
            [PERSONA, "1.0.0", "waiting", true, ["automations", "basal"]],
        ]),
    )
    .await;

    record_skips_and_removal(&mut records).await;
    published_file(DIRECTORY, "readiness.json", records);
}

async fn record_skips_and_removal(records: &mut Vec<String>) {
    let f = Fixture::new("catalog-installed-skipped").await;
    let store = store(&f);
    select(
        &store,
        "persona",
        vec![
            pin(FLOW, Kind::Flow, None, false),
            pin(PERSONA, Kind::Persona, None, true),
        ],
    );
    assert_eq!(stage(&store, "persona-ready", &["basal"], true), "ready");
    store
        .catalog_ack_install_generation("persona-ready", "basal", 701)
        .unwrap();
    record(
        &f,
        records,
        json!([
            [FLOW, "1.0.0", "skipped", true, null],
            [PERSONA, "1.0.0", "active", true, null],
        ]),
    )
    .await;

    select(&store, "remove-persona", vec![]);
    assert_eq!(stage(&store, "remove-persona-ready", &[], false), "ready");
    record(
        &f,
        records,
        json!([[PERSONA, "1.0.0", "active", false, null]]),
    )
    .await;
    store
        .catalog_ack_install_generation("remove-persona-ready", "basal", 702)
        .unwrap();
    assert_eq!(
        f.success(READER, METHOD, json!({})).await,
        json!({"packages":[],"auto_updates":{"on":false,"log_position":0}})
    );
}

#[tokio::test]
async fn catalog_installed_archive_collision_prefers_the_locked_identity() {
    let f = Fixture::new("catalog-installed-collision").await;
    let store = store(&f);
    let flow = pin(FLOW, Kind::Flow, None, true);
    select(&store, "original", vec![flow.clone()]);
    assert_eq!(stage(&store, "original-active", &[], false), "active");
    let db = Connection::open(f.dir.join("store.db")).unwrap();
    db.execute(
        "UPDATE catalog_generation SET state='degraded' WHERE generation_id='original-active'",
        [],
    )
    .unwrap();
    let original = f.success(READER, METHOD, json!({})).await;
    assert_eq!(original["packages"][0]["here"], "active");
    let mut changed = flow;
    let PinSource::Catalog(digests) = &mut changed.source else {
        unreachable!()
    };
    digests.archive_sha256 = "d".repeat(64);
    select(&store, "same-version-other-archive", vec![changed]);
    let changed = f.success(READER, METHOD, json!({})).await;
    assert_eq!(changed["packages"].as_array().unwrap().len(), 1);
    assert_eq!(changed["packages"][0]["version"], "1.0.0");
    assert_eq!(changed["packages"][0]["here"], "waiting");
    assert_eq!(changed["packages"][0]["waiting_for"], json!([]));
    assert_eq!(changed["packages"][0]["pinned"], true);
    assert_eq!(
        stage(&store, "collision-ready", &["automations"], false),
        "ready"
    );
    let ready = f.success(READER, METHOD, json!({})).await;
    assert_eq!(ready["packages"].as_array().unwrap().len(), 1);
    assert_eq!(ready["packages"][0]["waiting_for"], json!(["automations"]));
}

#[tokio::test]
async fn catalog_installed_preparing_requires_an_exact_archive_without_a_current_generation() {
    let f = Fixture::new("catalog-installed-preparing").await;
    let store = store(&f);
    let flow = pin(FLOW, Kind::Flow, None, true);
    select(&store, "preparing", vec![flow.clone()]);
    let db = Connection::open(f.dir.join("store.db")).unwrap();
    db.execute(
        "INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins)
         VALUES ('preparing','install','approved',?1,'',700,'{}')",
        [json!([flow]).to_string()],
    ).unwrap();
    let reply = f.success(READER, METHOD, json!({})).await;
    assert_eq!(reply["packages"][0]["here"], "waiting");
    assert_eq!(reply["packages"][0]["waiting_for"], json!([]));

    let mut different = flow;
    let PinSource::Catalog(digests) = &mut different.source else {
        unreachable!()
    };
    digests.archive_sha256 = "d".repeat(64);
    select(&store, "other-archive", vec![different]);
    let reply = f.success(READER, METHOD, json!({})).await;
    assert_eq!(reply["packages"][0]["here"], "unknown");
    assert!(reply["packages"][0].get("waiting_for").is_none());
}

#[tokio::test]
async fn catalog_installed_partial_ack_advances_install_marker() {
    let f = Fixture::new("catalog-installed-ack-marker").await;
    let store = store(&f);
    let before = store.catalog_install_revision().unwrap();
    select(&store, "install", vec![pin(FLOW, Kind::Flow, None, true)]);
    let selection = store.catalog_install_revision().unwrap();
    assert!(selection > before);
    assert_eq!(
        stage(&store, "two-consumers", &["basal", "automations"], false),
        "ready"
    );
    let ready = store.catalog_install_revision().unwrap();
    assert!(ready > selection);
    assert_eq!(
        store
            .catalog_ack_install_generation("two-consumers", "basal", 701)
            .unwrap()
            .state,
        "ready"
    );
    let partial = store.catalog_install_revision().unwrap();
    assert!(
        partial > ready,
        "partial acknowledgement must advance catalog.install"
    );
    assert_eq!(
        f.success(READER, METHOD, json!({})).await["packages"][0]["waiting_for"],
        json!(["automations"])
    );
    store
        .catalog_ack_install_generation("two-consumers", "basal", 701)
        .unwrap();
    assert_eq!(store.catalog_install_revision().unwrap(), partial);
    assert_eq!(
        store
            .catalog_ack_install_generation("two-consumers", "automations", 702)
            .unwrap()
            .state,
        "active"
    );
    let active = store.catalog_install_revision().unwrap();
    assert!(active > partial);
    assert_eq!(stage(&store, "skip-flow", &[], true), "ready");
    assert!(
        store.catalog_install_revision().unwrap() > active,
        "new skip facts must advance catalog.install"
    );
}

pub(super) struct WatchSink {
    pub(super) notices: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    pub(super) cancel: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl crate::watches::WatchTransport for WatchSink {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.notices.send(body).unwrap();
        Ok(())
    }

    async fn ended(&self) {
        self.cancel.notified().await;
    }
}

pub(super) async fn record_watch() {
    let mut f = Fixture::new("catalog-installed-watch").await;
    f.handler.catalog_agent.sources = Arc::new(|_, _| {
        Err(crate::catalog_blob::CatalogError::new(
            "no_registry",
            "the inventory fixture has no registry",
        ))
    });
    let store = store(&f);
    select(
        &store,
        "watch-flow",
        vec![pin(FLOW, Kind::Flow, None, true)],
    );
    f.handler.start_catalog_poll();

    let watch = crate::watches::CATALOG_INSTALLED;
    let manifest = serde_json::to_value(crate::manifest()).unwrap();
    let audiences = manifest["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap();
    for method in [METHOD, watch] {
        let declaration = audiences
            .iter()
            .find(|entry| entry["name"] == method)
            .unwrap();
        assert_eq!(
            declaration["audience"],
            json!(["app", "phone", "simulator"])
        );
    }
    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = WatchSink {
        notices,
        cancel: Default::default(),
    };
    let invalid = json!({"method":watch,"params":{"cursor":null}}).to_string();
    assert_eq!(
        refusal(
            f.handler
                .serve_watch(&sink, invalid.as_bytes(), READER)
                .await
        )["code"],
        "invalid_request"
    );
    let request = json!({"method":watch,"params":{}}).to_string();
    let stream = f.handler.serve_watch(&sink, request.as_bytes(), READER);
    let client = async {
        let mut bytes = vec![received.recv().await.unwrap()];
        assert_eq!(
            stage(&store, "watch-ready", &["automations"], false),
            "ready"
        );
        bytes.push(received.recv().await.unwrap());
        let revision = store.catalog_install_revision().unwrap();
        let selection = store.catalog_install_selection().unwrap();
        f.success(
            CORE,
            crate::catalog_use::SET,
            json!({
                "owner":WRITER_MODULE,"package":FLOW,"incarnation":selection.incarnation(FLOW),
                "user":{"kind":"project","id":PROJECT},"request_key":"use-watched-flow"
            }),
        )
        .await;
        assert_eq!(store.catalog_install_revision().unwrap(), revision);
        bytes.push(received.recv().await.unwrap());
        let reply = f.success(READER, METHOD, json!({})).await;
        assert_eq!(
            reply["packages"][0]["used_by"]["projects"],
            json!([PROJECT])
        );
        sink.cancel.notify_one();
        bytes
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        tokio::join!(stream, client)
    })
    .await;
    f.handler.stop_catalog_poll().await;
    let (outcome, notices) =
        result.expect("catalog.installed_watch must deliver each invalidation");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    let frames = notices
        .into_iter()
        .enumerate()
        .map(|(seq, bytes)| {
            let notice = String::from_utf8(bytes).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&notice).unwrap(),
                json!({
                    "kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}
                })
            );
            format!("{{\"type\":\"StreamData\",\"body\":{notice}}}")
        })
        .collect::<Vec<_>>()
        .join(",");
    published_file(DIRECTORY, "watch.json", vec![format!(
        "  {{\"op\":{watch:?},\"request\":{{}},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":{READER_MODULE:?}}},\"frames\":[{frames}]}}"
    )]);
}
#[tokio::test]
async fn catalog_installed_simulator_reads_cannot_use_review_or_update_settings() {
    use crate::{catalog_auto_updates, catalog_install_target::review_v2, RouteAdmission};
    use subc_protocol::scope::FederatedPeerClass;

    let f = Fixture::new("catalog-installed-simulator").await;
    let sim = (418, 1);
    f.handler.route_admissions().insert(
        sim,
        RouteAdmission::from_bind(
            Some(crate::tests::reserved("callosum")),
            Some(&crate::tests::device_stamp(FederatedPeerClass::Sim)),
        ),
    );
    assert!(f.success(sim, METHOD, json!({})).await["packages"].is_array());

    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = WatchSink {
        notices,
        cancel: Default::default(),
    };
    let request = json!({"method":crate::watches::CATALOG_INSTALLED,"params":{}}).to_string();
    let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            f.handler.serve_watch(&sink, request.as_bytes(), sim),
            async {
                let first: Value = serde_json::from_slice(&received.recv().await.unwrap()).unwrap();
                assert_eq!(first["kind"], "resync");
                sink.cancel.notify_one();
            }
        )
    })
    .await
    .expect("the simulator watch must emit its initial notice");
    assert!(matches!(outcome, HandlerOutcome::Streamed));

    for method in review_v2::METHODS
        .into_iter()
        .chain([catalog_auto_updates::SET])
    {
        assert_eq!(
            refusal(f.outcome(sim, method, json!({})).await)["code"],
            "caller_forbidden",
            "{method}"
        );
    }
}

async fn record_on_prefrontal(f: &Fixture, records: &mut Vec<String>, expected: Value) -> Value {
    let outcome = f.outcome(CORE, METHOD, json!({})).await;
    let reply_text = match outcome {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        outcome => panic!(
            "prefrontal inventory refused fixture setup: {}",
            refusal(outcome)
        ),
    };
    let decoded: Value = serde_json::from_str(&reply_text).unwrap();
    let packages = &decoded["result"]["packages"];
    let readiness: Vec<_> = packages
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            json!([
                row["name"],
                row["version"],
                row["here"],
                row["pinned"],
                row["waiting_for"]
            ])
        })
        .collect();
    assert_eq!(json!(readiness), expected);
    for row in packages.as_array().unwrap() {
        assert_eq!(row.get("waiting_for").is_some(), row["here"] == "waiting");
    }
    // The phone route serves the same plain query; the prefrontal sample
    // only differs in the recording principal.
    let phone = f.success(READER, METHOD, json!({})).await;
    assert_eq!(phone["packages"], *packages);
    records.push(format!(
        "  {{\"op\":{},\"request\":{},\"principal\":{},\"reply\":{reply_text}}}",
        json!(METHOD),
        json!({}),
        json!({"kind":"reserved","moduleId":"prefrontal"}),
    ));
    packages.clone()
}

pub(super) async fn record_prefrontal() {
    let f = Fixture::new("catalog-installed-prefrontal").await;
    let store = store(&f);
    let flow = pin(FLOW, Kind::Flow, None, true);
    let persona = pin(PERSONA, Kind::Persona, None, true);
    select(
        &store,
        "prefrontal-base",
        vec![flow.clone(), persona.clone()],
    );
    assert_eq!(
        stage(
            &store,
            "prefrontal-base-ready",
            &["automations", "basal"],
            false
        ),
        "ready"
    );
    for (consumer, at) in [("automations", 701), ("basal", 702)] {
        store
            .catalog_ack_install_generation("prefrontal-base-ready", consumer, at)
            .unwrap();
    }
    let active = f.success(CORE, METHOD, json!({})).await;
    assert_eq!(
        json!(active["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| json!([row["name"], row["version"], row["here"]]))
            .collect::<Vec<_>>()),
        json!([[FLOW, "1.0.0", "active"], [PERSONA, "1.0.0", "active"],])
    );

    let mut new_flow = flow.clone();
    new_flow.version = "2.0.0".into();
    new_flow.range = Some("=2.0.0".into());
    let PinSource::Catalog(digests) = &mut new_flow.source else {
        unreachable!()
    };
    digests.archive_sha256 = "d".repeat(64);
    select(
        &store,
        "prefrontal-update",
        vec![new_flow.clone(), persona.clone()],
    );
    assert_eq!(
        stage(
            &store,
            "prefrontal-update-ready",
            &["automations", "basal"],
            false
        ),
        "ready"
    );
    let mut records = vec![];
    record_on_prefrontal(
        &f,
        &mut records,
        json!([
            [FLOW, "1.0.0", "active", false, null],
            [FLOW, "2.0.0", "waiting", true, ["automations", "basal"]],
            [PERSONA, "1.0.0", "active", true, null],
        ]),
    )
    .await;
    for (consumer, at) in [("automations", 703), ("basal", 704)] {
        store
            .catalog_ack_install_generation("prefrontal-update-ready", consumer, at)
            .unwrap();
    }
    record_on_prefrontal(
        &f,
        &mut records,
        json!([
            [FLOW, "2.0.0", "active", true, null],
            [PERSONA, "1.0.0", "active", true, null],
        ]),
    )
    .await;
    published_file(DIRECTORY, "prefrontal.json", records);
}
