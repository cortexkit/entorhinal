use super::project_pack_defaults_tests::{
    add_project, defaults_vectors, domain, poll, serve_cortexkit_pack, trust_fixture, vector_reply,
};
use super::*;
use crate::fake_registry::FakeRegistry;
use crate::project_kind::{GET, LIST, PREVIEW_SEED, SEED};

const SOFTWARE: &str = "@cortexkit/domain-software";
const RESEARCH: &str = "@cortexkit/domain-research";
const DESIGN: &str = "@example/domain-design";
const PACK: &str = "@cortexkit/memory-swe";

async fn sample(f: &Fixture, file: &str, op: &str, params: Value, expected: Value) {
    let (record, reply) = f.record(op, params).await;
    assert_eq!(reply, json!({"result":expected}));
    published_file("project-kinds-v1", file, vec![record]);
}

#[tokio::test]
async fn project_kind_samples() {
    let fake = FakeRegistry::start().await;
    let mut f = Fixture::new("project-kinds").await;
    let store = trust_fixture(&mut f, &fake);
    sample(&f, "empty.json", LIST, json!({}), json!({"kinds":[]})).await;
    let id = json!({"project_id":"pj-vector-served-project"});
    sample(
        &f,
        "show-unset.json",
        GET,
        id.clone(),
        json!({"project_id":"pj-vector-served-project","domain":null}),
    )
    .await;
    assert_eq!(
        refusal(
            f.outcome(READER, GET, json!({"project_id":"unknown"}))
                .await
        )["code"],
        "project_unknown"
    );
    domain(&f, "pj-vector-served-project", SOFTWARE).await;
    sample(
        &f,
        "show-set.json",
        GET,
        id,
        json!({"project_id":"pj-vector-served-project","domain":SOFTWARE}),
    )
    .await;

    let mut manifest =
        defaults_vectors()["cases"]["not_in_pack_default_for"]["pack"]["ck_json"].clone();
    manifest["body"]["serves"] = json!([DESIGN, SOFTWARE]);
    let pack = serve_cortexkit_pack(&fake, PACK, &manifest);
    f.handler
        .resolve_project_pack(PACK, Some("1.0.0"))
        .await
        .unwrap();
    // Verification alone publishes the blobs but does not install a pack.
    assert_eq!(
        f.success(READER, LIST, json!({})).await,
        json!({"kinds":[]})
    );
    let result = f.success(DIRECT, crate::project_pack::SET, json!({
        "project_id":"pj-vector-served-project","name":PACK,"version":"1.0.0","request_key":"kinds-set-pack"
    })).await;
    assert_eq!(result["pack"], pack);
    let calls = fake.calls.lock().unwrap().len();
    sample(
        &f,
        "installed-only.json",
        LIST,
        json!({}),
        json!({"kinds":[
            {"domain":SOFTWARE,"sources":["installed"]},
            {"domain":DESIGN,"sources":["installed"]}
        ]}),
    )
    .await;
    assert_eq!(fake.calls.lock().unwrap().len(), calls);

    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    let research = json!({"domain":RESEARCH,"default_pack":{"name":"@cortexkit/memory-research"},"sources":["defaults"]});
    sample(
        &f,
        "both.json",
        LIST,
        json!({}),
        json!({"kinds":[
            research,
            {"domain":SOFTWARE,"default_pack":{"name":PACK},"sources":["defaults","installed"]},
            {"domain":DESIGN,"sources":["installed"]}
        ]}),
    )
    .await;
    f.success(
        DIRECT,
        crate::project_pack::CLEAR,
        json!({"project_id":"pj-vector-served-project","request_key":"kinds-clear-pack"}),
    )
    .await;
    sample(
        &f,
        "defaults-only.json",
        LIST,
        json!({}),
        json!({"kinds":[
            research,
            {"domain":SOFTWARE,"default_pack":{"name":PACK},"sources":["defaults"]}
        ]}),
    )
    .await;
}

#[tokio::test]
async fn project_kind_samples_with_display_text() {
    let f = Fixture::new("project-kinds-display-text").await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    if let Some(url) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
        store.catalog_registry_remove(&url).unwrap();
    }
    let vector: Value = serde_json::from_str(include_str!(
        "../../../entorhinal-catalog/tests/vectors/ck-catalog-v1/defaults/display-text.json"
    ))
    .unwrap();
    let genesis = &vector["key_chain"]["keys"][0];
    let key = &genesis["statement"];
    let url = key["registry"].as_str().unwrap();
    store
        .catalog_registry_add(
            url,
            &["@cortexkit".into()],
            false,
            key["key_id"].as_str().unwrap(),
            key["public_key"].as_str().unwrap(),
            700,
        )
        .unwrap();
    let registry = store
        .catalog_registries()
        .unwrap()
        .into_iter()
        .find(|row| row.url == url)
        .unwrap();
    let accepted = &vector["cases"]["with_titles"];
    let http = &accepted["http"];
    store
        .accept_catalog_defaults(&registry, http["body"].as_str().unwrap(), None, genesis)
        .unwrap();
    let (_, held) = store.catalog_defaults().unwrap().unwrap();
    assert_eq!(
        held.unwrap().canonical,
        accepted["canonical"].as_str().unwrap()
    );

    sample(
        &f,
        "with-display-text.json",
        LIST,
        json!({}),
        json!({"kinds":[
            {"domain":RESEARCH,"default_pack":{"name":"@cortexkit/memory-research"},"sources":["defaults"]},
            {"domain":SOFTWARE,"default_pack":{"name":PACK},"sources":["defaults"],
                "title":"Software engineering","summary":"Project memory for software work."}
        ]}),
    )
    .await;
}

struct SetDuringApproval {
    approve: Approve,
    store: std::sync::Mutex<Option<RegistryStore>>,
}

#[tokio::test]
async fn project_kind_pin_requires_a_digest_verified_manifest() {
    use entorhinal_catalog::Kind;
    use entorhinal_core::catalog_agent::{CatalogPin, PinWriteRequest};

    let fake = FakeRegistry::start().await;
    let mut f = Fixture::new("project-kind-pin").await;
    let snapshot = f.snapshot();
    seed_agent(&snapshot, HEAD, "Mira", None, false, true);
    drop(snapshot);
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    let store = trust_fixture(&mut f, &fake);
    let mut manifest =
        defaults_vectors()["cases"]["not_in_pack_default_for"]["pack"]["ck_json"].clone();
    manifest["body"]["serves"] = json!([DESIGN]);
    serve_cortexkit_pack(&fake, PACK, &manifest);
    let pack = f
        .handler
        .resolve_project_pack(PACK, Some("1.0.0"))
        .await
        .unwrap();
    let path =
        entorhinal_core::catalog_blob::blob_root(store.store_folder()).join(&pack.manifest_sha256);
    store
        .with_principal("reserved:prefrontal")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: HEAD.into(),
                request_key: None,
                pins: vec![CatalogPin {
                    name: pack.name,
                    version: pack.version,
                    kind: Kind::MemoryProfile,
                    role: None,
                    manifest_sha256: pack.manifest_sha256,
                    archive_sha256: pack.archive_sha256,
                    publisher_fingerprint: pack.publisher_fingerprint,
                    root: false,
                    range: None,
                }],
            },
            700,
        )
        .unwrap();
    assert_eq!(
        f.success(READER, LIST, json!({})).await,
        json!({"kinds":[{"domain":DESIGN,"sources":["installed"]}]})
    );
    manifest["body"]["serves"] = json!([RESEARCH]);
    std::fs::write(path, manifest.to_string()).unwrap();
    assert_eq!(
        f.success(READER, LIST, json!({})).await,
        json!({"kinds":[]})
    );
}

#[async_trait::async_trait]
impl crate::agent_ops::OperatorConfirmer for SetDuringApproval {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), crate::agent_ops::OperatorConfirmError> {
        if let Some(store) = self.store.lock().unwrap().take() {
            store
                .with_principal("reserved:prefrontal")
                .set_project_domain_at(
                    entorhinal_core::SetProjectDomainRequest {
                        project_id: "pj-vector-racing-project".into(),
                        domain: Some(RESEARCH.into()),
                        request_key: "racing-write".into(),
                    },
                    700,
                )
                .unwrap();
        }
        self.approve.confirm_operator(summary, route).await
    }
}

#[tokio::test]
async fn project_kind_seed_prompts_once_writes_each_row_and_replays() {
    let confirmer = Arc::new(SetDuringApproval {
        approve: Approve {
            summaries: Default::default(),
        },
        store: Default::default(),
    });
    let f = Fixture::empty("project-kind-seed", confirmer.clone());
    add_project(&f, "pj-vector-served-project", "Served project");
    add_project(&f, "pj-vector-another-project", "Another project");
    add_project(&f, "pj-vector-racing-project", "Racing project");
    add_project(&f, "pj-vector-already-set", "Already set");
    f.settle_startup_jobs().await;
    domain(&f, "pj-vector-already-set", DESIGN).await;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let before = store.generation().unwrap();
    *confirmer.store.lock().unwrap() = Some(store.clone());

    assert_eq!(
        refusal(f.outcome(READER, PREVIEW_SEED, json!({})).await)["code"],
        "write_not_permitted"
    );
    let preview = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    assert_eq!(
        preview["projects"],
        json!([
            {"project_id":"pj-vector-another-project","project_name":"Another project"},
            {"project_id":"pj-vector-racing-project","project_name":"Racing project"},
            {"project_id":"pj-vector-served-project","project_name":"Served project"},
        ])
    );
    let params =
        json!({"request_key":"seed-kinds","domain":SOFTWARE,"plan_digest":preview["plan_digest"]});
    assert_eq!(
        refusal(f.outcome(CORE, SEED, params.clone()).await)["code"],
        "write_not_permitted"
    );
    let reply = f.success(DIRECT, SEED, params.clone()).await;
    assert_eq!(
        reply["projects"],
        json!([
            {"project_id":"pj-vector-another-project","project_name":"Another project","status":"set"},
            {"project_id":"pj-vector-racing-project","project_name":"Racing project","status":"skipped","reason":"domain_already_set"},
            {"project_id":"pj-vector-served-project","project_name":"Served project","status":"set"},
        ])
    );
    let after = store.generation().unwrap();
    assert_eq!(after, before + 3);
    assert_eq!(
        store
            .project_domain("pj-vector-racing-project")
            .unwrap()
            .as_deref(),
        Some(RESEARCH)
    );
    assert_eq!(
        store
            .project_domain("pj-vector-already-set")
            .unwrap()
            .as_deref(),
        Some(DESIGN)
    );
    let journal = store.journal_tail(before, 20).unwrap();
    let entries: Vec<_> = journal
        .entries
        .iter()
        .filter(|row| row.principal.as_deref() == Some("direct"))
        .map(|row| {
            assert_eq!(row.op, "project.set_domain");
            let payload: Value = serde_json::from_str(&row.payload_json).unwrap();
            assert_eq!(payload["domain"], SOFTWARE);
            assert_eq!(payload["request_key"], row.request_key.as_deref().unwrap());
            payload["project_id"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(
        entries,
        ["pj-vector-another-project", "pj-vector-served-project"]
    );
    assert!(store.verify().unwrap().ok);
    assert_eq!(f.success(DIRECT, SEED, params).await, reply);
    let empty = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    assert_eq!(empty["projects"], json!([]));
    let no_change = f.success(DIRECT, SEED, json!({"request_key":"empty-seed","domain":SOFTWARE,"plan_digest":empty["plan_digest"]})).await;
    assert_eq!(no_change["projects"], json!([]));
    assert_eq!(store.generation().unwrap(), after);
    let prompts = confirmer.approve.summaries.lock().unwrap();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("Software (@cortexkit/domain-software)"));
    assert!(prompts[0].contains("Another project"));
    assert!(prompts[0].chars().count() <= 200);
}

#[tokio::test]
async fn project_kind_seed_refuses_stale_plan_and_invalid_domain_before_prompting() {
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let f = Fixture::with_confirmer("project-kind-stale", confirmer.clone()).await;
    let preview = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    let mut params = json!({"request_key":"stale-kinds","domain":"@EXAMPLE/uppercase","plan_digest":preview["plan_digest"]});
    assert_eq!(
        refusal(f.outcome(DIRECT, SEED, params.clone()).await)["code"],
        "invalid_domain"
    );
    params["domain"] = json!(SOFTWARE);
    add_project(&f, "pj-vector-new", "New since preview");
    assert_eq!(
        refusal(f.outcome(DIRECT, SEED, params).await)["code"],
        "operator_approval_stale"
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
}
