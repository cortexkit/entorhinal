use super::*;
use crate::catalog_network::{Limits, RegistryClient};
use crate::catalog_trust::{
    tests::{signed, vectors},
    CatalogTrust,
};
use crate::fake_registry::{FakeRegistry, Reply};
use crate::project_pack::{PREVIEW_SEED, SEED, SET_DEFAULT};
use entorhinal_catalog::{archive, sha256_hex};
use std::sync::Arc;

const URL: &str = "https://catalog.cortexkit.io";
const PACK: &str = "@cortexkit/memory-swe";
const DOMAIN: &str = "@cortexkit/domain-software";
const DEFAULTS_PATH: &str = "/v1/registry/defaults";

pub(super) fn defaults_vectors() -> Value {
    serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/defaults/defaults-v2.json"
    ))
    .unwrap()
}

pub(super) fn vector_reply(fake: &FakeRegistry, name: &str) {
    let vectors = defaults_vectors();
    let http = &vectors["cases"][name]["http"];
    fake.serve(
        DEFAULTS_PATH,
        Reply {
            status: http["status"].as_u64().unwrap().try_into().unwrap(),
            headers: http["headers"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(key, value)| (key.clone(), value.as_str().unwrap().to_owned()))
                .collect(),
            ..Reply::bytes(http["body"].as_str().unwrap())
        },
    );
}

pub(super) fn trust_fixture(f: &mut Fixture, fake: &FakeRegistry) -> RegistryStore {
    trust_fixture_handler(&mut f.handler, fake)
}

pub(super) fn trust_fixture_handler(
    handler: &mut ProjectsHandler,
    fake: &FakeRegistry,
) -> RegistryStore {
    let store = handler.with_store(|s| Ok(s.clone())).unwrap();
    if let Some(url) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
        store.catalog_registry_remove(&url).unwrap();
    }
    let defaults = defaults_vectors();
    let roots: Vec<_> = serde_json::from_value(defaults["pinned_roots"].clone()).unwrap();
    store
        .catalog_registry_add(URL, &["@cortexkit".into()], false, &roots, 700)
        .unwrap();
    fake.serve(
        "/v1/registry/keys",
        Reply::bytes(defaults["key_chain"].to_string()),
    );
    let url = fake.url.clone();
    let statements = vectors("statements");
    let root = statements["keys"]["root"]["public_key_hex"]
        .as_str()
        .unwrap()
        .to_owned();
    handler.catalog_agent.sources = Arc::new(move |store, scope| {
        let client = RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE);
        CatalogTrust::with_client(store, scope, client)
            .map(|trust| trust.with_test_root(root.clone()))
    });
    handler.catalog_agent.consumers = crate::catalog_agent::tests::fixture_consumer_for_kind(
        &store,
        crate::catalog_consumer::MEMORY_PROFILE,
    );
    store
}

fn serve_packs(fake: &FakeRegistry) -> Value {
    let template = &defaults_vectors()["cases"]["not_in_pack_default_for"]["pack"]["ck_json"];
    serve_cortexkit_pack(fake, PACK, template)
}

pub(super) fn serve_cortexkit_pack(fake: &FakeRegistry, name: &str, template: &Value) -> Value {
    serve_cortexkit_pack_versions(fake, name, template, ["1.0.0", "2.0.0"])
}

pub(super) fn serve_cortexkit_pack_versions(
    fake: &FakeRegistry,
    name: &str,
    template: &Value,
    [current, revoked]: [&str; 2],
) -> Value {
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let cert = &statements["ck-key-cert/v1"]["cases"][0]["served"];
    fake.serve("/v1/scopes/cortexkit", Reply::bytes(json!({"scope":"cortexkit","keys":[{
        "public_key":publisher["public_key_hex"],"fingerprint":publisher["fingerprint"],
        "valid_from":cert["statement"]["valid_from"],"valid_until":cert["statement"]["valid_until"],
        "revocation":null,"rotation":null,"cert":cert,
    }]}).to_string()));
    let feed = Reply::bytes(
        json!({"schema":"ck-status-feed/v1","scope":"cortexkit","feed_seq":0,"records":[]})
            .to_string(),
    );
    fake.serve("/v1/scopes/cortexkit/status", feed.clone());
    fake.serve("/v1/scopes/cortexkit/status?after=0", feed);
    let keys = vectors("status");
    let mut entries = Vec::new();
    let mut expected = Value::Null;
    for (version, blocked) in [(current, false), (revoked, true)] {
        let mut manifest = template.clone();
        manifest["version"] = json!(version);
        let manifest = manifest.to_string();
        let bytes =
            archive::write(&[archive::Member::regular("ck.json", manifest.as_bytes())]).unwrap();
        let pack = json!({"name":name,"version":version,"manifest_sha256":sha256_hex(&manifest),
            "archive_sha256":sha256_hex(&bytes),"publisher_fingerprint":publisher["fingerprint"]});
        let mut record = vectors("record")["valid"][0]["record"].clone();
        record["name"] = json!(name);
        record["version"] = json!(version);
        record["public_key"] = publisher["public_key_hex"].clone();
        record["manifest_sha256"] = pack["manifest_sha256"].clone();
        record["archive_sha256"] = pack["archive_sha256"].clone();
        record["archive_bytes"] = json!(bytes.len());
        let record = signed(record, publisher);
        let mut status = vectors("status")["records"][0]["record"].clone();
        status["name"] = json!(name);
        status["version"] = json!(version);
        status["archive_sha256"] = pack["archive_sha256"].clone();
        status["publisher_key"] = publisher["fingerprint"].clone();
        let signer = if blocked {
            status["state"] = json!("tombstoned");
            status["reason"] = json!("fixture withdrawal");
            "root-1"
        } else {
            expected = pack.clone();
            "test-registry-2"
        };
        status["registry_key_id"] = json!(signer);
        entries.push(json!({"version":version,"record":record["record"],"signature":record["signature"],"status":signed(status, &keys["registry_keys"][signer])}));
        fake.serve(
            &format!("/v1/packages/{}/{version}/ck.json", &name[1..]),
            Reply::bytes(manifest),
        );
        fake.serve(
            &super::project_pack_tests::archive_path(&pack),
            Reply::bytes(bytes),
        );
    }
    fake.serve(
        &format!("/v1/packages/{}", &name[1..]),
        Reply::bytes(json!({"name":name,"versions":entries}).to_string()),
    );
    expected
}

pub(super) async fn poll(
    f: &Fixture,
    store: &RegistryStore,
) -> Result<(), crate::catalog_network::NetworkError> {
    poll_handler(&f.handler, store).await
}

pub(super) async fn poll_handler(
    handler: &ProjectsHandler,
    store: &RegistryStore,
) -> Result<(), crate::catalog_network::NetworkError> {
    (handler.catalog_agent.sources)(store.clone(), "@cortexkit")
        .unwrap()
        .poll_defaults()
        .await
}

pub(super) async fn domain(f: &Fixture, project: &str, value: &str) {
    f.success(
        CORE,
        "project.set_domain",
        json!({"project_id":project,"domain":value,"request_key":format!("domain-{project}")}),
    )
    .await;
}

pub(super) fn add_project(f: &Fixture, id: &str, name: &str) {
    f.handler
        .seed_project(
            json!({"projectId":id,"name":name,"roots":[],"workspaceId":"served-workspace"}),
            "direct",
        )
        .unwrap();
}

async fn record(f: &Fixture, sample: &str, op: &str, request: Value) -> Value {
    let reply = match f.outcome(DIRECT, op, request.clone()).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        outcome => refusal(outcome).to_string(),
    };
    let sample_text = format!("  {{\"op\":{},\"request\":{request},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}", json!(op));
    published_file("memory-pack-v1", sample, vec![sample_text]);
    serde_json::from_str(&reply).unwrap()
}

#[tokio::test]
async fn catalog_defaults_poll_keeps_held_on_404_and_refuses_rollback() {
    let fake = FakeRegistry::start().await;
    let mut f = Fixture::new("defaults-poll-hold").await;
    let store = trust_fixture(&mut f, &fake);
    vector_reply(&fake, "unset");
    poll(&f, &store).await.unwrap();
    assert!(store.catalog_defaults().unwrap().unwrap().1.is_none());
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    let held = store.catalog_defaults().unwrap().unwrap().1.unwrap();
    assert_eq!(held.seq, 1);
    vector_reply(&fake, "unset");
    poll(&f, &store).await.unwrap();
    assert_eq!(
        store.catalog_defaults().unwrap().unwrap().1.as_ref(),
        Some(&held)
    );
    assert!(fake
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|req| req.starts_with("GET /v1/registry/defaults ")
            && req.contains(&format!("if-none-match: {}", held.etag.as_ref().unwrap()))));
    fake.serve(
        DEFAULTS_PATH,
        Reply {
            status: 304,
            ..Reply::bytes(vec![])
        },
    );
    poll(&f, &store).await.unwrap();
    assert_eq!(
        store.catalog_defaults().unwrap().unwrap().1.as_ref(),
        Some(&held)
    );
    assert!(matches!(
        store.catalog_registry_remove(URL),
        Err(entorhinal_core::catalog::CatalogWriteError::Refused(
            "registry_has_status"
        ))
    ));
    vector_reply(&fake, "clear");
    poll(&f, &store).await.unwrap();
    vector_reply(&fake, "two_domains");
    assert_eq!(poll(&f, &store).await.unwrap_err().code(), "feed_rollback");
    assert_eq!(store.catalog_defaults().unwrap().unwrap().1.unwrap().seq, 2);
}

#[tokio::test]
async fn catalog_defaults_records_a_first_default_without_prompt() {
    let fake = FakeRegistry::start().await;
    let pack = serve_packs(&fake);
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let mut f = Fixture::with_confirmer("defaults-first-pack", confirmer.clone()).await;
    let store = trust_fixture(&mut f, &fake);
    let req = json!({"request_key":"pack-by-default","project_id":"pj-vector-served-project"});
    assert_eq!(
        record(
            &f,
            "set-default-pack-no-domain.json",
            SET_DEFAULT,
            req.clone()
        )
        .await["code"],
        "no_domain"
    );
    domain(&f, "pj-vector-served-project", DOMAIN).await;
    assert_eq!(
        record(
            &f,
            "set-default-pack-no-default.json",
            SET_DEFAULT,
            req.clone()
        )
        .await["code"],
        "no_default_pack"
    );
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    assert_eq!(
        refusal(f.outcome(READER, SET_DEFAULT, req.clone()).await)["code"],
        "write_not_permitted"
    );
    let before = store.generation().unwrap();
    let written = record(&f, "set-default-pack-reply.json", SET_DEFAULT, req.clone()).await;
    assert_eq!(written["result"]["pack"], pack);
    assert_eq!(written["result"]["noop"], false);
    let calls = fake.calls.lock().unwrap().len();
    assert_eq!(f.success(CORE, SET_DEFAULT, req).await, written["result"]);
    assert_eq!(fake.calls.lock().unwrap().len(), calls);
    assert_eq!(store.generation().unwrap(), before + 1);
    let db = Connection::open(f.dir.join("store.db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT set_by FROM project_pack WHERE project_id='pj-vector-served-project'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        SET_DEFAULT
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
    let selection = store.catalog_install_selection().unwrap();
    assert_eq!(selection.pins.len(), 1);
    assert_eq!(selection.pins[0].name, PACK);
    assert_eq!(
        selection.pins[0].installed_by,
        entorhinal_core::catalog_install_target::InstalledBy::Default
    );
    assert_eq!(
        db.query_row(
            "SELECT name,legacy_version FROM project_pack WHERE project_id='pj-vector-served-project'",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        )
        .unwrap(),
        (PACK.into(), None)
    );
    let kind = refusal(
        f.outcome(
            DIRECT,
            crate::catalog_install_target::remove::PREVIEW,
            json!({"package":PACK}),
        )
        .await,
    );
    assert_eq!(kind["code"], "package_in_use");
    assert_eq!(
        kind["detail"]["users"][0]["user"],
        json!({"kind":"kind","id":DOMAIN})
    );
    assert!(store.verify().unwrap().ok);
}

#[tokio::test]
async fn catalog_defaults_requires_root_certificate_to_install() {
    let fake = FakeRegistry::start().await;
    let _pack = serve_packs(&fake);
    let mut f = Fixture::new("defaults-uncertified").await;
    let store = trust_fixture(&mut f, &fake);
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    domain(&f, "pj-vector-served-project", DOMAIN).await;
    let url = fake.url.clone();
    f.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        CatalogTrust::with_client(
            store,
            scope,
            RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE),
        )
    });
    let error = refusal(
        f.outcome(
            CORE,
            SET_DEFAULT,
            json!({"request_key":"uncertified-default","project_id":"pj-vector-served-project"}),
        )
        .await,
    );
    assert_eq!(error["code"], "no_default_pack");
    assert!(store
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
    assert_eq!(
        store.project_pack("pj-vector-served-project").unwrap()["state"],
        "unset"
    );
    assert!(store.verify().unwrap().ok);
}

#[tokio::test]
async fn catalog_defaults_preserves_registry_and_archive_outages() {
    let fake = FakeRegistry::start().await;
    let pack = serve_packs(&fake);
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let mut f = Fixture::with_confirmer("defaults-outage", confirmer.clone()).await;
    let store = trust_fixture(&mut f, &fake);
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    domain(&f, "pj-vector-served-project", DOMAIN).await;
    let request = json!({"request_key":"outage-default","project_id":"pj-vector-served-project"});
    let before = store.generation().unwrap();

    fake.serve(
        &super::project_pack_tests::archive_path(&pack),
        Reply {
            status: 503,
            ..Reply::bytes(json!({"error":{"code":"status_unavailable"}}).to_string())
        },
    );
    assert_eq!(
        refusal(f.outcome(CORE, SET_DEFAULT, request.clone()).await)["code"],
        "status_unavailable"
    );
    drop(fake);
    tokio::task::yield_now().await;
    assert_eq!(
        refusal(f.outcome(CORE, SET_DEFAULT, request).await)["code"],
        "registry_transport"
    );
    assert_eq!(store.generation().unwrap(), before);
    assert_eq!(
        store.project_pack("pj-vector-served-project").unwrap()["state"],
        "unset"
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_defaults_existing_project_keeps_record() {
    let vector: Value = serde_json::from_str(include_str!("../../entorhinal-catalog/tests/vectors/ck-catalog-v1/defaults/existing-project-keeps-record.json")).unwrap();
    let fake = FakeRegistry::start().await;
    let eligible = serve_packs(&fake);
    let mut f = Fixture::new("defaults-keep-existing-pack").await;
    let store = trust_fixture(&mut f, &fake);
    let domain_name = vector["project"]["domain"].as_str().unwrap();
    domain(&f, "pj-vector-served-project", domain_name).await;
    let mut previous = vector["project"]["pack"].clone();
    previous["archive_sha256"] = json!("11".repeat(32));
    previous["manifest_sha256"] = json!("22".repeat(32));
    previous["publisher_fingerprint"] = json!("33".repeat(32));
    store
        .with_principal("direct")
        .set_project_pack_for_test(json!({"op":"project_pack.set",
        "project_id":"pj-vector-served-project","pack":previous,"set_at_ms":700,"set_by":"direct"}))
        .unwrap();
    vector_reply(&fake, vector["defaults_case"].as_str().unwrap());
    poll(&f, &store).await.unwrap();

    // Prove the replacement is eligible using a different project in the same domain.
    add_project(&f, "pj-eligible", "Eligible project");
    domain(&f, "pj-eligible", domain_name).await;
    let recorded = f
        .success(
            CORE,
            SET_DEFAULT,
            json!({"request_key":"eligible-by-default","project_id":"pj-eligible"}),
        )
        .await;
    assert_eq!(recorded["pack"], eligible);
    assert_eq!(recorded["pack"]["name"], vector["expect"]["default"]);
    let before = store.generation().unwrap();
    let request =
        json!({"request_key":"default-on-existing","project_id":"pj-vector-served-project"});
    assert_eq!(
        record(
            &f,
            "set-default-pack-already-set.json",
            SET_DEFAULT,
            request
        )
        .await["code"],
        "pack_already_set"
    );
    let read = store.project_pack("pj-vector-served-project").unwrap();
    assert_eq!(
        read["pack"]["name"],
        vector["expect"]["project_pack"]["name"]
    );
    assert_eq!(
        read["pack"]["version"],
        vector["expect"]["project_pack"]["version"]
    );
    assert_eq!(store.generation().unwrap(), before);
}

#[tokio::test]
async fn catalog_defaults_seed_previews_and_prompts_once_for_shared_writes() {
    let fake = FakeRegistry::start().await;
    let pack = serve_packs(&fake);
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let mut f = Fixture::with_historical_project("defaults-seed-batch", confirmer.clone()).await;
    let store = trust_fixture(&mut f, &fake);
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    for (id, name) in [
        ("also-seed", "Second project"),
        ("skip-me", "No matching default"),
        ("no-domain", "Uncategorized"),
    ] {
        f.seed_historical_project(
            json!({"projectId":id,"name":name,"workspaceId":"served-workspace"}),
        );
    }
    domain(&f, "served-project", DOMAIN).await;
    domain(&f, "also-seed", DOMAIN).await;
    domain(&f, "skip-me", "@example/unmapped").await;
    let before = store.generation().unwrap();
    assert_eq!(
        refusal(f.outcome(CORE, PREVIEW_SEED, json!({})).await)["code"],
        "write_not_permitted"
    );
    let preview = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    assert_eq!(preview["projects"].as_array().unwrap().len(), 3);
    assert_eq!(preview["projects"][0]["pack"], pack);
    assert_eq!(preview["projects"][2]["reason"], "no_default_pack");
    assert_eq!(store.generation().unwrap(), before);
    assert_eq!(
        refusal(f.outcome(CORE, SEED, json!({})).await)["code"],
        "write_not_permitted"
    );
    assert_eq!(
        refusal(
            f.outcome(
                DIRECT,
                SEED,
                json!({"request_key":"stale-seed","plan_digest":"different"})
            )
            .await
        )["code"],
        "operator_approval_stale"
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
    let reply = record(
        &f,
        "seed-packs-reply.json",
        SEED,
        json!({"request_key":"seed-packs","plan_digest":preview["plan_digest"]}),
    )
    .await;
    let rows = reply["result"]["projects"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["set", "set", "skipped"]
    );
    assert_eq!(store.generation().unwrap(), before + 2);
    assert_eq!(store.project_pack("also-seed").unwrap()["pack"], pack);
    assert_eq!(store.project_pack("served-project").unwrap()["pack"], pack);
    assert_eq!(store.project_pack("skip-me").unwrap()["state"], "unset");
    let after = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    f.success(
        DIRECT,
        SEED,
        json!({"request_key":"empty-seed","plan_digest":after["plan_digest"]}),
    )
    .await;
    let summaries = confirmer.summaries.lock().unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].contains("Second project"));
    assert!(summaries[0].contains("Served project"));
    assert!(store.verify().unwrap().ok);
}

#[tokio::test]
async fn registry_review_seed_packs_replays_committed_batch() {
    let fake = FakeRegistry::start().await;
    let pack = serve_packs(&fake);
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let mut f = Fixture::with_confirmer("defaults-seed-retry", confirmer.clone()).await;
    let store = trust_fixture(&mut f, &fake);
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    domain(&f, "pj-vector-served-project", DOMAIN).await;
    let preview = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    let params = json!({"request_key":"seed-retry","plan_digest":preview["plan_digest"]});
    let first = f.success(DIRECT, SEED, params.clone()).await;
    assert_eq!(
        store.project_pack("pj-vector-served-project").unwrap()["pack"],
        pack
    );
    let retry = f.success(DIRECT, SEED, params).await;
    assert_eq!(retry, first);
    assert_eq!(confirmer.summaries.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn registry_review_seed_packs_resumes_after_a_row_commits_before_its_checkpoint() {
    let fake = FakeRegistry::start().await;
    let pack = serve_packs(&fake);
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let mut f = Fixture::with_confirmer("defaults-seed-restart", confirmer.clone()).await;
    let store = trust_fixture(&mut f, &fake);
    vector_reply(&fake, "two_domains");
    poll(&f, &store).await.unwrap();
    add_project(&f, "pj-a-first", "First project");
    add_project(&f, "pj-b-existing", "Project set independently");
    let ids = ["pj-a-first", "pj-b-existing", "pj-vector-served-project"];
    for id in ids {
        domain(&f, id, DOMAIN).await;
    }
    let preview = f.success(DIRECT, PREVIEW_SEED, json!({})).await;
    let digest = preview["plan_digest"].as_str().unwrap();
    let key = "interrupted-seed";
    let ready = ids
        .iter()
        .enumerate()
        .map(|(index, id)| json!([index, store.project_default_target(id).unwrap(), pack]))
        .collect::<Vec<_>>();
    let plan = json!({"rows":preview["projects"], "ready":ready});
    store
        .begin_pack_seed_attempt(key, digest, &plan.to_string())
        .unwrap();

    // The first shared write landed, but the process never recorded progress.
    let entry = sha256_hex(json!([key, digest, ids[0]]).to_string());
    f.success(
        CORE,
        SET_DEFAULT,
        json!({"request_key":format!("pack-seed:{entry}"),"project_id":ids[0]}),
    )
    .await;
    store
        .with_principal("direct")
        .set_project_pack_for_test(json!({"op":"project_pack.set",
        "project_id":ids[1],"pack":pack,"set_at_ms":650,"set_by":"direct"}))
        .unwrap();
    let before = store.generation().unwrap();
    drop(store);
    drop(f.handler.store.lock().unwrap().take());
    let reopened = RegistryStore::open(&f.descriptor).unwrap();
    *f.handler.store.lock().unwrap() = Some(reopened.clone());

    let params = json!({"request_key":key,"plan_digest":digest});
    let report = f.success(DIRECT, SEED, params.clone()).await;
    let rows = report["projects"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["set", "skipped", "set"]
    );
    assert_eq!(rows[1]["reason"], "pack_already_set");
    assert_eq!(reopened.project_pack(ids[1]).unwrap()["pack"], pack);
    assert_eq!(reopened.project_pack(ids[2]).unwrap()["pack"], pack);
    assert_eq!(reopened.generation().unwrap(), before + 1);
    assert_eq!(f.success(DIRECT, SEED, params).await, report);
    assert!(confirmer.summaries.lock().unwrap().is_empty());
}
