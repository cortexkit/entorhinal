use super::*;
use std::collections::BTreeMap;

const CHILD: &str = "@cortexkit/persona-child";
const PARENT: &str = "@cortexkit/persona-parent";
const GRANDPARENT: &str = "@cortexkit/persona-grandparent";
const MIDDLE: &str = "@cortexkit/persona-middle";
const THREE: &str = "@cortexkit/persona-three";
const DEPENDENCY: &str = "@cortexkit/persona-dependency";
const INHERITED: &str = "@cortexkit/persona-inherited";
const UNRELATED: &str = "@cortexkit/persona-unrelated";
const MIXED_PARENT: &str = "@cortexkit/persona-mixed-parent";
const MIXED_CHILD: &str = "@cortexkit/persona-mixed-child";
const FLOW_SUMMARY: &str = "Test-vector flow; only its id and version are exercised";

struct Consumers {
    flows: Arc<FakeConsumer>,
    personas: Arc<FakeConsumer>,
}

#[async_trait]
impl ConsumerDiscovery for Consumers {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(DaemonSnapshot::new(1, vec![], vec![
            json!({"module_id":"basal","display_name":"Automations","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::FLOW],"requires":[]}}),
            json!({"module_id":"zeta","display_name":"Agent Coordination","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::PERSONA],"requires":[]}}),
        ]).catalog))
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        Ok(match module {
            "basal" => Arc::new(FlowChecks(self.flows.clone())),
            "zeta" => self.personas.clone(),
            _ => panic!("unexpected module {module}"),
        })
    }
}

struct FlowChecks(Arc<FakeConsumer>);

#[async_trait]
impl LogTransport for FlowChecks {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        let bytes = self.0.call(method, params.clone()).await?;
        let packages = params["packages"].as_array().unwrap();
        if method != "catalog_consumer.check" {
            assert!(packages.iter().all(|pkg| pkg.get("status").is_none()));
            return Ok(bytes);
        }
        let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
        let result = reply["result"].as_object_mut().unwrap();
        // Automations refusals feed through verbatim so the review surfaces the
        // existing consumer-refusal path.
        if result.get("ok") != Some(&json!(true)) {
            return Ok(bytes);
        }
        let mut added = BTreeSet::new();
        let mut present = BTreeSet::new();
        for pkg in packages {
            assert_eq!(pkg["kind"], "flow");
            let name = pkg["name"].as_str().unwrap();
            if let Some(status) = pkg.get("status") {
                assert_eq!(status, "present");
                assert!(params["connect_ref"].is_string());
                present.insert(name);
            } else {
                added.insert(name);
            }
        }
        // The whole-generation check needs consent text even for present-only
        // reviews: it checks every applicable package as added, so an empty
        // card_section from the present-only answer would fail validation.
        // Only feed the two-flow answer verbatim when it carries consent text.
        if present.is_empty()
            && added == BTreeSet::from([PERSONA_MAIN, PERSONA_SAY])
            && result
                .get("card_section")
                .and_then(Value::as_str)
                .is_some_and(|text| !text.trim().is_empty())
        {
            return Ok(bytes); // Serve the recorded two-flow answer verbatim.
        }
        // The v1.1 mixed and present-only answers feed verbatim: the mixed reply
        // carries only the added flow's consent text and facts, and the
        // present-only reply carries empty consent text and facts.
        if added == BTreeSet::from([PERSONA_NOTES])
            && present == BTreeSet::from([PERSONA_MAIN, PERSONA_SAY])
        {
            return Ok(bytes); // Serve the recorded persona-mixed answer verbatim.
        }
        if added.is_empty() && present == BTreeSet::from([PERSONA_MAIN, PERSONA_SAY]) {
            return Ok(bytes); // Serve the recorded all-present answer verbatim.
        }
        if let Some(flows) = result.get_mut("flows").and_then(Value::as_array_mut) {
            flows.retain(|flow| {
                let name = flow["name"].as_str().unwrap();
                added.contains(name) || present.contains(name)
            });
        }
        if let Some(facts) = result.get_mut("card_facts").and_then(Value::as_object_mut) {
            facts.retain(|name, _| added.contains(name.as_str()));
            if facts.is_empty() {
                result.remove("card_facts");
            }
        }
        if added.is_empty() {
            result.remove("card_section");
        } else {
            result.insert(
                "card_section".into(),
                json!(format!(
                    "Install flow {}",
                    added.into_iter().collect::<Vec<_>>().join(", ")
                )),
            );
        }
        for name in present {
            assert!(!result
                .get("card_section")
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains(name)));
            assert!(result
                .get("card_facts")
                .and_then(|facts| facts.get(name))
                .is_none());
        }
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

fn serve_persona(
    registry: &FakeRegistry,
    name: &str,
    summary: &str,
    extends: Option<&str>,
    flows: &[(&str, &str)],
    extra: &[&str],
) {
    let prompt = b"You are a persona for install review tests.\n";
    let packages: BTreeMap<_, _> = extends
        .into_iter()
        .chain(flows.iter().map(|(flow, _)| *flow))
        .chain(extra.iter().copied())
        .map(|name| (name, "*"))
        .collect();
    let mut body = json!({"prompt":"PROMPT.md","capabilities":[],"skills":[],
        "flows":flows.iter().map(|(flow, need)| json!({"flow":flow,"need":need})).collect::<Vec<_>>()});
    if let Some(parent) = extends {
        body["extends"] = json!(parent);
    }
    let manifest = json!({
        "schema":"ck-package/v1","name":name,"version":"1.0.0","kind":"persona",
        "summary":summary,"license":"MIT","source":"https://example.invalid/persona",
        "requires":{"capabilities":[],"packages":packages},
        "files":[{"path":"PROMPT.md","sha256":entorhinal_catalog::sha256_hex(prompt),"bytes":prompt.len()}],
        "body":body,
    }).to_string();
    use entorhinal_catalog::archive::{write, Member};
    let archive = write(&[
        Member::regular("ck.json", manifest.as_bytes()),
        Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    let publisher = cortexkit_record_key();
    let (registry_key, registry_key_id) = cortexkit_status_key();
    let digest = entorhinal_catalog::sha256_hex(&archive);
    let mut record = vectors("record")["valid"][0]["record"].clone();
    record["name"] = json!(name);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["archive_sha256"] = json!(digest);
    record["archive_bytes"] = json!(archive.len());
    record["manifest_sha256"] = json!(entorhinal_catalog::sha256_hex(&manifest));
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["registry_key_id"] = json!(registry_key_id);
    status["archive_sha256"] = json!(digest);
    status["publisher_key"] = publisher["fingerprint"].clone();
    let signed_record = signed(record.clone(), &publisher);
    let path = format!("/v1/packages/{}", &name[1..]);
    registry.serve(&path, Reply::bytes(json!({"name":name,"versions":[{
        "version":"1.0.0","record":record,"signature":signed_record["signature"],"status":signed(status,&registry_key),
    }]}).to_string()));
    registry.serve(&format!("{path}/1.0.0/ck.json"), Reply::bytes(manifest));
    registry.serve(&format!("/v1/archives/{digest}"), Reply::bytes(archive));
}

fn expected_flow(entry: &Value, status: &str, definitions: &[(&str, &str)]) -> Value {
    let mut row = json!({"name":entry["name"],"version":entry["version"],"status":status,
        "defined_by":definitions.iter().map(|(persona, need)| json!({"persona":persona,"need":need})).collect::<Vec<_>>()});
    row["flow"] = entry["flow"].clone();
    row
}

async fn offer(f: &Fixture, records: &mut Vec<String>, case: &str, input: Value) -> Value {
    let review = result(call(f, records, case, Principal::Direct, SET, input).await);
    assert_eq!(review["state"], "review");
    assert_eq!(review["publisher"]["first_party"], true);
    assert_eq!(review["sections"][0]["label"], "Automations");
    assert!(review["sections"][0].get("flow").is_none());
    review
}

async fn persona_fixture() -> (Fixture, FakeRegistry, Arc<FakeConsumer>) {
    let (mut f, registry) = recorded_fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let personas = fixture_consumers(&f.store()).consumer.clone();
    f.tools.handler.catalog_agent.consumers = Arc::new(Consumers {
        flows: f.consumers.consumer.clone(),
        personas: personas.clone(),
    });
    (f, registry, personas)
}

fn require_persona_review(consumer: &FakeConsumer) {
    *consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Persona prompt","card_facts":{"prompt":"child"}});
}

#[tokio::test]
async fn catalog_install_persona_present_dependency_vectors() {
    use crate::catalog_install_target::review_v2::PREPARE;

    let (f, registry, personas) = persona_fixture().await;
    serve_persona(&registry, PARENT, "A base persona", None, &[], &[]);
    serve_persona(
        &registry,
        UNRELATED,
        "An installed sibling persona",
        Some(PARENT),
        &[],
        &[],
    );
    let sibling = result(
        f.op(
            Principal::Direct,
            SET,
            request(UNRELATED, "install-sibling"),
        )
        .await,
    );
    assert_eq!(sibling["noop"], false);
    let previous_calls = std::mem::take(&mut *personas.calls.lock().unwrap());
    let installed_base = previous_calls
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.check")
        .flat_map(|(_, params)| params["packages"].as_array().unwrap())
        .find(|pkg| pkg["name"] == PARENT)
        .unwrap();
    assert_eq!(installed_base["root"], false);
    let mut present_base = installed_base.clone();
    present_base["status"] = json!("present");

    serve_persona(&registry, CHILD, "A code persona", Some(PARENT), &[], &[]);
    require_persona_review(&personas);
    let mut records = Vec::new();
    let prepare = |name| json!({"change":{"add":{"name":name,"version":"1.0.0"}},"review":"v2"});
    let review = result(
        call(
            &f,
            &mut records,
            "prepare-child",
            Principal::Direct,
            PREPARE,
            prepare(CHILD),
        )
        .await,
    );
    let (method, mut check) = personas.calls.lock().unwrap().pop().unwrap();
    assert_eq!(method, "catalog_consumer.check");
    let packages = check["packages"].as_array().unwrap();
    assert_eq!(
        packages.len(),
        2,
        "expected the added child and present base: {check}"
    );
    assert!(packages.contains(&present_base));
    let added = packages.iter().find(|pkg| pkg["name"] == CHILD).unwrap();
    assert!(added.get("status").is_none());
    assert_eq!(review["complete"], true);
    assert_eq!(review["packages"][0]["status"], "added");
    assert_eq!(review["packages"][1]["status"], "present");
    assert_eq!(review["sections"][0]["text"], "Persona prompt");
    assert_eq!(
        review["sections"][0]["packages"],
        json!([{"package":CHILD,"version":"1.0.0"}])
    );
    assert!(review.get("picks").is_none());
    assert!(review.get("needs").is_none());

    let connect_ref = check["connect_ref"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(connect_ref, 32));
    check["connect_ref"] = json!("00000000000000000000000000000001");
    records.insert(
        0,
        json!({"case":"check-child","request":json!({"method":method,"params":check}).to_string()})
            .to_string(),
    );
    // V2 digests bind the randomly allocated identities of installed pins.
    let review_digest = review["review_digest"].as_str().unwrap();
    assert!(entorhinal_catalog::is_hex(review_digest, 64));
    for record in &mut records {
        *record = record.replace(review_digest, "<review-digest-1>");
    }
    publish(
        "persona-present-base.json",
        "catalog-install-review-v1",
        records,
        &[&review["review_id"]],
    );
}

#[tokio::test]
async fn catalog_install_persona_present_dependency_transitive() {
    use crate::catalog_install_target::review_v2::PREPARE;

    let (f, registry, personas) = persona_fixture().await;
    for (name, parent) in [
        (GRANDPARENT, None),
        (MIDDLE, Some(GRANDPARENT)),
        (THREE, Some(MIDDLE)),
    ] {
        serve_persona(&registry, name, "A layered persona", parent, &[], &[]);
    }
    let installed = result(
        f.op(Principal::Direct, SET, request(MIDDLE, "install-middle"))
            .await,
    );
    assert_eq!(installed["noop"], false);

    require_persona_review(&personas);
    for (method, input) in [
        (SET, request(THREE, "install-three")),
        (
            PREPARE,
            json!({"change":{"add":{"name":THREE,"version":"1.0.0"}},"review":"v2"}),
        ),
    ] {
        personas.calls.lock().unwrap().clear();
        let review = result(f.op(Principal::Direct, method, input).await);
        assert_eq!(review["state"], "review");
        let (_, check) = personas.calls.lock().unwrap().pop().unwrap();
        let statuses: BTreeMap<_, _> = check["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|pkg| (pkg["name"].as_str().unwrap(), pkg["status"].as_str()))
            .collect();
        assert_eq!(
            statuses,
            BTreeMap::from([
                (GRANDPARENT, Some("present")),
                (MIDDLE, Some("present")),
                (THREE, None),
            ]),
            "unexpected dependencies in {method}'s review check"
        );
    }
}

#[tokio::test]
async fn catalog_install_target_persona_review_registry_requests() {
    let (f, registry, personas) = persona_fixture().await;
    let (status_key, status_key_id) = cortexkit_status_key();
    let record_key = cortexkit_record_key();
    for (root, key) in [
        (KEEPER, "keeper"),
        ("@cortexkit/flow-watch", "watch"),
        ("@cortexkit/flow-notes", "notes"),
    ] {
        serve_flow_versions(
            &registry,
            root,
            &record_key,
            &status_key,
            &status_key_id,
            &["1.0.0"],
        );
        let installed = result(f.op(Principal::Direct, SET, request(root, key)).await);
        assert_eq!(installed["noop"], false);
    }
    serve_persona(&registry, CHILD, "A child persona", None, &[], &[]);
    require_persona_review(&personas);

    registry.calls.lock().unwrap().clear();
    let mut approve = request(CHILD, "new-persona");
    let start = std::time::Instant::now();
    let review = result(f.op(Principal::Direct, SET, approve.clone()).await);
    let review_time = start.elapsed();
    assert_eq!(review["state"], "review");
    let review_calls = std::mem::take(&mut *registry.calls.lock().unwrap());

    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let start = std::time::Instant::now();
    let installed = result(f.op(Principal::Direct, SET, approve).await);
    let approve_time = start.elapsed();
    assert_eq!(installed["noop"], false);
    let approve_calls = std::mem::take(&mut *registry.calls.lock().unwrap());

    eprintln!(
        "review: {} requests in {review_time:?}; approve: {} requests in {approve_time:?}",
        review_calls.len(),
        approve_calls.len(),
    );
    let refresh = [
        "/v1/registry/keys",
        "/v1/scopes/cortexkit/status?after=0",
        "/v1/scopes/cortexkit",
    ];
    assert_eq!(review_calls.len(), 6, "review requests: {review_calls:?}");
    assert_eq!(review_calls[..2], refresh[..2]);
    // The held packages need the scope keys while the new one is listed, so
    // these requests can arrive in any order.
    let mut fetched = review_calls[2..].to_vec();
    fetched.sort();
    assert!(fetched[0].starts_with("/v1/archives/"), "{fetched:?}");
    assert_eq!(
        fetched[1..],
        [
            "/v1/packages/cortexkit/persona-child",
            "/v1/packages/cortexkit/persona-child/1.0.0/ck.json",
            "/v1/scopes/cortexkit",
        ]
    );
    // Approving checks status again after the operator confirms their presence.
    assert_eq!(approve_calls, [refresh, refresh].concat());
}

fn held_persona_status(f: &Fixture) -> Value {
    let store = f.store();
    let registry = store
        .catalog_registry_for_scope("@cortexkit")
        .unwrap()
        .unwrap();
    let row = store
        .catalog_statuses(&registry)
        .unwrap()
        .into_iter()
        .find(|row| row.name == CHILD)
        .expect("persona status held at review");
    serde_json::from_str(&row.canonical).unwrap()
}

#[tokio::test]
async fn catalog_install_target_persona_approve_refuses_feed_revocation() {
    let (f, registry, personas) = persona_fixture().await;
    serve_persona(&registry, CHILD, "A child persona", None, &[], &[]);
    require_persona_review(&personas);
    let mut approve = request(CHILD, "revoked-persona");
    let review = result(f.op(Principal::Direct, SET, approve.clone()).await);
    assert_eq!(review["state"], "review");

    let mut status = held_persona_status(&f);
    status["sequence"] = json!(2);
    status["changed_at"] = json!("2027-05-01T00:00:00Z");
    status["state"] = json!("revoked");
    status["reason"] = json!("compromised");
    status["compromise_from"] = status["published_at"].clone();
    let (key, _) = cortexkit_status_key();
    let mut revoked = signed(status, &key);
    revoked["feed_seq"] = json!(1);
    registry.serve("/v1/scopes/cortexkit/status?after=0", Reply::bytes(json!({
        "schema":"ck-status-feed/v1", "scope":"cortexkit", "feed_seq":1, "records":[revoked],
    }).to_string()));
    registry.calls.lock().unwrap().clear();

    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let refused = f.op(Principal::Direct, SET, approve).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = refused else {
        panic!("expected a blocking revocation, got {refused:?}");
    };
    assert_eq!(code, "version_revoked");
    assert_eq!(detail["reason"], "compromised");
    assert_eq!(
        registry.calls.lock().unwrap().as_slice(),
        ["/v1/registry/keys", "/v1/scopes/cortexkit/status?after=0",]
    );
}

#[tokio::test]
async fn catalog_install_target_persona_approve_relists_unpinned_dependency() {
    let (f, registry, personas) = persona_fixture().await;
    serve_persona(&registry, CHILD, "A child persona", None, &[], &[KEEPER]);
    require_persona_review(&personas);
    let mut approve = request(CHILD, "new-dependency-release");
    let review = result(f.op(Principal::Direct, SET, approve.clone()).await);
    assert_eq!(review["state"], "review");
    let version = |review: &Value| {
        review["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|package| package["name"] == KEEPER)
            .unwrap()["version"]
            .clone()
    };
    assert_eq!(version(&review), "1.0.0");

    let (status_key, status_key_id) = cortexkit_status_key();
    serve_flow_versions(
        &registry,
        KEEPER,
        &cortexkit_record_key(),
        &status_key,
        &status_key_id,
        &["1.0.0", "2.0.0"],
    );
    registry.calls.lock().unwrap().clear();
    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let changed = f.op(Principal::Direct, SET, approve).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = changed else {
        panic!("expected a replacement review, got {changed:?}");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(review["review_digest"], detail["review_digest"]);
    assert_eq!(version(&detail), "2.0.0");
    let calls = registry.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|path| *path == "/v1/packages/cortexkit/flow-memory-keeper-list")
            .count(),
        1
    );
}

#[tokio::test]
async fn catalog_install_target_persona_rehashes_held_blobs() {
    let (mut f, registry, personas) = persona_fixture().await;
    serve_persona(&registry, CHILD, "A child persona", None, &[], &[]);
    require_persona_review(&personas);
    let review = result(
        f.op(Principal::Direct, SET, request(CHILD, "warm-persona"))
            .await,
    );
    assert_eq!(review["state"], "review");

    // Restarting loses the signed-record cache, not the verified blob files.
    f.tools.handler.catalog_agent.install_records = Arc::default();
    registry.calls.lock().unwrap().clear();
    let mut approve = request(CHILD, "cold-record-persona");
    let review = result(f.op(Principal::Direct, SET, approve.clone()).await);
    assert_eq!(review["state"], "review");
    let calls = std::mem::take(&mut *registry.calls.lock().unwrap());
    assert!(calls
        .iter()
        .any(|path| path == "/v1/packages/cortexkit/persona-child"));
    assert!(
        !calls
            .iter()
            .any(|path| path.ends_with("/ck.json") || path.starts_with("/v1/archives/")),
        "requests: {calls:?}"
    );

    let digest = held_persona_status(&f)["archive_sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    let root = entorhinal_core::catalog_blob::blob_root(f.store().store_folder());
    std::fs::write(root.join(digest), b"corrupt held archive").unwrap();
    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let refused = f.op(Principal::Direct, SET, approve).await;
    let HandlerOutcome::ErrorWithDetail { code, .. } = refused else {
        panic!("expected corrupt blob refusal, got {refused:?}");
    };
    assert_eq!(code, "blob_corrupt");
}

#[tokio::test]
async fn catalog_install_target_persona_fetches_a_missing_cached_manifest() {
    let (f, registry, personas) = persona_fixture().await;
    serve_persona(&registry, CHILD, "A child persona", None, &[], &[]);
    require_persona_review(&personas);
    let mut approve = request(CHILD, "missing-manifest");
    let review = result(f.op(Principal::Direct, SET, approve.clone()).await);
    assert_eq!(review["state"], "review");

    let listing = "/v1/packages/cortexkit/persona-child";
    let manifest = "/v1/packages/cortexkit/persona-child/1.0.0/ck.json";
    let digest = entorhinal_catalog::sha256_hex(&registry.replies.lock().unwrap()[manifest].body);
    let root = entorhinal_core::catalog_blob::blob_root(f.store().store_folder());
    std::fs::remove_file(root.join(&digest)).unwrap();
    registry.calls.lock().unwrap().clear();

    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let installed = result(f.op(Principal::Direct, SET, approve).await);
    assert_eq!(installed["noop"], false);
    let calls = registry.calls.lock().unwrap();
    let fetched = calls
        .iter()
        .map(String::as_str)
        .filter(|path| path.starts_with("/v1/packages/") || path.starts_with("/v1/archives/"))
        .collect::<Vec<_>>();
    assert_eq!(fetched, [listing, manifest]);
    assert!(root.join(digest).is_file());
}

#[tokio::test]
async fn catalog_install_persona_review_vectors() {
    let (mut f, registry) = recorded_fixture().await;
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let personas = fixture_consumers(&f.store()).consumer.clone();
    *personas.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Persona prompt"});
    f.tools.handler.catalog_agent.consumers = Arc::new(Consumers {
        flows: f.consumers.consumer.clone(),
        personas: personas.clone(),
    });
    serve_persona(
        &registry,
        CHILD,
        "A child persona",
        Some(PARENT),
        &[(PERSONA_SAY, "mandatory")],
        &[],
    );
    serve_persona(
        &registry,
        PARENT,
        "A parent persona",
        None,
        &[(PERSONA_MAIN, "optional")],
        &[],
    );
    // An unrelated installed persona must not appear in the review.
    serve_persona(&registry, UNRELATED, "Unrelated persona", None, &[], &[]);
    let unrelated = result(
        f.op(
            Principal::Direct,
            SET,
            request(UNRELATED, "unrelated-persona"),
        )
        .await,
    );
    assert_eq!(unrelated["noop"], false);

    let replies = load_recorded();
    let pair = &replies["two-flows"];
    let main = &pair["flows"][0];
    let say = &pair["flows"][1];
    let replies_v1_1 = load_recorded_v1_1();
    let mixed_reply = replies_v1_1["persona-mixed"].clone();
    let all_present_reply = replies_v1_1["all-present"].clone();
    let refused_reply = replies_v1_1["present-bytes-refused"].clone();
    let mixed_main = mixed_reply["flows"][0].clone();
    let mixed_notes = mixed_reply["flows"][1].clone();
    let mixed_say = mixed_reply["flows"][2].clone();
    let mut records = Vec::new();
    send_recorded(&f, pair);
    let input = request(CHILD, "persona-parent-added");
    let added = offer(&f, &mut records, "parent-added", input.clone()).await;
    let packages = json!([
        {"name":CHILD,"version":"1.0.0","kind":"persona","summary":"A child persona","status":"added","extends":PARENT},
        {"name":PARENT,"version":"1.0.0","kind":"persona","summary":"A parent persona","status":"added"},
        {"name":PERSONA_MAIN,"version":"1.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"added"},
        {"name":PERSONA_SAY,"version":"2.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"added"},
    ]);
    assert_eq!(
        (
            &added["subject"],
            &added["packages"],
            &added["sections"][0]["flows"]
        ),
        (
            &json!({"name":CHILD,"version":"1.0.0","kind":"persona","summary":"A child persona"}),
            &packages,
            &json!([
                expected_flow(main, "added", &[(PARENT, "optional")]),
                expected_flow(say, "added", &[(CHILD, "mandatory")]),
            ])
        ),
    );
    assert_eq!(added["sections"][0]["value"], pair["card_section"]);
    assert_eq!(
        result(f.op(Principal::Direct, SET, input.clone()).await),
        added
    );

    // Keep the text, facts and resolved packages fixed to isolate the structured view
    // as the reason approval needs a replacement digest.
    let view_input = request(CHILD, "persona-flow-view-changed");
    let original = result(f.op(Principal::Direct, SET, view_input.clone()).await);
    let mut new_view = pair.clone();
    new_view["flows"][1]["flow"]["title"] = json!("A changed title");
    send_recorded(&f, &new_view);
    let mut approve_view = view_input;
    approve_view["approve"] = json!({"review_digest":original["review_digest"]});
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } =
        f.op(Principal::Direct, SET, approve_view).await
    else {
        panic!("a structured view change must replace the review");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(original["review_digest"], detail["review_digest"]);
    assert_eq!(original["packages"], detail["packages"]);
    assert_eq!(
        original["sections"][0]["value"],
        detail["sections"][0]["value"]
    );
    assert_eq!(
        detail["sections"][0]["flows"][1]["flow"],
        new_view["flows"][1]["flow"]
    );

    serve_persona(
        &registry,
        GRANDPARENT,
        "Grandparent persona",
        None,
        &[(PERSONA_MAIN, "mandatory")],
        &[],
    );
    serve_persona(
        &registry,
        MIDDLE,
        "Middle persona",
        Some(GRANDPARENT),
        &[(PERSONA_MAIN, "recommended")],
        &[],
    );
    serve_persona(
        &registry,
        THREE,
        "Three-level persona",
        Some(MIDDLE),
        &[(PERSONA_SAY, "optional")],
        &[],
    );
    send_recorded(&f, pair);
    let chain = offer(
        &f,
        &mut records,
        "three-level-chain",
        request(THREE, "persona-chain"),
    )
    .await;
    assert_eq!(
        chain["sections"][0]["flows"],
        json!([
            expected_flow(
                main,
                "added",
                &[(GRANDPARENT, "mandatory"), (MIDDLE, "recommended")]
            ),
            expected_flow(say, "added", &[(THREE, "optional")]),
        ])
    );
    assert_eq!(chain["packages"][0]["name"], GRANDPARENT);
    assert_eq!(chain["packages"][1]["extends"], GRANDPARENT);
    assert_eq!(chain["packages"][2]["extends"], MIDDLE);
    assert_eq!(chain["packages"].as_array().unwrap().len(), 5);

    serve_persona(
        &registry,
        DEPENDENCY,
        "Persona with a flow dependency",
        None,
        &[(PERSONA_MAIN, "optional")],
        &[PERSONA_SAY],
    );
    let dependency = offer(
        &f,
        &mut records,
        "unlisted-flow-dependency",
        request(DEPENDENCY, "persona-dependency"),
    )
    .await;
    assert_eq!(
        dependency["sections"][0]["flows"][1],
        expected_flow(say, "added", &[])
    );

    // Hire preparation and replay use the same review content for this closure.
    let hire = json!({"package":THREE,"project_id":"P","request_key":"persona-hire",
        "agent_id":"agent_5f00000000000001"});
    let prepare_hire = || {
        f.op(
            crate::tests::reserved("prefrontal"),
            "catalog.hire_prepare",
            hire.clone(),
        )
    };
    let hire_review = result(prepare_hire().await);
    for member in ["subject", "packages", "sections"] {
        assert_eq!(hire_review[member], chain[member]);
    }
    assert_eq!(result(prepare_hire().await), hire_review);

    // The v1.1 mixed closure adds one flow while two parent flows are present.
    // Its Automations reply feeds verbatim: only the added flow contributes
    // consent text and facts. The all-added predecessor below has no recorded
    // counterpart, so its consent text stays a stand-in while its structured
    // views come from the same recorded reply.
    serve_persona(
        &registry,
        MIXED_PARENT,
        "A mixed parent persona",
        None,
        &[(PERSONA_MAIN, "optional"), (PERSONA_SAY, "optional")],
        &[],
    );
    serve_persona(
        &registry,
        MIXED_CHILD,
        "A mixed child persona",
        Some(MIXED_PARENT),
        &[(PERSONA_NOTES, "mandatory")],
        &[],
    );
    send_recorded(&f, &mixed_reply);
    let mixed_input = request(MIXED_CHILD, "persona-mixed-added");
    let mixed_added = offer(&f, &mut records, "mixed-added", mixed_input.clone()).await;
    let mixed_packages_added = json!([
        {"name":MIXED_CHILD,"version":"1.0.0","kind":"persona","summary":"A mixed child persona","status":"added","extends":MIXED_PARENT},
        {"name":MIXED_PARENT,"version":"1.0.0","kind":"persona","summary":"A mixed parent persona","status":"added"},
        {"name":PERSONA_MAIN,"version":"1.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"added"},
        {"name":PERSONA_NOTES,"version":"1.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"added"},
        {"name":PERSONA_SAY,"version":"2.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"added"},
    ]);
    assert_eq!(mixed_added["packages"], mixed_packages_added);
    assert_eq!(
        mixed_added["sections"][0]["flows"],
        json!([
            expected_flow(&mixed_main, "added", &[(MIXED_PARENT, "optional")]),
            expected_flow(&mixed_notes, "added", &[(MIXED_CHILD, "mandatory")]),
            expected_flow(&mixed_say, "added", &[(MIXED_PARENT, "optional")]),
        ])
    );
    assert_eq!(
        mixed_added["sections"][0]["value"],
        format!("Install flow {PERSONA_MAIN}, {PERSONA_NOTES}, {PERSONA_SAY}")
    );

    // Install the mixed parent and its flows without opening a review. Then the
    // child's review checks those flows as present alongside its added flow.
    send_recorded(&f, &json!({"ok":true,"card_section":"Parent flow"}));
    let installed = result(
        f.op(
            Principal::Direct,
            SET,
            request(MIXED_PARENT, "install-mixed-parent"),
        )
        .await,
    );
    assert_eq!(installed["noop"], false);
    send_recorded(&f, &mixed_reply);
    let present = offer(
        &f,
        &mut records,
        "parent-present",
        request(MIXED_CHILD, "persona-parent-present"),
    )
    .await;
    let mixed_packages_present = json!([
        {"name":MIXED_CHILD,"version":"1.0.0","kind":"persona","summary":"A mixed child persona","status":"added","extends":MIXED_PARENT},
        {"name":MIXED_PARENT,"version":"1.0.0","kind":"persona","summary":"A mixed parent persona","status":"present"},
        {"name":PERSONA_MAIN,"version":"1.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"present"},
        {"name":PERSONA_NOTES,"version":"1.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"added"},
        {"name":PERSONA_SAY,"version":"2.0.0","kind":"flow","summary":FLOW_SUMMARY,"status":"present"},
    ]);
    assert_eq!(present["packages"], mixed_packages_present);
    assert_eq!(
        present["sections"][0]["flows"],
        json!([
            expected_flow(&mixed_main, "present", &[(MIXED_PARENT, "optional")]),
            expected_flow(&mixed_notes, "added", &[(MIXED_CHILD, "mandatory")]),
            expected_flow(&mixed_say, "present", &[(MIXED_PARENT, "optional")]),
        ])
    );
    // The mixed consent text is Automations' real card_section, pinned byte for byte.
    assert_eq!(present["sections"][0]["value"], mixed_reply["card_section"]);

    assert_eq!(
        result(f.op(Principal::Direct, SET, input.clone()).await),
        added
    );
    assert_eq!(
        result(f.op(Principal::Direct, SET, mixed_input.clone()).await),
        mixed_added
    );
    let mut approve = mixed_input.clone();
    approve["approve"] = json!({"review_digest":mixed_added["review_digest"]});
    let changed = call(
        &f,
        &mut records,
        "parent-becomes-present",
        Principal::Direct,
        SET,
        approve,
    )
    .await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        detail: replacement,
        ..
    } = changed
    else {
        panic!("expected a replacement review, got {changed:?}");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(replacement["review_digest"], mixed_added["review_digest"]);
    assert_eq!(replacement["review_digest"], present["review_digest"]);
    for member in ["subject", "packages", "sections"] {
        assert_eq!(replacement[member], present[member]);
    }
    assert_eq!(
        result(f.op(Principal::Direct, SET, mixed_input).await),
        replacement
    );

    let mut incomplete = mixed_reply.clone();
    incomplete["flows"].as_array_mut().unwrap().pop();
    send_recorded(&f, &incomplete);
    let omitted = offer(
        &f,
        &mut records,
        "incomplete",
        request(MIXED_CHILD, "persona-incomplete"),
    )
    .await;
    assert_eq!(
        omitted["sections"][0]["value"],
        present["sections"][0]["value"]
    );
    assert!(
        omitted["sections"][0].get("flows").is_none(),
        "a present flow view is not shown on its own if the added one is missing"
    );
    incomplete["flows"] = json!([mixed_notes]);
    send_recorded(&f, &incomplete);
    let missing_present = result(
        f.op(
            Principal::Direct,
            SET,
            request(MIXED_CHILD, "persona-missing-present"),
        )
        .await,
    );
    assert_eq!(
        missing_present["sections"][0]["value"],
        present["sections"][0]["value"]
    );
    assert!(missing_present["sections"][0].get("flows").is_none());

    // Two inherited present flows get their own view with no consent text or
    // proof. The added persona's facts still trigger the normal review. The
    // Automations reply feeds verbatim from the recorded all-present answer.
    serve_persona(
        &registry,
        INHERITED,
        "Inherits its flows",
        Some(MIXED_PARENT),
        &[],
        &[],
    );
    *personas.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Persona prompt","card_facts":{"prompt":"inherited"}});
    send_recorded(&f, &all_present_reply);
    let inherited = offer(
        &f,
        &mut records,
        "present-only-flows",
        request(INHERITED, "persona-inherited"),
    )
    .await;
    assert_eq!(inherited["sections"][0]["value"], "");
    assert_eq!(
        inherited["sections"][0]["flows"],
        json!([
            expected_flow(
                &all_present_reply["flows"][0],
                "present",
                &[(MIXED_PARENT, "optional")]
            ),
            expected_flow(
                &all_present_reply["flows"][1],
                "present",
                &[(MIXED_PARENT, "optional")]
            ),
        ])
    );
    assert_eq!(all_present_reply["card_section"], "");
    assert_eq!(all_present_reply["card_facts"], json!({}));

    // A present flow whose installed bytes differ is refused by Automations.
    // The review surfaces the existing consumer-refusal path verbatim.
    send_recorded(&f, &refused_reply);
    let refused = call(
        &f,
        &mut records,
        "present-bytes-refused",
        Principal::Direct,
        SET,
        request(MIXED_CHILD, "persona-refused"),
    )
    .await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = refused else {
        panic!("expected a consumer refusal, got {refused:?}");
    };
    assert_eq!(code, "consumer_refused");
    assert_eq!(detail["module_id"], "basal");
    assert_eq!(detail["refusals"], refused_reply["refusals"]);

    publish(
        "persona-review.json",
        "catalog-install-review-v1",
        records,
        &[
            &added["review_id"],
            &chain["review_id"],
            &dependency["review_id"],
            &mixed_added["review_id"],
            &present["review_id"],
            &replacement["review_id"],
            &omitted["review_id"],
            &inherited["review_id"],
        ],
    );
}
