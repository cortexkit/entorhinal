use super::*;

#[path = "persona_review_tests.rs"]
mod persona_review_tests;

const SECTION: &str = "Verified flow section. Read the selected boards and send a summary.";

fn flow() -> Value {
    json!({
        "title":"Board summary",
        "purpose":"Keep up with project boards.",
        "explanation":"Summarizes recent board activity in a message.",
        "runs":"Every weekday at 9 a.m.",
        "can_read":["Selected project boards"],
        "can_change":["Nothing"],
        "extra":[],
        "warnings":[],
        "source":{"language":"javascript","text":"export default async function run() {}\n"},
    })
}

fn entry(name: &str, flow: Value) -> Value {
    json!({"name":name,"version":"1.0.0","flow":flow})
}

fn check_reply() -> Value {
    json!({"ok":true,"card_section":SECTION,"card_facts":{"schedule":"weekdays"}})
}

fn send_flows(f: &Fixture, flows: Value) {
    let mut reply = check_reply();
    reply["flows"] = flows;
    *f.consumers.consumer.check_reply.lock().unwrap() = reply;
}

fn request(name: &str, key: &str) -> Value {
    json!({"request_key":key,"add":[{"name":name,"version":"1.0.0"}]})
}

const KEEPER: &str = "@cortexkit/flow-memory-keeper-list";
const FLOW_WATCH: &str = "@example/flow-watch";
const FLOW_NOTE: &str = "@example/flow-note";
const PERSONA_MAIN: &str = "@example/persona-main";
const PERSONA_SAY: &str = "@example/persona-say";
const PERSONA_NOTES: &str = "@example/persona-notes";

/// Vendored Basal `catalog_consumer.check` replies, byte-identical to basal
/// tag `catalog-flow-view-v2.3` (provenance in `SOURCE.txt`). The handler test
/// below feeds each reply verbatim as the fake consumer's answer.
const RECORDED_DIR: &str = "tests/fixtures/catalog-flow-view-v1";
/// Every file `SHA256SUMS` lists, in its order.
const RECORDED_FILES: [&str; 7] = [
    "README.md",
    "keeper-v1-initial.json",
    "keeper-v2-changed.json",
    "extra-access.json",
    "template-parameter.json",
    "two-flows.json",
    "oversize-omitted.json",
];
// SHA-256 of the committed SHA256SUMS, so editing both a sample and its
// checksum still fails.
const RECORDED_SUMS_SHA256: &str =
    "f8b390f88d2a56fdefaabcdf2241d989ac341e64f896f148037c70c2c5c00a80";

/// Vendored Basal `catalog_consumer.check` replies for present persona flows,
/// byte-identical to basal tag `catalog-flow-view-v2.3` (provenance in
/// `SOURCE.txt`). The persona review test feeds the successful replies verbatim
/// as the fake consumer's answer and surfaces the refusal through the existing
/// consumer-refusal path.
const RECORDED_DIR_V1_1: &str = "tests/fixtures/catalog-flow-view-v1.1";
/// Every file `SHA256SUMS` lists, in its order.
const RECORDED_FILES_V1_1: [&str; 4] = [
    "README.md",
    "persona-mixed.json",
    "present-bytes-refused.json",
    "all-present.json",
];
// SHA-256 of the committed SHA256SUMS, so editing both a sample and its
// checksum still fails.
const RECORDED_SUMS_SHA256_V1_1: &str =
    "f0c5ed6928c8d800a3dfe9103e2b7c7f33372085932bc7df9d695121e1f1038d";

fn recorded_dir_v1_1() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(RECORDED_DIR_V1_1)
}

/// Checks the vendored v1.1 Basal replies against their pinned checksums and
/// returns each check reply decoded, keyed by file stem. The folder holds
/// exactly the published files and list, and entorhinal's own SOURCE.txt,
/// and nothing else. Unlike v1, one reply is an explicit refusal.
fn load_recorded_v1_1() -> std::collections::BTreeMap<&'static str, Value> {
    use sha2::Digest as _;
    let root = recorded_dir_v1_1();
    let read =
        |name: &str| std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let sums = read("SHA256SUMS");
    assert_eq!(
        format!("{:x}", sha2::Sha256::digest(&sums)),
        RECORDED_SUMS_SHA256_V1_1,
        "SHA256SUMS differs from the pinned list"
    );
    let source_bytes = read("SOURCE.txt");
    let source = std::str::from_utf8(&source_bytes).expect("SOURCE.txt is UTF-8");
    assert!(
        source.contains("catalog-flow-view-v2.3") && source.contains("448141f7"),
        "SOURCE.txt must name the Basal tag and commit"
    );
    let present: std::collections::BTreeSet<String> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("{RECORDED_DIR_V1_1}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected: std::collections::BTreeSet<String> = RECORDED_FILES_V1_1
        .into_iter()
        .chain(["SHA256SUMS", "SOURCE.txt"])
        .map(String::from)
        .collect();
    assert_eq!(present, expected, "{RECORDED_DIR_V1_1} holds other files");
    let sums = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    assert_eq!(
        sums.lines().count(),
        RECORDED_FILES_V1_1.len(),
        "SHA256SUMS: unexpected file count"
    );
    let mut replies = std::collections::BTreeMap::new();
    for (name, line) in RECORDED_FILES_V1_1.into_iter().zip(sums.lines()) {
        let (hash, listed) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
        assert_eq!(listed, name, "SHA256SUMS: unexpected file");
        let bytes = read(name);
        assert_eq!(
            format!("{:x}", sha2::Sha256::digest(&bytes)),
            hash,
            "{name} differs from the published bytes"
        );
        if let Some(stem) = name.strip_suffix(".json") {
            let reply: Value =
                serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
            if stem == "present-bytes-refused" {
                assert_eq!(reply["ok"], false, "{name}: expected a refusal reply");
            } else {
                assert_eq!(reply["ok"], true, "{name}: expected a successful reply");
            }
            replies.insert(stem, reply);
        }
    }
    replies
}

fn recorded_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(RECORDED_DIR)
}

/// Checks the vendored Basal replies against their pinned checksums and
/// returns each check reply decoded, keyed by file stem. The folder holds
/// exactly the published files and list, and entorhinal's own SOURCE.txt,
/// and nothing else.
fn load_recorded() -> std::collections::BTreeMap<&'static str, Value> {
    use sha2::Digest as _;
    let root = recorded_dir();
    let read =
        |name: &str| std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let sums = read("SHA256SUMS");
    assert_eq!(
        format!("{:x}", sha2::Sha256::digest(&sums)),
        RECORDED_SUMS_SHA256,
        "SHA256SUMS differs from the pinned list"
    );
    let source_bytes = read("SOURCE.txt");
    let source = std::str::from_utf8(&source_bytes).expect("SOURCE.txt is UTF-8");
    assert!(
        source.contains("catalog-flow-view-v2.3") && source.contains("448141f7"),
        "SOURCE.txt must name the Basal tag and commit"
    );
    let present: std::collections::BTreeSet<String> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("{RECORDED_DIR}: {e}"))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let expected: std::collections::BTreeSet<String> = RECORDED_FILES
        .into_iter()
        .chain(["SHA256SUMS", "SOURCE.txt"])
        .map(String::from)
        .collect();
    assert_eq!(present, expected, "{RECORDED_DIR} holds other files");
    let sums = std::str::from_utf8(&sums).expect("SHA256SUMS is UTF-8");
    assert_eq!(
        sums.lines().count(),
        RECORDED_FILES.len(),
        "SHA256SUMS: unexpected file count"
    );
    let mut replies = std::collections::BTreeMap::new();
    for (name, line) in RECORDED_FILES.into_iter().zip(sums.lines()) {
        let (hash, listed) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("SHA256SUMS: invalid line {line:?}"));
        assert_eq!(listed, name, "SHA256SUMS: unexpected file");
        let bytes = read(name);
        assert_eq!(
            format!("{:x}", sha2::Sha256::digest(&bytes)),
            hash,
            "{name} differs from the published bytes"
        );
        if let Some(stem) = name.strip_suffix(".json") {
            let reply: Value =
                serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(reply["ok"], true, "{name}: expected a successful reply");
            replies.insert(stem, reply);
        }
    }
    replies
}

fn defaults_chain() -> Value {
    serde_json::from_str(include_str!(
        "../../../entorhinal-catalog/tests/vectors/ck-catalog-v1/defaults/defaults-v2.json"
    ))
    .unwrap()
}

fn cortexkit_record_key() -> Value {
    crate::catalog_trust::tests::vectors("statements")["keys"]["cortexkit_publish"][0].clone()
}

/// Use the successor listed in the defaults fixtures; those fixtures mark
/// their genesis signer compromised.
fn cortexkit_status_key() -> (Value, String) {
    let id = "test-registry-2";
    let vectors = crate::catalog_trust::tests::vectors("status");
    (vectors["registry_keys"][id].clone(), id.into())
}

/// Serves flow packages cloned from the hello-flow vector package with a new
/// name and the given versions, signed so the test registry verifies them.
pub(in crate::catalog_agent::tests) fn serve_flow_versions(
    registry: &FakeRegistry,
    name: &str,
    record_key: &Value,
    status_key: &Value,
    registry_key_id: &str,
    versions: &[&str],
) {
    use base64::Engine as _;
    let records = crate::catalog_trust::tests::vectors("record");
    let flow = &records["packages"]["flow"];
    let template = base64::engine::general_purpose::STANDARD
        .decode(flow["archive_base64"].as_str().unwrap())
        .unwrap();
    let parsed = entorhinal_catalog::archive::read(&template).expect("flow template archive");
    let base: Value = serde_json::from_str(flow["manifest_text"].as_str().unwrap()).unwrap();
    let mut replies = Vec::new();
    let flow_id = entorhinal_catalog::names::map_name(name)
        .expect("fixture flow name")
        .id;
    let mut flow_doc: Value = serde_json::from_str(
        std::str::from_utf8(parsed["flow.json"]).expect("flow template is UTF-8"),
    )
    .unwrap();
    flow_doc["id"] = json!(&flow_id);
    let flow_bytes = flow_doc.to_string().into_bytes();
    for version in versions {
        let mut manifest = base.clone();
        manifest["name"] = json!(name);
        manifest["version"] = json!(version);
        for file in manifest["files"].as_array_mut().unwrap() {
            if file["path"] == "flow.json" {
                file["sha256"] = json!(entorhinal_catalog::sha256_hex(&flow_bytes));
                file["bytes"] = json!(flow_bytes.len());
            }
        }
        let manifest_text = manifest.to_string();
        let members: Vec<entorhinal_catalog::archive::Member> = parsed
            .iter()
            .map(|(path, bytes)| {
                let content: &[u8] = if path.as_str() == "ck.json" {
                    manifest_text.as_bytes()
                } else if path.as_str() == "flow.json" {
                    &flow_bytes
                } else {
                    bytes
                };
                entorhinal_catalog::archive::Member::regular(path, content)
            })
            .collect();
        let archive = entorhinal_catalog::archive::write(&members).unwrap();
        let mut record = records["valid"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["record"]["name"] == NAME)
            .unwrap()["record"]
            .clone();
        record["archive_sha256"] = json!(entorhinal_catalog::sha256_hex(&archive));
        record["archive_bytes"] = json!(archive.len());
        record["manifest_sha256"] = json!(entorhinal_catalog::sha256_hex(manifest_text.as_bytes()));
        record["name"] = json!(name);
        record["version"] = json!(version);
        record["public_key"] = record_key["public_key_hex"].clone();
        record["flow_version"] = flow_doc["version"].clone();
        let record_doc = crate::catalog_trust::tests::signed(record.clone(), record_key);
        let mut status =
            crate::catalog_trust::tests::vectors("status")["records"][0]["record"].clone();
        status["name"] = json!(name);
        status["version"] = json!(version);
        status["registry_key_id"] = json!(registry_key_id);
        status["archive_sha256"] = record["archive_sha256"].clone();
        status["publisher_key"] = record_key["fingerprint"].clone();
        let status_doc = crate::catalog_trust::tests::signed(status.clone(), status_key);
        replies.push(json!({"version": version, "record": record,
            "signature": record_doc["signature"], "status": status_doc}));
        let path = format!("/v1/packages/{}", &name[1..]);
        registry.serve(
            &format!("{path}/{version}/ck.json"),
            crate::fake_registry::Reply::bytes(manifest_text),
        );
        registry.serve(
            &format!(
                "/v1/archives/{}",
                record["archive_sha256"].as_str().unwrap()
            ),
            crate::fake_registry::Reply::bytes(archive),
        );
    }
    registry.serve(
        &format!("/v1/packages/{}", &name[1..]),
        crate::fake_registry::Reply::bytes(json!({"name": name, "versions": replies}).to_string()),
    );
}

/// Serves the empty status feed the preparation path expects for a scope
/// whose package statuses arrive inline with the version listing.
pub(in crate::catalog_agent::tests) fn serve_empty_feed(registry: &FakeRegistry, scope: &str) {
    let feed = json!({"schema": "ck-status-feed/v1", "scope": scope, "feed_seq": 0, "records": []})
        .to_string();
    for path in [
        format!("/v1/scopes/{scope}/status"),
        format!("/v1/scopes/{scope}/status?after=0"),
        format!("/v1/scopes/{scope}/status?after=1"),
    ] {
        registry.serve(&path, crate::fake_registry::Reply::bytes(feed.clone()));
    }
}

fn send_recorded(f: &Fixture, reply: &Value) {
    *f.consumers.consumer.check_reply.lock().unwrap() = reply.clone();
}

/// A fixture serving the recorded replies' packages: the `@example` flows on
/// the loopback registry and the root-certified keeper on a second registry
/// mapped to `@cortexkit`, with the test root injected for that scope.
async fn recorded_fixture() -> (Fixture, FakeRegistry) {
    let mut fixture = Fixture::new().await;
    *fixture.consumers.capability.lock().unwrap() = catalog_consumer::FLOW.into();
    let keeper = FakeRegistry::start().await;
    let chain = defaults_chain();
    keeper.serve(
        "/v1/registry/keys",
        crate::fake_registry::Reply::bytes(chain["key_chain"].to_string()),
    );
    let roots: Vec<_> = serde_json::from_value(chain["pinned_roots"].clone()).unwrap();
    let record_key = cortexkit_record_key();
    let (status_key, status_key_id) = cortexkit_status_key();
    serve_flow_versions(
        &keeper,
        KEEPER,
        &record_key,
        &status_key,
        &status_key_id,
        &["1.0.0"],
    );
    serve_empty_feed(&keeper, "cortexkit");
    let statements = crate::catalog_trust::tests::vectors("statements");
    let cert = &statements["ck-key-cert/v1"]["cases"][0]["served"];
    let key = &statements["keys"]["cortexkit_publish"][0];
    keeper.serve(
        "/v1/scopes/cortexkit",
        crate::fake_registry::Reply::bytes(
            json!({"scope": "cortexkit", "keys": [{
                "public_key": key["public_key_hex"],
                "fingerprint": key["fingerprint"],
                "valid_from": cert["statement"]["valid_from"],
                "valid_until": cert["statement"]["valid_until"],
                "revocation": null,
                "rotation": null,
                "cert": {"statement": cert["statement"], "signature": cert["signature"]},
            }]})
            .to_string(),
        ),
    );
    let record_vectors = crate::catalog_trust::tests::vectors("record");
    let trusted = record_vectors["keys"]["trusted"].clone();
    let example_status_key =
        crate::catalog_trust::tests::vectors("statements")["keys"]["registry_status"][0].clone();
    for (name, versions) in [
        (FLOW_WATCH, &["1.0.0"] as &[&str]),
        (FLOW_NOTE, &["1.0.0"]),
        (PERSONA_MAIN, &["1.0.0"]),
        (PERSONA_SAY, &["2.0.0"]),
        (PERSONA_NOTES, &["1.0.0"]),
    ] {
        serve_flow_versions(
            &fixture.registry,
            name,
            &trusted,
            &example_status_key,
            "test-registry-1",
            versions,
        );
    }
    let store = fixture.store();
    if let Some(url) = store.catalog_registry_for_scope("@cortexkit").unwrap() {
        store.catalog_registry_remove(&url).unwrap();
    }
    store
        .catalog_registry_add(
            "https://catalog.cortexkit.io",
            &["@cortexkit".into()],
            false,
            &roots,
            100,
        )
        .unwrap();
    let example_url = fixture.registry.url.clone();
    let keeper_url = keeper.url.clone();
    let root = statements["keys"]["root"]["public_key_hex"]
        .as_str()
        .unwrap()
        .to_owned();
    fixture.tools.handler.catalog_agent.sources = std::sync::Arc::new(move |store, scope| {
        let url = if scope == "@cortexkit" {
            &keeper_url
        } else {
            &example_url
        };
        let mut trust = crate::catalog_trust::CatalogTrust::with_client(
            store,
            scope,
            crate::catalog_network::RegistryClient::loopback(
                url,
                std::slice::from_ref(url),
                crate::catalog_network::Limits::MODULE,
            ),
        )?;
        if scope == "@cortexkit" {
            trust = trust.with_test_root(root.clone());
        }
        trust.clock = clock;
        Ok(trust)
    });
    (fixture, keeper)
}

#[tokio::test]
async fn catalog_install_compact_flow_review_vectors() {
    let recorded = load_recorded();
    let keeper_v1 = recorded["keeper-v1-initial"].clone();
    let keeper_v2 = recorded["keeper-v2-changed"].clone();
    let extra_access = recorded["extra-access"].clone();
    let template = recorded["template-parameter"].clone();
    let two_flows = recorded["two-flows"].clone();
    let oversize = recorded["oversize-omitted"].clone();
    let record_key = cortexkit_record_key();
    let (status_key, status_key_id) = cortexkit_status_key();
    let (f, keeper) = recorded_fixture().await;
    let mut records = Vec::new();

    // The keeper request names no version, so the resolver picks 1.0.0.
    send_recorded(&f, &keeper_v1);
    let input = json!({"request_key": "compact-flow", "add": [{"name": KEEPER}]});
    let review = result(
        call(
            &f,
            &mut records,
            "initial",
            Principal::Direct,
            SET,
            input.clone(),
        )
        .await,
    );
    assert_eq!(review["state"], "review");
    assert_eq!(review["subject"]["kind"], "flow");
    assert_eq!(review["subject"]["name"], KEEPER);
    assert_eq!(review["subject"]["version"], "1.0.0");
    assert_eq!(review["sections"].as_array().unwrap().len(), 1);
    assert_eq!(review["sections"][0]["flow"], keeper_v1["flows"][0]["flow"]);
    assert_eq!(review["sections"][0]["value"], keeper_v1["card_section"]);
    assert_eq!(review["publisher"]["first_party"], true);

    // Keeper 2.0.0 appears before approval, so the recheck refuses the
    // approved digest with a replacement review.
    serve_flow_versions(
        &keeper,
        KEEPER,
        &record_key,
        &status_key,
        &status_key_id,
        &["1.0.0", "2.0.0"],
    );
    send_recorded(&f, &keeper_v2);
    let mut approve = input.clone();
    approve["approve"] = json!({"review_digest": review["review_digest"]});
    let changed = call(&f, &mut records, "changed", Principal::Direct, SET, approve).await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        detail: replacement,
        ..
    } = changed
    else {
        panic!("expected a replacement review, got {changed:?}");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(replacement["review_digest"], review["review_digest"]);
    assert_eq!(replacement["subject"]["version"], "2.0.0");
    assert_eq!(
        replacement["sections"][0]["flow"],
        keeper_v2["flows"][0]["flow"]
    );
    assert_eq!(
        replacement["sections"][0]["value"],
        keeper_v2["card_section"]
    );
    assert_eq!(
        result(f.op(Principal::Direct, SET, input).await),
        replacement
    );

    send_recorded(&f, &extra_access);
    let extra = result(
        call(
            &f,
            &mut records,
            "extra-access",
            Principal::Direct,
            SET,
            json!({"request_key": "compact-flow-extra", "add": [{"name": FLOW_WATCH, "version": "1.0.0"}]}),
        )
        .await,
    );
    assert_eq!(extra["subject"]["name"], FLOW_WATCH);
    assert_eq!(
        extra["sections"][0]["flow"],
        extra_access["flows"][0]["flow"]
    );
    assert_eq!(extra["sections"][0]["value"], extra_access["card_section"]);
    assert!(extra["publisher"].get("first_party").is_none());

    send_recorded(&f, &template);
    let parameter = result(
        call(
            &f,
            &mut records,
            "template-parameter",
            Principal::Direct,
            SET,
            json!({"request_key": "compact-flow-template", "add": [{"name": FLOW_NOTE, "version": "1.0.0"}]}),
        )
        .await,
    );
    assert_eq!(parameter["subject"]["name"], FLOW_NOTE);
    assert_eq!(
        parameter["sections"][0]["flow"],
        template["flows"][0]["flow"]
    );
    assert_eq!(parameter["sections"][0]["value"], template["card_section"]);

    // Two checked flow packages share one section with no structured flow.
    send_recorded(&f, &two_flows);
    let pair = result(
        call(
            &f,
            &mut records,
            "two-flows",
            Principal::Direct,
            SET,
            json!({"request_key": "compact-flow-two-flows", "add": [
                {"name": PERSONA_MAIN, "version": "1.0.0"},
                {"name": PERSONA_SAY, "version": "2.0.0"},
            ]}),
        )
        .await,
    );
    assert_eq!(pair["subject"]["name"], PERSONA_MAIN);
    assert!(pair["sections"][0].get("flow").is_none());
    assert_eq!(pair["sections"][0]["value"], two_flows["card_section"]);

    // The oversize flow entry is omitted, so the section has no flow either.
    send_recorded(&f, &oversize);
    let large = result(
        call(
            &f,
            &mut records,
            "oversize-omitted",
            Principal::Direct,
            SET,
            json!({"request_key": "compact-flow-oversize", "add": [{"name": FLOW_WATCH, "version": "1.0.0"}]}),
        )
        .await,
    );
    assert!(large["sections"][0].get("flow").is_none());
    assert_eq!(large["sections"][0]["value"], oversize["card_section"]);

    publish(
        "compact-flow.json",
        "catalog-install-review-v1",
        records,
        &[
            &review["review_id"],
            &replacement["review_id"],
            &extra["review_id"],
            &parameter["review_id"],
            &pair["review_id"],
            &large["review_id"],
        ],
    );
}

#[tokio::test]
async fn catalog_flow_asks_legacy_review_and_consent_card() {
    use crate::catalog_install_target::review_v2::PREPARE;

    let bytes = include_bytes!("../../tests/fixtures/catalog-flow-asks-v1/keeper-v2-changed.json");
    assert_eq!(
        entorhinal_catalog::sha256_hex(bytes),
        "f29a313138f08480933902da82113518a47f8c72bce093540986d46e8d0a38cf"
    );
    let with: Value = serde_json::from_slice(bytes).unwrap();
    let mut without = with.clone();
    assert_eq!(
        without["card_facts"][KEEPER]
            .as_object_mut()
            .unwrap()
            .remove("asks"),
        Some(json!(false))
    );
    let expected_facts = without["card_facts"].clone();
    let mut samples = Vec::new();
    let mut outer_replies = Vec::new();
    let mut card_requests = Vec::new();
    for (case, reply) in [("with-asks", with), ("without-asks", without)] {
        let (mut f, keeper) = recorded_fixture().await;
        use_proof_fixture_agent(&mut f);
        let (status_key, status_key_id) = cortexkit_status_key();
        serve_flow_versions(
            &keeper,
            KEEPER,
            &cortexkit_record_key(),
            &status_key,
            &status_key_id,
            &["1.0.0", "2.0.0"],
        );
        send_recorded(&f, &reply);
        let mut records = Vec::new();
        let outcome = call(
            &f,
            &mut records,
            case,
            Principal::Direct,
            SET,
            json!({"request_key":"keeper-asks","add":[{"name":KEEPER,"version":"2.0.0"}]}),
        )
        .await;
        let HandlerOutcome::Response(outer) = &outcome else {
            panic!("expected a legacy review: {outcome:?}");
        };
        let outer = std::str::from_utf8(outer).unwrap().to_owned();
        let review = result(outcome);
        assert_eq!(review["state"], "review");
        assert_eq!(review["sections"][0]["value"], reply["card_section"]);
        assert_eq!(review["sections"][0]["flow"], reply["flows"][0]["flow"]);

        let id = review["review_id"].as_str().unwrap();
        let saved = f.store().catalog_review(id).unwrap().unwrap();
        assert_eq!(saved.reply(), review);
        assert_eq!(saved.digest, review["review_digest"]);
        let saved = f.store().catalog_install_card(id).unwrap().unwrap();
        assert_eq!(saved.facts[crate::WRITER_MODULE], expected_facts);
        assert!(!outer.contains("\"asks\""));
        outer_replies.push(outer.replace(id, "<review-1>"));
        samples.extend(records.into_iter().map(|row| row.replace(id, "<review-1>")));

        // The v2 flow validator refuses inline scripts before reading
        // card_facts, whether or not a proof row contains asks.
        let refused = f
            .op(
                Principal::Direct,
                PREPARE,
                json!({"change":{"add":{"name":KEEPER,"version":"2.0.0"}},"review":"v2"}),
            )
            .await;
        let HandlerOutcome::ErrorWithDetail {
            code,
            detail,
            message,
        } = refused
        else {
            panic!("expected the legacy flow view to be refused: {refused:?}");
        };
        assert_eq!(code, "consumer_unavailable");
        assert_eq!(
            message,
            format!("catalog consumer {} is unavailable", crate::WRITER_MODULE)
        );
        assert_eq!(
            detail,
            json!({"module_id":crate::WRITER_MODULE,"reason":"review_v2_unsupported"})
        );

        let waiting = tool_result(f.install_package(KEEPER).await);
        assert_eq!(waiting["state"], "waiting_for_approval", "{waiting}");
        let card = agent_requests_install_card(&f);
        assert_eq!(card["facts"][0]["value"], reply["card_section"]);
        let target = &card["scope"]["target"]["target"];
        assert_eq!(
            target["prepared"]["checks"][0]["card_facts"],
            expected_facts
        );
        let request = crate::consent_client::request_bytes("consent.request", &card).unwrap();
        let request = String::from_utf8(request).unwrap();
        assert!(!request.contains("\"asks\""));
        // This reference is freshly minted for every install proposal.
        let connect_ref = target["prepared"]["connect_ref"].as_str().unwrap();
        card_requests.push(request.replace(connect_ref, "<connect-ref-1>"));
    }
    assert_eq!(outer_replies[0], outer_replies[1]);
    assert_eq!(card_requests[0], card_requests[1]);
    published_file("catalog-flow-asks-v1", "keeper-v2-changed.json", samples);
}

#[tokio::test]
async fn catalog_install_compact_flow_omits_absent_and_out_of_scope_data() {
    let mut f = Fixture::flow().await;
    f.tools.handler.install_platform_override = Some("macos");
    serve_ability(&f.registry);

    *f.consumers.consumer.check_reply.lock().unwrap() = check_reply();
    let no_flows = request(FLOW_NAME, "no-flows");
    let review = result(f.op(Principal::Direct, SET, no_flows).await);
    assert_eq!(review["subject"]["kind"], "flow");
    assert_eq!(review["sections"][0]["value"], SECTION);
    assert!(review["sections"][0].get("flow").is_none());

    let module = f.consumers.consumer.clone();
    f.tools.handler.catalog_agent.consumers = Arc::new(Consumers {
        plugin: module.clone(),
        skill: module.clone(),
        plugin_state: Mutex::new("disabled"),
        other_kinds: &[catalog_consumer::FLOW, catalog_consumer::ABILITY],
        catalog_read: tokio::sync::Notify::new(),
    });
    send_flows(&f, json!([entry(FLOW_NAME, flow())]));
    let mut multi = request(FLOW_NAME, "two-checked-packages");
    multi["add"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":ABILITY,"version":"1.0.0"}));
    let multi_review = result(f.op(Principal::Direct, SET, multi.clone()).await);
    assert_eq!(multi_review["subject"]["kind"], "flow");
    assert_eq!(multi_review["sections"][0]["value"], SECTION);
    assert!(multi_review["sections"][0].get("flow").is_none());
    assert_eq!(
        module.calls.lock().unwrap().last().unwrap().1["packages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    send_flows(&f, json!([entry(ABILITY, flow())]));
    let non_flow = request(ABILITY, "non-flow-subject");
    let review = result(f.op(Principal::Direct, SET, non_flow).await);
    assert_eq!(review["subject"]["kind"], "ability");
    assert_eq!(review["sections"][0]["value"], SECTION);
    assert!(review["sections"][0].get("flow").is_none());
    assert_eq!(
        module.calls.lock().unwrap().last().unwrap().1["packages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let mut changed = flow();
    changed["extra"] = json!([{"label":"Web","value":"Read a web page"}]);
    send_flows(&f, json!([entry(FLOW_NAME, changed)]));
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    multi["approve"] = json!({"review_digest":multi_review["review_digest"]});
    assert_eq!(
        result(f.op(Principal::Direct, SET, multi).await)["noop"],
        false
    );
}

#[tokio::test]
async fn catalog_install_compact_flow_does_not_trigger_a_review_by_itself() {
    let mut f = Fixture::flow().await;
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":SECTION,"flows":[entry(FLOW_NAME, flow())],
    });
    let reply = result(
        f.op(Principal::Direct, SET, request(FLOW_NAME, "flows-only"))
            .await,
    );
    assert_eq!(reply["noop"], false);
    assert!(reply.get("review_id").is_none());
}

async fn refuses_flows(f: &Fixture, name: &str, case: &str, flows: Value) {
    send_flows(f, flows);
    let response = f.op(Principal::Direct, SET, request(name, case)).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = response else {
        panic!("{case}: expected a contract violation, got {response:?}");
    };
    assert_eq!(code, "consumer_contract_violation", "{case}");
    assert_eq!(detail["module_id"], crate::WRITER_MODULE, "{case}");
    assert_eq!(detail["field"], "flows", "{case}");
}

#[tokio::test]
async fn catalog_install_compact_flow_refuses_empty_access_lists() {
    let f = Fixture::flow().await;
    let valid = entry(FLOW_NAME, flow());
    for (case, field, list) in [
        ("empty-can-read", "can_read", json!([])),
        ("empty-can-change", "can_change", json!([])),
        ("blank-can-read", "can_read", json!([""])),
        ("whitespace-can-change", "can_change", json!(["   "])),
    ] {
        let mut malformed = valid.clone();
        malformed["flow"][field] = list;
        refuses_flows(&f, FLOW_NAME, case, json!([malformed])).await;
    }
}

#[tokio::test]
async fn catalog_install_compact_flow_refuses_invalid_consumer_replies() {
    let f = Fixture::flow().await;
    let valid = entry(FLOW_NAME, flow());
    let mut cases = vec![
        ("null-array", Value::Null),
        ("object-not-array", valid.clone()),
        ("invalid-entry", json!([42])),
        ("duplicate", json!([valid.clone(), valid.clone()])),
        (
            "unrequested-name",
            json!([entry("@example/unrequested-flow", flow())]),
        ),
    ];
    let mut wrong_version = valid.clone();
    wrong_version["version"] = json!("1.0.1");
    cases.push(("unrequested-version", json!([wrong_version])));
    for (case, field) in [
        ("missing-name", "name"),
        ("missing-version", "version"),
        ("missing-flow", "flow"),
    ] {
        let mut malformed = valid.clone();
        malformed.as_object_mut().unwrap().remove(field);
        cases.push((case, json!([malformed])));
    }
    for (case, field) in [
        ("extra-entry-member", "/"),
        ("extra-flow-member", "/flow"),
        ("extra-source-member", "/flow/source"),
        ("extra-access-member", "/flow/extra/0"),
    ] {
        let mut malformed = valid.clone();
        malformed["flow"]["extra"] = json!([{"label":"Web","value":"Read a web page"}]);
        let target = if field == "/" {
            &mut malformed
        } else {
            malformed.pointer_mut(field).unwrap()
        };
        target["unknown"] = json!(true);
        cases.push((case, json!([malformed])));
    }
    for (case, field, wrong) in [
        ("name-type", "/name", json!(123)),
        ("flow-type", "/flow", json!([])),
        ("title-type", "/flow/title", json!(7)),
        ("can-read-item-type", "/flow/can_read", json!([true])),
        (
            "access-type",
            "/flow/extra",
            json!([{"label":"Web","value":false}]),
        ),
        ("source-type", "/flow/source/language", json!({})),
    ] {
        let mut malformed = valid.clone();
        *malformed.pointer_mut(field).unwrap() = wrong;
        cases.push((case, json!([malformed])));
    }
    let mut unknown_flag = valid.clone();
    unknown_flag["flow"]["notifies_only_this_alfonso"] = json!(true);
    cases.push(("unknown-notifies", json!([unknown_flag])));
    let mut missing_purpose = valid.clone();
    missing_purpose["flow"]
        .as_object_mut()
        .unwrap()
        .remove("purpose");
    cases.push(("missing-purpose", json!([missing_purpose])));
    let mut missing_source_text = valid.clone();
    missing_source_text["flow"]["source"]
        .as_object_mut()
        .unwrap()
        .remove("text");
    cases.push(("missing-source-text", json!([missing_source_text])));

    let mut boundary = valid;
    boundary["flow"]["source"]["text"] = json!("");
    let overhead = entorhinal_catalog::jcs::to_string(&boundary).unwrap().len();
    boundary["flow"]["source"]["text"] = json!("a".repeat(16 * 1024 - overhead));
    send_flows(&f, json!([boundary.clone()]));
    let offered = result(
        f.op(Principal::Direct, SET, request(FLOW_NAME, "at-byte-limit"))
            .await,
    );
    assert_eq!(offered["state"], "review");
    boundary["flow"]["source"]["text"] = json!("a".repeat(16 * 1024 - overhead + 1));
    cases.push(("over-byte-limit", json!([boundary])));
    for (case, reply) in cases {
        refuses_flows(&f, FLOW_NAME, case, reply).await;
    }

    let skill = Fixture::new().await;
    refuses_flows(&skill, NAME, "undeclared-empty-flows", json!([])).await;
    refuses_flows(
        &skill,
        NAME,
        "undeclared-flows",
        json!([entry(NAME, flow())]),
    )
    .await;
}
