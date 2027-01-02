use super::*;
use crate::catalog_agent::tests::app_install::{configure_first_party, AppConfirmation};
use crate::catalog_install_target::review_v2::PREPARE;
use entorhinal_catalog::{archive, sha256_hex};

const NAME: &str = "@cortexkit/ability-install-check";
const CEREBELLUM: &str = "cerebellum";
const LABEL: &str = "Browser and Computer Use";
const LISTING: &str = "/v1/packages/cortexkit/ability-install-check";
const CHECK: &str = "catalog_consumer.check";
const CHECK_V1: &str =
    include_str!("../../tests/fixtures/ability-install-review-v1/check.request.json");
const REPLY_V1: &str =
    include_str!("../../tests/fixtures/ability-install-review-v1/check.reply.json");
const CHECK_V2: &str =
    include_str!("../../tests/fixtures/ability-install-review-v1/check-widened.request.json");
const REPLY_V2: &str =
    include_str!("../../tests/fixtures/ability-install-review-v1/check-widened.reply.json");
const CHECK_V1_WITH_ASKS: &str =
    include_str!("../../tests/fixtures/ability-install-review-package-asks/check.request.json");
const REPLY_V1_WITH_ASKS: &str =
    include_str!("../../tests/fixtures/ability-install-review-package-asks/check.reply.json");
const CHECK_V2_WITH_ASKS: &str = include_str!(
    "../../tests/fixtures/ability-install-review-package-asks/check-widened.request.json"
);
const REPLY_V2_WITH_ASKS: &str = include_str!(
    "../../tests/fixtures/ability-install-review-package-asks/check-widened.reply.json"
);

struct RecordedAbility {
    reply: Mutex<String>,
    checks: Mutex<Vec<Value>>,
}

struct AbilityDiscovery(Arc<RecordedAbility>);

#[async_trait]
impl ConsumerDiscovery for AbilityDiscovery {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(
            DaemonSnapshot::new(
                1,
                vec![],
                vec![
                    json!({"module_id":CEREBELLUM,"display_name":LABEL,"state":"running",
                "ready":true,"roles":[consumer_role()],"control_ops":[],
                "capabilities":{"provides":[catalog_consumer::ABILITY],"requires":[]}}),
                ],
            )
            .catalog,
        ))
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        assert_eq!(module, CEREBELLUM);
        Ok(self.0.clone())
    }
}

#[async_trait]
impl LogTransport for RecordedAbility {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        match method {
            CHECK => {
                self.checks.lock().unwrap().push(params);
                // The source files end in a newline that is not part of the frame.
                let reply = self.reply.lock().unwrap();
                Ok(reply.strip_suffix('\n').unwrap().as_bytes().to_vec())
            }
            "catalog_consumer.prefetch" => Ok(br#"{"result":{"ready":true}}"#.to_vec()),
            _ => panic!("unexpected consumer method {method}"),
        }
    }
}

// Serve small synthetic packages rather than the original Cerebellum archives.
// Their test-certified records still go through normal registry verification.
fn ability_version(registry: &FakeRegistry, version: &str, sites: &[&str]) -> Value {
    let ability = json!({"sites":sites}).to_string();
    let files: [(&str, &[u8]); 3] = [
        ("install-check.wasm", b"\0asm\x01\0\0\0"),
        ("ability.json", ability.as_bytes()),
        ("GUIDE.md", b"Install check.\n"),
    ];
    let manifest = json!({
        "schema":"ck-package/v1","name":NAME,"version":version,"kind":"ability",
        "summary":"Install check","license":"MIT","source":"https://example.invalid/install-check",
        "requires":{"capabilities":[],"packages":{}},
        "files":files.map(|(path,bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})),
        "body":{
            "ability":{"module":"install-check.wasm","manifest":"ability.json","actions":{"reads":1,"acts":0},"platforms":["macos"]},
            "capability":{"tag":"ability:cortexkit.install_check/v1","title":"Install check","summary":"Install check","guide":"GUIDE.md"}
        }
    }).to_string();
    let members = std::iter::once(archive::Member::regular("ck.json", manifest.as_bytes()))
        .chain(files.map(|(path, bytes)| archive::Member::regular(path, bytes)))
        .collect::<Vec<_>>();
    let archive = archive::write(&members).unwrap();
    let archive_sha256 = sha256_hex(&archive);
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let status_key = &statements["keys"]["registry_status"][0];
    let mut record = vectors("record")["valid"][0]["record"].clone();
    record["name"] = json!(NAME);
    record["version"] = json!(version);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(archive_sha256);
    record["archive_bytes"] = json!(archive.len());
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(NAME);
    status["version"] = json!(version);
    status["publisher_key"] = publisher["fingerprint"].clone();
    status["archive_sha256"] = json!(archive_sha256);
    let signature = signed(record.clone(), publisher)["signature"].clone();
    registry.serve(
        &format!("{LISTING}/{version}/ck.json"),
        Reply::bytes(manifest),
    );
    registry.serve(
        &format!("/v1/archives/{archive_sha256}"),
        Reply::bytes(archive),
    );
    json!({"version":version,"record":record,"signature":signature,"status":signed(status,status_key)})
}

fn list_versions(registry: &FakeRegistry, versions: &[Value]) {
    registry.serve(
        LISTING,
        Reply::bytes(json!({"name":NAME,"versions":versions}).to_string()),
    );
}

fn assert_checks(consumer: &RecordedAbility, recorded: &str, version: &Value) {
    let request: Value = serde_json::from_str(recorded).unwrap();
    assert_eq!(request["method"], CHECK);
    let mut packages = request["params"]["packages"].clone();
    let package = packages[0].as_object_mut().unwrap();
    for digest in ["manifest_sha256", "archive_sha256"] {
        assert_ne!(package[digest], version["record"][digest]);
        package.insert(digest.into(), version["record"][digest].clone());
    }
    package.extend([
        (
            "publisher_fingerprint".into(),
            version["status"]["record"]["publisher_key"].clone(),
        ),
        (
            "range".into(),
            json!(format!("={}", version["version"].as_str().unwrap())),
        ),
        ("trust".into(), json!("trusted")),
        ("capabilities".into(), json!([])),
        ("has_scripts".into(), json!(false)),
        ("root_certified".into(), json!(true)),
    ]);
    let checks = std::mem::take(&mut *consumer.checks.lock().unwrap());
    assert!(
        !checks.is_empty(),
        "the ability consumer must receive a check"
    );
    for params in checks {
        assert_eq!(params["packages"], packages);
        assert!(params.get("agent_id").is_none());
    }
}

fn assert_review(review: &Value, version: &str, recorded_reply: &str) {
    let reply: Value = serde_json::from_str(recorded_reply).unwrap();
    assert_eq!(review["state"], "review");
    assert_eq!(
        review["subject"],
        json!({"name":NAME,"version":version,"kind":"ability"})
    );
    assert_eq!(review["publisher"]["first_party"], true);
    assert_eq!(
        review["sections"],
        json!([{
            "label":format!("Abilities ({LABEL})"),"value":reply["result"]["card_section"],
        }])
    );
    assert_eq!(review["presence"], false);
    assert!(review.get("picks").is_none());
    assert!(review.get("needs").is_none());
}

#[track_caller]
fn replay_response(outcome: HandlerOutcome, method: &str, recording: &str) -> Vec<u8> {
    let HandlerOutcome::Response(bytes) = outcome else {
        panic!("{method} refused {recording}: {outcome:?}");
    };
    bytes
}

fn mask_review_id(bytes: &[u8], id: &str) -> String {
    // Both handlers mint a fresh ID. Compare the original wire bytes apart
    // from that field, leaving the digest and the rest of the payload intact.
    std::str::from_utf8(bytes).unwrap().replacen(
        &format!("\"review_id\":\"{id}\""),
        "\"review_id\":\"<review-id>\"",
        1,
    )
}

struct Replay {
    v2_reply: String,
    v2_digest: String,
    legacy_reply: String,
    legacy_card: Vec<u8>,
}

async fn replay_ability_review(
    version: &str,
    sites: &[&str],
    request: &str,
    reply: &str,
    recording: &str,
) -> Replay {
    let mut f = Fixture::new().await;
    configure_first_party(&mut f);
    f.tools.handler.install_platform_override = Some("macos");
    let consumer = Arc::new(RecordedAbility {
        reply: Mutex::new(reply.to_owned()),
        checks: Mutex::default(),
    });
    f.tools.handler.catalog_agent.consumers = Arc::new(AbilityDiscovery(consumer.clone()));
    let release = ability_version(&f.registry, version, sites);
    list_versions(&f.registry, std::slice::from_ref(&release));

    let change = json!({"add":{"name":NAME,"version":version}});
    let v2_bytes = replay_response(
        f.op(
            Principal::Direct,
            PREPARE,
            json!({"change":change,"review":"v2"}),
        )
        .await,
        PREPARE,
        recording,
    );
    assert_checks(&consumer, request, &release);
    let v2: Value = serde_json::from_slice::<Value>(&v2_bytes).unwrap()["result"].clone();
    let recorded: Value = serde_json::from_str(reply).unwrap();
    assert_eq!(v2["state"], "review");
    assert_eq!(v2["complete"], true, "{recording}: {v2}");
    assert_eq!(v2["packages"][0]["status"], "added");
    assert_eq!(v2["sections"][0]["module_id"], CEREBELLUM);
    assert_eq!(
        v2["sections"][0]["text"],
        recorded["result"]["card_section"]
    );
    let v2_id = v2["review_id"].as_str().unwrap();
    let stored = f.store().catalog_review_v2(v2_id).unwrap().unwrap();
    let (built, no_new_asks) = f
        .tools
        .handler
        .install_work()
        .without_trust_writes()
        .build_automatic_review_for_test(
            &serde_json::from_value(change).unwrap(),
            stored.internal["connect_ref"].as_str().unwrap(),
        )
        .await
        .unwrap_or_else(|error| panic!("rebuilding {recording} failed: {error:?}"));
    assert_checks(&consumer, request, &release);
    assert_eq!(built.digest, stored.digest);
    assert_eq!(v2["review_digest"], stored.digest);
    assert!(no_new_asks.is_empty(), "{recording}: {no_new_asks:?}");

    let legacy_bytes = replay_response(
        f.op(
            Principal::Direct,
            SET,
            json!({"request_key":"ability-pinned","add":[{"name":NAME,"version":version}]}),
        )
        .await,
        SET,
        recording,
    );
    let legacy: Value = serde_json::from_slice::<Value>(&legacy_bytes).unwrap()["result"].clone();
    assert_review(&legacy, version, reply);
    assert_checks(&consumer, request, &release);
    let legacy_id = legacy["review_id"].as_str().unwrap();
    let card_status = crate::catalog_card_status::METHOD;
    let legacy_card = replay_response(
        f.op(
            crate::tests::reserved(CEREBELLUM),
            card_status,
            json!({"card_id":legacy_id}),
        )
        .await,
        card_status,
        recording,
    );
    let card: Value = serde_json::from_slice(&legacy_card).unwrap();
    assert_eq!(card["result"]["state"], "pending");
    assert_eq!(
        card["result"]["facts"][CEREBELLUM],
        recorded["result"]["card_facts"]
    );

    Replay {
        v2_reply: mask_review_id(&v2_bytes, v2_id),
        v2_digest: stored.digest,
        legacy_reply: mask_review_id(&legacy_bytes, legacy_id),
        legacy_card,
    }
}

async fn assert_package_asks_replay(
    file: &str,
    version: &str,
    sites: &[&str],
    request: &str,
    new: &str,
) {
    let mut reply: Value = serde_json::from_str(new).unwrap();
    assert!(reply["result"].get("facts").is_none());
    let package_asks = reply["result"]
        .as_object_mut()
        .unwrap()
        .remove("package_asks");
    assert_eq!(
        package_asks,
        Some(json!([{"package":NAME,"version":version,"asks":true}])),
        "{file} must exercise the first-install asks decision"
    );
    let without_asks = format!("{}\n", serde_json::to_string(&reply).unwrap());
    let baseline = replay_ability_review(
        version,
        sites,
        request,
        &without_asks,
        &format!("without-asks {file}"),
    )
    .await;
    let replayed =
        replay_ability_review(version, sites, request, new, &format!("new {file}")).await;
    assert_eq!(replayed.v2_digest, baseline.v2_digest, "{file}: v2 digest");
    assert_eq!(replayed.v2_reply, baseline.v2_reply, "{file}: v2 app reply");
    assert_eq!(
        replayed.legacy_reply, baseline.legacy_reply,
        "{file}: legacy app reply"
    );
    assert_eq!(
        replayed.legacy_card, baseline.legacy_card,
        "{file}: legacy card proof"
    );
}

#[tokio::test]
async fn catalog_install_target_ability_review_package_asks_initial() {
    assert_package_asks_replay(
        "check.reply.json",
        "1.1.0",
        &["https://example.com"],
        CHECK_V1_WITH_ASKS,
        REPLY_V1_WITH_ASKS,
    )
    .await;
}

#[tokio::test]
async fn catalog_install_target_ability_review_package_asks_widened() {
    assert_package_asks_replay(
        "check-widened.reply.json",
        "1.1.1",
        &["https://example.com", "https://example.org"],
        CHECK_V2_WITH_ASKS,
        REPLY_V2_WITH_ASKS,
    )
    .await;
}

#[tokio::test]
async fn catalog_install_target_ability_review_served_vectors() {
    let mut f = Fixture::new().await;
    configure_first_party(&mut f);
    f.tools.handler.install_platform_override = Some("macos");
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let consumer = Arc::new(RecordedAbility {
        reply: Mutex::new(REPLY_V1.to_owned()),
        checks: Mutex::default(),
    });
    f.tools.handler.catalog_agent.consumers = Arc::new(AbilityDiscovery(consumer.clone()));
    let v1 = ability_version(&f.registry, "1.0.0", &["https://example.com"]);
    list_versions(&f.registry, std::slice::from_ref(&v1));

    let mut records = Vec::new();
    let pinned = call(
        &f,
        &mut records,
        "initial",
        Principal::Direct,
        SET,
        json!({"request_key":"ability-pinned","add":[{"name":NAME,"version":"1.0.0"}]}),
    )
    .await;
    assert!(
        matches!(pinned, HandlerOutcome::Response(_)),
        "initial review failed: {pinned:?}"
    );
    let pinned = result(pinned);
    assert_review(&pinned, "1.0.0", REPLY_V1);
    assert_checks(&consumer, CHECK_V1, &v1);

    // A separate edit omits the version, allowing a real change in resolution
    // without changing the offered arguments or pretending 1.0.0 has new bytes.
    let input = json!({"request_key":"ability-latest","add":[{"name":NAME}]});
    let floating = result(
        call(
            &f,
            &mut records,
            "initial-unpinned",
            Principal::Direct,
            SET,
            input.clone(),
        )
        .await,
    );
    assert_review(&floating, "1.0.0", REPLY_V1);
    assert_checks(&consumer, CHECK_V1, &v1);

    let v2 = ability_version(
        &f.registry,
        "1.0.1",
        &["https://example.com", "https://example.org"],
    );
    list_versions(&f.registry, &[v1, v2.clone()]);
    *consumer.reply.lock().unwrap() = REPLY_V2.to_owned();
    let mut approval = input;
    approval["approve"] = json!({"review_digest":floating["review_digest"]});
    let changed = call(
        &f,
        &mut records,
        "changed",
        Principal::Direct,
        SET,
        approval.clone(),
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
    assert_eq!(code, "review_changed", "{replacement}");
    assert_review(&replacement, "1.0.1", REPLY_V2);
    assert_ne!(replacement["review_digest"], floating["review_digest"]);
    assert_checks(&consumer, CHECK_V2, &v2);
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());

    approval["approve"]["review_digest"] = replacement["review_digest"].clone();
    let approved = result(
        call(
            &f,
            &mut records,
            "approved",
            Principal::Direct,
            SET,
            approval,
        )
        .await,
    );
    assert_eq!(approved["noop"], false);
    assert_checks(&consumer, CHECK_V2, &v2);
    {
        let calls = confirm.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0.as_deref(), Some(SET));
    }

    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("ability-ready".into()), 110)
        .await
        .unwrap());
    crate::served_vectors::make_install_generation_legacy(&f.store(), "ability-ready");
    let generation = result(
        call(
            &f,
            &mut records,
            "generation",
            crate::tests::reserved(CEREBELLUM),
            GENERATION,
            json!({}),
        )
        .await,
    );
    let ready = &generation["ready"][0];
    assert_eq!(ready["state"], "ready");
    assert_eq!(ready["card_id"], replacement["review_id"]);
    assert_eq!(ready["pin_digest"], approved["pin_digest"]);
    let closure = ready["closure"].as_array().unwrap();
    assert_eq!(closure.len(), 1);
    let ability = &closure[0];
    assert_eq!(ability["name"], NAME);
    assert_eq!(ability["version"], "1.0.1");
    assert_eq!(ability["kind"], "ability");
    assert_eq!(ability["installed_by"], "person");
    assert_eq!(ability["publisher"]["first_party"], true);
    let incarnation = ability["incarnation"].as_str().unwrap();
    assert_eq!(
        generation["locked"],
        json!([{"name":NAME,"incarnation":incarnation}])
    );
    assert!(incarnation.len() == 32 && incarnation.bytes().all(|c| c.is_ascii_hexdigit()));
    for record in &mut records {
        *record = record.replace(incarnation, &format!("{:032x}", 4));
    }
    publish(
        "ability-review.json",
        "catalog-install-target-v1",
        records,
        &[
            &pinned["review_id"],
            &floating["review_id"],
            &replacement["review_id"],
        ],
    );
}
