use super::*;

#[path = "replaces/memory_pack_asks.rs"]
mod memory_pack_asks;
use std::sync::atomic::Ordering;

#[path = "replaces/phone.rs"]
mod phone;

pub(super) const CAPABILITY: &str = "ck-catalog-consumer-check-replaces/v1";
const BEFORE: &str = "1.0.0";
const AFTER: &str = "2.0.0";
const DIR: &str = "catalog-consumer-replaces-v1";
const CONNECT_REF: &str = "0123456789abcdef0123456789abcdef";
const CHECK: &str = "catalog_consumer.check";
const MISMATCH_REASON: &str =
    "replaces_mismatch: the installed plugin does not match replaces by version and both digests";
const UNAVAILABLE_REASON: &str =
    "replaced_package_unavailable: could not review the replaced package (catalog_read_failed: Entorhinal route unavailable)";
const BASE_SKILLS: &str = "@cortexkit/plugin-base-skills";
const DEPENDENT: &str = "@cortexkit/plugin-dependent";
// Linear 1.0.0 differs from the published 2.0.0 only by this server address.
const SSE_URL: &str = "https://mcp.linear.app/sse";
const DEPENDENT_URL: &str = "https://mcp.example.com/dependent/mcp";

// The Linear plugin as published from plexus commit 04573168, byte for byte.
const PLEXUS_MANIFEST: &str =
    include_str!("../../../tests/fixtures/plexus-linear-04573168/ck.json");
const PLEXUS_CONNECTOR: &str =
    include_str!("../../../tests/fixtures/plexus-linear-04573168/connector.json");
const PLEXUS_GUIDE: &str = include_str!("../../../tests/fixtures/plexus-linear-04573168/GUIDE.md");

// A stand-in for Service Connections' check reply for these packages: OAuth
// connectors whose tools come from the server. Service Connections ran the
// Linear 1.0.0 to 2.0.0 update through its real handler; the update fact and
// its `needs` below copy that reply exactly. Every connector here signs in
// through the `mcp` OAuth profile at its server address, so each connector
// fact needs that sign-in, with or without an update.
fn plugin_facts(params: &Value, from: Option<&str>) -> Value {
    let facts: Vec<_> = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|pkg| pkg["status"] != "present")
        .map(|pkg| {
            let connector = match pkg["name"].as_str() {
                Some(LINEAR) if pkg["version"] == AFTER => Some(("Linear", LINEAR_URL)),
                Some(LINEAR) => Some(("Linear", SSE_URL)),
                Some(DEPENDENT) => Some(("Dependent", DEPENDENT_URL)),
                _ => None,
            }
            .map(|(name, url)| json!({"name":name,"tools":"from_server","url":url}));
            let needs: Vec<_> = connector
                .iter()
                .map(|connector| json!({"provider":"mcp","resource":connector["url"]}))
                .collect();
            let update = from.map(|version| {
                json!({"from_version":version,"keeps_access":false,"rows":[
                    {"after":LINEAR_URL,"before":SSE_URL,"change":"changed","label":"url"},
                    {"after":{"provider":"mcp","resource":LINEAR_URL},
                        "before":{"provider":"mcp","resource":SSE_URL},"change":"changed","label":"sign_in"}]})
            });
            json!({"package":pkg["name"],"version":pkg["version"],"connector":connector,"update":update,
                "choices":[],"needs":needs,"warnings":[]})
        })
        .collect();
    json!({"ok":true,"review":"compact/v2","facts":facts})
}

/// Serves `@cortexkit/plugin-linear` built from the published plexus files.
/// 2.0.0 keeps every file byte for byte and changes only the `ck.json`
/// version. 1.0.0 keeps the published `ck.json` (already version 1.0.0) and
/// changes only the server address in `connector.json`, plus that file's
/// digest in `ck.json`, so an update review reports a changed URL and the
/// matching change of the sign-in address.
fn linear_release(registry: &FakeRegistry, version: &str) -> Value {
    let published = sha256_hex(PLEXUS_CONNECTOR.as_bytes());
    // The copied files must still match the digests the published manifest lists.
    assert!(PLEXUS_MANIFEST.contains(&published));
    assert!(PLEXUS_MANIFEST.contains(&sha256_hex(PLEXUS_GUIDE.as_bytes())));
    let (manifest, connector) = if version == AFTER {
        let manifest =
            PLEXUS_MANIFEST.replacen("\"version\": \"1.0.0\"", "\"version\": \"2.0.0\"", 1);
        (manifest, PLEXUS_CONNECTOR.to_owned())
    } else {
        let connector = PLEXUS_CONNECTOR.replacen(LINEAR_URL, SSE_URL, 1);
        // Both addresses have the same length, so the listed byte count holds.
        assert_eq!(connector.len(), PLEXUS_CONNECTOR.len());
        let manifest = PLEXUS_MANIFEST.replacen(&published, &sha256_hex(connector.as_bytes()), 1);
        (manifest, connector)
    };
    assert!(manifest.contains(&format!("\"version\": \"{version}\"")));
    serve_plugin_archive(
        registry,
        manifest,
        &[
            ("connector.json", connector.as_bytes()),
            ("GUIDE.md", PLEXUS_GUIDE.as_bytes()),
        ],
    )
}

/// Serves `@cortexkit/plugin-dependent` 1.0.0. Its connector manifest is the
/// published Linear one with its own key, name, description and address.
fn dependent_release(registry: &FakeRegistry) -> Value {
    let connector = PLEXUS_CONNECTOR
        .replacen("cortexkit__linear", "cortexkit__dependent", 1)
        .replacen("\"name\": \"Linear\"", "\"name\": \"Dependent\"", 1)
        .replacen(
            "Issues, projects, and team planning.",
            "Work that builds on the base skills.",
            1,
        )
        .replacen("Linear hosts", "The service hosts", 1)
        .replacen(LINEAR_URL, DEPENDENT_URL, 1);
    assert!(!connector.contains("inear"), "{connector}");
    let guide = "# Dependent\n\nThe tools come from the service itself and may change. Tools that change data ask the person for approval first.\n";
    let files = [
        ("connector.json", connector.as_bytes()),
        ("GUIDE.md", guide.as_bytes()),
    ];
    let manifest = json!({
        "schema":"ck-package/v1","name":DEPENDENT,"version":BEFORE,"kind":"plugin",
        "summary":"Depends on the base skills","license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":{(BASE_SKILLS):"=1.0.0"}},
        "files":files.iter().map(|(path,bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})).collect::<Vec<_>>(),
        "body":{"skills":[],"flows":[],
            "connector":{"manifest":"connector.json","auth":{"method":"oauth","oauth_profile":"mcp"},"tools":"from_server"},
            "capability":{"tag":"plugin:cortexkit.dependent/v1","title":"Dependent",
                "summary":"Depends on the base skills","guide":"GUIDE.md"}},
    });
    let manifest = serde_json::to_string_pretty(&manifest).unwrap() + "\n";
    serve_plugin_archive(registry, manifest, &files)
}

// These fixtures model releases signed before Amendment 17 required plugin.json.
fn serve_plugin_archive(
    registry: &FakeRegistry,
    manifest: String,
    files: &[(&str, &[u8])],
) -> Value {
    let members = std::iter::once(archive::Member::regular("ck.json", manifest.as_bytes()))
        .chain(
            files
                .iter()
                .map(|(path, bytes)| archive::Member::regular(path, bytes)),
        )
        .collect::<Vec<_>>();
    let bytes = archive::write(&members).unwrap();
    let parsed = entorhinal_catalog::record::parse_manifest(manifest.as_bytes()).unwrap();
    serve_signed_archive(
        registry,
        &parsed.name,
        &parsed.version,
        manifest,
        bytes,
        Value::Null,
        &vectors("statements")["keys"]["cortexkit_publish"][0],
    )
}

async fn installed_plugin() -> (V2, Value) {
    let V2 {
        mut f,
        modules,
        confirm,
    } = v2_fixture().await;
    configure_first_party(&mut f);
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    modules.answer("plexus", |params| plugin_facts(params, None));
    let before = linear_release(&f.registry, BEFORE);
    list_section_versions(&f.registry, LINEAR, std::slice::from_ref(&before));
    let review = result(app(&f, PREPARE, add(LINEAR)).await);
    assert_eq!(review["complete"], true);
    let initial = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
    assert!(initial.get("replaces").is_none());
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-plugin-before-update")).await)["state"],
        "applied"
    );
    let after = linear_release(&f.registry, AFTER);
    list_section_versions(&f.registry, LINEAR, &[before, after]);
    (
        V2 {
            f,
            modules,
            confirm,
        },
        initial,
    )
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_sends_exact_installed_entry() {
    let (V2 { mut f, modules, .. }, initial) = installed_plugin().await;
    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let review = result(app(&f, PREPARE, section_change("update", LINEAR, AFTER)).await);
    assert_eq!(review["update"]["rows"][0]["from"]["version"], BEFORE);
    let update = modules.checks("plexus").pop().unwrap();
    assert_eq!(update["packages"][0]["version"], AFTER);
    assert_eq!(update["packages"][0]["replaces"], initial);
    f.tools.handler.participant_discovery = Arc::new(crate::fake_daemon::FakeDaemon::new(
        crate::fake_daemon::DaemonSnapshot::new(
            1,
            vec![],
            vec![
                json!({"module_id":"plexus","ready":true,"roles":[consumer_role()],
                "control_ops":[],"capabilities":{"provides":[catalog_consumer::PLUGIN,CAPABILITY],"requires":[]}}),
            ],
        ),
    ));
    let replaced = &update["packages"][0]["replaces"];
    let read = result(
        f.op(
            crate::tests::reserved("plexus"),
            "catalog.read_member",
            json!({"archive_sha256":replaced["archive_sha256"],"path":"ck.json"}),
        )
        .await,
    );
    use base64::Engine as _;
    let manifest = base64::engine::general_purpose::STANDARD
        .decode(read["bytes"].as_str().unwrap())
        .unwrap();
    assert_eq!(sha256_hex(&manifest), replaced["manifest_sha256"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&manifest).unwrap()["version"],
        BEFORE
    );
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_refuses_null_update() {
    let (V2 { f, .. }, _) = installed_plugin().await;
    let store = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    let review_count = || {
        store
            .query_row("SELECT count(*) FROM catalog_review_v2", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    let before = review_count();
    let error = refusal(app(&f, PREPARE, section_change("update", LINEAR, AFTER)).await);
    assert_eq!(error["code"], "consumer_contract_violation");
    assert_eq!(review_count(), before);
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_refuses_wrong_update_version() {
    let (V2 { f, modules, .. }, _) = installed_plugin().await;
    modules.answer("plexus", |params| plugin_facts(params, Some("0.9.0")));
    let error = refusal(app(&f, PREPARE, section_change("update", LINEAR, AFTER)).await);
    assert_eq!(error["code"], "consumer_contract_violation");
    assert_eq!(error["detail"]["field"], "facts");
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_other_unavailable_apply_ages_out() {
    use entorhinal_core::catalog_review_v2::ATTEMPT_RETENTION_MS;

    let V2 {
        mut f,
        modules,
        confirm,
    } = v2_fixture().await;
    let review = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    let key = "flow-consumer-unavailable";
    let args = apply(&review, key);
    modules.answer(
        "basal",
        |_| json!({"ok":true,"card_section":"Old flow reply"}),
    );
    let error = refusal(app(&f, APPLY, args.clone()).await);
    assert_eq!(error["code"], "consumer_unavailable");
    assert_eq!(error["detail"]["reason"], "review_v2_unsupported");
    assert_eq!(error["detail"]["retryable"], true);

    modules.answer("basal", automations(scripts()));
    let checked = modules.checks("basal").len();
    assert_eq!(refusal(app(&f, APPLY, args).await), error);
    assert_eq!(modules.checks("basal").len(), checked);
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(installed(&f).is_empty());

    f.tools.handler.clock = || clock() + ATTEMPT_RETENTION_MS;
    let status = result(app(&f, STATUS, json!({"request_key":key})).await);
    assert_eq!(
        status,
        json!({"state":"refused","code":"consumer_unavailable"})
    );
    f.tools.handler.clock = || clock() + ATTEMPT_RETENTION_MS + 1;
    for selector in [
        json!({"request_key":key}),
        json!({"review_id":review["review_id"]}),
    ] {
        assert_eq!(
            result(app(&f, STATUS, selector).await),
            json!({"state":"unknown"})
        );
    }
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_legacy_target_update() {
    let (V2 { f, modules, .. }, initial) = installed_plugin().await;
    modules.answer(
        "plexus",
        |_| json!({"ok":true,"card_section":"Review the update"}),
    );
    let params = json!({"request_key":"legacy-update","update":{"name":LINEAR,"version":AFTER}});
    result(f.op(Principal::Direct, SET, params.clone()).await);
    let recorded = modules.checks("plexus").pop().unwrap();
    assert!(recorded.get("review").is_none());
    // Consent-card consumers refuse a pick `note`, so this request accepts none.
    assert!(recorded.get("accepts").is_none());
    assert_eq!(recorded["packages"][0]["replaces"], initial);
    for (index, (reason, code)) in [
        ("replaces_mismatch", "consumer_refused"),
        ("replaced_package_unavailable", "consumer_unavailable"),
        (
            "  replaced_package_unavailable  : could not read: missing",
            "consumer_unavailable",
        ),
        (
            "unexpected: replaced_package_unavailable",
            "consumer_refused",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        modules.answer("plexus", move |_| check_refusal(reason));
        let mut request = params.clone();
        request["request_key"] = json!(format!("legacy-refusal-{index}"));
        let error = refusal(f.op(Principal::Direct, SET, request).await);
        assert_eq!(error["code"], code);
        assert_eq!(
            error["detail"]["retryable"] == true,
            code == "consumer_unavailable"
        );
        assert_eq!(
            error["detail"]["refusals"],
            check_refusal(reason)["refusals"]
        );
    }
}

fn check_refusal(reason: &str) -> Value {
    json!({"ok":false,"refusals":[{"package":LINEAR,"reason":reason}]})
}

// Review refreshes reuse their connection reference. Seed a fixed reference on
// a scratch-store copy of a real review so the served request needs no masking.
async fn fixed_refresh(f: &Fixture, case: &str, mut params: Value) -> Value {
    let review = result(app(f, PREPARE, params.clone()).await);
    let store = f.store();
    let mut previous = store
        .catalog_review_v2(review["review_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    previous.id = format!("review-{case}");
    previous.internal["connect_ref"] = json!(CONNECT_REF);
    store
        .catalog_review_v2_save(&previous, None, None, clock)
        .unwrap();
    params["replaces"] = json!(previous.id);
    params
}

fn request_bytes(method: &str, params: &Value) -> String {
    serde_json::to_string(&json!({"method":method,"params":params})).unwrap()
}

fn publish_check(file: &str, params: &Value, extra: Option<Value>) {
    assert_eq!(params["connect_ref"], CONNECT_REF);
    let mut record = extra.unwrap_or_else(|| json!({}));
    record["request_bytes"] = json!(request_bytes(CHECK, params));
    published_file(DIR, file, vec![format!("  {record}")]);
}

fn archive_sample(f: &Fixture, pin: &Value) {
    let name = pin["name"]
        .as_str()
        .unwrap()
        .strip_prefix("@cortexkit/")
        .unwrap();
    let version = pin["version"].as_str().unwrap();
    let digest = pin["archive_sha256"].as_str().unwrap();
    let bytes =
        entorhinal_core::catalog_blob::read_verified(f.store().store_folder(), digest).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(DIR)
        .join("packages")
        .join(format!("{name}-{version}.tar"));
    if std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1") {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        println!("wrote {}", path.display());
    }
    let published =
        std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(sha256_hex(&published), digest, "{}", path.display());
    let members = archive::read(&published).unwrap();
    assert_eq!(
        sha256_hex(members["ck.json"]),
        pin["manifest_sha256"],
        "{}",
        path.display()
    );
    let manifest = entorhinal_catalog::record::parse_manifest(members["ck.json"])
        .unwrap_or_else(|error| panic!("{}: {error:?}", path.display()));
    assert_eq!(manifest.name, pin["name"]);
    assert_eq!(manifest.version, version);
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_update_vectors() {
    let (V2 { f, modules, .. }, initial) = installed_plugin().await;
    let change = section_change("update", LINEAR, AFTER);
    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let refresh = fixed_refresh(&f, "update-opted-in", change.clone()).await;
    result(app(&f, PREPARE, refresh).await);
    let mut opted_in = modules.checks("plexus").pop().unwrap();
    assert_eq!(opted_in["packages"][0]["replaces"], initial);
    archive_sample(&f, &opted_in["packages"][0]["replaces"]);
    archive_sample(&f, &opted_in["packages"][0]);
    publish_check("update.json", &opted_in, None);

    modules
        .plugin_check_replaces
        .store(false, Ordering::Relaxed);
    modules.answer("plexus", |params| plugin_facts(params, None));
    let refresh = fixed_refresh(&f, "update-not-opted-in", change).await;
    let review = result(app(&f, PREPARE, refresh).await);
    assert_eq!(review["sections"][0]["facts"][0]["update"], Value::Null);
    let not_opted_in = modules.checks("plexus").pop().unwrap();
    opted_in["packages"][0]
        .as_object_mut()
        .unwrap()
        .remove("replaces");
    assert_eq!(not_opted_in, opted_in);
    publish_check("update-without-capability.json", &not_opted_in, None);
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_first_install_and_present_vectors() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    modules.answer("plexus", |params| plugin_facts(params, None));
    let base = section_package(
        &f.registry,
        BASE_SKILLS,
        BEFORE,
        "plugin",
        "Base skills",
        json!({"skills":[],"flows":[]}),
        &[],
    );
    list_section_versions(&f.registry, BASE_SKILLS, &[base]);
    let refresh = fixed_refresh(&f, "first-install", add(BASE_SKILLS)).await;
    let review = result(app(&f, PREPARE, refresh).await);
    let initial = modules.checks("plexus").pop().unwrap();
    assert!(initial["packages"][0].get("replaces").is_none());
    assert!(initial["packages"][0].get("status").is_none());
    publish_check("first-install.json", &initial, None);
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-base-plugin")).await)["state"],
        "applied"
    );

    let root = dependent_release(&f.registry);
    list_section_versions(&f.registry, DEPENDENT, &[root]);
    let refresh = fixed_refresh(&f, "present-dependency", add(DEPENDENT)).await;
    result(app(&f, PREPARE, refresh).await);
    let checked = modules.checks("plexus").pop().unwrap();
    let packages = checked["packages"].as_array().unwrap();
    assert_eq!(packages.len(), 2);
    let present = packages
        .iter()
        .find(|row| row["name"] == BASE_SKILLS)
        .unwrap();
    let mut expected = initial["packages"][0].clone();
    expected["status"] = json!("present");
    assert_eq!(present, &expected);
    assert!(packages.iter().all(|row| row.get("replaces").is_none()));
    for package in packages {
        archive_sample(&f, package);
    }
    publish_check("present-dependency.json", &checked, None);
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_refusal_vectors() {
    let (V2 { f, modules, .. }, initial) = installed_plugin().await;
    for (case, reason, code, retryable) in [
        ("null-update", None, "consumer_contract_violation", false),
        (
            "replaces-mismatch",
            Some(MISMATCH_REASON),
            "consumer_refused",
            false,
        ),
        (
            "replaced-package-unavailable",
            Some(UNAVAILABLE_REASON),
            "consumer_unavailable",
            true,
        ),
    ] {
        modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
        let refresh = fixed_refresh(&f, case, section_change("update", LINEAR, AFTER)).await;
        modules.answer("plexus", move |params| match reason {
            Some(reason) => check_refusal(reason),
            None => plugin_facts(params, None),
        });
        let error = refusal(app(&f, PREPARE, refresh.clone()).await);
        assert_eq!(error["code"], code);
        assert_eq!(error["detail"]["retryable"] == true, retryable);
        if let Some(reason) = reason {
            assert_eq!(
                error["detail"]["refusals"],
                check_refusal(reason)["refusals"]
            );
        }
        let stored = f
            .store()
            .catalog_review_v2(refresh["replaces"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(stored.replaced_by, None);
        let params = modules.checks("plexus").pop().unwrap();
        assert_eq!(params["packages"][0]["replaces"], initial);
        let reply = reason.map_or_else(|| plugin_facts(&params, None), check_refusal);
        publish_check(
            &format!("{case}.json"),
            &params,
            Some(json!({
                "consumer_reply_bytes":json!({"result":reply}).to_string(),
                "review_request_bytes":request_bytes(PREPARE, &refresh),
                "review_refusal_bytes":error.to_string(),
            })),
        );
    }
}
