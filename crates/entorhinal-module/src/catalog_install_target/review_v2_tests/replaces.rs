use super::*;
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

fn plugin_facts(params: &Value, from: Option<&str>) -> Value {
    let facts: Vec<_> = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|pkg| pkg["status"] != "present")
        .map(|pkg| {
            let connector = (pkg["name"] == LINEAR).then(|| {
                let (url, writes) = if pkg["version"] == AFTER { (NEW_URL, 2) } else { (LINEAR_URL, 1) };
                json!({"name":"Linear","reads":2,"tools":"reviewed","url":url,"writes":writes})
            });
            let update = from.map(|version| json!({"from_version":version,"keeps_access":false,
                "rows":[{"after":NEW_URL,"before":LINEAR_URL,"change":"changed","label":"url"}]}));
            json!({"package":pkg["name"],"version":pkg["version"],"connector":connector,"update":update,
                "choices":[],"needs":[],"warnings":[]})
        })
        .collect();
    json!({"ok":true,"review":"compact/v2","facts":facts})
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
    let before = plugin_version(&f.registry, LINEAR, BEFORE, LINEAR_URL, None, Some(1));
    list_section_versions(&f.registry, LINEAR, std::slice::from_ref(&before));
    let review = result(app(&f, PREPARE, add(LINEAR)).await);
    assert_eq!(review["complete"], true);
    let initial = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
    assert!(initial.get("replaces").is_none());
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-plugin-before-update")).await)["state"],
        "applied"
    );
    let after = plugin_version(&f.registry, LINEAR, AFTER, NEW_URL, None, Some(2));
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
    const BASE: &str = "@cortexkit/plugin-base-skills";
    const ROOT: &str = "@cortexkit/plugin-dependent";
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    modules.answer("plexus", |params| plugin_facts(params, None));
    let base = section_package(
        &f.registry,
        BASE,
        BEFORE,
        "plugin",
        "Base skills",
        json!({"skills":[],"flows":[]}),
        &[],
    );
    list_section_versions(&f.registry, BASE, &[base]);
    let refresh = fixed_refresh(&f, "first-install", add(BASE)).await;
    let review = result(app(&f, PREPARE, refresh).await);
    let initial = modules.checks("plexus").pop().unwrap();
    assert!(initial["packages"][0].get("replaces").is_none());
    assert!(initial["packages"][0].get("status").is_none());
    publish_check("first-install.json", &initial, None);
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-base-plugin")).await)["state"],
        "applied"
    );

    let manifest = json!({"schema":"ck-package/v1","name":ROOT,"version":BEFORE,"kind":"plugin",
        "summary":"Depends on the base skills","license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":{(BASE):"=1.0.0"}},"body":{"skills":[],"flows":[]},"files":[]}).to_string();
    let archive =
        archive::write(&[archive::Member::regular("ck.json", manifest.as_bytes())]).unwrap();
    let root = serve_signed_archive(
        &f.registry,
        ROOT,
        BEFORE,
        manifest,
        archive,
        Value::Null,
        &vectors("statements")["keys"]["cortexkit_publish"][0],
    );
    list_section_versions(&f.registry, ROOT, &[root]);
    let refresh = fixed_refresh(&f, "present-dependency", add(ROOT)).await;
    result(app(&f, PREPARE, refresh).await);
    let checked = modules.checks("plexus").pop().unwrap();
    let packages = checked["packages"].as_array().unwrap();
    assert_eq!(packages.len(), 2);
    let present = packages.iter().find(|row| row["name"] == BASE).unwrap();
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
