use super::*;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

const EXCHANGES: &[u8] =
    include_bytes!("../../../../tests/fixtures/mc-memory-pack-asks-v1/exchanges.json");
const MODULE: &str = "magic-context";
const VERSION: &str = "1.1.0";

enum Expected {
    Prepared { no_new_asks: bool },
    Refused { code: &'static str, retryable: bool },
}

fn assert_consumer_closure(case: &str, active: &Value, request: &Value) {
    let active = active.as_array().unwrap();
    let incoming = &request["params"]["packages"][0];
    if case == "first-install" {
        assert!(active.is_empty());
        assert!(incoming.get("replaces").is_none());
        return;
    }

    assert_eq!(active.len(), 1);
    // The consumer saw the newer pin by the time the stale request arrived.
    let compared = if case == "replaces-mismatch" {
        assert_ne!(incoming["replaces"]["version"], active[0]["version"]);
        incoming
    } else {
        &incoming["replaces"]
    };
    for field in [
        "name",
        "version",
        "kind",
        "archive_sha256",
        "manifest_sha256",
    ] {
        assert_eq!(
            compared[field], active[0][field],
            "{case}: active pin {field}"
        );
    }
}

fn assert_request(case: &str, mut recorded: Value, checked: &Value) {
    // Magic Context recorded these requests before Entorhinal listed the
    // optional reply features it accepts.
    assert!(recorded["params"].get("accepts").is_none(), "{case}");
    recorded["params"]["accepts"] = json!(["flow.growth_text", "picks.note", "picks.preselected"]);
    // The signed registry fixture has different archives than Magic Context's
    // in-memory packages. Entorhinal also sends the full held package entry.
    let package = &mut recorded["params"]["packages"][0];
    let publisher = package["publisher_fingerprint"].clone();
    package["archive_sha256"] =
        json!("458d428b798151ba562730e308e1f1e19614a72df4eebf470fc481da402a2dea");
    package["manifest_sha256"] =
        json!("bfad68f4962764eb95b438087b8abe1a5c2134bc5fc3038f87c4217f7a9ec353");
    if let Some(held) = package.get_mut("replaces") {
        held["archive_sha256"] =
            json!("0225ce93b61a94af3ad4873c9edf672b93e5e74692a2fce692aa623a8ec4ce6a");
        held["manifest_sha256"] =
            json!("6672bd453b913e94c16ce6474b9a4f68717f2f62c5b2512792ac39f855fd0595");
        held["capabilities"] = json!([]);
        held["has_scripts"] = json!(false);
        held["publisher_fingerprint"] = publisher;
        held["range"] = json!("=1.0.0");
        held["role"] = json!("project");
        held["root"] = json!(true);
        held["root_certified"] = json!(false);
        held["trust"] = json!("first_contact");
    }
    assert_eq!(
        request_bytes(CHECK, checked),
        recorded.to_string(),
        "{case}"
    );
}

async fn replay(case: &str, expected: Expected) {
    let exchanges: Vec<Value> = serde_json::from_slice(EXCHANGES).unwrap();
    let exchange = exchanges.iter().find(|row| row["case"] == case).unwrap();
    assert_eq!(exchange["outcome"], "response");
    let request: Value = serde_json::from_str(exchange["request_bytes"].as_str().unwrap()).unwrap();
    assert_consumer_closure(case, &exchange["active_packages"], &request);
    let reply_bytes = exchange["reply_bytes"]
        .as_str()
        .unwrap()
        .as_bytes()
        .to_vec();
    let reply: Value = serde_json::from_slice(&reply_bytes).unwrap();

    let installed = case != "first-install";
    let V2 { f, modules, .. } = auto_updates::memory_profile_fixture(installed).await;
    modules.memory_check_replaces.store(true, Ordering::Relaxed);
    let op = if installed { "update" } else { "add" };
    let refresh = fixed_refresh(&f, case, section_change(op, PACK, VERSION)).await;
    let checks_before = modules.checks(MODULE).len();
    modules.answer_bytes(MODULE, move |_| reply_bytes.clone());
    let outcome = app(&f, PREPARE, refresh.clone()).await;
    let checks = modules.checks(MODULE);
    assert_eq!(checks.len(), checks_before + 1, "{case}");
    assert_request(case, request, &checks[checks_before]);

    match expected {
        Expected::Prepared { no_new_asks } => {
            let prepared = result(outcome);
            assert_eq!(prepared["state"], "review", "{case}: {prepared}");
            assert_eq!(prepared["complete"], true, "{case}: {prepared}");
            let change = serde_json::from_value(refresh["change"].clone()).unwrap();
            let (built, packages) = f
                .tools
                .handler
                .install_work()
                .without_trust_writes()
                .build_automatic_review_for_test(&change, CONNECT_REF)
                .await
                .unwrap();
            assert_eq!(built.digest, prepared["review_digest"]);
            assert_eq!(
                packages,
                no_new_asks
                    .then(|| (PACK.to_owned(), VERSION.to_owned()))
                    .into_iter()
                    .collect::<BTreeSet<_>>(),
                "{case}"
            );
            if no_new_asks {
                assert_same_review_without_asks(&f, &modules, refresh, prepared, reply).await;
            }
        }
        Expected::Refused { code, retryable } => {
            let error = refusal(outcome);
            assert_eq!(error["code"], code, "{case}: {error}");
            assert_eq!(error["detail"]["module_id"], MODULE);
            assert_eq!(error["detail"]["refusals"], reply["result"]["refusals"]);
            if retryable {
                assert_eq!(error["detail"]["reason"], "replaced_package_unavailable");
                assert_eq!(error["detail"]["retryable"], true);
            } else {
                assert!(error["detail"].get("retryable").is_none());
            }
            let previous = f
                .store()
                .catalog_review_v2(refresh["replaces"].as_str().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(previous.replaced_by, None);
        }
    }
}

async fn assert_same_review_without_asks(
    f: &Fixture,
    modules: &Modules,
    mut refresh: Value,
    with: Value,
    mut reply: Value,
) {
    let asks = reply["result"]
        .as_object_mut()
        .unwrap()
        .remove("package_asks");
    assert_eq!(
        asks,
        Some(json!([{"package":PACK,"version":VERSION,"asks":false}]))
    );
    let without_asks = serde_json::to_vec(&reply).unwrap();
    modules.answer_bytes(MODULE, move |_| without_asks.clone());
    refresh["replaces"] = with["review_id"].clone();
    let without = result(app(f, PREPARE, refresh).await);

    let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    let stored = |review: &Value| {
        db.query_row(
            "SELECT body_json, internal_json, digest FROM catalog_review_v2 WHERE review_id=?1",
            [review["review_id"].as_str().unwrap()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .unwrap()
    };
    assert_eq!(with["review_digest"], without["review_digest"]);
    assert_eq!(stored(&with), stored(&without));
}

#[tokio::test]
async fn catalog_mc_memory_pack_asks_update_no_asks() {
    replay("update-no-asks", Expected::Prepared { no_new_asks: true }).await;
}

#[tokio::test]
async fn catalog_mc_memory_pack_asks_update_added_task() {
    replay(
        "update-added-task",
        Expected::Prepared { no_new_asks: false },
    )
    .await;
}

#[tokio::test]
async fn catalog_mc_memory_pack_asks_first_install() {
    replay("first-install", Expected::Prepared { no_new_asks: false }).await;
}

#[tokio::test]
async fn catalog_mc_memory_pack_asks_replaces_mismatch() {
    replay(
        "replaces-mismatch",
        Expected::Refused {
            code: "consumer_refused",
            retryable: false,
        },
    )
    .await;
}

#[tokio::test]
async fn catalog_mc_memory_pack_asks_replaced_package_unavailable() {
    replay(
        "replaced-package-unavailable",
        Expected::Refused {
            code: "consumer_unavailable",
            retryable: true,
        },
    )
    .await;
}
