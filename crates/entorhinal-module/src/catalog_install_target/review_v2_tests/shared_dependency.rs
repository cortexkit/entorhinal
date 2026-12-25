//! Adds and updates that require a higher version of a dependency shared by
//! installed roots. Other selected roots stay exact; a dependency moves only
//! when it must, and only within every dependent's range.
use super::*;
use std::sync::atomic::Ordering;

#[path = "hire_review.rs"]
mod hire_review;
#[path = "shared_dependency/registry_requests.rs"]
mod registry_requests;

const BASE: &str = "@example/persona-session";
const CHAT: &str = "@example/persona-session-chat";
const CODE: &str = "@example/persona-session-code";
const WEB: &str = "@example/persona-session-code-web";
const STRICT: &str = "@example/persona-session-strict";

/// A signed plugin release that requires `requires` and nothing else.
pub(super) fn release(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    requires: &[(&str, &str)],
) -> Value {
    let readme = format!("{name} {version}\n");
    let packages: serde_json::Map<_, _> = requires
        .iter()
        .map(|(package, range)| ((*package).to_owned(), json!(range)))
        .collect();
    let manifest = json!({
        "schema":"ck-package/v1","name":name,"version":version,"kind":"plugin",
        "summary":"Session stand-in","license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":packages},"body":{"skills":[],"flows":[]},
        "files":[{"path":"README.md","sha256":sha256_hex(readme.as_bytes()),"bytes":readme.len()}],
    })
    .to_string();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("README.md", readme.as_bytes()),
    ])
    .unwrap();
    let key = vectors("record")["keys"]["trusted"].clone();
    serve_signed_archive(registry, name, version, manifest, bytes, Value::Null, &key)
}

/// Lists `releases` of `name`; each release is a version and its requirements.
pub(super) fn list(registry: &FakeRegistry, name: &str, releases: &[(&str, &[(&str, &str)])]) {
    let rows: Vec<_> = releases
        .iter()
        .map(|(version, requires)| release(registry, name, version, requires))
        .collect();
    list_section_versions(registry, name, &rows);
}

/// Plexus answers v2 facts, carrying `update.from_version` for each package
/// it was asked to compare with an installed release, and plain text to the
/// generation check.
pub(super) fn plexus(params: &Value) -> Value {
    if params["review"] != "compact/v2" {
        return json!({"ok":true,"card_section":"Session stand-ins"});
    }
    let facts: Vec<_> = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|pkg| pkg["status"] != "present")
        .map(|pkg| {
            let update = pkg
                .get("replaces")
                .map(|held| json!({"from_version":held["version"],"keeps_access":true,"rows":[]}));
            json!({"package":pkg["name"],"version":pkg["version"],"connector":null,
                "update":update,"choices":[],"needs":[],"warnings":[]})
        })
        .collect();
    json!({"ok":true,"review":"compact/v2","facts":facts})
}

pub(super) fn update(name: &str, version: &str) -> Value {
    json!({"change":{"update":{"name":name,"version":version}},"review":"v2"})
}

/// Prepares and activates the applied selection, so the next review can apply.
pub(super) async fn activate(f: &Fixture, generation: &'static str) {
    prepare_generation(f, generation).await;
    let acked = result(
        f.op(
            crate::tests::reserved("plexus"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":generation}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active", "{acked}");
}

pub(super) async fn install(f: &Fixture, name: &str, generation: &'static str) {
    install_version(f, name, "1.0.0", generation).await;
}

async fn install_version(f: &Fixture, name: &str, version: &str, generation: &'static str) {
    let review = result(app(f, PREPARE, section_change("add", name, version)).await);
    assert_eq!(review["complete"], true, "{review}");
    let key = format!("install-{name}");
    assert_eq!(
        result(app(f, APPLY, apply(&review, &key)).await)["state"],
        "applied"
    );
    activate(f, generation).await;
}

pub(super) async fn apply_update(f: &Fixture, name: &str, version: &str, generation: &'static str) {
    let review = result(app(f, PREPARE, update(name, version)).await);
    assert_eq!(review["complete"], true, "{review}");
    let key = format!("update-{name}-{version}");
    assert_eq!(
        result(app(f, APPLY, apply(&review, &key)).await)["state"],
        "applied"
    );
    activate(f, generation).await;
}

pub(super) fn version_of(f: &Fixture, name: &str) -> String {
    installed(f)
        .into_iter()
        .find(|(package, _)| package == name)
        .unwrap_or_else(|| panic!("{name} is not installed"))
        .1
}

/// Installs `roots` at 1.0.0 while only base 1.0.0 is published, then
/// publishes 1.0.1 of every package. Each 1.0.1 requires `^1.0.1` of the
/// packages its 1.0.0 required.
async fn installed_sessions(roots: &[&str]) -> V2 {
    let v2 = v2_fixture().await;
    v2.modules
        .plugin_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules.answer("plexus", plexus);
    let registry = &v2.f.registry;
    let one: &[(&str, &str)] = &[(BASE, "^1.0.0")];
    let two: &[(&str, &str)] = &[(BASE, "^1.0.1")];
    let web_one: &[(&str, &str)] = &[(BASE, "^1.0.0"), (CODE, "^1.0.0")];
    let web_two: &[(&str, &str)] = &[(BASE, "^1.0.1"), (CODE, "^1.0.1")];
    list(registry, BASE, &[("1.0.0", &[])]);
    for name in [CHAT, CODE] {
        list(registry, name, &[("1.0.0", one)]);
    }
    list(registry, WEB, &[("1.0.0", web_one)]);
    list(registry, STRICT, &[("1.0.0", &[(BASE, "=1.0.0")])]);
    for (root, generation) in roots
        .iter()
        .zip(["install-first", "install-second", "install-third"])
    {
        install(&v2.f, root, generation).await;
    }
    assert_eq!(version_of(&v2.f, BASE), "1.0.0");
    list(registry, BASE, &[("1.0.0", &[]), ("1.0.1", &[])]);
    for name in [CHAT, CODE] {
        list(registry, name, &[("1.0.0", one), ("1.0.1", two)]);
    }
    list(registry, WEB, &[("1.0.0", web_one), ("1.0.1", web_two)]);
    v2
}

#[tokio::test]
async fn catalog_update_moves_a_shared_dependency_and_reviews_the_move() {
    let V2 { f, modules, .. } = installed_sessions(&[CHAT, CODE, WEB]).await;
    let before = installed(&f);

    let review = result(app(&f, PREPARE, update(CHAT, "1.0.1")).await);
    assert_eq!(review["complete"], true, "{review}");
    assert_eq!(installed(&f), before, "a review must not change the pins");
    let row = |name: &str| {
        review["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap_or_else(|| panic!("{name} missing from {review}"))
            .clone()
    };
    for name in [CHAT, BASE] {
        let row = row(name);
        assert_eq!(row["status"], "updated", "{row}");
        assert_eq!(row["version"], "1.0.1", "{row}");
        assert_eq!(row["from_version"], "1.0.0", "{row}");
    }
    let mut rows: Vec<_> = review["update"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["package"].as_str().unwrap().to_owned(),
                row["from"]["version"].as_str().unwrap().to_owned(),
                row["to"]["version"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    rows.sort();
    assert_eq!(
        rows,
        [
            (BASE.to_owned(), "1.0.0".to_owned(), "1.0.1".to_owned()),
            (CHAT.to_owned(), "1.0.0".to_owned(), "1.0.1".to_owned()),
        ]
    );
    let check = modules.checks("plexus").pop().unwrap();
    let checked = |name: &str| {
        check["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|pkg| pkg["name"] == name)
            .unwrap_or_else(|| panic!("{name} missing from {check}"))
            .clone()
    };
    let base = checked(BASE);
    assert_eq!(base["version"], "1.0.1");
    assert_eq!(base["replaces"]["version"], "1.0.0");

    assert_eq!(
        result(app(&f, APPLY, apply(&review, "update-chat")).await)["state"],
        "applied"
    );
    assert_eq!(version_of(&f, CHAT), "1.0.1");
    assert_eq!(version_of(&f, BASE), "1.0.1");
    assert_eq!(version_of(&f, CODE), "1.0.0");
    assert_eq!(version_of(&f, WEB), "1.0.0");
}

#[tokio::test]
async fn catalog_update_never_moves_another_root_and_updates_roots_one_at_a_time() {
    let V2 { f, .. } = installed_sessions(&[CHAT, CODE, WEB]).await;
    let before = installed(&f);
    let error = refusal(app(&f, PREPARE, update(WEB, "1.0.1")).await);
    assert_eq!(error["code"], "pin_conflict", "{error}");
    assert_eq!(
        error["detail"],
        json!({"code":"pin_conflict","package":CODE,"pinned_version":"1.0.0",
            "range":"^1.0.1","requested_by":format!("{WEB}@1.0.1")})
    );
    assert_eq!(installed(&f), before);

    apply_update(&f, CODE, "1.0.1", "update-code").await;
    assert_eq!(version_of(&f, CODE), "1.0.1");
    assert_eq!(version_of(&f, BASE), "1.0.1");
    apply_update(&f, WEB, "1.0.1", "update-web").await;
    apply_update(&f, CHAT, "1.0.1", "update-chat").await;
    for name in [BASE, CHAT, CODE, WEB] {
        assert_eq!(version_of(&f, name), "1.0.1", "{name}");
    }
}

#[tokio::test]
async fn catalog_update_refuses_a_dependency_move_another_dependent_rejects() {
    let V2 { f, .. } = installed_sessions(&[CHAT, STRICT]).await;
    let before = installed(&f);
    let error = refusal(app(&f, PREPARE, update(CHAT, "1.0.1")).await);
    assert_eq!(error["code"], "pin_conflict", "{error}");
    assert_eq!(
        error["detail"],
        json!({"code":"pin_conflict","package":BASE,"pinned_version":"1.0.0",
            "range":"^1.0.1","requested_by":format!("{CHAT}@1.0.1")})
    );
    assert_eq!(installed(&f), before);
}

#[tokio::test]
async fn catalog_add_lifts_a_held_shared_dependency_and_reviews_the_move() {
    let V2 { f, modules, .. } = v2_fixture().await;
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    modules.answer("plexus", plexus);
    list(&f.registry, BASE, &[("1.1.0", &[])]);
    for (name, generation) in [(CHAT, "initial-chat"), (CODE, "initial-code")] {
        list(&f.registry, name, &[("1.0.0", &[(BASE, "^1.1.0")])]);
        install(&f, name, generation).await;
    }
    let before = f.store().catalog_install_selection().unwrap();
    let held = before.closure.iter().find(|pin| pin.name == BASE).unwrap();
    assert!(!held.root);
    assert_eq!(held.version, "1.1.0");

    list(&f.registry, BASE, &[("1.1.0", &[]), ("1.2.0", &[])]);
    list(&f.registry, WEB, &[("1.0.0", &[(BASE, "^1.2.0")])]);
    let review = result(app(&f, PREPARE, add(WEB)).await);
    assert_eq!(review["complete"], true, "{review}");
    let base = review["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == BASE)
        .expect("the changed dependency is in the review");
    assert_eq!(base["status"], "updated");
    assert_eq!(base["from_version"], "1.1.0");
    assert_eq!(base["version"], "1.2.0");
    let update = &review["update"];
    assert_eq!(update["package"], WEB);
    let rows = update["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{update}");
    assert_eq!(rows[0]["package"], BASE);
    assert_eq!(rows[0]["from"]["version"], "1.1.0");
    assert_eq!(rows[0]["to"]["version"], "1.2.0");
    assert_eq!(update["used_by"], json!([]));
    assert_eq!(update["used_by_total"], 0);
    assert_eq!(update["truncated"], false);

    let check = modules.checks("plexus").pop().unwrap();
    let base = check["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|pkg| pkg["name"] == BASE)
        .expect("the changed dependency is sent to its consumer");
    assert_eq!(base["version"], "1.2.0");
    let replaces: entorhinal_core::catalog_agent::PreparedPackage =
        serde_json::from_value(base["replaces"].clone()).unwrap();
    assert_eq!(&replaces.pin, held);

    assert_eq!(f.store().catalog_install_selection().unwrap(), before);
    let applied = result(app(&f, APPLY, apply(&review, "add-web")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    let after = f.store().catalog_install_selection().unwrap();
    let base = after.closure.iter().find(|pin| pin.name == BASE).unwrap();
    assert_eq!(base.version, "1.2.0");
    assert!(!base.root);
    assert!(!after.pins.iter().any(|pin| pin.name == BASE));
    assert_eq!(version_of(&f, CHAT), "1.0.0");
    assert_eq!(version_of(&f, CODE), "1.0.0");
    assert_eq!(version_of(&f, WEB), "1.0.0");
}

#[tokio::test]
async fn catalog_add_refuses_a_held_shared_dependency_move_that_cannot_lift() {
    for (root, held, existing_range, added_range) in [
        (BASE, "1.1.0", None, "^1.2.0"),
        (CHAT, "1.1.0", Some("=1.1.0"), "^1.2.0"),
        (CHAT, "1.2.0", Some("^1.1.0"), "=1.1.0"),
    ] {
        let V2 { f, modules, .. } = v2_fixture().await;
        modules.plugin_check_replaces.store(true, Ordering::Relaxed);
        modules.answer("plexus", plexus);
        list(&f.registry, BASE, &[(held, &[])]);
        if let Some(range) = existing_range {
            list(&f.registry, CHAT, &[("1.0.0", &[(BASE, range)])]);
        }
        let version = if root == BASE { held } else { "1.0.0" };
        install_version(&f, root, version, "initial").await;
        let before = f.store().catalog_install_selection().unwrap();
        let base = before.closure.iter().find(|pin| pin.name == BASE).unwrap();
        assert_eq!(base.version, held);
        assert_eq!(base.root, root == BASE);

        list(&f.registry, BASE, &[("1.1.0", &[]), ("1.2.0", &[])]);
        list(&f.registry, WEB, &[("1.0.0", &[(BASE, added_range)])]);
        let error = refusal(app(&f, PREPARE, add(WEB)).await);
        assert_eq!(error["code"], "pin_conflict", "{error}");
        assert_eq!(
            error["detail"],
            json!({"code":"pin_conflict","package":BASE,"pinned_version":held,
                "range":added_range,"requested_by":format!("{WEB}@1.0.0")})
        );
        assert_eq!(f.store().catalog_install_selection().unwrap(), before);
    }
}

const INTERLOCKED: [&str; 4] = [BASE, CHAT, CODE, WEB];

fn offer_interlocked(registry: &FakeRegistry, publish_patch: bool) {
    for (name, needs) in [
        (BASE, None),
        (CHAT, Some(BASE)),
        (CODE, Some(BASE)),
        (WEB, Some(CODE)),
    ] {
        let held: Vec<_> = needs.map(|dep| (dep, "=1.0.0")).into_iter().collect();
        let patch: Vec<_> = needs.map(|dep| (dep, "^1.0.1")).into_iter().collect();
        let mut releases = vec![("1.0.0", held.as_slice())];
        if publish_patch {
            releases.push(("1.0.1", patch.as_slice()));
        }
        list(registry, name, &releases);
    }
}

fn multi_update(names: &[&str]) -> Value {
    let rows: Vec<_> = names
        .iter()
        .map(|name| json!({"name":name,"version":"1.0.1"}))
        .collect();
    json!({"change":{"update":rows},"review":"v2"})
}

#[tokio::test]
async fn catalog_review_v2_updates_interlocked_roots_in_one_generation() {
    let V2 {
        f,
        modules,
        confirm,
    } = v2_fixture().await;
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    modules.answer("plexus", plexus);
    offer_interlocked(&f.registry, false);
    for (root, generation) in INTERLOCKED.iter().zip(["base", "chat", "code", "web"]) {
        install(&f, root, generation).await;
    }
    offer_interlocked(&f.registry, true);
    let before = installed(&f);
    assert_eq!(
        before,
        INTERLOCKED.map(|name| (name.to_owned(), "1.0.0".into()))
    );
    let prompt_count = confirm.calls.lock().unwrap().len();
    let generation = || {
        rusqlite::Connection::open(f.store().store_folder().join("store.db"))
            .unwrap()
            .query_row("SELECT MAX(seq) FROM registry_journal", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    let base_generation = generation();
    let mut records = Vec::new();
    for (root, case) in
        INTERLOCKED
            .iter()
            .zip(["single-base", "single-chat", "single-code", "single-web"])
    {
        let error = local(&f, &mut records, case, PREPARE, update(root, "1.0.1")).await;
        assert!(
            matches!(
                error["code"].as_str(),
                Some("pin_conflict" | "no_matching_version")
            ),
            "{root}: {error}"
        );
        if error["code"] == "pin_conflict" {
            assert_ne!(error["detail"]["range"], Value::Null, "{error}");
        } else {
            assert!(
                error["detail"]["ranges"]
                    .as_array()
                    .is_some_and(|ranges| ranges.len() >= 2),
                "{error}"
            );
        }
    }
    let prepared = local(
        &f,
        &mut records,
        "prepare",
        PREPARE,
        multi_update(&INTERLOCKED),
    )
    .await;
    assert_eq!(prepared["result"]["complete"], true, "{prepared}");
    let review = &prepared["result"];
    assert_eq!(installed(&f), before);
    assert_eq!(generation(), base_generation);
    assert_eq!(confirm.calls.lock().unwrap().len(), prompt_count);
    let args = apply(review, "update-interlocked");
    for (route, method) in [
        (bind(&f, 60, crate::tests::app_stamp()).await, APPLY),
        (
            bind(&f, 61, crate::tests::phone_stamp(None)).await,
            APPLY_CHECKED,
        ),
    ] {
        for (op, params) in [
            (GET, json!({"review_id":review["review_id"]})),
            (method, args.clone()),
        ] {
            let error = refusal(on_route(&f, route, op, &params).await);
            assert_eq!(error["code"], "invalid_params", "{error}");
            assert_eq!(error["detail"]["field"], "change.update");
        }
    }
    for (i, root) in INTERLOCKED.iter().enumerate() {
        let row = &review["packages"][i];
        assert_eq!(row["name"], *root);
        assert_eq!(row["status"], "updated");
        assert_eq!(row["version"], "1.0.1");
        assert_eq!(row["from_version"], "1.0.0");
        assert_eq!(review["update"]["rows"][i]["package"], *root);
        let facts = review["sections"][0]["facts"].as_array().unwrap();
        assert!(facts.iter().any(|fact| fact["package"] == *root
            && fact["version"] == "1.0.1"
            && fact["update"]["from_version"] == "1.0.0"));
    }
    let applied = local(&f, &mut records, "apply", APPLY, args.clone()).await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let replayed = local(&f, &mut records, "apply-replay", APPLY, args).await;
    assert_eq!(replayed, applied);
    assert_eq!(applied["result"]["generation"], base_generation + 1);
    assert_eq!(generation(), base_generation + 1);
    let updated = INTERLOCKED.map(|name| (name.to_owned(), "1.0.1".into()));
    assert_eq!(installed(&f), updated);
    activate(&f, "interlocked-batch").await;
    let (active, _) = f
        .store()
        .catalog_install_generations()
        .unwrap()
        .into_iter()
        .find(|(generation, _)| generation.state == "active")
        .unwrap();
    assert_eq!(active.generation_id, "interlocked-batch");
    assert_eq!(
        active
            .closure
            .into_iter()
            .map(|pin| (pin.name, pin.version))
            .collect::<Vec<_>>(),
        updated
    );
    let prompts = confirm.calls.lock().unwrap();
    assert_eq!(prompts.len(), prompt_count + 1);
    let (operation, summary, _) = &prompts[prompt_count];
    assert!(operation.is_none(), "third-party updates always prompt");
    assert_eq!(summary, "Update 4 packages?");
    publish("multi-update-direct.json", records);
}

#[tokio::test]
async fn catalog_review_v2_batch_update_validates_names_and_route() {
    let V2 { f, .. } = installed_sessions(&[WEB]).await;
    let too_many: Vec<_> = (0..17).map(|i| format!("@example/root-{i}")).collect();
    let mut range = multi_update(&[WEB]);
    range["change"]["update"][0]["version"] = json!("^1.0.1");
    for invalid in [
        multi_update(&[WEB, WEB]),
        multi_update(&[]),
        range,
        multi_update(&too_many.iter().map(String::as_str).collect::<Vec<_>>()),
    ] {
        let error = refusal(app(&f, PREPARE, invalid).await);
        assert_eq!(error["code"], "invalid_params", "{error}");
        assert_eq!(error["detail"]["field"], "change.update");
    }
    let params = multi_update(&[WEB, CODE]);
    for route in [
        bind(&f, 60, crate::tests::app_stamp()).await,
        bind(&f, 61, crate::tests::phone_stamp(None)).await,
    ] {
        let error = refusal(on_route(&f, route, PREPARE, &params).await);
        assert_eq!(error["code"], "invalid_params", "{error}");
        assert_eq!(error["detail"]["field"], "change.update");
    }
    let error = refusal(app(&f, PREPARE, multi_update(&[WEB, "@example/uninstalled"])).await);
    assert_eq!(error["code"], "not_a_root", "{error}");
    assert_eq!(error["message"], "only an installed package can be updated");
    assert_eq!(error["detail"]["package"], "@example/uninstalled");
}

#[tokio::test]
async fn catalog_review_v2_batch_update_keeps_other_roots_exact() {
    let V2 { f, modules, .. } = v2_fixture().await;
    modules.answer("plexus", plexus);
    offer_interlocked(&f.registry, false);
    for (root, generation) in [BASE, CHAT, CODE].into_iter().zip(["base", "chat", "code"]) {
        install(&f, root, generation).await;
    }
    offer_interlocked(&f.registry, true);
    let error = refusal(app(&f, PREPARE, multi_update(&[BASE, CHAT])).await);
    assert_eq!(error["code"], "pin_conflict", "{error}");
    assert_eq!(
        error["detail"],
        json!({"code":"pin_conflict","package":BASE,
        "pinned_version":"1.0.1","range":"=1.0.0","requested_by":format!("{CODE}@1.0.0")})
    );
}

/// Installs `roots` at 1.0.0 from the interlocked releases, whose 1.0.0 ranges
/// accept only 1.0.0 of their dependency, then publishes every 1.0.1.
async fn interlocked_sessions(roots: &[&str]) -> V2 {
    let v2 = v2_fixture().await;
    v2.modules
        .plugin_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules.answer("plexus", plexus);
    offer_interlocked(&v2.f.registry, false);
    for (root, generation) in roots.iter().zip(["install-first", "install-second"]) {
        install(&v2.f, root, generation).await;
    }
    offer_interlocked(&v2.f.registry, true);
    v2
}

fn roots_of(f: &Fixture) -> Vec<String> {
    let selection = f.store().catalog_install_selection().unwrap();
    let marked: Vec<_> = selection
        .closure
        .iter()
        .filter(|pin| pin.root)
        .map(|pin| pin.name.clone())
        .collect();
    let pinned: Vec<_> = selection.pins.into_iter().map(|pin| pin.name).collect();
    assert_eq!(marked, pinned, "pins and closure must agree on the roots");
    pinned
}

#[tokio::test]
async fn catalog_review_v2_batch_update_moves_a_root_with_its_dependencies() {
    let V2 { f, confirm, .. } = interlocked_sessions(&[WEB]).await;
    assert_eq!(roots_of(&f), [WEB]);
    let before = installed(&f);
    // The held releases refuse each other's new versions, so only a batch
    // that replaces them together resolves. A dependency is named first.
    let error = refusal(app(&f, PREPARE, update(CODE, "1.0.1")).await);
    assert_eq!(error["code"], "pin_conflict", "{error}");
    let review = result(app(&f, PREPARE, multi_update(&[CODE, WEB, BASE])).await);
    assert_eq!(review["complete"], true, "{review}");
    assert_eq!(installed(&f), before);
    assert_eq!(review["subject"]["name"], CODE);
    assert_eq!(review["update"]["package"], CODE);
    let packages = review["packages"].as_array().unwrap();
    let rows = review["update"]["rows"].as_array().unwrap();
    let facts = review["sections"][0]["facts"].as_array().unwrap();
    assert_eq!((packages.len(), rows.len(), facts.len()), (3, 3, 3));
    for (i, name) in [BASE, CODE, WEB].into_iter().enumerate() {
        assert_eq!(packages[i]["name"], name);
        assert_eq!(packages[i]["status"], "updated");
        assert_eq!(packages[i]["from_version"], "1.0.0");
        assert_eq!(packages[i]["version"], "1.0.1");
        assert_eq!(rows[i]["package"], name);
        assert!(facts.iter().any(|fact| fact["package"] == name
            && fact["version"] == "1.0.1"
            && fact["update"]["from_version"] == "1.0.0"));
    }
    let applied = result(app(&f, APPLY, apply(&review, "update-mixed")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    assert_eq!(
        confirm.calls.lock().unwrap().last().unwrap().1,
        "Update 3 packages?"
    );
    assert_eq!(
        installed(&f),
        [BASE, CODE, WEB].map(|name| (name.to_owned(), "1.0.1".into()))
    );
    assert_eq!(roots_of(&f), [WEB]);
    activate(&f, "mixed-batch").await;
}

#[tokio::test]
async fn catalog_review_v2_batch_update_refuses_a_dependency_another_root_rejects() {
    let V2 { f, .. } = interlocked_sessions(&[CHAT, WEB]).await;
    let before = installed(&f);
    let error = refusal(app(&f, PREPARE, multi_update(&[WEB, CODE, BASE])).await);
    assert_eq!(
        error["detail"],
        json!({"code":"pin_conflict","package":BASE,"pinned_version":"1.0.1",
            "range":"=1.0.0","requested_by":format!("{CHAT}@1.0.0")}),
        "{error}"
    );
    assert_eq!(error["code"], "pin_conflict");
    assert_eq!(installed(&f), before);
}

#[tokio::test]
async fn catalog_review_v2_batch_update_never_moves_a_requested_dependency_elsewhere() {
    let V2 { f, .. } = interlocked_sessions(&[WEB]).await;
    let before = installed(&f);
    // The new web release accepts only the held code, not the requested one.
    list(
        &f.registry,
        WEB,
        &[
            ("1.0.0", &[(CODE, "=1.0.0")]),
            ("1.0.1", &[(CODE, "=1.0.0")]),
        ],
    );
    let error = refusal(app(&f, PREPARE, multi_update(&[WEB, CODE, BASE])).await);
    assert_eq!(
        error["detail"],
        json!({"code":"pin_conflict","package":CODE,"pinned_version":"1.0.1",
            "range":"=1.0.0","requested_by":format!("{WEB}@1.0.1")}),
        "{error}"
    );
    assert_eq!(installed(&f), before);
}

#[tokio::test]
async fn catalog_review_v2_batch_update_refuses_a_dependency_that_would_leave() {
    let V2 { f, .. } = interlocked_sessions(&[WEB]).await;
    let before = installed(&f);
    // The new web release no longer needs code.
    list(
        &f.registry,
        WEB,
        &[("1.0.0", &[(CODE, "=1.0.0")]), ("1.0.1", &[])],
    );
    let error = refusal(app(&f, PREPARE, multi_update(&[WEB, CODE])).await);
    assert_eq!(error["code"], "install_lock_mismatch", "{error}");
    assert_eq!(installed(&f), before);
}

const FLOW_KEEPS: &str = "@cortexkit/flow-board-tidy";
const FLOW_WIDENS: &str = "@cortexkit/flow-remind-at";

fn flow_widening_growth() -> Value {
    json!([
        {"kind":"web_host_added","item":"new.example"},
        {"kind":"web_method_added","item":"new.example POST"},
    ])
}

/// Automations' `compact/v2` reply for the flow checks. Updated flows carry
/// their display `update` and a matching `card_facts` access comparison bound
/// to the checked release's basal id, flow revision and script hash; the
/// 1.0.0 install and present-flow views carry no `update`.
fn basal_flow_update_reply(params: &Value, scripts: &BTreeMap<String, Vec<u8>>) -> Value {
    if params["review"] != "compact/v2" {
        return json!({"ok":true,"card_section":"Automations"});
    }
    let mut flows = Vec::new();
    let mut card_facts = serde_json::Map::new();
    for package in params["packages"].as_array().unwrap() {
        let mut view = flow_view(package, scripts);
        view["flow"]["title"] = json!(if package["name"] == FLOW_KEEPS {
            "Board tidy"
        } else {
            "Remind at"
        });
        if package["version"] == "1.0.1" {
            let name = package["name"].as_str().unwrap();
            let keeps = name == FLOW_KEEPS;
            let access = if keeps {
                json!({"wider":false,"growth":[],"clears_values":false})
            } else {
                view["flow"]["can_change"] = json!(["Web requests to new.example (POST)"]);
                json!({"wider":true,"growth":flow_widening_growth(),"clears_values":false})
            };
            view["flow"]["update"] = if keeps {
                json!({"from_version":1,"changes":null,"rows":[]})
            } else {
                json!({
                    "from_version":1,
                    "changes":"Allow requests to the new endpoint.",
                    "rows":[{
                        "label":"Can change","change":"added","before":null,
                        "after":"Web requests to new.example (POST)",
                    }],
                })
            };
            card_facts.insert(
                name.to_owned(),
                json!({
                    "basal_id":entorhinal_catalog::names::map_name(name).unwrap().id,
                    "version":2,
                    "code_hash":sha256_hex(&scripts[name]),
                    "update":access,
                }),
            );
        }
        flows.push(view);
    }
    json!({"ok":true,"review":"compact/v2","flows":flows,"card_facts":card_facts})
}

fn flow_patch_release(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    script: &[u8],
    revision: u64,
) -> Value {
    flow_release_needing(
        registry,
        name,
        version,
        "flow.js",
        script,
        None,
        FlowOptions {
            revision: Some(revision),
            ..Default::default()
        },
    )
}

#[tokio::test]
async fn catalog_review_v2_multi_update_flows_vectors() {
    let V2 {
        mut f,
        modules,
        confirm,
    } = v2_fixture().await;
    configure_first_party(&mut f);
    modules.flow_check_replaces.store(true, Ordering::Relaxed);
    let scripts = BTreeMap::from([
        (FLOW_KEEPS.to_owned(), board_tidy_script()),
        (FLOW_WIDENS.to_owned(), remind_at_script()),
    ]);
    let old = [
        flow_patch_release(&f.registry, FLOW_KEEPS, "1.0.0", &scripts[FLOW_KEEPS], 1),
        flow_patch_release(&f.registry, FLOW_WIDENS, "1.0.0", &scripts[FLOW_WIDENS], 1),
    ];
    let new = [
        flow_patch_release(&f.registry, FLOW_KEEPS, "1.0.1", &scripts[FLOW_KEEPS], 2),
        flow_patch_release(&f.registry, FLOW_WIDENS, "1.0.1", &scripts[FLOW_WIDENS], 2),
    ];
    list_section_versions(&f.registry, FLOW_KEEPS, &old[..1]);
    list_section_versions(&f.registry, FLOW_WIDENS, &old[1..]);
    let basal_scripts = scripts.clone();
    modules.answer("basal", move |params| {
        basal_flow_update_reply(params, &basal_scripts)
    });

    for (name, generation) in [
        (FLOW_KEEPS, "install-keeps"),
        (FLOW_WIDENS, "install-widens"),
    ] {
        let review = result(app(&f, PREPARE, add(name)).await);
        assert_eq!(review["complete"], true, "{review}");
        assert_eq!(
            result(app(&f, APPLY, apply(&review, &format!("install-{name}"))).await)["state"],
            "applied"
        );
        prepare_generation(&f, generation).await;
        let acked = result(
            f.op(
                crate::tests::reserved("basal"),
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":generation}),
            )
            .await,
        );
        assert_eq!(acked["generation"]["state"], "active", "{acked}");
    }
    assert_eq!(
        installed(&f),
        [FLOW_KEEPS, FLOW_WIDENS].map(|name| (name.to_owned(), "1.0.0".to_owned()))
    );
    list_section_versions(&f.registry, FLOW_KEEPS, &[old[0].clone(), new[0].clone()]);
    list_section_versions(&f.registry, FLOW_WIDENS, &[old[1].clone(), new[1].clone()]);
    confirm.calls.lock().unwrap().clear();

    let before = installed(&f);
    let mut records = Vec::new();
    let prepared = local(
        &f,
        &mut records,
        "prepare",
        PREPARE,
        multi_update(&[FLOW_KEEPS, FLOW_WIDENS]),
    )
    .await;
    let review = &prepared["result"];
    assert_eq!(review["complete"], true, "{prepared}");
    assert_eq!(
        installed(&f),
        before,
        "preparing a review must not change pins"
    );
    assert!(
        confirm.calls.lock().unwrap().is_empty(),
        "prepare does not prompt"
    );

    let basal_section = review["sections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|section| section["module_id"] == "basal")
        .unwrap_or_else(|| panic!("no basal section in {review}"));
    let facts = basal_section["facts"].as_array().unwrap();
    assert_eq!(facts.len(), 2, "{facts:?}");
    let fact = |name: &str| {
        facts
            .iter()
            .find(|fact| fact["package"] == name)
            .unwrap_or_else(|| panic!("{name} missing from {facts:?}"))
    };
    for name in [FLOW_KEEPS, FLOW_WIDENS] {
        let row = review["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap_or_else(|| panic!("{name} missing from {review}"));
        assert_eq!(row["status"], "updated", "{row}");
        assert_eq!(row["version"], "1.0.1", "{row}");
        assert_eq!(row["from_version"], "1.0.0", "{row}");
    }
    let keeps = fact(FLOW_KEEPS);
    assert_eq!(keeps["version"], "1.0.1");
    assert_eq!(keeps["status"], "added");
    assert_eq!(keeps["flow"]["update"]["from_version"], 1);
    assert_eq!(keeps["flow"]["update"]["access"]["wider"], false);
    assert_eq!(keeps["flow"]["update"]["access"]["clears_values"], false);
    assert_eq!(keeps["flow"]["update"]["access"]["growth"], json!([]));
    let widens = fact(FLOW_WIDENS);
    assert_eq!(widens["version"], "1.0.1");
    assert_eq!(widens["status"], "added");
    assert_eq!(widens["flow"]["update"]["from_version"], 1);
    assert_eq!(widens["flow"]["update"]["access"]["wider"], true);
    assert_eq!(
        widens["flow"]["update"]["access"]["growth"],
        flow_widening_growth()
    );
    assert!(!widens["flow"]["update"]["access"]["growth"]
        .as_array()
        .unwrap()
        .is_empty());

    let got = local(
        &f,
        &mut records,
        "get",
        GET,
        json!({"review_id":review["review_id"]}),
    )
    .await;
    assert_eq!(got, prepared);

    let applied = result(app(&f, APPLY, apply(review, "update-all-flows")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    assert_eq!(
        installed(&f),
        [FLOW_KEEPS, FLOW_WIDENS].map(|name| (name.to_owned(), "1.0.1".to_owned()))
    );
    let prompts = confirm.calls.lock().unwrap();
    let [(operation, summary, _)] = prompts.as_slice() else {
        panic!("expected one confirmation, got {prompts:?}");
    };
    assert_eq!(
        operation, &None,
        "a flow widening access must prompt, not name the skip-prompt operation"
    );
    assert_eq!(summary, "Update 2 packages?");
    drop(prompts);

    publish("multi-update-flows.json", records);
}

#[tokio::test]
async fn catalog_review_v2_batch_update_replan_reuses_review_and_peer_replays_selection() {
    use crate::catalog_install_target::{
        batch_replan_for_test,
        review_v2::{Binding, ReviewChange},
    };
    use entorhinal_core::{catalog_review_v2::ReviewFence, remote_apply::RemoteEntry};
    use std::time::Duration;
    use tokio::time::Instant;

    let V2 { f, modules, .. } = installed_sessions(&[CHAT, CODE]).await;
    let params = multi_update(&[CHAT, CODE]);
    let review = result(app(&f, PREPARE, params.clone()).await);
    let handler = &f.tools.handler;
    let work = handler.install_work();
    let deadline = Instant::now() + Duration::from_secs(10);
    let id = review["review_id"].as_str().unwrap();
    let stored = handler.stored_review(id, Instant::now()).await.unwrap();
    let change: ReviewChange = serde_json::from_value(params["change"].clone()).unwrap();
    let mut approved = work
        .build_review(
            &change,
            &Binding::default(),
            stored.internal["connect_ref"].as_str().unwrap(),
            stored.created_at_ms,
            deadline,
        )
        .await
        .unwrap()
        .proposal;
    approved.review_fence = Some(ReviewFence {
        id: id.into(),
        digest: stored.digest,
        attempt_key: None,
        grant_ids: vec![],
    });
    let expected = serde_json::to_value(&approved.selection).unwrap();
    let checks = modules.checks("plexus").len();

    f.store()
        .apply_entry("fixture.enable", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    // A previous append attempt has no edit for the batch, only the approved selection.
    let replan = batch_replan_for_test(work, change.change("replan-batch").unwrap(), approved);
    let input = json!({"op": SET, "selection":expected});
    let entry_id = "8f".repeat(16);
    let entry = match replan(input, entry_id.clone(), deadline).await.unwrap() {
        crate::hub_write::Replanned::WithLocal(entry, _) => entry,
        crate::hub_write::Replanned::Refused(error) => {
            panic!(
                "the fenced batch was refused: {}: {}",
                error.code, error.message
            );
        }
        _ => panic!("the fenced batch must replan without a journal edit"),
    };
    assert_eq!(
        modules.checks("plexus").len(),
        checks,
        "must not run fresh consumer checks"
    );
    assert_eq!(entry["selection"]["closure"], expected["closure"]);
    assert!(entry.get("edit").is_none(), "{entry}");
    assert_eq!(version_of(&f, BASE), "1.0.0", "replan is a preview");

    // The existing strict install-entry decoder must accept this on another computer.
    let peer = Fixture::new().await;
    peer.store()
        .apply_remote_entry(
            &RemoteEntry {
                position: 1,
                entry_id,
                author: "batch-test".into(),
                signer: "batch-test".into(),
                key_id: "fixture".into(),
                envelope_version: 1,
                kind: "change".into(),
                entry: serde_json::to_vec(&entry).unwrap(),
            },
            None,
        )
        .unwrap();
    assert_eq!(
        installed(&peer),
        [BASE, CHAT, CODE].map(|name| (name.to_owned(), "1.0.1".into()))
    );
}

async fn installed_persona() -> V2 {
    let v2 = v2_fixture().await;
    v2.modules
        .flow_check_replaces
        .store(true, Ordering::Relaxed);
    let f = &v2.f;
    let root = persona_release(
        &f.registry,
        CTO,
        "1.0.0",
        &[(BOARD_TIDY, "^1.0.0"), (REMIND_AT, "^1.0.0")],
        None,
    );
    list_section_versions(&f.registry, CTO, &[root]);
    let review = result(app(f, PREPARE, add(CTO)).await);
    assert_eq!(
        result(app(f, APPLY, apply(&review, "install-persona")).await)["state"],
        "applied"
    );
    prepare_generation(f, "persona-before-flow-update").await;
    for (consumer, state) in [("basal", "ready"), ("prefrontal", "active")] {
        let acked = result(
            f.op(
                crate::tests::reserved(consumer),
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":"persona-before-flow-update"}),
            )
            .await,
        );
        assert_eq!(acked["generation"]["state"], state, "{acked}");
    }
    let rows: Vec<_> = ["1.0.0", "1.0.1", "2.0.0"]
        .into_iter()
        .map(|version| {
            flow_release(
                &f.registry,
                BOARD_TIDY,
                version,
                "flow.js",
                &board_tidy_script(),
                None,
            )
        })
        .collect();
    list_section_versions(&f.registry, BOARD_TIDY, &rows);
    v2
}

#[tokio::test]
async fn catalog_review_v2_dependency_update_applies_without_changing_the_persona() {
    let V2 { f, modules, .. } = installed_persona().await;
    modules.answer(
        "basal",
        edited_v2(|reply| {
            for entry in reply["flows"].as_array_mut().unwrap() {
                if entry["version"] == "1.0.1" {
                    entry["flow"]["update"] = json!({"from_version":1,"changes":null,"rows":[]});
                }
            }
        }),
    );
    let before = f.store().catalog_install_selection().unwrap();
    let mut records = Vec::new();
    let review = local(
        &f,
        &mut records,
        "prepare-flow-patch",
        PREPARE,
        update(BOARD_TIDY, "1.0.1"),
    )
    .await["result"]
        .clone();
    assert_eq!(review["complete"], true, "{review}");
    let packages = review["packages"].as_array().unwrap();
    let flow = packages
        .iter()
        .find(|row| row["name"] == BOARD_TIDY)
        .unwrap();
    assert_eq!(flow["status"], "updated");
    assert_eq!(flow["from_version"], "1.0.0");
    assert_eq!(flow["version"], "1.0.1");
    assert_eq!(flow["parents"], json!([CTO]));
    let checked = modules.checks("basal").pop().unwrap();
    let replaced = checked["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == BOARD_TIDY)
        .unwrap();
    assert_eq!(replaced["replaces"]["version"], "1.0.0", "{checked}");
    let applied = local(
        &f,
        &mut records,
        "apply-flow-patch",
        APPLY,
        apply(&review, "update-flow-patch"),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let after = f.store().catalog_install_selection().unwrap();
    assert_eq!(after.pins, before.pins);
    assert_eq!(version_of(&f, BOARD_TIDY), "1.0.1");
    assert!(
        !after
            .closure
            .iter()
            .find(|pin| pin.name == BOARD_TIDY)
            .unwrap()
            .root
    );
    publish("dependency-flow-update.json", records);
}

#[tokio::test]
async fn catalog_review_v2_batch_update_moves_persona_flows_without_selecting_them() {
    let V2 { f, modules, .. } = installed_persona().await;
    let rows: Vec<_> = ["1.0.0", "1.0.1"]
        .into_iter()
        .map(|version| {
            flow_release(
                &f.registry,
                REMIND_AT,
                version,
                "flow.js",
                &remind_at_script(),
                None,
            )
        })
        .collect();
    list_section_versions(&f.registry, REMIND_AT, &rows);
    modules.answer(
        "basal",
        edited_v2(|reply| {
            for entry in reply["flows"].as_array_mut().unwrap() {
                if entry["version"] == "1.0.1" {
                    entry["flow"]["update"] = json!({"from_version":1,"changes":null,"rows":[]});
                }
            }
        }),
    );
    let before = f.store().catalog_install_selection().unwrap();
    let review = result(app(&f, PREPARE, multi_update(&[BOARD_TIDY, REMIND_AT])).await);
    assert_eq!(review["complete"], true, "{review}");
    let find = |rows: &Value, field: &str, name: &str| {
        rows.as_array()
            .unwrap()
            .iter()
            .find(|row| row[field] == name)
            .unwrap_or_else(|| panic!("{name} missing from {rows}"))
            .clone()
    };
    let basal = find(&review["sections"], "module_id", "basal");
    for name in [BOARD_TIDY, REMIND_AT] {
        let row = find(&review["packages"], "name", name);
        assert_eq!(row["status"], "updated", "{row}");
        assert_eq!(row["from_version"], "1.0.0", "{row}");
        assert_eq!(row["version"], "1.0.1", "{row}");
        assert_eq!(row["parents"], json!([CTO]), "{row}");
        let changed = find(&review["update"]["rows"], "package", name);
        assert_eq!(changed["from"]["version"], "1.0.0", "{changed}");
        assert_eq!(changed["to"]["version"], "1.0.1", "{changed}");
        assert_eq!(find(&basal["facts"], "package", name)["version"], "1.0.1");
    }
    let applied = result(app(&f, APPLY, apply(&review, "update-persona-flows")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    let after = f.store().catalog_install_selection().unwrap();
    assert_eq!(after.pins, before.pins);
    assert_eq!(roots_of(&f), [CTO]);
    for name in [BOARD_TIDY, REMIND_AT] {
        assert_eq!(version_of(&f, name), "1.0.1");
    }

    // One excluded version refuses the whole batch.
    let error = refusal(
        app(
            &f,
            PREPARE,
            json!({"change":{"update":[
                {"name":REMIND_AT,"version":"1.0.1"},
                {"name":BOARD_TIDY,"version":"2.0.0"},
            ]},"review":"v2"}),
        )
        .await,
    );
    assert_eq!(
        error["detail"],
        json!({"code":"pin_conflict","package":BOARD_TIDY,"pinned_version":"2.0.0",
            "range":"^1.0.0","requested_by":format!("{CTO}@1.0.0")}),
        "{error}"
    );
}

#[tokio::test]
async fn catalog_review_v2_dependency_update_refuses_excluded_version() {
    let V2 { f, .. } = installed_persona().await;
    let before = installed(&f);
    let error = refusal(app(&f, PREPARE, update(BOARD_TIDY, "2.0.0")).await);
    assert_eq!(error["code"], "pin_conflict", "{error}");
    assert_eq!(error["detail"]["package"], BOARD_TIDY);
    assert_eq!(error["detail"]["range"], "^1.0.0");
    assert_eq!(error["detail"]["requested_by"], format!("{CTO}@1.0.0"));
    assert_eq!(installed(&f), before);
    let error = refusal(app(&f, PREPARE, update("@example/uninstalled", "1.0.1")).await);
    assert_eq!(error["code"], "not_a_root", "{error}");
}

#[tokio::test]
async fn catalog_review_v2_dependency_update_releases_a_further_dependency() {
    let V2 { f, .. } = installed_sessions(&[WEB]).await;
    let before = f.store().catalog_install_selection().unwrap();
    assert_eq!(version_of(&f, CODE), "1.0.0");
    let review = result(app(&f, PREPARE, update(CODE, "1.0.1")).await);
    let changes: BTreeMap<_, _> = review["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["status"] == "updated")
        .map(|row| {
            (
                row["name"].as_str().unwrap(),
                (row["from_version"].as_str(), row["version"].as_str()),
            )
        })
        .collect();
    assert_eq!(
        changes,
        BTreeMap::from([
            (BASE, (Some("1.0.0"), Some("1.0.1"))),
            (CODE, (Some("1.0.0"), Some("1.0.1"))),
        ])
    );
    let applied = result(app(&f, APPLY, apply(&review, "update-dependency-code")).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins,
        before.pins
    );
    assert_eq!(version_of(&f, BASE), "1.0.1");
    assert_eq!(version_of(&f, CODE), "1.0.1");
}
