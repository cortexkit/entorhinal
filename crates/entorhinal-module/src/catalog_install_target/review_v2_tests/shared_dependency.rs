//! Updates whose new release raises the floor of a dependency that other
//! installed roots share. Other selected roots stay exact; a dependency moves
//! only when it must, and only within every dependent's range.
use super::*;
use std::sync::atomic::Ordering;

const BASE: &str = "@example/persona-session";
const CHAT: &str = "@example/persona-session-chat";
const CODE: &str = "@example/persona-session-code";
const WEB: &str = "@example/persona-session-code-web";
const STRICT: &str = "@example/persona-session-strict";

/// A signed plugin release that requires `requires` and nothing else.
fn release(registry: &FakeRegistry, name: &str, version: &str, requires: &[(&str, &str)]) -> Value {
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
fn list(registry: &FakeRegistry, name: &str, releases: &[(&str, &[(&str, &str)])]) {
    let rows: Vec<_> = releases
        .iter()
        .map(|(version, requires)| release(registry, name, version, requires))
        .collect();
    list_section_versions(registry, name, &rows);
}

/// Plexus answers v2 facts, carrying `update.from_version` for each package
/// it was asked to compare with an installed release, and plain text to the
/// generation check.
fn plexus(params: &Value) -> Value {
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

fn update(name: &str, version: &str) -> Value {
    json!({"change":{"update":{"name":name,"version":version}},"review":"v2"})
}

/// Prepares and activates the applied selection, so the next review can apply.
async fn activate(f: &Fixture, generation: &'static str) {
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

async fn install(f: &Fixture, name: &str, generation: &'static str) {
    let review = result(app(f, PREPARE, add(name)).await);
    assert_eq!(review["complete"], true, "{review}");
    let key = format!("install-{name}");
    assert_eq!(
        result(app(f, APPLY, apply(&review, &key)).await)["state"],
        "applied"
    );
    activate(f, generation).await;
}

async fn apply_update(f: &Fixture, name: &str, version: &str, generation: &'static str) {
    let review = result(app(f, PREPARE, update(name, version)).await);
    assert_eq!(review["complete"], true, "{review}");
    let key = format!("update-{name}-{version}");
    assert_eq!(
        result(app(f, APPLY, apply(&review, &key)).await)["state"],
        "applied"
    );
    activate(f, generation).await;
}

fn version_of(f: &Fixture, name: &str) -> String {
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
