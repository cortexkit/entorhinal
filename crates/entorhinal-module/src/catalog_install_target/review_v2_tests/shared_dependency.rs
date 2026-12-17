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
        list(registry, name, &[("1.0.0", one), ("1.0.1", two)]);
    }
    list(registry, WEB, &[("1.0.0", web_one), ("1.0.1", web_two)]);
    list(registry, STRICT, &[("1.0.0", &[(BASE, "=1.0.0")])]);
    for (root, generation) in roots
        .iter()
        .zip(["install-first", "install-second", "install-third"])
    {
        install(&v2.f, root, generation).await;
    }
    assert_eq!(version_of(&v2.f, BASE), "1.0.0");
    list(registry, BASE, &[("1.0.0", &[]), ("1.0.1", &[])]);
    v2
}

#[tokio::test]
async fn catalog_update_moves_a_shared_dependency_and_reviews_the_move() {
    let V2 { f, modules, .. } = installed_sessions(&[CHAT, CODE, WEB]).await;
    let before = installed(&f);

    let error = refusal(app(&f, PREPARE, update(BASE, "1.0.1")).await);
    assert_eq!(error["code"], "not_a_root", "{error}");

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
