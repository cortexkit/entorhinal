use super::*;
use crate::catalog_install_target::review_v2::ReviewChange;
use entorhinal_core::catalog_review_v2::StoredReview;
use std::sync::atomic::Ordering;

macro_rules! replay_check {
    ($test:ident, $file:literal, $asks:expr) => {
        #[tokio::test]
        async fn $test() {
            replay(
                include_bytes!(concat!("../fixtures/plugin-check-asks-v1/", $file, ".json")),
                $asks,
            )
            .await;
        }
    };
}

replay_check!(keeps_access, "keeps-access", Some(false));
replay_check!(widens_scopes, "widens-scopes", None);
replay_check!(changes_tool_exception, "changes-tool-exception", None);
replay_check!(removes_connector, "removes-connector", None);
replay_check!(first_install, "first-install", None);
replay_check!(skills_only_update, "skills-only-update", Some(false));

const GOOGLE_MAIL: &str = "@cortexkit/plugin-google-mail";
const OUTSIDE_GOOGLE_MAIL: &str = "@example/plugin-google-mail";
const KEEPS_ACCESS: &str = include_str!("../fixtures/plugin-check-asks-v1/keeps-access.json");

#[tokio::test]
async fn catalog_auto_updates_needs_keeps_installed_sign_in() {
    let update = same_major_offer(KEEPS_ACCESS, OUTSIDE_GOOGLE_MAIL).await;
    assert_eq!(update["automatic"], true, "{update}");
}

#[tokio::test]
async fn catalog_auto_updates_needs_sign_in_change() {
    let reply = KEEPS_ACCESS.replace(
        r#""rows":[]"#,
        r#""rows":[{"before":{"provider":"old-google-workspace"},"after":{"provider":"google-workspace"},"change":"changed","label":"sign_in"}]"#,
    );
    let update = same_major_offer(&reply, OUTSIDE_GOOGLE_MAIL).await;
    assert_eq!(update["manual_reason"], "needs", "{update}");
}

#[tokio::test]
async fn catalog_auto_updates_needs_added_scopes() {
    let reply = include_str!("../fixtures/plugin-check-asks-v1/widens-scopes.json");
    let update = same_major_offer(reply, OUTSIDE_GOOGLE_MAIL).await;
    assert_eq!(update["manual_reason"], "needs", "{update}");
}

#[tokio::test]
async fn catalog_auto_updates_needs_first_party_without_asks() {
    let reply = KEEPS_ACCESS.replacen(r#""asks":false,"#, "", 1);
    let update = same_major_offer(&reply, GOOGLE_MAIL).await;
    assert_eq!(update["automatic"], true, "{update}");
}

#[tokio::test]
async fn catalog_auto_updates_needs_unattributed_reply_need() {
    let reply = KEEPS_ACCESS.replacen(r#""needs":[{"provider":"google-workspace"}],"#, "", 1);
    let update = same_major_offer(&reply, OUTSIDE_GOOGLE_MAIL).await;
    assert_eq!(update["manual_reason"], "needs", "{update}");
}

async fn same_major_offer(recorded: &str, name: &str) -> Value {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    f.tools.handler.clock = mature;
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    let old = release(&f, name, "1.0.0");
    list_section_versions(&f.registry, name, std::slice::from_ref(&old));
    let first = include_str!("../fixtures/plugin-check-asks-v1/first-install.json");
    let first = first.replace(GOOGLE_MAIL, name).into_bytes();
    modules.answer_bytes("plexus", move |_| first.clone());
    let review = prepare(&f, section_change("add", name, "1.0.0")).await;
    assert_eq!(review["needs"][0]["provider"], "google-workspace");
    assert!(review["sections"][0]["facts"][0]["update"].is_null());
    let replaced = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-before-same-major")).await)["state"],
        "applied"
    );
    activate(&f, "before-same-major").await;

    let target = release(&f, name, PATCH);
    list_section_versions(&f.registry, name, &[old, target.clone()]);
    // Keep the installed version at 1.0.0 and move the target from 2.0.0 to
    // 1.1.0. Use the @example package identity for an outside test signer.
    let reply = recorded
        .replace(GOOGLE_MAIL, name)
        .replace(r#""version":"2.0.0""#, &format!(r#""version":"{PATCH}""#));
    answer(
        &modules,
        reply.into_bytes(),
        &(name.into(), PATCH.into()),
        &target,
        Some(replaced),
    );
    if name == OUTSIDE_GOOGLE_MAIL {
        check(&f).await;
        let offer = f
            .store()
            .catalog_auto_update_offers()
            .unwrap()
            .pop()
            .unwrap();
        assert!(!offer.first_party);
        assert_eq!(offer.pin.version, PATCH);
        approve_release(&f, &offer.pin);
        f.tools
            .handler
            .install_work()
            .check_automatic_updates()
            .await
            .unwrap();
    } else {
        check(&f).await;
    }
    let update = package(&inventory(&f).await, name)["update"].clone();
    assert_eq!(update["version"], PATCH, "{update}");
    update
}

async fn replay(bytes: &[u8], asks: Option<bool>) {
    let reply: Value = serde_json::from_slice(bytes).unwrap();
    let fact = &reply["result"]["facts"][0];
    assert_eq!(fact.get("asks"), asks.map(Value::Bool).as_ref());
    let name = fact["package"].as_str().unwrap();
    let version = fact["version"].as_str().unwrap();
    let from = fact["update"]["from_version"].as_str();

    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    f.tools.handler.clock = mature;
    modules.plugin_check_replaces.store(true, Ordering::Relaxed);
    let mut releases = Vec::new();
    let replaced = if let Some(from) = from {
        releases.push(release(&f, name, from));
        list_section_versions(&f.registry, name, &releases);
        modules.answer("plexus", |params| {
            let pin = &params["packages"][0];
            json!({"ok":true,"card_section":"Installed fixture", "facts":[{
                "package":pin["name"],"version":pin["version"],"connector":null,"update":null,
            }]})
        });
        let prior = prepare(&f, section_change("add", name, from)).await;
        let checked = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
        assert_eq!(
            result(app(&f, APPLY, apply(&prior, "install-before-replay")).await)["state"],
            "applied"
        );
        activate(&f, "before-plugin-check-replay").await;
        Some(checked)
    } else {
        None
    };
    let target = release(&f, name, version);
    releases.push(target.clone());
    list_section_versions(&f.registry, name, &releases);

    let mut request = section_change(if from.is_some() { "update" } else { "add" }, name, version);
    let expected_package = (name.to_owned(), version.to_owned());
    answer(
        &modules,
        bytes.to_vec(),
        &expected_package,
        &target,
        replaced.clone(),
    );
    let recorded = prepare(&f, request.clone()).await;
    let stored = stored_review(&f, &recorded);

    let update_pin = if from.is_some() {
        let change: ReviewChange = serde_json::from_value(request["change"].clone()).unwrap();
        let (built, no_new_asks) = f
            .tools
            .handler
            .install_work()
            .without_trust_writes()
            .build_automatic_review_for_test(
                &change,
                stored.internal["connect_ref"].as_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(built.digest, stored.digest);
        assert_eq!(no_new_asks.contains(&expected_package), asks == Some(false));
        Some(built.proposal.selection.closure.into_iter().next().unwrap())
    } else {
        None
    };

    let mut control = reply.clone();
    let control_fact = &mut control["result"]["facts"][0];
    control_fact.as_object_mut().unwrap().remove("asks");
    assert_eq!(recorded["sections"][0]["facts"][0], *control_fact);
    let control_bytes = if asks.is_some() {
        serde_json::to_vec(&control).unwrap()
    } else {
        bytes.to_vec()
    };
    answer(
        &modules,
        control_bytes,
        &expected_package,
        &target,
        replaced.clone(),
    );
    // Refresh the first review so providers keep the same reference for this
    // connection request; only the check reply should differ between reviews.
    request["replaces"] = recorded["review_id"].clone();
    let control_review = prepare(&f, request.clone()).await;
    let control_stored = stored_review(&f, &control_review);
    let content = |review: &StoredReview| {
        serde_json::to_vec(&(&review.body, &review.internal, &review.digest)).unwrap()
    };
    let recorded_content = content(&stored);
    assert!(!std::str::from_utf8(&recorded_content)
        .unwrap()
        .contains("\"asks\""));
    assert_eq!(recorded_content, content(&control_stored));

    if name == "@cortexkit/plugin-notes" {
        assert_eq!(fact["update"]["keeps_access"], true);
        let mut previous_reply = reply.clone();
        previous_reply["result"]["facts"][0]["update"]["keeps_access"] = json!(false);
        answer(
            &modules,
            serde_json::to_vec(&previous_reply).unwrap(),
            &expected_package,
            &target,
            replaced.clone(),
        );
        request["replaces"] = control_review["review_id"].clone();
        let previous = prepare(&f, request).await;
        assert_ne!(recorded["review_digest"], previous["review_digest"]);
        assert_eq!(
            previous["sections"][0]["facts"][0]["update"]["keeps_access"],
            false
        );
        let mut normalized = recorded.clone();
        normalized["review_id"] = previous["review_id"].clone();
        normalized["review_digest"] = previous["review_digest"].clone();
        normalized["sections"][0]["facts"][0]["update"]["keeps_access"] = json!(false);
        assert_eq!(normalized, previous);
    }

    if let (Some(from), Some(pin)) = (from, update_pin) {
        // The recordings all cross a major version. The real offer stops at
        // that gate before the automatic lane uses the consumer's asks signal.
        approve_release(&f, &pin);
        answer(
            &modules,
            bytes.to_vec(),
            &expected_package,
            &target,
            replaced,
        );
        let checks = modules.checks("plexus").len();
        check(&f).await;
        assert_eq!(modules.checks("plexus").len(), checks);
        let offer = f
            .store()
            .catalog_auto_update_offers()
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(offer.from_version, from);
        assert_eq!(offer.pin.name, name);
        assert_eq!(offer.pin.version, version);
        let installed = inventory(&f).await;
        let update = &package(&installed, name)["update"];
        assert_eq!(update["manual_reason"], "major", "{update}");
        assert!(update.get("automatic").is_none(), "{update}");
    } else {
        assert!(f.store().catalog_auto_update_offers().unwrap().is_empty());
    }
}

fn release(f: &Fixture, name: &str, version: &str) -> Value {
    // The recordings contain replies, not archives. The stand-in reads no
    // members; it only checks the signed packages' identity and archive hashes.
    section_package(
        &f.registry,
        name,
        version,
        "plugin",
        "Recorded check fixture",
        json!({"skills":[],"flows":[]}),
        &[],
    )
}

fn answer(
    modules: &Modules,
    bytes: Vec<u8>,
    expected: &(String, String),
    target: &Value,
    replaced: Option<Value>,
) {
    let (name, version) = expected.clone();
    let manifest = target["record"]["manifest_sha256"].clone();
    let archive = target["record"]["archive_sha256"].clone();
    modules.answer_bytes("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        let packages = params["packages"].as_array().unwrap();
        assert_eq!(packages.len(), 1, "{params}");
        let pin = &packages[0];
        assert_eq!(pin["name"], name);
        assert_eq!(pin["version"], version);
        assert_eq!(pin["manifest_sha256"], manifest);
        assert_eq!(pin["archive_sha256"], archive);
        assert_eq!(pin.get("replaces"), replaced.as_ref());
        bytes.clone()
    });
}

async fn prepare(f: &Fixture, request: Value) -> Value {
    let review = result(app(f, PREPARE, request).await);
    assert_eq!(review["complete"], true, "{review}");
    review
}

fn stored_review(f: &Fixture, review: &Value) -> StoredReview {
    let stored = f
        .store()
        .catalog_review_v2(review["review_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(stored.digest, review["review_digest"]);
    assert!(entorhinal_catalog::is_hex(&stored.digest, 64));
    stored
}
