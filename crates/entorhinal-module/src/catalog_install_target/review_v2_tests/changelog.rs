use super::*;
use crate::catalog_install_target::review_v2::PACKAGE_CHANGELOG;
use entorhinal_catalog::changelog::CHANGELOG_FILE;

const SUBJECT: &str = "@example/skill-notes";
const DEPENDENCY: &str = "@example/skill-format";
const FRESH: &str = "@example/skill-fresh";
const LEGACY: &str = "@example/persona-legacy";
const BASE: &str = "1.0.0";
const NEXT: &str = "1.0.3";
const NOTES: &[u8] =
    b"## 1.0.3\n- Clarify the meeting summary.\n\n## 1.0.2\n- Keep headings consistent.\n";
const DEPENDENCY_NOTES: &[u8] =
    b"## 1.0.3\n- Preserve list indentation.\n\n## 1.0.0\n- First release.\n";

fn skill(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    requires: Value,
    changelog: Option<&[u8]>,
) -> Value {
    let mut files = vec![("SKILL.md", b"# Example skill\n".as_slice())];
    files.extend(changelog.map(|bytes| (CHANGELOG_FILE, bytes)));
    agent_plugins::serve(
        registry,
        json!({
            "schema":"ck-package/v1","kind":"skill","name":name,"version":version,
            "summary":"Example meeting notes","license":"MIT","source":"https://example.invalid/",
            "requires":{"capabilities":[],"packages":requires},
            "body":{"entry":"SKILL.md","audience":"user","scripts":[]},
        }),
        &files,
    )
}

fn with_notes(mut params: Value) -> Value {
    params["accepts"] = json!([PACKAGE_CHANGELOG]);
    params
}

fn package<'a>(review: &'a Value, name: &str) -> &'a Value {
    review["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .expect("reviewed package")
}

fn assert_no_notes(review: &Value) {
    assert!(review["packages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("changelog").is_none()));
}

async fn install(f: &Fixture, name: &str) {
    let review = result(app(f, PREPARE, section_change("add", name, BASE)).await);
    assert_eq!(review["complete"], true, "{review}");
    let key = format!("install-before-changelog-{name}");
    assert_eq!(
        result(app(f, APPLY, apply(&review, &key)).await)["state"],
        "applied"
    );
}

async fn update_fixture(notes: &[u8]) -> V2 {
    let setup = v2_fixture().await;
    let registry = &setup.f.registry;
    let dep_old = skill(registry, DEPENDENCY, BASE, json!({}), None);
    let root_old = skill(
        registry,
        SUBJECT,
        BASE,
        json!({(DEPENDENCY):"=1.0.0"}),
        None,
    );
    list_section_versions(registry, DEPENDENCY, std::slice::from_ref(&dep_old));
    list_section_versions(registry, SUBJECT, std::slice::from_ref(&root_old));
    install(&setup.f, SUBJECT).await;

    let dep_new = skill(
        registry,
        DEPENDENCY,
        NEXT,
        json!({}),
        Some(DEPENDENCY_NOTES),
    );
    let root_new = skill(
        registry,
        SUBJECT,
        NEXT,
        json!({(DEPENDENCY):"=1.0.3"}),
        Some(notes),
    );
    list_section_versions(registry, DEPENDENCY, &[dep_old, dep_new]);
    list_section_versions(registry, SUBJECT, &[root_old, root_new]);
    setup
}

#[tokio::test]
async fn catalog_review_v2_changelog_prepare_and_get_recordings() {
    let V2 { f, modules, .. } = update_fixture(NOTES).await;
    let mut samples = Vec::new();
    let update = section_change("update", SUBJECT, NEXT);
    let prepared = local(
        &f,
        &mut samples,
        "prepare-update-with-changelog",
        PREPARE,
        with_notes(update.clone()),
    )
    .await;
    let review = &prepared["result"];
    assert_eq!(review["complete"], true, "{prepared}");
    let subject = package(review, SUBJECT);
    assert_eq!(subject["status"], "updated");
    assert_eq!(subject["from_version"], BASE);
    assert_eq!(subject["version"], NEXT);
    assert_eq!(
        subject["changelog"],
        json!({"source":"publisher","entries":[
        {"version":"1.0.3","changes":["Clarify the meeting summary."]},
        {"version":"1.0.2","changes":["Keep headings consistent."]}
    ],"earlier_missing":true})
    );
    let dependency = package(review, DEPENDENCY);
    assert_eq!(dependency["status"], "updated");
    assert_eq!(dependency["parents"], json!([SUBJECT]));
    assert_eq!(
        dependency["changelog"],
        json!({"source":"publisher","entries":[
        {"version":"1.0.3","changes":["Preserve list indentation."]}
    ],"earlier_missing":false})
    );

    let get = json!({"review_id":review["review_id"]});
    let plain = local(&f, &mut samples, "get-without-changelog", GET, get.clone()).await;
    let mut expected = prepared.clone();
    for row in expected["result"]["packages"].as_array_mut().unwrap() {
        assert!(row.as_object_mut().unwrap().remove("changelog").is_some());
    }
    assert_eq!(plain, expected);
    let shown = local(&f, &mut samples, "get-with-changelog", GET, with_notes(get)).await;
    assert_eq!(shown, prepared);
    let reply_bytes = |index: usize| {
        serde_json::from_str::<Value>(&samples[index]).unwrap()["reply_bytes"].clone()
    };
    assert_eq!(reply_bytes(0), reply_bytes(2));

    let plain_prepare = local(
        &f,
        &mut samples,
        "prepare-update-without-changelog",
        PREPARE,
        update,
    )
    .await;
    assert_no_notes(&plain_prepare["result"]);
    assert_eq!(
        plain_prepare["result"]["review_digest"],
        review["review_digest"]
    );
    let checks = modules.checks("prefrontal");
    assert!(checks.iter().any(|params| params["review"] == "compact/v2"));
    assert!(checks.iter().all(|params| !params["accepts"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|token| token == PACKAGE_CHANGELOG)));

    let fresh = skill(&f.registry, FRESH, NEXT, json!({}), Some(NOTES));
    list_section_versions(&f.registry, FRESH, &[fresh]);
    let added = local(
        &f,
        &mut samples,
        "prepare-install-with-changelog",
        PREPARE,
        with_notes(section_change("add", FRESH, NEXT)),
    )
    .await;
    assert_eq!(added["result"]["complete"], true, "{added}");
    let row = package(&added["result"], FRESH);
    assert_eq!(row["status"], "added");
    assert_eq!(
        row["changelog"],
        json!({"source":"publisher","entries":[
        {"version":"1.0.3","changes":["Clarify the meeting summary."]}
    ],"earlier_missing":false})
    );

    record_invalid_notes(&mut samples).await;
    normalize_review_handles(&mut samples);
    mask_review_digests(&mut samples);
    published_file(DIR, "review-changelog.json", samples);
}

async fn record_invalid_notes(samples: &mut Vec<String>) {
    let V2 { f, .. } = v2_fixture().await;
    let old = skill(&f.registry, SUBJECT, BASE, json!({}), None);
    list_section_versions(&f.registry, SUBJECT, std::slice::from_ref(&old));
    install(&f, SUBJECT).await;
    let malformed = skill(
        &f.registry,
        SUBJECT,
        NEXT,
        json!({}),
        Some(b"No version heading.\n"),
    );
    list_section_versions(&f.registry, SUBJECT, &[old, malformed]);
    let prepared = local(
        &f,
        samples,
        "prepare-update-malformed-changelog-ignored",
        PREPARE,
        with_notes(section_change("update", SUBJECT, NEXT)),
    )
    .await;
    let review = &prepared["result"];
    assert_eq!(
        review["complete"], true,
        "malformed changelog must not fail prepare: {prepared}"
    );
    assert_eq!(package(review, SUBJECT)["status"], "updated");
    assert_no_notes(review);

    let old = persona_release(&f.registry, LEGACY, BASE, &[], None);
    list_section_versions(&f.registry, LEGACY, std::slice::from_ref(&old));
    install(&f, LEGACY).await;
    let legacy = section_package(
        &f.registry,
        LEGACY,
        NEXT,
        "persona",
        "Example persona",
        json!({"prompt":CHANGELOG_FILE,"capabilities":[],"skills":[],"flows":[]}),
        &[(CHANGELOG_FILE, NOTES)],
    );
    list_section_versions(&f.registry, LEGACY, &[old, legacy]);
    let prepared = local(
        &f,
        samples,
        "prepare-update-legacy-body-ref-ignored",
        PREPARE,
        with_notes(section_change("update", LEGACY, NEXT)),
    )
    .await;
    let review = &prepared["result"];
    assert_eq!(review["complete"], true, "{prepared}");
    assert_eq!(package(review, LEGACY)["status"], "updated");
    assert_no_notes(review);
}

#[tokio::test]
async fn catalog_review_v2_changelog_opted_in_review_applies() {
    let V2 { f, .. } = update_fixture(NOTES).await;
    let review = result(
        app(
            &f,
            PREPARE,
            with_notes(section_change("update", SUBJECT, NEXT)),
        )
        .await,
    );
    assert_eq!(
        package(&review, SUBJECT)["changelog"]["source"],
        "publisher"
    );
    let applied = result(app(&f, APPLY, apply(&review, "apply-with-changelog")).await);
    assert_eq!(applied["state"], "applied");
}

#[tokio::test]
async fn catalog_review_v2_changelog_replacement_obeys_apply_method() {
    let V2 { f, modules, .. } = update_fixture(NOTES).await;
    let review = result(
        app(
            &f,
            PREPARE,
            with_notes(section_change("update", SUBJECT, NEXT)),
        )
        .await,
    );
    let notes = &package(&review, SUBJECT)["changelog"];
    assert_eq!(notes["source"], "publisher");

    modules.answer(
        "prefrontal",
        |_| json!({"ok":true,"card_section":"Revised check."}),
    );
    let error = refusal(app(&f, APPLY, apply(&review, "unchecked-changelog-replacement")).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let replacement = &error["detail"];
    assert_ne!(replacement["review_digest"], review["review_digest"]);
    assert_eq!(&package(replacement, SUBJECT)["changelog"], notes);

    modules.answer(
        "prefrontal",
        |_| json!({"ok":true,"card_section":"New check result."}),
    );
    let params = apply(replacement, "checked-changelog-replacement");
    let error = refusal(app(&f, APPLY_CHECKED, params.clone()).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let checked = &error["detail"];
    assert_ne!(checked["review_digest"], replacement["review_digest"]);
    assert_no_notes(checked);
    assert_eq!(refusal(app(&f, APPLY_CHECKED, params).await), error);

    let shown = result(
        app(
            &f,
            GET,
            with_notes(json!({"review_id":checked["review_id"]})),
        )
        .await,
    );
    assert_eq!(shown["review_digest"], checked["review_digest"]);
    assert_eq!(&package(&shown, SUBJECT)["changelog"], notes);
}
