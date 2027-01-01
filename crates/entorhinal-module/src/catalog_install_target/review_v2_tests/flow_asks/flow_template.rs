use super::*;

const BASE: &[&str] = &[];
const GROWTH: &[&str] = &["flow.growth_text"];
const TEXT: &[&str] = &["flow.growth_text", "flow.template_text"];
const WORDS: &[&str] = &[
    "flow.growth_text",
    "flow.template_text",
    "flow.template_words",
];

const GROWTH_ONLY: &[u8] = include_bytes!(
    "../../../../tests/fixtures/catalog-flow-template-text-v1-pretag2/growth-text-only.json"
);
const WITH_TEXT: &[u8] = include_bytes!(
    "../../../../tests/fixtures/catalog-flow-template-text-v1-pretag2/with-template-text.json"
);
const WITHOUT_WORDS: &[u8] = include_bytes!(
    "../../../../tests/fixtures/catalog-flow-template-words-v1-pretag/without-template-words.json"
);
const WITH_WORDS: &[u8] = include_bytes!(
    "../../../../tests/fixtures/catalog-flow-template-words-v1-pretag/with-template-words.json"
);

fn assert_check_accepts(params: &Value, app_features: &[&str]) {
    let mut expected = vec!["flow.growth_text", "picks.note", "picks.preselected"];
    expected.extend_from_slice(app_features.get(1..).unwrap_or_default());
    expected.sort_unstable();
    assert_eq!(params["review"], "compact/v2");
    assert_eq!(params["accepts"], json!(expected));
}

fn answer_recording(modules: &Modules, reply: &'static [u8], negotiated: &'static [&'static str]) {
    modules.answer_bytes("basal", move |params| {
        assert_check_accepts(params, negotiated);
        [b"{\"result\":".as_slice(), reply, b"}"].concat()
    });
}

async fn replay_setup(recording: &[u8]) -> (V2, Value) {
    const SCRIPT: &[u8] = b"return null;";
    let setup = v2_fixture().await;
    let f = &setup.f;
    let reply: Value = serde_json::from_slice(recording).unwrap();
    let mut old = Vec::new();
    let mut update = Vec::new();
    for row in reply["flows"].as_array().unwrap() {
        let name = row["name"].as_str().unwrap();
        assert_eq!(row["flow"]["source"]["sha256"], sha256_hex(SCRIPT));
        let releases = [("1.0.0", 1), ("2.0.0", 2)].map(|(version, revision)| {
            flow_release_needing(
                &f.registry,
                name,
                version,
                "src/main.js",
                SCRIPT,
                None,
                FlowOptions {
                    revision: Some(revision),
                    ..Default::default()
                },
            )
        });
        list_section_versions(&f.registry, name, &releases);
        let verified = (f.tools.handler.catalog_agent.sources)(f.store(), "@example")
            .unwrap()
            .verify_version(name, "1.0.0")
            .await
            .unwrap();
        old.push(crate::catalog_install_target::package_pin(&verified, true).unwrap());
        update.push(json!({"name":name,"version":"2.0.0"}));
    }
    crate::catalog_agent::tests::install_target::replace_pins(&f.store(), old, "template-before");
    (setup, json!({"change":{"update":update},"review":"v2"}))
}

fn recorded_access<'a>(reply: &'a Value, package: &Value) -> &'a Value {
    &reply["card_facts"][package.as_str().unwrap()]["update"]
}

fn assert_recorded_access(review: &Value, reply_bytes: &[u8]) {
    let reply: Value = serde_json::from_slice(reply_bytes).unwrap();
    assert_eq!(review["complete"], true, "{review}");
    let facts = review["sections"][0]["facts"].as_array().unwrap();
    assert_eq!(facts.len(), reply["flows"].as_array().unwrap().len());
    for fact in facts {
        assert_eq!(
            fact["flow"]["update"]["access"],
            *recorded_access(&reply, &fact["package"])
        );
    }
}

fn accept(mut params: Value, features: &[&str]) -> Value {
    if !features.is_empty() {
        params["accepts"] = json!(features);
    }
    params
}

async fn comparable_reply(f: &Fixture, params: Value) -> String {
    let HandlerOutcome::Response(bytes) = app(f, PREPARE, params).await else {
        panic!("expected a served review");
    };
    let mut reply = [String::from_utf8(bytes).unwrap()];
    // Review and source handles are newly issued for each review. The digest
    // and every other byte must agree.
    normalize_review_handles(&mut reply);
    let [reply] = reply;
    reply
}

#[tokio::test]
async fn catalog_flow_asks_template_recorded_reviews() {
    for (recordings, file) in [
        (
            [(GROWTH_ONLY, GROWTH), (WITH_TEXT, TEXT)],
            "flow-template-text.json",
        ),
        (
            [(WITHOUT_WORDS, TEXT), (WITH_WORDS, WORDS)],
            "flow-template-words.json",
        ),
    ] {
        let (V2 { f, modules, .. }, params) = replay_setup(recordings[0].0).await;
        let mut samples = Vec::new();
        for ((bytes, features), case) in recordings.into_iter().zip(["without", "with"]) {
            answer_recording(&modules, bytes, features);
            let prepared = local(
                &f,
                &mut samples,
                &format!("prepare-{case}"),
                PREPARE,
                accept(params.clone(), features),
            )
            .await;
            assert_recorded_access(&prepared["result"], bytes);
            let get = json!({"review_id":prepared["result"]["review_id"]});
            assert_eq!(
                result(app(&f, GET, accept(get.clone(), features)).await),
                prepared["result"]
            );
            let projected = result(app(&f, GET, accept(get, recordings[0].1)).await);
            assert_recorded_access(&projected, recordings[0].0);
        }

        // A consumer returning valid unasked wording must not change the digest
        // or any other review bytes apart from the newly issued handles.
        let [(plain, features), (enriched, _)] = recordings;
        for features in if features == GROWTH {
            &[BASE, GROWTH][..]
        } else {
            &[TEXT][..]
        } {
            answer_recording(&modules, plain, features);
            let old = comparable_reply(&f, accept(params.clone(), features)).await;
            answer_recording(&modules, enriched, features);
            let unasked = comparable_reply(&f, accept(params.clone(), features)).await;
            assert_eq!(old, unasked);
        }
        normalize_review_handles(&mut samples);
        mask_review_digests(&mut samples);
        published_file(DIR, file, samples);
    }
}

fn template_growth() -> Value {
    let reply: Value = serde_json::from_slice(WITH_WORDS).unwrap();
    reply["card_facts"]["@example/copy-limit"]["update"]["growth"].clone()
}

fn answer_template(modules: &Modules, entries: Value, negotiated: &'static [&'static str]) {
    let mut reply: Value = serde_json::from_slice(REPLY).unwrap();
    reply["card_facts"][NAME]["update"] = json!({
        "wider":true,"growth":entries,"clears_values":false
    });
    modules.answer("basal", move |params| {
        assert_check_accepts(params, negotiated);
        reply.clone()
    });
}

#[tokio::test]
async fn catalog_flow_asks_template_dependencies_and_digest() {
    let V2 { f, modules, .. } = installed_watch().await;
    let params = section_change("update", NAME, VERSION);
    let mut entries = template_growth();

    answer_template(&modules, entries.clone(), BASE);
    let plain = comparable_reply(&f, params.clone()).await;
    for incomplete in [
        &["flow.template_words"][..],
        &["flow.template_text", "flow.template_words"],
    ] {
        assert_eq!(
            comparable_reply(&f, accept(params.clone(), incomplete)).await,
            plain
        );
    }
    let growth_only = comparable_reply(&f, accept(params.clone(), GROWTH)).await;
    assert_eq!(
        comparable_reply(
            &f,
            accept(params.clone(), &["flow.growth_text", "flow.template_words"])
        )
        .await,
        growth_only
    );

    answer_template(&modules, entries.clone(), WORDS);
    let prepared = result(app(&f, PREPARE, accept(params, WORDS)).await);
    assert_eq!(growth(&prepared), &entries);
    entries[0]["text"] = json!("A Fonso may now keep five copies.");
    answer_template(&modules, entries.clone(), WORDS);
    let error = refusal(app(&f, APPLY, apply(&prepared, "changed-template-text")).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let next = &error["detail"];
    assert_ne!(next["review_digest"], prepared["review_digest"]);
    assert_eq!(growth(next), &entries);

    entries[0]["words"][0]["values"]["before"] = json!(3);
    answer_template(&modules, entries.clone(), WORDS);
    let error = refusal(app(&f, APPLY, apply(next, "changed-template-words")).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let newest = &error["detail"];
    assert_ne!(newest["review_digest"], next["review_digest"]);
    assert_eq!(growth(newest), &entries);
    assert_eq!(
        result(app(&f, APPLY, apply(newest, "same-template-review")).await)["state"],
        "applied"
    );
}

#[tokio::test]
async fn catalog_flow_asks_template_validates_unsolicited_wording() {
    let V2 { f, modules, .. } = installed_watch().await;
    let params = section_change("update", NAME, VERSION);
    let good = template_growth();
    let phrase = good[0]["words"][0].clone();
    let mut boundary = good.clone();
    boundary[0]["text"] = json!(format!("{}.", "é".repeat(199)));
    boundary[0]["words"] = json!(vec![phrase.clone(); 32]);
    answer_template(&modules, boundary.clone(), WORDS);
    assert_eq!(
        growth(&result(
            app(&f, PREPARE, accept(params.clone(), WORDS)).await
        )),
        &boundary
    );

    for (field, bad) in [
        ("text", Value::Null),
        ("text", json!(format!("{}.", "é".repeat(200)))),
        ("text", json!("The count is now")),
        ("text", json!("The count is now...")),
        ("text", json!("The count is\u{202e} now five.")),
        ("words", Value::Null),
        ("words", json!(vec![phrase; 33])),
        ("words", json!([{"code":"template_copies_per_fonso"}])),
        (
            "words",
            json!([{"code":"template_copies_per_fonso","module":"bad module"}]),
        ),
        (
            "words",
            json!([{"code":"template_copies_per_fonso","module":"basal","values":[]} ]),
        ),
        (
            "words",
            json!([{"code":"template_copies_per_fonso","module":"basal","group":"wait"}]),
        ),
        ("words", json!([{"text":"Not a phrase"}])),
        ("kind", json!("op_added")),
    ] {
        let mut malformed = good.clone();
        malformed[0][field] = bad.clone();
        for features in [BASE, WORDS] {
            answer_template(&modules, malformed.clone(), features);
            let error = refusal(app(&f, PREPARE, accept(params.clone(), features)).await);
            assert_eq!(
                error["code"], "consumer_contract_violation",
                "{field}={bad}: {error}"
            );
            assert_eq!(error["detail"]["field"], "card_facts.update");
        }
    }
}
