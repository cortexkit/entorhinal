use super::*;

#[path = "flow_asks/flow_template.rs"]
mod flow_template;

const NAME: &str = "@example/flow-watch";
const VERSION: &str = "2.0.0";
const SCRIPT: &[u8] = b"return 'unchanged-update-source';";
const REPLY: &[u8] =
    include_bytes!("../../../tests/fixtures/catalog-flow-asks-v1/update-empty.json");

#[tokio::test]
async fn catalog_flow_asks_compact_v2_update() {
    assert_eq!(
        sha256_hex(REPLY),
        "7d87b449afa7dd555f4cb1a06ed8e475715c01d987c50b315eeadc73253e9299"
    );
    let mut without: Value = serde_json::from_slice(REPLY).unwrap();
    let flow = &mut without["flows"][0];
    assert_eq!(
        flow.as_object_mut().unwrap().remove("asks"),
        Some(json!(false))
    );
    assert_eq!(flow["flow"]["source"]["sha256"], sha256_hex(SCRIPT));

    let V2 { f, modules, .. } = installed_watch().await;
    let route = bind(&f, 74, crate::tests::phone_stamp(None)).await;
    check_asks(&f, &modules, route, without).await;
}

async fn installed_watch() -> V2 {
    let setup = v2_fixture().await;
    let V2 { f, modules, .. } = &setup;
    let scripts = BTreeMap::from([(NAME.to_owned(), SCRIPT.to_vec())]);
    modules.answer("basal", move |params| {
        if params["review"] != "compact/v2" {
            return json!({"ok":true,"card_section":"Installs the flow-watch fixture."});
        }
        let mut flow = flow_view(&params["packages"][0], &scripts);
        flow["flow"]["source"]["member"] = json!("src/main.js");
        json!({"ok":true,"flows":[flow]})
    });
    let releases = [("1.0.0", 1), (VERSION, 2)].map(|(version, revision)| {
        flow_release_needing(
            &f.registry,
            NAME,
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
    list_section_versions(&f.registry, NAME, &releases);
    let prior = result(app(f, PREPARE, section_change("add", NAME, "1.0.0")).await);
    assert_eq!(
        result(app(f, APPLY, apply(&prior, "install-before-flow-asks")).await)["state"],
        "applied"
    );
    prepare_generation(f, "before-flow-asks").await;
    let acked = result(
        f.op(
            crate::tests::reserved("basal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"before-flow-asks"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active");

    setup
}

async fn check_asks(f: &Fixture, modules: &Modules, route: RouteKey, without: Value) {
    let mut params = section_change("update", NAME, VERSION);
    let change = serde_json::from_value(params["change"].clone()).unwrap();
    let mut samples = Vec::new();
    let mut stored_contents = Vec::new();
    let mut outer_replies = Vec::new();
    let with: Value = serde_json::from_slice(REPLY).unwrap();
    for (case, reply, has_asks) in [("with-asks", with, true), ("without-asks", without, false)] {
        let mut update = reply["flows"][0]["flow"]["update"].clone();
        update["access"] = json!({"wider":false,"growth":[],"clears_values":false});
        modules.answer("basal", move |params| {
            assert_eq!(params["review"], "compact/v2");
            let packages = params["packages"].as_array().unwrap();
            assert_eq!(packages.len(), 1);
            assert_eq!(packages[0]["name"], NAME);
            assert_eq!(packages[0]["version"], VERSION);
            reply.clone()
        });

        let mut records = Vec::new();
        let prepare = routed(
            f,
            route,
            &mut records,
            &format!("prepare-{case}"),
            PREPARE,
            params.clone(),
        )
        .await;
        let review = &prepare["result"];
        assert_eq!(review["complete"], true, "{prepare}");
        let fact = &review["sections"][0]["facts"][0];
        assert_eq!(fact["package"], NAME);
        assert_eq!(fact["flow"]["update"], update);
        assert!(fact.get("asks").is_none());
        let id = review["review_id"].as_str().unwrap();
        let get = routed(
            f,
            route,
            &mut records,
            &format!("get-{case}"),
            GET,
            json!({"review_id":id}),
        )
        .await;
        assert_eq!(prepare, get);

        let stored = f.store().catalog_review_v2(id).unwrap().unwrap();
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
        let expected = has_asks
            .then(|| (NAME.to_owned(), VERSION.to_owned()))
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(no_new_asks, expected);

        let content =
            serde_json::to_string(&(&stored.body, &stored.internal, &stored.digest)).unwrap();
        assert!(!content.contains("\"asks\""));
        let mut content = [content];
        normalize_review_handles(&mut content);
        stored_contents.extend(content);

        // A replacement holds the connection reference fixed. Separately
        // normalize each exchange's newly minted review and source handles.
        if let Some(previous_id) = params["replaces"].as_str() {
            for record in &mut records {
                *record = record.replace(previous_id, "<previous-review-id>");
            }
        }
        params["replaces"] = json!(id);
        normalize_review_handles(&mut records);
        for record in &records {
            let record: Value = serde_json::from_str(record).unwrap();
            outer_replies.push(record["reply_bytes"].as_str().unwrap().to_owned());
        }
        samples.extend(records);
    }
    assert_eq!(stored_contents[0], stored_contents[1]);
    for reply in &outer_replies[1..] {
        assert_eq!(reply, &outer_replies[0]);
    }
    // The test compares the actual digests above; the published bytes use a
    // placeholder because an installed release has a random incarnation.
    mask_review_digests(&mut samples);
    published_file("catalog-flow-asks-v1", "update-empty.json", samples);
}

#[tokio::test]
async fn catalog_flow_access_comparison_is_bound_to_the_checked_update() {
    let V2 { f, modules, .. } = installed_watch().await;
    let params = section_change("update", NAME, VERSION);
    let base: Value = serde_json::from_slice(REPLY).unwrap();
    let unchanged = &base["card_facts"][NAME]["update"];
    let mut samples = Vec::new();
    let mut digests = std::collections::BTreeSet::new();
    let mut growth = vec![];
    // Synthetic grants exercise known labels and one future label. They
    // are not inferred from the human-readable list of changes.
    for kind in [
        "op_added",
        "op_mutate",
        "op_model_spend",
        "delegate_added",
        "target_added",
        "max_targets_higher",
        "audience_wider",
        "sink_added",
        "notice_sink_added",
        "notice_louder",
        "break_through",
        "room_mentions_added",
        "facts_added",
        "facts_target_added",
        "facts_text",
        "root_added",
        "root_wider",
        "root_write",
        "web_host_added",
        "web_method_added",
        "secret_added",
        "secret_changed",
        "private_provider_added",
        "spend_cap_higher",
        "event_trigger_added",
        "template_changed",
        "future_kind",
    ] {
        growth.push(json!({"kind":kind,"item":"example"}));
    }
    growth.sort_by(|a, b| a["kind"].as_str().cmp(&b["kind"].as_str()));
    for (case, access) in [
        ("unchanged", unchanged.clone()),
        (
            "wider",
            json!({"wider":true,"growth":growth,"clears_values":false}),
        ),
        (
            "clear",
            json!({"wider":false,"growth":[],"clears_values":true}),
        ),
        ("unchecked", Value::Null),
    ] {
        let mut reply = base.clone();
        if access.is_null() {
            reply.as_object_mut().unwrap().remove("card_facts");
        } else {
            reply["card_facts"][NAME]["update"] = access.clone();
        }
        modules.answer("basal", move |_| reply.clone());
        let review = local(&f, &mut samples, case, PREPARE, params.clone()).await;
        let body = &review["result"];
        assert_eq!(body["complete"], true, "{review}");
        let shown = &body["sections"][0]["facts"][0]["flow"]["update"];
        assert_eq!(shown.get("access"), (!access.is_null()).then_some(&access));
        assert!(digests.insert(body["review_digest"].as_str().unwrap().to_owned()));
        let get = local(
            &f,
            &mut samples,
            &format!("{case}-get"),
            GET,
            json!({"review_id":body["review_id"]}),
        )
        .await;
        assert_eq!(get, review);
    }
    let claim = json!({"kind":"claims_added","item":r#"{"agent":"$self","source_kind":"task"}"#});
    let digest = json!({"kind":"digest_louder","item":"wake"});
    let grants = |items: Value| json!({"wider":true,"growth":items,"clears_values":false});
    let sorted = grants(json!([claim, digest]));
    let mut reply = base.clone();
    reply["card_facts"][NAME]["update"] = sorted.clone();
    modules.answer("basal", move |_| reply.clone());
    let review = result(app(&f, PREPARE, params.clone()).await);
    assert_eq!(
        review["sections"][0]["facts"][0]["flow"]["update"]["access"],
        sorted
    );
    for (field, bad) in [
        ("update", grants(json!([digest, claim]))),
        ("update", grants(json!([claim, claim]))),
        ("code_hash", json!("invalid")),
        ("version", json!(3)),
        ("basal_id", json!("example--other")),
        (
            "update",
            json!({"wider":true,"growth":[],"clears_values":false}),
        ),
        (
            "update",
            json!({"wider":false,"growth":[{"kind":"root_added","item":"x"}],"clears_values":false}),
        ),
        (
            "update",
            json!({"wider":true,"growth":[{"kind":"root_added","item":""}],"clears_values":false}),
        ),
        ("update", json!({"wider":false,"growth":[]})),
        (
            "update",
            json!({"wider":false,"growth":[],"clears_values":false,"asks":false}),
        ),
        ("update", Value::Null),
    ] {
        let mut reply = base.clone();
        reply["card_facts"][NAME][field] = bad.clone();
        modules.answer("basal", move |_| reply.clone());
        let error = refusal(app(&f, PREPARE, params.clone()).await);
        assert_eq!(
            error["code"], "consumer_contract_violation",
            "{field}: {bad}"
        );
        assert_eq!(error["detail"]["field"], "card_facts.update");
    }
    normalize_review_handles(&mut samples);
    mask_review_digests(&mut samples);
    published_file("catalog-flow-asks-v1", "access.json", samples);
}

fn answer_growth(modules: &Modules, growth: Value) {
    let mut reply: Value = serde_json::from_slice(REPLY).unwrap();
    reply["card_facts"][NAME]["update"] = json!({
        "wider":true,"growth":growth,"clears_values":false
    });
    modules.answer("basal", move |params| {
        assert_eq!(params["review"], "compact/v2");
        assert_eq!(
            params["accepts"],
            json!(["flow.growth_text", "picks.note", "picks.preselected"])
        );
        reply.clone()
    });
}

const GROWTH_PATH: &str = "/sections/0/facts/0/flow/update/access/growth";

fn growth(review: &Value) -> &Value {
    review.pointer(GROWTH_PATH).expect("flow access growth")
}

#[tokio::test]
async fn catalog_flow_asks_growth_text_negotiates_prepare_get_and_apply() {
    let V2 { f, modules, .. } = installed_watch().await;
    let original = json!([{"kind":"op_added","item":"calendar.list","text":"Calendar: List calendar events."}]);
    answer_growth(&modules, original.clone());
    let mut params = section_change("update", NAME, VERSION);
    params["accepts"] = json!(["flow.growth_text"]);
    let mut samples = Vec::new();
    let prepared = local(
        &f,
        &mut samples,
        "prepare-with-growth-text",
        PREPARE,
        params,
    )
    .await;
    let review = &prepared["result"];
    assert_eq!(growth(review), &original);

    let get = json!({"review_id":review["review_id"]});
    let without = local(
        &f,
        &mut samples,
        "get-without-growth-text",
        GET,
        get.clone(),
    )
    .await;
    let mut expected = prepared.clone();
    *expected["result"].pointer_mut(GROWTH_PATH).unwrap() =
        json!([{"kind":"op_added","item":"calendar.list"}]);
    assert_eq!(without, expected);

    let mut get = get;
    get["accepts"] = json!(["flow.growth_text"]);
    assert_eq!(result(app(&f, GET, get).await), *review);

    let mut changed = original;
    changed[0]["text"] = json!("Calendar: Read events from the selected calendar.");
    answer_growth(&modules, changed.clone());
    let error = refusal(app(&f, APPLY, apply(review, "first-growth-text-apply")).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let next = &error["detail"];
    assert_ne!(next["review_digest"], review["review_digest"]);
    assert_eq!(growth(next), &changed);
    assert_eq!(
        result(app(&f, APPLY, apply(next, "second-growth-text-apply")).await)["state"],
        "applied"
    );

    normalize_review_handles(&mut samples);
    mask_review_digests(&mut samples);
    published_file(DIR, "flow-growth-text.json", samples);
}

#[tokio::test]
async fn catalog_flow_asks_growth_text_stays_hidden_without_app_opt_in() {
    let V2 { f, modules, .. } = installed_watch().await;
    let plain = json!([
        {"kind":"delegate_added","item":"summarizer"},
        {"kind":"op_added","item":"calendar.list"}
    ]);
    let mut with_text = plain.clone();
    with_text[0]["text"] = json!("Summarize the event list");
    with_text[1]["text"] = json!("List calendar events");
    answer_growth(&modules, with_text.clone());
    let params = section_change("update", NAME, VERSION);
    let review = result(app(&f, PREPARE, params).await);
    assert_eq!(growth(&review), &plain);

    // The review digest covers the consumer's wording even when the app can't show it.
    with_text[1]["text"] = json!("Read events from the selected calendar");
    answer_growth(&modules, with_text);
    let error = refusal(app(&f, APPLY, apply(&review, "old-app-first-growth-apply")).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let next = &error["detail"];
    assert_eq!(growth(next), &plain);
    assert_eq!(
        result(app(&f, APPLY, apply(next, "old-app-second-growth-apply")).await)["state"],
        "applied"
    );
}

#[tokio::test]
async fn catalog_flow_asks_growth_text_validates_even_without_app_opt_in() {
    let V2 { f, modules, .. } = installed_watch().await;
    let mut params = section_change("update", NAME, VERSION);
    let row = |kind, item, text: &str| json!({"kind":kind,"item":item,"text":text});
    let valid = json!([
        row("delegate_added", "summary", "Summarize the event list"),
        row("op_added", "calendar", "List calendar events"),
        row("op_model_spend", "summary", "Create a summary"),
        row("op_mutate", "a", &"é".repeat(200)),
        row("op_mutate", "b", "Append an event")
    ]);
    params["accepts"] = json!(["flow.growth_text"]);
    answer_growth(&modules, valid.clone());
    assert_eq!(
        growth(&result(app(&f, PREPARE, params.clone()).await)),
        &valid
    );

    for (case, rows) in [
        (
            "disallowed kind",
            json!([row("audience_wider", "x", "A wider audience")]),
        ),
        ("empty", json!([row("op_added", "x", "")])),
        ("whitespace", json!([row("op_added", "x", " \u{2003}")])),
        (
            "201 scalars",
            json!([row("op_added", "x", &"é".repeat(201))]),
        ),
        ("newline", json!([row("op_added", "x", "List\nevents")])),
        ("control", json!([row("op_added", "x", "List\0events")])),
        (
            "line separator",
            json!([row("op_added", "x", "List\u{2028}events")]),
        ),
        (
            "bidi override",
            json!([row("op_added", "x", "List\u{202e}events")]),
        ),
        (
            "bidi isolate",
            json!([row("op_added", "x", "List\u{2066}events")]),
        ),
        (
            "kind order",
            json!([row("op_mutate", "a", "A"), row("op_added", "b", "B")]),
        ),
        (
            "item order",
            json!([row("op_added", "b", "A"), row("op_added", "a", "B")]),
        ),
        (
            "duplicate key",
            json!([row("op_added", "a", "A"), row("op_added", "a", "B")]),
        ),
    ] {
        answer_growth(&modules, rows);
        let mut plain = params.clone();
        plain.as_object_mut().unwrap().remove("accepts");
        for request in [params.clone(), plain] {
            let error = refusal(app(&f, PREPARE, request).await);
            assert_eq!(
                error["code"], "consumer_contract_violation",
                "{case}: {error}"
            );
            assert_eq!(error["detail"]["field"], "card_facts.update", "{case}");
        }
    }
}

const BASAL_WITH_TEXT: &[u8] =
    include_bytes!("../../../tests/fixtures/basal-flow-growth-text-v1/with-text.json");
const BASAL_WITHOUT_TEXT: &[u8] =
    include_bytes!("../../../tests/fixtures/basal-flow-growth-text-v1/without-text.json");

#[tokio::test]
async fn catalog_flow_asks_replays_basal_growth_text_pretag() {
    assert_eq!(
        sha256_hex(BASAL_WITH_TEXT),
        "85fcefc9ca7f5eead120f99b7c966ab0602077b7560d2a773704d0164b6d9243"
    );
    assert_eq!(
        sha256_hex(BASAL_WITHOUT_TEXT),
        "48efcfbd41e2bf908238f19004d1d9d0eeb80403c4bf435b738dd3656fca4849"
    );

    let with: Value = serde_json::from_slice(BASAL_WITH_TEXT).unwrap();
    let without: Value = serde_json::from_slice(BASAL_WITHOUT_TEXT).unwrap();
    let basal_growth_with =
        with["card_facts"]["@example/repository-watch"]["update"]["growth"].clone();
    let basal_growth_without =
        without["card_facts"]["@example/repository-watch"]["update"]["growth"].clone();

    // Verify the exact 200-scalar UTF-8 ellipsis entry (202 UTF-8 bytes) and mixed absent text.
    let long_text = basal_growth_with[1]["text"].as_str().unwrap();
    assert_eq!(long_text.chars().count(), 200);
    assert!(long_text.len() > 200);
    assert!(basal_growth_with[2].get("text").is_none());

    // Replay BASAL's exact 3-entry growth array (short text, 200-scalar UTF-8 ellipsis
    // of 202 bytes, and omitted text) end-to-end through ProjectsHandler.
    let V2 { f, modules, .. } = installed_watch().await;
    answer_growth(&modules, basal_growth_with.clone());

    let mut opted_in = section_change("update", NAME, VERSION);
    opted_in["accepts"] = json!(["flow.growth_text"]);
    let review_with = result(app(&f, PREPARE, opted_in).await);
    assert_eq!(growth(&review_with), &basal_growth_with);

    let get_plain = result(app(&f, GET, json!({"review_id":review_with["review_id"]})).await);
    assert_eq!(growth(&get_plain), &basal_growth_without);

    let review_plain = result(app(&f, PREPARE, section_change("update", NAME, VERSION)).await);
    assert_eq!(growth(&review_plain), &basal_growth_without);

    // Also verify BASAL's without-text recording passes unchanged.
    answer_growth(&modules, basal_growth_without.clone());
    let mut opted_in_plain = section_change("update", NAME, VERSION);
    opted_in_plain["accepts"] = json!(["flow.growth_text"]);
    let review_without = result(app(&f, PREPARE, opted_in_plain).await);
    assert_eq!(growth(&review_without), &basal_growth_without);
}
