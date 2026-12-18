use super::*;

async fn activate_installed_plugin(f: &Fixture, modules: &Modules) {
    let generation = "phone-plugin-before-update";
    modules.answer("plexus", |_| json!({"ok":true,"card_section":"Linear"}));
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

#[tokio::test]
async fn catalog_consumer_replaces_v1_phone_update_vectors() {
    let (V2 { f, modules, .. }, initial) = installed_plugin().await;
    activate_installed_plugin(&f, &modules).await;
    let route = bind(&f, 77, crate::tests::phone_stamp(None)).await;
    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let mut records = Vec::new();
    let review = routed(
        &f,
        route,
        &mut records,
        "phone-prepare",
        PREPARE,
        section_change("update", LINEAR, AFTER),
    )
    .await;
    let review = &review["result"];
    assert_eq!(review["complete"], true);
    assert_eq!(
        review["sections"][0]["facts"][0]["update"]["from_version"],
        BEFORE
    );
    assert_eq!(
        modules.checks("plexus").pop().unwrap()["packages"][0]["replaces"],
        initial
    );
    let key = "phone-update-replaces";
    let applied = routed(
        &f,
        route,
        &mut records,
        "phone-apply",
        APPLY_CHECKED,
        apply(review, key),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let status = routed(
        &f,
        route,
        &mut records,
        "phone-status",
        STATUS,
        json!({"request_key":key}),
    )
    .await;
    assert_eq!(status["result"]["state"], "applied");
    publish_phone("phone-update.json", records);
}

#[tokio::test]
async fn catalog_consumer_replaces_v1_phone_refusal_vectors() {
    let (V2 { f, modules, .. }, initial) = installed_plugin().await;
    activate_installed_plugin(&f, &modules).await;
    let route = bind(&f, 77, crate::tests::phone_stamp(None)).await;
    let change = section_change("update", LINEAR, AFTER);
    for (case, reason, code) in [
        ("null-update", None, "consumer_contract_violation"),
        (
            "replaces-mismatch",
            Some(MISMATCH_REASON),
            "consumer_refused",
        ),
        (
            "replaced-package-unavailable",
            Some(UNAVAILABLE_REASON),
            "consumer_unavailable",
        ),
    ] {
        modules.answer("plexus", move |params| match reason {
            Some(reason) => check_refusal(reason),
            None => plugin_facts(params, None),
        });
        let mut records = Vec::new();
        let error = routed(
            &f,
            route,
            &mut records,
            "phone-prepare-refused",
            PREPARE,
            change.clone(),
        )
        .await;
        assert_eq!(error["code"], code);
        assert_eq!(
            modules.checks("plexus").pop().unwrap()["packages"][0]["replaces"],
            initial
        );
        if reason == Some(UNAVAILABLE_REASON) {
            record_phone_apply_with_new_key(
                &f,
                route,
                &modules,
                change.clone(),
                true,
                &mut records,
            )
            .await;
            let (V2 { f, modules, .. }, _) = installed_plugin().await;
            activate_installed_plugin(&f, &modules).await;
            let route = bind(&f, 77, crate::tests::phone_stamp(None)).await;
            record_phone_apply_with_new_key(
                &f,
                route,
                &modules,
                change.clone(),
                false,
                &mut records,
            )
            .await;
        }
        publish_phone(&format!("phone-{case}.json"), records);
    }
}

async fn record_phone_apply_with_new_key(
    f: &Fixture,
    route: RouteKey,
    modules: &Modules,
    change: Value,
    replace_review: bool,
    records: &mut Vec<String>,
) {
    let form = if replace_review {
        "replacement"
    } else {
        "plain"
    };
    let case = |action| format!("phone-{form}-{action}");
    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let review = routed(
        f,
        route,
        records,
        &case("prepare-before-refusal"),
        PREPARE,
        change.clone(),
    )
    .await;
    let key = case("refused-key");
    let request = apply(&review["result"], &key);
    modules.answer("plexus", |_| check_refusal(UNAVAILABLE_REASON));
    let error = routed(
        f,
        route,
        records,
        &case("apply-unavailable"),
        APPLY_CHECKED,
        request,
    )
    .await;
    assert_eq!(error["code"], "consumer_unavailable");
    assert_eq!(error["detail"]["retryable"], true);
    let status = routed(
        f,
        route,
        records,
        &case("status-refused"),
        STATUS,
        json!({"request_key":key}),
    )
    .await;
    assert_eq!(
        status["result"],
        json!({"state":"refused","code":"consumer_unavailable"})
    );
    assert_eq!(installed(f), vec![(LINEAR.to_owned(), BEFORE.to_owned())]);

    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let mut refresh = change;
    if replace_review {
        refresh["replaces"] = review["result"]["review_id"].clone();
    }
    let fresh = routed(
        f,
        route,
        records,
        &case("prepare-after-refusal"),
        PREPARE,
        refresh,
    )
    .await;
    assert_eq!(fresh["result"]["state"], "review", "{fresh}");
    assert_ne!(fresh["result"]["review_id"], review["result"]["review_id"]);
    let key = case("fresh-key");
    let applied = routed(
        f,
        route,
        records,
        &case("apply-new-key"),
        APPLY_CHECKED,
        apply(&fresh["result"], &key),
    )
    .await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let status = routed(
        f,
        route,
        records,
        &case("status-applied"),
        STATUS,
        json!({"request_key":key}),
    )
    .await;
    assert_eq!(status["result"]["state"], "applied");
    assert_eq!(installed(f), vec![(LINEAR.to_owned(), AFTER.to_owned())]);
}

fn publish_phone(file: &str, mut records: Vec<String>) {
    normalize_review_handles(&mut records);
    mask_review_digests(&mut records);
    published_file(DIR, file, records);
}
