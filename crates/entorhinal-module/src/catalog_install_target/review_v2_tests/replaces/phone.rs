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
        APPLY,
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
            Some("replaces_mismatch"),
            "consumer_refused",
        ),
        (
            "replaced-package-unavailable",
            Some("replaced_package_unavailable"),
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
        if reason == Some("replaced_package_unavailable") {
            record_phone_apply_retry(&f, route, &modules, change.clone(), &mut records).await;
        }
        publish_phone(&format!("phone-{case}.json"), records);
    }
}

async fn record_phone_apply_retry(
    f: &Fixture,
    route: RouteKey,
    modules: &Modules,
    change: Value,
    records: &mut Vec<String>,
) {
    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let review = routed(
        f,
        route,
        records,
        "phone-prepare-after-recovery",
        PREPARE,
        change,
    )
    .await;
    let key = "phone-replaces-apply-retry";
    let request = apply(&review["result"], key);
    modules.answer("plexus", |_| check_refusal("replaced_package_unavailable"));
    let error = routed(
        f,
        route,
        records,
        "phone-apply-unavailable",
        APPLY,
        request.clone(),
    )
    .await;
    assert_eq!(error["code"], "consumer_unavailable");
    let status = routed(
        f,
        route,
        records,
        "phone-status-pending",
        STATUS,
        json!({"request_key":key}),
    )
    .await;
    assert_eq!(status["result"]["state"], "pending");

    modules.answer("plexus", |params| plugin_facts(params, Some(BEFORE)));
    let applied = routed(f, route, records, "phone-apply-retried", APPLY, request).await;
    assert_eq!(applied["result"]["state"], "applied", "{applied}");
    let status = routed(
        f,
        route,
        records,
        "phone-status-applied",
        STATUS,
        json!({"request_key":key}),
    )
    .await;
    assert_eq!(status["result"]["state"], "applied");
}

fn publish_phone(file: &str, mut records: Vec<String>) {
    normalize_review_handles(&mut records);
    mask_review_digests(&mut records);
    published_file(DIR, file, records);
}
