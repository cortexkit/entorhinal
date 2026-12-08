use super::*;

#[tokio::test]
async fn catalog_install_target_pending_review_refuses_new_offer_and_defers_existing_approval() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    let waiting_name = "@example/waiting-plugin";
    serve_named_plugin(&f.registry, waiting_name);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let initial = install("first-proof");
    let next = json!({"request_key":"next-proof","add":[{"name":waiting_name,"version":"1.0.0"}],"remove":[]});
    let first = result(f.op(Principal::Direct, SET, initial.clone()).await);
    let second = result(f.op(Principal::Direct, SET, next.clone()).await);
    let accepted = approve(&initial, &first, json!({"alfonsos":[ADA]}));
    assert_eq!(
        result(f.op(Principal::Direct, SET, accepted).await)["noop"],
        false
    );

    let mut records = Vec::new();
    let mut fresh = next.clone();
    fresh["request_key"] = json!("refused-before-offer");
    let blocked = call(
        &f,
        &mut records,
        "pending-review",
        Principal::Direct,
        SET,
        fresh.clone(),
    )
    .await;
    assert_eq!(error_code(blocked), "install_review_pending");
    let waiting = call(
        &f,
        &mut records,
        "deferred-approval",
        Principal::Direct,
        SET,
        approve(&next, &second, json!({"alfonsos":[ADA]})),
    )
    .await;
    assert_eq!(result(waiting), json!({"state":"waiting_for_approval"}));
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
    assert_eq!(f.store().catalog_install_selection().unwrap().pins.len(), 1);

    // Consumer disclosures and choices gate reviews, not an edit with neither.
    *plugin.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"No more review needed"});
    assert_eq!(
        result(f.op(Principal::Direct, SET, fresh).await)["noop"],
        false
    );
    assert_eq!(
        f.store().catalog_pending_install_card().unwrap().as_deref(),
        first["review_id"].as_str()
    );
    published_file("catalog-install-target-v1", "pending.json", records);
}
