use super::*;
use crate::catalog_install_target::{SET, UPDATE_PREVIEW};

async fn bind_phone(f: &Fixture) -> RouteKey {
    let handle = RouteHandle::detached(52, 1);
    f.tools
        .handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:012345", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(crate::tests::phone_stamp(None)),
        )
        .await;
    crate::route_key(&handle)
}

async fn phone(f: &Fixture, route: RouteKey, method: &str, params: &Value) -> HandlerOutcome {
    f.tools
        .handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            route,
        )
        .await
}

fn normalize_review_id(review: &Value, records: &mut [String]) {
    let id = review["review_id"].as_str().unwrap();
    for row in records {
        *row = row.replace(id, "<review-id>");
    }
}

#[tokio::test]
async fn catalog_install_phone_third_party_review_vectors() {
    let mut f = Fixture::new().await;
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":"Verified skill","card_facts":{"reason":"fixture"},
    });
    let route = bind_phone(&f).await;

    let mut records = Vec::new();
    let mut args = target_args(NAME, "phone-third-party");
    let reply = record(
        "phone-review",
        SET,
        &args,
        phone(&f, route, SET, &args).await,
        &mut records,
    );
    let review = &reply["result"];
    assert_eq!(review["state"], "review");
    assert_eq!(review["subject"]["name"], NAME);
    assert_eq!(review["publisher"]["scope"], "@example");
    assert!(review["publisher"].get("first_party").is_none());
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());

    args["approve"] = json!({"review_digest":review["review_digest"]});
    let approved = record(
        "phone-approve",
        SET,
        &args,
        phone(&f, route, SET, &args).await,
        &mut records,
    );
    assert_eq!(approved["result"]["noop"], false, "{approved}");
    assert_eq!(
        f.store().catalog_install_selection().unwrap().closure[0].name,
        NAME
    );
    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.as_deref(), Some(SET));
    assert_eq!(calls[0].2, route);

    normalize_review_id(review, &mut records);
    published_file(
        "catalog-install-review-v1",
        "phone-third-party-review.json",
        records,
    );
}

#[tokio::test]
async fn catalog_update_phone_review_vectors() {
    let mut f = Fixture::new().await;
    f.tools.handler.operator_confirmer = Arc::new(AppConfirmation::default());
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Verified skill"});
    let before = script_free_version(&f.registry, "1.0.0");
    assert_eq!(
        result(app(&f, SET, target_args(NAME, "computer-add")).await)["noop"],
        false
    );
    let next = script_free_version(&f.registry, "2.0.0");
    f.registry.serve(
        "/v1/packages/example/hello-skill",
        Reply::bytes(json!({"name":NAME,"versions":[before,next]}).to_string()),
    );
    let confirm = Arc::new(AppConfirmation::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let route = bind_phone(&f).await;
    let mut records = Vec::new();

    let preview_args = json!({"package":NAME,"version":"2.0.0"});
    let preview = record(
        "phone-update-preview",
        UPDATE_PREVIEW,
        &preview_args,
        phone(&f, route, UPDATE_PREVIEW, &preview_args).await,
        &mut records,
    );
    let diff = &preview["result"]["diff_sha256"];
    assert!(diff.is_string(), "{preview}");
    let mut edit = json!({"request_key":"phone-update","update":{"name":NAME,"version":"2.0.0"}});
    let reply = record(
        "phone-update-review",
        SET,
        &edit,
        phone(&f, route, SET, &edit).await,
        &mut records,
    );
    let review = &reply["result"];
    assert_eq!(review["state"], "review");
    assert_eq!(review["update"]["diff_sha256"], *diff);
    assert!(review["publisher"].get("first_party").is_none());
    assert!(confirm.calls.lock().unwrap().is_empty());
    assert_eq!(
        f.store().catalog_install_selection().unwrap().closure[0].version,
        "1.0.0"
    );

    edit["approve"] = json!({"review_digest":review["review_digest"]});
    let approved = record(
        "phone-update-approve",
        SET,
        &edit,
        phone(&f, route, SET, &edit).await,
        &mut records,
    );
    assert_eq!(approved["result"]["noop"], false, "{approved}");
    assert_eq!(
        f.store().catalog_install_selection().unwrap().closure[0].version,
        "2.0.0"
    );
    let calls = confirm.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.as_deref(), Some(SET));
    assert_eq!(calls[0].2, route);

    normalize_review_id(review, &mut records);
    published_file("catalog-update-v1/phone", "served.json", records);
}
