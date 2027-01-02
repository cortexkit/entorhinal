//! Reviews this computer cannot fully check name each package it could not
//! check, why (a machine code), and the module involved when there is one.
//! Recorded in `test-vectors/catalog-review-v2/incomplete.json`.
use super::*;
use crate::catalog_agent::{tests::TestCapabilities, LocalCapabilities};
use std::sync::atomic::Ordering;

const CRON_FLOW: &str = "@example/flow-cron";
const CRON: &str = "cap/basal.cron@1";
const CRON_PERSONA: &str = "@example/persona-cron";

/// The fixture's tokens plus the cron token, as on a computer whose
/// Automations provides it.
struct WithCron;

impl LocalCapabilities for WithCron {
    fn tokens(&self, catalog: &crate::module_table::ModuleTable) -> Vec<String> {
        let mut tokens = TestCapabilities.tokens(catalog);
        tokens.push(CRON.into());
        tokens
    }
}

fn incomplete(review: &Value) -> &Value {
    assert_eq!(review["complete"], false, "{review}");
    &review["incomplete"]
}

/// The cron flow is selected while the cron token is provided here, then the
/// token goes away and this computer's generation leaves the flow out as
/// `capability_missing`. A review adding a persona that requires the flow
/// cannot check it, and names Automations, which consumes flows here.
async fn record_capability_missing(records: &mut Vec<String>) {
    let V2 { mut f, .. } = v2_fixture().await;
    let cron = flow_release_needing(
        &f.registry,
        CRON_FLOW,
        "1.0.0",
        "flow.js",
        &remind_at_script(),
        None,
        FlowOptions {
            capabilities: &[CRON],
            ..Default::default()
        },
    );
    list_section_versions(&f.registry, CRON_FLOW, &[cron]);
    serve_persona_with_flows(&f.registry, CRON_PERSONA, &[CRON_FLOW]);
    f.tools.handler.catalog_agent.capabilities = Arc::new(WithCron);
    assert_eq!(
        result(app(&f, SET, target_args(CRON_FLOW, "select-cron")).await)["noop"],
        false
    );
    f.tools.handler.catalog_agent.capabilities = Arc::new(TestCapabilities);
    prepare_generation(&f, "generation:install:cron-missing").await;
    let skipped = &f.store().catalog_install_generations().unwrap()[0]
        .1
        .skipped;
    assert_eq!(skipped[CRON_FLOW].reason.code(), "capability_missing");

    let review = local(
        &f,
        records,
        "prepare-capability-missing",
        PREPARE,
        add(CRON_PERSONA),
    )
    .await["result"]
        .clone();
    let expected = json!([{"package":CRON_FLOW,"version":"1.0.0","module_id":"basal",
        "code":"capability_missing"}]);
    assert_eq!(incomplete(&review), &expected);
    let refused = local(
        &f,
        records,
        "apply-capability-missing",
        APPLY,
        apply(&review, "capability-missing"),
    )
    .await;
    assert_eq!(refused["code"], "review_incomplete", "{refused}");
    assert_eq!(refused["detail"]["incomplete"], expected);
}

/// Automations does not answer its check, so no flow could be checked.
async fn record_consumer_unavailable(records: &mut Vec<String>) {
    let V2 { f, modules, .. } = v2_fixture().await;
    *modules.refusal.lock().unwrap() = Some(TransportError::Unavailable);
    let review = local(
        &f,
        records,
        "prepare-consumer-unavailable",
        PREPARE,
        add(BOARD_TIDY),
    )
    .await["result"]
        .clone();
    assert_eq!(
        incomplete(&review),
        &json!([{"package":BOARD_TIDY,"version":"1.0.0","module_id":"basal",
            "code":"consumer_unavailable"}])
    );
}

/// The daemon's module list cannot be read, so no module was asked and the
/// entries name none.
async fn record_catalog_unavailable(records: &mut Vec<String>) {
    let V2 { f, modules, .. } = v2_fixture().await;
    modules.installed_unreadable.store(true, Ordering::Relaxed);
    let review = local(
        &f,
        records,
        "prepare-catalog-unavailable",
        PREPARE,
        add(CTO),
    )
    .await["result"]
        .clone();
    assert_eq!(
        incomplete(&review),
        &json!([
            {"package":BOARD_TIDY,"version":"1.0.0","code":"consumer_unavailable"},
            {"package":REMIND_AT,"version":"1.0.0","code":"consumer_unavailable"},
            {"package":CTO,"version":"1.0.0","code":"consumer_unavailable"},
        ])
    );
}

#[tokio::test]
async fn catalog_review_v2_incomplete_vectors() {
    let mut records = Vec::new();
    record_capability_missing(&mut records).await;
    record_consumer_unavailable(&mut records).await;
    record_catalog_unavailable(&mut records).await;
    publish("incomplete.json", records);
}

/// A complete review has no `incomplete` member, and an incomplete one lists
/// the flow no module here consumes, naming no module.
#[tokio::test]
async fn catalog_review_v2_incomplete_member_only_when_incomplete() {
    let V2 { f, modules, .. } = v2_fixture().await;
    let review = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    assert_eq!(review["complete"], true, "{review}");
    assert!(review.get("incomplete").is_none(), "{review}");

    modules.no_automations.store(true, Ordering::Relaxed);
    let review = result(app(&f, PREPARE, add(BOARD_TIDY)).await);
    assert_eq!(
        incomplete(&review),
        &json!([{"package":BOARD_TIDY,"version":"1.0.0","code":"no_consumer"}])
    );
    let read = result(app(&f, GET, json!({"review_id":review["review_id"]})).await);
    assert_eq!(read["incomplete"], review["incomplete"]);
}
