//! A package whose locked release needs a capability token that no module on
//! this computer declares is left out of this computer's install generation
//! (`capability_missing`). Everything else still installs, and the next pass
//! after a module brings the token includes it.
use super::module_off_tests::{check_requests, closure_names, serve_flow_variant};
use super::*;
use crate::catalog_install_target::INSTALL_STATUS;
use entorhinal_core::catalog_install_target::InstallSkipReason;
use std::collections::BTreeMap;

#[path = "capability_missing_tests/holds.rs"]
mod holds;

const SAMPLES: &str = "catalog-capability-missing-v1";
const INSTALLED: &str = "catalog.installed";
const CRON_FLOW: &str = "@example/cron-flow";
const CRON: &str = "cap/basal.cron@1";

/// The tokens of running modules' `cap-*` declarations, as in production,
/// plus the fixture's fixed token.
struct RunningCapabilities;

impl LocalCapabilities for RunningCapabilities {
    fn tokens(&self, catalog: &crate::module_table::ModuleTable) -> Vec<String> {
        let mut tokens = TestCapabilities.tokens(catalog);
        tokens.extend(DaemonCapabilities::default().tokens(catalog));
        tokens
    }
}

/// Basal as the daemon lists it: it consumes no package kind and declares the
/// cron capability, `cap-basal-cron/v1`, which is the token `cap/basal.cron@1`.
fn basal_row(state: &str) -> Value {
    json!({"module_id":"basal","display_name":"Basal","state":state,"ready":state == "running",
        "configured_enabled":true,"roles":[],"control_ops":[],
        "capabilities":{"provides":["cap-basal-cron/v1"],"requires":[]}})
}

fn add_flows() -> Value {
    json!({
        "request_key":"add-flows",
        "add":[{"name":FLOW_NAME,"version":"1.0.0"},{"name":CRON_FLOW,"version":"1.0.0"}],
        "remove":[]
    })
}

fn skipped_cron() -> Value {
    json!([{"name":CRON_FLOW,"version":"1.0.0","reason":"capability_missing","tokens":[CRON]}])
}

/// A computer whose Basal provides the cron token selects the hello flow and a
/// flow needing that token. Returns that computer and one receiving the shared
/// selection, approved there, with no Basal installed.
async fn source_and_receiver() -> (Fixture, Fixture) {
    let mut source = Fixture::flow().await;
    serve_flow_variant(&source.registry, CRON_FLOW, &[CRON], json!({}));
    source.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    source.tools.handler.catalog_agent.capabilities = Arc::new(RunningCapabilities);
    source
        .consumers
        .listed
        .lock()
        .unwrap()
        .push(basal_row("running"));
    result(source.op(Principal::Direct, SET, add_flows()).await);
    let shared = source.store().catalog_install_selection().unwrap();

    let mut receiver = Fixture::flow().await;
    serve_flow_variant(&receiver.registry, CRON_FLOW, &[CRON], json!({}));
    receiver.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    receiver.tools.handler.catalog_agent.capabilities = Arc::new(RunningCapabilities);
    replace(&receiver.store(), shared.clone(), "receive-flows");
    approve_local(&receiver, shared.closure);
    (source, receiver)
}

async fn ack(f: &Fixture, generation: &str) -> Value {
    let writer = crate::tests::reserved(crate::WRITER_MODULE);
    let reply = f
        .op(
            writer,
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":generation}),
        )
        .await;
    result(reply)["generation"].clone()
}

fn here(installed: &Value) -> BTreeMap<&str, Value> {
    installed["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["name"].as_str().unwrap(), row["here"].clone()))
        .collect()
}

#[tokio::test]
async fn catalog_install_target_capability_missing_skips_flow_until_token_is_provided() {
    let (_source, f) = source_and_receiver().await;
    let flows = f.consumers.consumer.clone();
    let work = f.tools.handler.install_work();
    assert!(work
        .reconcile(|| Ok("cron-missing".into()), 110)
        .await
        .unwrap());
    // The flow consumer checks only the flow this computer can run.
    let checks = check_requests(&flows);
    assert_eq!(checks.len(), 1);
    let checked: Vec<_> = checks[0]["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|package| package["name"].as_str().unwrap())
        .collect();
    assert_eq!(checked, [FLOW_NAME]);

    let mut status_records = Vec::new();
    let status = result(
        call(
            &f,
            &mut status_records,
            "ready-with-capability-missing",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(status["ready"][0]["skipped"], skipped_cron());
    let active = ack(&f, "cron-missing").await;
    assert_eq!(active["state"], "active");
    assert_eq!(closure_names(&active), [FLOW_NAME]);
    let status = result(
        call(
            &f,
            &mut status_records,
            "active-with-capability-missing",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        status["active"],
        json!({"generation_id":"cron-missing","state":"active","skipped":skipped_cron()})
    );
    let mut installed_records = Vec::new();
    let installed = result(
        call(
            &f,
            &mut installed_records,
            "installed-with-capability-missing",
            Principal::Direct,
            INSTALLED,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        here(&installed),
        BTreeMap::from([(FLOW_NAME, json!("active")), (CRON_FLOW, json!("skipped"))])
    );
    // Reviews treat the recorded skip like a package no consumer here uses.
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(
        work.recorded_skips(&selection, &selection).await.unwrap(),
        BTreeMap::from([(
            CRON_FLOW.to_owned(),
            InstallSkipReason::CapabilityMissing {
                tokens: vec![CRON.into()]
            }
        )])
    );

    // While no module here declares the token, the skip stands and no pass
    // prepares a new generation.
    for now in 111..113 {
        assert!(!work
            .reconcile(|| panic!("no module declares the cron token"), now)
            .await
            .unwrap());
    }

    // Basal is installed but still starting: its token is on its way, so the
    // next pass waits for it instead of skipping the flow again.
    f.consumers
        .listed
        .lock()
        .unwrap()
        .push(basal_row("starting"));
    let error = work
        .reconcile(|| Ok("cron-starting".into()), 113)
        .await
        .unwrap_err();
    assert_eq!(error.code, "no_matching_version");
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(status["active"]["generation_id"], "cron-missing");
    assert_eq!(status["ready"], json!([]));

    // Once Basal runs and provides the token, one rebuild includes the flow.
    *f.consumers.listed.lock().unwrap() = vec![basal_row("running")];
    assert!(work
        .reconcile(|| Ok("cron-provided".into()), 114)
        .await
        .unwrap());
    assert!(!work
        .reconcile(|| panic!("one rebuild after the token is provided"), 115)
        .await
        .unwrap());
    let status = result(
        call(
            &f,
            &mut status_records,
            "ready-after-capability-provided",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(status["ready"][0]["generation_id"], "cron-provided");
    assert_eq!(status["ready"][0]["skipped"], json!([]));
    let active = ack(&f, "cron-provided").await;
    assert_eq!(active["state"], "active");
    let mut names = closure_names(&active);
    names.sort_unstable();
    assert_eq!(names, [CRON_FLOW, FLOW_NAME]);
    let installed = result(
        call(
            &f,
            &mut installed_records,
            "installed-after-capability-provided",
            Principal::Direct,
            INSTALLED,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        here(&installed),
        BTreeMap::from([(FLOW_NAME, json!("active")), (CRON_FLOW, json!("active"))])
    );
    assert!(work
        .recorded_skips(&selection, &selection)
        .await
        .unwrap()
        .is_empty());
    published_file(SAMPLES, "install-status.json", status_records);
    published_file(SAMPLES, "installed.json", installed_records);
}

#[tokio::test]
async fn catalog_install_target_capability_missing_after_downgrade_holds_same_release() {
    let (source, f) = source_and_receiver().await;
    let work = f.tools.handler.install_work();
    f.consumers
        .listed
        .lock()
        .unwrap()
        .push(basal_row("running"));
    assert!(work
        .reconcile(|| Ok("with-cron".into()), 110)
        .await
        .unwrap());
    let active = ack(&f, "with-cron").await;
    assert_eq!(active["state"], "active");
    assert_eq!(closure_names(&active).len(), 2);

    // The named release stays active when this module no longer provides its
    // token. The same selection need not be shared again to detect the loss.
    f.consumers.listed.lock().unwrap().clear();
    assert!(work
        .reconcile(|| Ok("downgraded".into()), 111)
        .await
        .unwrap());
    let active = ack(&f, "downgraded").await;
    assert_eq!(active["state"], "active");
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(status["active"]["skipped"], json!([]));
    assert_eq!(
        f.store().catalog_install_generations().unwrap()[0].1.held[CRON_FLOW],
        [CRON]
    );
    assert!(!work
        .reconcile(|| panic!("the same-version hold already applies"), 112)
        .await
        .unwrap());
    result(
        f.op(
            Principal::Direct,
            SET,
            json!({
                "request_key":"remove-hello-during-downgrade", "add":[], "remove":[FLOW_NAME]
            }),
        )
        .await,
    );
    assert_eq!(
        f.store().catalog_install_selection().unwrap().closure[0].name,
        CRON_FLOW
    );

    // Removing the other flow still applies; removing the held flow itself
    // does too, because no held release depends on it.
    result(
        source
            .op(
                Principal::Direct,
                SET,
                json!({"request_key":"remove-flows","add":[],"remove":[FLOW_NAME, CRON_FLOW]}),
            )
            .await,
    );
    replace(
        &f.store(),
        source.store().catalog_install_selection().unwrap(),
        "receive-remove-flows",
    );
    let removing = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(removing["locked"], json!([]));
    assert!(work
        .reconcile(|| Ok("flows-removed".into()), 113)
        .await
        .unwrap());
    let active = ack(&f, "flows-removed").await;
    assert!(closure_names(&active).is_empty());
}

#[tokio::test]
async fn catalog_install_target_edit_here_keeps_capability_missing_release() {
    let (_source, f) = source_and_receiver().await;
    let work = f.tools.handler.install_work();
    assert!(work
        .reconcile(|| Ok("cron-missing".into()), 110)
        .await
        .unwrap());
    // An edit made on this computer keeps the release it skipped at its
    // locked version, without needing the token here.
    result(
        f.op(
            Principal::Direct,
            SET,
            json!({"request_key":"remove-hello-here","add":[],"remove":[FLOW_NAME]}),
        )
        .await,
    );
    let selection = f.store().catalog_install_selection().unwrap();
    let closure: Vec<_> = selection
        .closure
        .iter()
        .map(|pin| (pin.name.as_str(), pin.version.as_str()))
        .collect();
    assert_eq!(closure, [(CRON_FLOW, "1.0.0")]);
}
