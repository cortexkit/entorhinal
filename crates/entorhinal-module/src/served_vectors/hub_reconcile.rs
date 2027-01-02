use super::{refusal, Approve, Fixture, CORE, DIRECT};
use serde_json::{json, Value};
use std::sync::Arc;

pub(crate) fn record(name: &str, op: &str, request: &Value, mut reply: Value) {
    if let Some(path) = reply["result"]["backup_path"].as_str() {
        // The reply carries the actual backup path. Only its per-test store root varies.
        let filename = std::path::Path::new(path)
            .file_name()
            .unwrap()
            .to_str()
            .unwrap();
        reply["result"]["backup_path"] = json!(format!("/example/registry/{filename}"));
    }
    super::published_file("hub-reconcile-v1", name, vec![format!(
        "  {{\"op\":{op:?},\"request\":{request},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}"
    )]);
}

#[tokio::test]
async fn hub_reconcile_status_is_a_read_for_paired_apps() {
    use crate::{ModuleHandler, RouteBindRequest, RouteHandle};
    let f = Fixture::with_confirmer(
        "reconcile-status",
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    )
    .await;
    let paired = (301, 1);
    f.handler
        .on_bind(
            &RouteBindRequest::new(
                RouteHandle::detached(paired.0, paired.1),
                subc_protocol::RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("paired-device", "test"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(crate::tests::app_stamp()),
        )
        .await;
    for route in [DIRECT, paired] {
        let crate::HandlerOutcome::Response(bytes) = f
            .outcome(route, crate::hub_reconcile::STATUS, json!({}))
            .await
        else {
            panic!("status refused the read route");
        };
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"result":{"state":"none"}})
        );
    }
}

#[tokio::test]
async fn hub_reconcile_served_apply_requires_direct_and_does_not_prompt_while_recovery_is_unavailable(
) {
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let f = Fixture::with_confirmer("reconcile-gated", confirmer.clone()).await;
    let request = json!({"report_digest":"ab".repeat(32),"choices":{}});
    for (route, method, params, expected) in [
        (
            CORE,
            crate::hub_reconcile::APPLY,
            request.clone(),
            "write_not_permitted",
        ),
        (
            CORE,
            crate::hub_reconcile::REPORT,
            json!({}),
            "write_not_permitted",
        ),
        (
            DIRECT,
            crate::hub_reconcile::APPLY,
            request.clone(),
            "reconcile_not_needed",
        ),
        (
            DIRECT,
            crate::hub_reconcile::REPORT,
            json!({}),
            "reconcile_not_needed",
        ),
        (
            DIRECT,
            crate::hub_reconcile::APPLY,
            json!({}),
            "invalid_params",
        ),
    ] {
        assert_eq!(
            refusal(f.outcome(route, method, params).await)["code"],
            expected
        );
    }
    let before = f
        .handler
        .with_store(|store| {
            store.initialize_hub_join_replay(&"ac".repeat(32))?;
            let incident = store
                .record_hub_reconcile_incident(
                    &store.reconcile_installed_log()?.unwrap(),
                    &entorhinal_core::hub_reconcile::IncidentIdentity {
                        incident_id: "bc".repeat(16),
                        fleet_id: "cd".repeat(16),
                        hub_id: "ac".repeat(32),
                        origin: "ef".repeat(16),
                    },
                    entorhinal_core::hub_reconcile::Cause::ListsParted,
                    1,
                    Some(0),
                )?
                .unwrap();
            crate::hub_move::restore_reconcile_fence(
                &f.handler.health,
                store.installed_hub_id()?,
                &incident,
            );
            store.identity_log_status()
        })
        .unwrap();
    let refused = refusal(
        f.outcome(DIRECT, crate::hub_reconcile::APPLY, request.clone())
            .await,
    );
    assert_eq!(refused["code"], "permission_recovery_unavailable");
    assert_eq!(
        refused["message"],
        "Split-history apply waits for Connected Devices permission recovery"
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
    record(
        "unadvertised.json",
        crate::hub_reconcile::APPLY,
        &request,
        refused,
    );
    let after = f
        .handler
        .with_store(|store| store.identity_log_status())
        .unwrap();
    assert_eq!(before.last_applied_position, after.last_applied_position);
    f.handler
        .with_store(|store| {
            assert!(store.pending_hub_reconcile()?.is_none());
            Ok(())
        })
        .unwrap();
}
