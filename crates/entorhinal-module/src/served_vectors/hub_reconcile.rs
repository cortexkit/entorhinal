use super::{refusal, Approve, Fixture, CORE, DIRECT};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn hub_reconcile_served_apply_requires_direct_and_does_not_prompt_while_recovery_is_unavailable(
) {
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let f = Fixture::with_confirmer("reconcile-gated", confirmer.clone()).await;
    let request = json!({"report_digest":"ab".repeat(32),"choices":{}});
    let before = f
        .handler
        .with_store(|store| store.identity_log_status())
        .unwrap();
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
    let refused = refusal(
        f.outcome(DIRECT, crate::hub_reconcile::APPLY, request)
            .await,
    );
    assert_eq!(refused["code"], "permission_recovery_unavailable");
    assert_eq!(
        refused["message"],
        "Split-history apply waits for Connected Devices permission recovery"
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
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
