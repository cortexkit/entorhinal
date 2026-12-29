use std::collections::BTreeMap;

use entorhinal_core::hub_reconcile::{Choice, PERMISSION_RECOVERY_MESSAGE};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use tokio::time::Instant;

use crate::{HandlerError, ProjectsHandler, RouteAdmission, RouteKey};

pub(super) const REPORT: &str = "hub.reconcile_report";
pub(super) const APPLY: &str = "hub.reconcile_apply";
pub(super) const WRITES: &[&str] = &[APPLY];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Apply {
    report_digest: String,
    #[serde(default)]
    choices: BTreeMap<String, Choice>,
}

pub(super) fn not_needed() -> HandlerError {
    HandlerError::new(
        "reconcile_not_needed",
        "No split in the installed hub history needs reconciliation",
    )
}

pub(super) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.principal != Some(Principal::Direct) || !admission.is_unscoped_local() {
        return Err(HandlerError::new(
            "write_not_permitted",
            "Split-history reconciliation requires an unscoped Direct operator route",
        ));
    }
    Ok(())
}

impl ProjectsHandler {
    pub(super) async fn hub_reconcile_report(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(REPORT, key)?;
        let _: Report = serde_json::from_value(params).map_err(crate::invalid_params)?;
        if self
            .with_store(|store| store.hub_reconcile_incident())?
            .is_none()
        {
            return Err(not_needed());
        }
        let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
            HandlerError::new(
                "hub_unavailable",
                "Wait for the installed hub connection before reviewing its history",
            )
        })?;
        crate::encode_result(
            log.reconcile_report(received + crate::catch_up::READ_DEADLINE)
                .await?,
        )
    }

    pub(super) fn hub_reconcile_apply(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(APPLY, key)?;
        let request: Apply = serde_json::from_value(params).map_err(crate::invalid_params)?;
        if !entorhinal_catalog::is_hex(&request.report_digest, 64)
            || request.choices.keys().any(String::is_empty)
        {
            return Err(HandlerError::new(
                "invalid_params",
                "A split-history apply needs a report digest and valid entry IDs",
            ));
        }
        // A request that cannot execute must not show a presence prompt. Once
        // permission recovery is wired, apply must check the durable permission hold,
        // confirm presence, and revalidate the report before touching the store.
        Err(HandlerError::new(
            "permission_recovery_unavailable",
            PERMISSION_RECOVERY_MESSAGE,
        ))
    }
}
