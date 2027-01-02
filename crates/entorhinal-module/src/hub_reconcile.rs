use std::collections::BTreeMap;

use entorhinal_core::hub_reconcile::{Choice, Incident};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use tokio::time::Instant;

use crate::{HandlerError, ProjectsHandler, RouteAdmission, RouteKey};

mod apply;
pub(crate) mod callosum;
mod status;

use callosum::{HoldOutcome, PermissionRecoveryClient, CALL_BUDGET};

pub(crate) async fn handoff_hold(
    sql: &crate::hub_write::HubSql,
    client: &dyn PermissionRecoveryClient,
    movement: &crate::hub_move::MoveState,
    incident: &Incident,
) -> Result<(), HandlerError> {
    let target = || {
        let connection = movement.connection();
        !connection.moving
            && connection
                .hub
                .is_some_and(|hub| hub.id == incident.identity.hub_id)
    };
    if incident.hold_acknowledged || !target() {
        return Ok(());
    }
    if !client
        .advertises_permission_recovery(Instant::now() + CALL_BUDGET)
        .await?
    {
        return Ok(());
    }
    if !target() {
        return Ok(());
    }
    let result = acknowledge_hold(sql, client, incident, Instant::now() + CALL_BUDGET).await;
    if let Err(error) = &result {
        if matches!(
            error.code.as_str(),
            "fed_bad_request" | "fed_not_authorized" | "recovery_conflict"
        ) {
            tracing::warn!(
                code = error.code,
                incident_id = incident.identity.incident_id,
                "Callosum refused the permission hold; split-history writes stay fenced"
            );
        }
    }
    result
}

async fn acknowledge_hold(
    sql: &crate::hub_write::HubSql,
    client: &dyn PermissionRecoveryClient,
    incident: &Incident,
    deadline: Instant,
) -> Result<(), HandlerError> {
    if !incident.hold_acknowledged {
        let intent = crate::hub_recovery::hold_intent(&incident.identity)?;
        let identity = incident.identity.clone();
        let wake = sql.clone();
        sql.apply(
            deadline,
            "save_local_permission_recovery_hold",
            move |store| {
                if !store.save_reconcile_hold_intent(&identity, intent)? {
                    return Err(apply::stale());
                }
                wake.recovery_pending().notify_one();
                Ok(())
            },
        )
        .await?;
        let outcome = client
            .hold(
                &incident.identity,
                deadline.min(Instant::now() + CALL_BUDGET),
            )
            .await?;
        if let HoldOutcome::Finished(phase) = outcome {
            crate::hub_recovery::finish(sql, &incident.identity.incident_id, phase, deadline)
                .await?;
        }
        require_held(outcome)?;
        let id = incident.identity.incident_id.clone();
        sql.run(
            deadline.min(Instant::now() + CALL_BUDGET),
            "record_permission_recovery_hold",
            move |store| Ok(store.record_hold_acknowledged(&id)?),
        )
        .await?;
    }
    Ok(())
}

fn require_held(outcome: HoldOutcome) -> Result<(), HandlerError> {
    match outcome {
        HoldOutcome::Held => Ok(()),
        HoldOutcome::Finished(_) => Err(callosum::unavailable()),
        HoldOutcome::GroupNotReady => Err(HandlerError::new(
            "fed_not_ready",
            "Connected Devices is not ready for permission recovery",
        )),
        HoldOutcome::GuardsPending { modules } => {
            let mut error = HandlerError::new(
                "guards_pending",
                "Some parts of CortexKit on this computer haven't paused shared permissions yet. Try again in a minute. If it stays like this, update them first.",
            );
            error.detail = modules.map(|modules| serde_json::json!({"modules": modules}));
            Err(error)
        }
    }
}

pub(super) const REPORT: &str = "hub.reconcile_report";
pub(super) const APPLY: &str = "hub.reconcile_apply";
pub(super) const STATUS: &str = "hub.reconcile_status";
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
        "This computer and your main computer haven't gone separate ways, so there is nothing to sync again.",
    )
}

pub(super) fn busy() -> HandlerError {
    HandlerError::new(
        "reconcile_in_progress",
        "This computer is already getting back in sync with your main computer. Wait until that is done.",
    )
}

pub(super) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.principal != Some(Principal::Direct) || !admission.is_unscoped_local() {
        return Err(HandlerError::new(
            "write_not_permitted",
            "Only a person at this computer can bring it back in sync.",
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
        let deadline = received + crate::catch_up::READ_DEADLINE;
        let incident = self.reconcile_incident(deadline).await?;
        let log = self.reconcile_log()?;
        let mut report = log.reconcile_report(deadline).await?;
        let sql = self.served_hub_sql();
        if let crate::hub_recovery::StatusLookup::Current(Some(status)) =
            crate::hub_recovery::status(
                &sql,
                self.permission_recovery.as_ref(),
                &incident.identity.incident_id,
                deadline,
            )
            .await?
        {
            report["permission_recovery"] = serde_json::json!(status);
        }
        crate::encode_result(report)
    }

    async fn reconcile_incident(&self, deadline: Instant) -> Result<Incident, HandlerError> {
        self.served_hub_sql()
            .run(deadline, "hub_reconcile_incident", |store| {
                store.hub_reconcile_incident()?.ok_or_else(not_needed)
            })
            .await
    }

    fn reconcile_log(
        &self,
    ) -> Result<std::sync::Arc<dyn crate::hub_identity_log::SharedLog>, HandlerError> {
        self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
            HandlerError::new(
                "hub_unavailable",
                "Wait until this computer can reach your main computer, then review its changes again.",
            )
        })
    }
}
