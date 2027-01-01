use crate::hub_recovery::{self, StatusLookup};
use entorhinal_core::hub_reconcile::{ReconcileStatus, ReconcileStatusSnapshot};
use serde_json::json;

use super::*;

pub(super) fn progress_reply(status: &ReconcileStatus) -> Value {
    let mut reply = json!({
        "state": status.state, "incident_id": status.incident_id, "recovery_id": status.recovery_id,
        "phase": status.phase, "done": status.done, "total": status.total, "backup_path": status.backup_path,
    });
    if let Some(error) = &status.error {
        reply["error"] = error.clone();
    }
    reply
}

impl ProjectsHandler {
    pub(crate) async fn hub_reconcile_status(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(STATUS, key)?;
        let _: Report = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let deadline = received + crate::catch_up::READ_DEADLINE;
        let sql = self.served_hub_sql();
        let ReconcileStatusSnapshot {
            incident,
            pending_incident_id,
            status,
        } = sql
            .run(deadline, "hub_reconcile_status", |store| {
                Ok(store.hub_reconcile_status_snapshot()?)
            })
            .await?;

        let mut reply = if let Some(pending_incident_id) = &pending_incident_id {
            let status = status
                .as_ref()
                .filter(|status| &status.incident_id == pending_incident_id)
                .ok_or_else(|| {
                    HandlerError::new("store_error", "Reconciliation progress is missing")
                })?;
            progress_reply(status)
        } else if let Some(incident) = &incident {
            json!({"state":"pending_review", "incident_id":incident.identity.incident_id, "cause":incident.cause})
        } else if let Some(status) = &status {
            if status.state == "completed" {
                json!({"state":"waiting_permissions", "incident_id":status.incident_id,
                    "recovery_id":status.recovery_id, "done":status.done, "total":status.total,
                    "backup_path":status.backup_path, "renamed":status.renamed, "permission_recovery":null})
            } else {
                progress_reply(status)
            }
        } else {
            json!({"state":"none"})
        };

        let incident_id = reply["incident_id"]
            .as_str()
            .filter(|_| reply["state"] == "pending_review" || !reply["recovery_id"].is_null());
        if let Some(id) = incident_id {
            let finished =
                match hub_recovery::status(&sql, self.permission_recovery.as_ref(), id, deadline)
                    .await?
                {
                    StatusLookup::Finished => true,
                    StatusLookup::Current(Some(permission)) => {
                        let finished = permission.terminal_phase().is_some();
                        reply["permission_recovery"] = json!(permission);
                        finished
                    }
                    StatusLookup::Current(None) | StatusLookup::Unsupported => false,
                };
            if finished && reply["state"] == "waiting_permissions" {
                reply["state"] = json!("done");
            }
        }
        crate::encode_result(reply)
    }
}
