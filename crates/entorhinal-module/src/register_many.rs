//! Registers many projects, and the new workspaces they belong to, after one
//! Verify it's you. Each entry is written and refused on its own.

use std::{collections::BTreeSet, sync::Arc};

use entorhinal_core::register_many::{RegisterMany, RegisterManyRequest};
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use crate::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    encode_result, invalid_params, principal_label,
    shared_write::{BatchEntry, EntryFailure, FOLDER_ACCESS_BOUND, OPERATOR_BOUND},
    HandlerError, ProjectsHandler, RouteKey,
};

pub(super) const METHOD: &str = entorhinal_core::register_many::OP;

/// Time for one receipt read or write. It is separate from the prompt's bound,
/// because a finished batch must save its reply however long the prompt took.
const RECEIPT_BOUND: std::time::Duration = std::time::Duration::from_secs(25);

fn error_value(error: HandlerError) -> Value {
    let mut value = json!({"code":error.code,"message":error.message});
    if let Some(detail) = error.detail {
        value["detail"] = detail;
    }
    value
}

fn decoded_result(body: &[u8]) -> Result<Value, HandlerError> {
    let mut reply: Value = serde_json::from_slice(body)
        .map_err(|error| HandlerError::new("decode_failed", error.to_string()))?;
    Ok(reply["result"].take())
}

impl ProjectsHandler {
    pub(super) async fn register_many(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_method(METHOD)?;
        let admission = self.admission_for(key);
        crate::refuse_flow_write(METHOD, admission.flow_id.as_deref())?;
        let paired = admission.paired_app_device().is_some();
        if !paired && !matches!(admission.principal, Some(Principal::Direct)) {
            crate::authorize_write(METHOD, admission.principal.as_ref())?;
        }
        let request: RegisterManyRequest =
            serde_json::from_value(params).map_err(invalid_params)?;
        let batch = Arc::new(RegisterMany::check(request)?);
        if let Some(reply) = self.register_many_receipt(&batch).await? {
            return Ok(reply);
        }
        self.check_batch_writable(received + RECEIPT_BOUND).await?;
        let summary = batch.summary(&self.paired_prompt_suffix(admission.paired_app_device()))?;
        self.probe_folder_access(
            batch.projects().flat_map(|project| project.roots),
            &admission.disconnected,
            Instant::now() + FOLDER_ACCESS_BOUND,
        )
        .await?;
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        // The same batch may have finished on another route since the first read.
        if let Some(reply) = self.register_many_receipt(&batch).await? {
            return Ok(reply);
        }
        self.confirm_register_many(&summary, key, paired, received, &mut guard)
            .await?;

        let principal = principal_label(admission.principal.as_ref());
        let connected = || {
            if *guard.cancelled.borrow() || !self.route_admissions().contains_key(&key) {
                Err(HandlerError::new(
                    "operator_declined",
                    "The connection closed before the batch finished. Retry it with the same requestKey.",
                ))
            } else {
                Ok(())
            }
        };
        let mut failed_workspaces = BTreeSet::new();
        let mut workspaces = Vec::new();
        for (workspace, entry_key) in batch.workspaces() {
            connected()?;
            let id = workspace.workspace_id.clone();
            let entry = BatchEntry::Workspace(workspace, entry_key);
            workspaces.push(match self.commit_batch_entry(entry, &principal).await {
                Ok(body) => {
                    let created = decoded_result(&body)?;
                    json!({"status":"created","workspaceId":created["workspaceId"],"name":created["name"]})
                }
                Err(EntryFailure::Refused(error)) => {
                    let row =
                        json!({"status":"refused","workspaceId":id,"error":error_value(error)});
                    failed_workspaces.insert(id);
                    row
                }
                Err(EntryFailure::Interrupted(error)) => return Err(error),
            });
        }
        let mut projects = Vec::new();
        for project in batch.projects() {
            connected()?;
            let name = project.name.clone();
            // Registering would create a missing workspace, or join the one that
            // already has this ID, so skip projects whose workspace was refused.
            let failed = project
                .workspace_id
                .as_ref()
                .filter(|id| failed_workspaces.contains(*id));
            let written = if let Some(id) = failed {
                Err(EntryFailure::Refused(HandlerError {
                    code: "workspace_not_created".into(),
                    message: format!("workspace {id} was not created by this batch"),
                    detail: Some(json!({"workspace_id":id})),
                }))
            } else {
                self.commit_batch_entry(BatchEntry::Project(project), &principal)
                    .await
            };
            projects.push(match written {
                Ok(body) => json!({"status":"registered","project":decoded_result(&body)?}),
                Err(EntryFailure::Refused(error)) => {
                    json!({"status":"refused","name":name,"error":error_value(error)})
                }
                Err(EntryFailure::Interrupted(error)) => return Err(error),
            });
        }
        let reply = encode_result(json!({"workspaces":workspaces,"projects":projects}))?;
        let response = String::from_utf8(reply.clone())
            .map_err(|error| HandlerError::new("encode_failed", error.to_string()))?;
        let now = (self.clock)();
        self.served_hub_sql()
            .run(
                Instant::now() + RECEIPT_BOUND,
                "save_register_many_receipt",
                move |store| Ok(store.save_register_many_receipt(&batch, &response, now)?),
            )
            .await?;
        Ok(reply)
    }

    async fn register_many_receipt(
        &self,
        batch: &Arc<RegisterMany>,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        let batch = batch.clone();
        self.served_hub_sql()
            .run(
                Instant::now() + RECEIPT_BOUND,
                "register_many_receipt",
                move |store| Ok(store.register_many_receipt(&batch)?),
            )
            .await
    }

    /// Ask once on the calling route. A paired computer always asks; the daemon
    /// may skip the question for a trusted local Alfonso Desktop.
    async fn confirm_register_many(
        &self,
        summary: &str,
        key: RouteKey,
        paired: bool,
        received: Instant,
        guard: &mut ConfirmationGuard,
    ) -> Result<(), HandlerError> {
        // A route that closed before the slot was taken gets no cancel signal.
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let confirm = if paired {
            self.operator_confirmer.confirm_operator(summary, key)
        } else {
            self.operator_confirmer
                .confirm_operation(summary, key, METHOD)
        };
        let answer = tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => Err(OperatorConfirmError::Declined),
            answer = timeout_at(received + OPERATOR_BOUND, confirm) => {
                answer.unwrap_or(Err(OperatorConfirmError::PresenceUnavailableWithReason("timeout")))
            }
        };
        answer.map_err(Into::into)
    }
}
