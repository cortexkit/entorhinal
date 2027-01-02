//! Read and clear this computer's account-removal rest.

use cortexkit_causes::{Cause, Group};
use entorhinal_core::{computer_removal::RestStatus, RegistryStore};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::Instant;

use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    encode_result,
    replacement_watch::{task_error, with_store},
    HandlerError, ProjectsHandler, RouteAdmission, RouteKey, MODULE_ID,
};

pub(super) const STATUS: &str = "computer.rest_status";
pub(super) const END: &str = "computer.end_rest";

pub(super) fn admit_state_watch(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "computer.state_watch is not admitted on flow routes",
        ));
    }
    if (admission.principal == Some(Principal::Direct) && admission.is_unscoped_local())
        || (admission.paired_app_device().is_some() && admission.claim_scope().is_none())
    {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "computer.state_watch requires an unscoped Direct or paired desktop route",
    ))
}

pub(super) fn admit_end(admission: &RouteAdmission) -> Result<(), HandlerError> {
    super::refuse_flow_write(END, admission.flow_id.as_deref())?;
    if admission.principal != Some(Principal::Direct) || !admission.is_unscoped_local() {
        return Err(HandlerError::new(
            "caller_forbidden",
            "Only someone on this computer can let its Fonsos work again.",
        ));
    }
    Ok(())
}

pub(super) fn attach_cause(error: &mut HandlerError) {
    let group = match error.code.as_str() {
        "computer_removed" => Group::WAIT,
        "rest_changed" | "not_resting" => Group::OTHER,
        _ => return,
    };
    let detail = error.detail.get_or_insert_with(|| json!({}));
    detail["causes"] = json!([Cause::new(&error.code, group).with_module(MODULE_ID)]);
}

pub(super) fn needs_active_computer(method: &str) -> bool {
    use super::*;
    shared_write::shared_candidate(method)
        || matches!(
            method,
            unmanaged_project::ENSURE
                | project_folder::ADD
                | project_kind::SEED
                | project_pack::SEED
                | register_many::METHOD
                | relocate_root::METHOD
                | "set_workspace_root"
                | "set_owned_remotes"
                | "rebind_root"
                | "remove_root"
                | "attach_derived_parent"
                | "approve_root"
                | "approve_root_confirmed"
                | "approve_project"
                | "approve_projects"
                | workspace_approval::APPROVE
                | workspace_approval::APPROVE_CONFIRMED
                | "agent.import"
                | sessions::SET_SESSION_NETWORK
                | sessions::SET_DATA_REFS
                | "identity_log.enable"
                | catalog_agent::ACK_ACTIVATION
                | catalog_install_target::review_v2::APPLY
                | catalog_install_target::review_v2::APPLY_CHECKED
                | catalog_auto_updates::SET
                | catalog_hire::METHOD
        )
}

fn end_question(count: usize) -> String {
    let (subject, pronoun) = match count {
        0 => ("the Fonsos".into(), "they"),
        1 => ("the Fonso".into(), "it"),
        n => (format!("the {n} Fonsos"), "they"),
    };
    format!("Let {subject} on this computer work again? This computer was removed from your account. If {pronoun} already work{} on another computer, {pronoun} would work in both places.", if count == 1 { "s" } else { "" })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EndRequest {
    at_ms: i64,
    request_key: String,
}

impl ProjectsHandler {
    pub(super) fn rest_status(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {}
        let _: Request = serde_json::from_value(params).map_err(super::invalid_params)?;
        encode_result(self.with_store(RegistryStore::rest_status)?)
    }

    pub(super) async fn end_rest(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        admit_end(&self.admission_for(key))?;
        let EndRequest { at_ms, request_key } =
            serde_json::from_value(params).map_err(super::invalid_params)?;
        if at_ms < 0
            || request_key.is_empty()
            || request_key.len() > 128
            || !request_key
                .bytes()
                .all(|byte| (b' '..=b'~').contains(&byte))
        {
            return Err(HandlerError::new(
                "invalid_request",
                "Provide a removal time and a valid request key.",
            ));
        }
        let (slot, check_key) = (self.store.clone(), request_key.clone());
        let count =
            tokio::task::spawn_blocking(self.replacement_watch.sql.tracked(move || {
                with_store(&slot, |store| store.plan_end_rest(at_ms, &check_key))
            }))
            .await
            .map_err(task_error)??;
        let Some(count) = count else {
            return encode_result(RestStatus { rest: None });
        };

        // Verify the person sitting at this computer even if a trusted app sent the request.
        let guard = self
            .confirm_agent_batch(&end_question(count), key, received)
            .await?;
        if let Some(handler) = self.this.get().and_then(std::sync::Weak::upgrade) {
            // Once approved, let the write and the restart settle together
            // even if the caller disconnects during the SQLite commit.
            return tokio::spawn(async move {
                handler
                    .commit_end_rest(at_ms, request_key, key, guard)
                    .await
            })
            .await
            .map_err(task_error)?;
        }
        self.commit_end_rest(at_ms, request_key, key, guard).await
    }

    async fn commit_end_rest(
        &self,
        at_ms: i64,
        request_key: String,
        key: RouteKey,
        guard: ConfirmationGuard,
    ) -> Result<Vec<u8>, HandlerError> {
        let _transition = self.replacement_watch.transition.lock().await;
        if *self.draining.borrow()
            || *guard.cancelled.borrow()
            || !self.route_admissions().contains_key(&key)
        {
            return Err(OperatorConfirmError::Declined.into());
        }
        let (slot, clock) = (self.store.clone(), self.clock);
        let fence = tokio::task::spawn_blocking(self.replacement_watch.sql.tracked(move || {
            with_store(&slot, |store| {
                store.end_rest(at_ms, &request_key, clock())?;
                Ok(store.fence())
            })
        }))
        .await
        .map_err(task_error)??;
        if self.health.fence.set(fence) {
            self.restart_after_fence();
        }
        encode_result(RestStatus { rest: None })
    }
}
