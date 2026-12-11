//! Local permission inventory and audit reads.
//! None of these operations contact Cingulate. Revocation gives the shared
//! writer a short deadline; permission reads never join its queue.

use super::{encode_result, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_core::grant_revoke::RevokeOutcome;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(super) const CAPABILITY: &str = "permissions/v1";
pub(super) const LIST: &str = "permissions.list";
pub(super) const REVOKE: &str = "permissions.revoke";
pub(super) const AUDIT: &str = "agent.audit_list";
pub(super) const REVOKE_BOUND: std::time::Duration = std::time::Duration::from_secs(4);

fn revoke_unavailable() -> HandlerError {
    HandlerError::new(
        "unavailable",
        "a shared write is in progress; retry permission revocation",
    )
}

pub(super) struct Revoker {
    slot: super::consent::StoreSlot,
    refusal: Arc<super::store_open::Refusal>,
    writer: Arc<tokio::sync::Mutex<()>>,
    sql: Arc<super::move_driver::SqlOperations>,
    clock: fn() -> i64,
}

impl Revoker {
    #[cfg(not(test))]
    pub(super) fn local_store_ready(&self) -> bool {
        self.slot.upgrade().is_some_and(|slot| {
            slot.lock()
                .unwrap()
                .as_ref()
                .is_some_and(|store| !store.is_foreign())
        })
    }

    pub(super) async fn apply(
        &self,
        id: String,
        requested_at_ms: Option<i64>,
        principal: Value,
        deadline: Instant,
    ) -> Result<RevokeOutcome, HandlerError> {
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| revoke_unavailable())?;
        let slot = self.slot.clone();
        let refusal = self.refusal.clone();
        let clock = self.clock;
        let work = self.sql.tracked(move || {
            let _writer = writer;
            let store = refusal.lookup_weak(&slot, || {
                HandlerError::new("storage_unavailable", "projects storage is not ready")
            })?;
            if store.is_foreign() {
                return Err(HandlerError::new(
                    "store_from_another_machine",
                    "permission revocation requires a local store",
                ));
            }
            Ok(store.revoke_permission_grant(&id, requested_at_ms, clock(), &principal)?)
        });
        timeout_at(deadline, crate::catalog_sql::run(work))
            .await
            .map_err(|_| revoke_unavailable())?
    }
}

pub(super) fn admit(method: &str, principal: Option<&Principal>) -> Result<(), HandlerError> {
    let (module, code, message) = match method {
        LIST | REVOKE => (
            "cingulate",
            "permissions_operator_required",
            "permissions operations need reserved:cingulate or the local operator's direct route",
        ),
        AUDIT => (
            "callosum",
            "audit_operator_required",
            "agent.audit_list needs reserved:callosum or the local operator's direct route",
        ),
        _ => return Ok(()),
    };
    if matches!(principal, Some(Principal::Direct))
        || matches!(principal, Some(Principal::Reserved { module_id }) if module_id == module)
    {
        return Ok(());
    }
    Err(HandlerError::new(code, message))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRequest {
    agent_id: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeRequest {
    id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuditRequest {
    since_ms: Option<i64>,
    limit: Option<i64>,
    cursor: Option<String>,
}

fn parse<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params).map_err(|e| HandlerError::new("invalid_request", e.to_string()))
}

impl ProjectsHandler {
    pub(super) fn permission_revoker(&self) -> Revoker {
        Revoker {
            slot: Arc::downgrade(&self.store),
            refusal: self.health.store_refusal.clone(),
            writer: self.writer.clone(),
            sql: self.permission_revoke_sql.clone(),
            clock: self.clock,
        }
    }

    pub(super) fn permissions_list(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: ListRequest = parse(params)?;
        let grants = self.with_store(|store| {
            let subjects = store.enumerate(None)?;
            let mut rows = Vec::new();
            let mut holders = std::collections::HashMap::new();
            for grant in store.consent_grants()? {
                if request
                    .agent_id
                    .as_ref()
                    .is_some_and(|id| *id != grant.holder_agent_id)
                    || grant.revoked_at_ms.is_some()
                {
                    continue;
                }
                let holder_live = if let Some(live) = holders.get(&grant.holder_agent_id) {
                    *live
                } else {
                    let live = store
                        .agent_row(&grant.holder_agent_id)?
                        .is_some_and(|a| a.status == "live");
                    holders.insert(grant.holder_agent_id.clone(), live);
                    live
                };
                if !holder_live {
                    continue;
                }
                let Some(workspace) = subjects
                    .workspaces
                    .iter()
                    .find(|w| w.workspace_id == grant.scope_id)
                else {
                    continue;
                };
                rows.push(json!({
                    "id":grant.id, "agent_id":grant.holder_agent_id,
                    "holder":{"kind":"agent","agent_id":grant.holder_agent_id},
                    "module":super::MODULE_ID, "subject_label":workspace.name,
                    "scope":"workspace_projects", "scope_label":format!("register projects in workspace {:?}", workspace.name),
                    "granted_at_ms":grant.granted_at_ms, "card_ref":grant.card_ref,
                }));
            }
            for grant in store.publisher_grants()? {
                if grant.revoked_at_ms.is_some()
                    || request.agent_id.as_ref().is_some_and(|id| *id != grant.placement_agent_id)
                    || !store.agent_row(&grant.placement_agent_id)?.is_some_and(|a| a.status == "live") {
                    continue;
                }
                rows.push(json!({
                    "id":grant.id,"agent_id":grant.placement_agent_id,
                    "holder":{"kind":"agent","agent_id":grant.placement_agent_id},
                    "module":super::MODULE_ID,"subject_label":grant.publisher_fingerprint,
                    "scope":"catalog_publisher",
                    "scope_label":format!("{} packages from publisher {}",grant.operation.as_str(),grant.publisher_fingerprint),
                    "granted_at_ms":grant.granted_at_ms,"card_ref":grant.card_ref,
                }));
            }
            Ok(rows)
        })?;
        encode_result(json!({"grants":grants}))
    }

    pub(super) fn permissions_revoke(
        &self,
        params: Value,
        key: RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        let request: RevokeRequest = parse(params)?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        let outcome = store.revoke_permission_grant(
            &request.id,
            None,
            (self.clock)(),
            &json!(self.admission_for(key).principal),
        )?;
        encode_result(json!({"outcome": outcome}))
    }

    pub(super) async fn permissions_revoke_wait(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(REVOKE, key)?;
        let request: RevokeRequest = parse(params)?;
        let principal = json!(self.admission_for(key).principal);
        let outcome = self
            .permission_revoker()
            .apply(request.id, None, principal, received + REVOKE_BOUND)
            .await?;
        encode_result(json!({"outcome": outcome}))
    }

    pub(super) fn agent_audit_list(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: AuditRequest = parse(params)?;
        let page = self.with_agent_store(|s| {
            s.agent_audit_page(request.since_ms, request.limit, request.cursor.as_deref())
        })?;
        encode_result(page)
    }
}

#[cfg(test)]
#[path = "permissions_tests.rs"]
mod tests;
