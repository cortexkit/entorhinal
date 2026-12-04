//! Local permission inventory and audit reads.
//! None of these operations contact Cingulate. Revocation gives the shared
//! writer a short deadline; permission reads never join its queue.

use super::{encode_result, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_core::agent::consent::StandingGrant;
use entorhinal_core::RegistryStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(super) const CAPABILITY: &str = "permissions/v1";
pub(super) const LIST: &str = "permissions.list";
pub(super) const REVOKE: &str = "permissions.revoke";
pub(super) const AUDIT: &str = "agent.audit_list";
const REVOKE_BOUND: std::time::Duration = std::time::Duration::from_secs(4);

fn revoke_unavailable() -> HandlerError {
    HandlerError::new(
        "unavailable",
        "a shared write is in progress; retry permission revocation",
    )
}

fn revoke_on_store(
    store: &RegistryStore,
    params: Value,
    now: i64,
    principal: Value,
) -> Result<Vec<u8>, HandlerError> {
    let request: RevokeRequest = parse(params)?;
    let mut found = false;
    for grant in store
        .consent_grants()
        .map_err(|error| HandlerError::new("storage_error", error.to_string()))?
    {
        if grant.id == request.id
            && live(store, &grant)
                .map_err(|error| HandlerError::new("storage_error", error.to_string()))?
        {
            found = true;
            break;
        }
    }
    let revoked = if found {
        store.consent_transaction(|tx| tx.revoke_grant(&request.id, now))?
    } else {
        store.revoke_publisher_grant(&request.id, now, &principal)?
    };
    encode_result(json!({"outcome":if revoked { "revoked" } else { "not_found" }}))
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

fn live(
    store: &RegistryStore,
    grant: &StandingGrant,
) -> Result<bool, entorhinal_core::RegistryError> {
    Ok(store
        .covering_consent_grant(&grant.holder_agent_id, grant.class, &grant.scope_id)?
        .is_some())
}

impl ProjectsHandler {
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
        let store = self.with_store(|s| Ok(s.clone()))?;
        revoke_on_store(
            &store,
            params,
            (self.clock)(),
            json!(self.admission_for(key).principal),
        )
    }

    pub(super) async fn permissions_revoke_wait(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(REVOKE, key)?;
        let deadline = received + REVOKE_BOUND;
        // Refuse before starting SQL when the shared writer is occupied. The
        // caller has a five-second timeout and does not retry automatically.
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| revoke_unavailable())?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        let now = (self.clock)();
        let principal = json!(self.admission_for(key).principal);
        let worker = tokio::task::spawn_blocking(move || {
            let _writer = writer;
            #[cfg(test)]
            tokio::task::block_in_place(|| {});
            revoke_on_store(&store, params, now, principal)
        });
        timeout_at(deadline, worker)
            .await
            .map_err(|_| revoke_unavailable())?
            .map_err(|error| HandlerError::new("storage_error", error.to_string()))?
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
