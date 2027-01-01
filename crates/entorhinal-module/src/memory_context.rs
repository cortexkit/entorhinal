//! Memory policy reads are open; accepted policy changes use the existing
//! operator-confirmation and shared-write coordinator.
use super::{encode_result, invalid_params, HandlerError, ProjectsHandler};
use serde::Deserialize;
use serde_json::Value;

pub(super) const READS: &[&str] = &["context.project", "context.session"];
pub(super) const DOMAIN_WRITE: &str = "project.set_domain";
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectRequest {
    folder: String,
    #[serde(default)]
    include_unmanaged: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRequest {
    agent_id: String,
}
impl ProjectsHandler {
    pub(super) fn memory_read(&self, op: &str, params: Value) -> Result<Vec<u8>, HandlerError> {
        let store = self.with_store(|s| Ok(s.clone()))?;
        match op {
            "context.project" => {
                let req: ProjectRequest = serde_json::from_value(params).map_err(invalid_params)?;
                encode_result(store.context_project_with_options(
                    &req.folder,
                    &self.incarnation,
                    req.include_unmanaged,
                )?)
            }
            "context.session" => {
                let req: SessionRequest = serde_json::from_value(params).map_err(invalid_params)?;
                // The watch supplies freshness and box identity; the claim
                // itself is read with the rest of the session snapshot.
                let reply = self.with_agent_where_source(|source| {
                    store.context_session_from(&req.agent_id, &self.incarnation, source)
                })?;
                encode_result(reply)
            }
            _ => unreachable!(),
        }
    }
    pub(super) fn project_domain_write(
        &self,
        params: Value,
        principal: &str,
    ) -> Result<Vec<u8>, HandlerError> {
        let store = self.with_store(|s| Ok(s.clone()))?;
        let writer = store
            .with_principal(principal)
            .with_confirmation(super::shared_write::placement_confirmation(principal, None));
        let result = writer.set_project_domain_at(
            serde_json::from_value(params).map_err(invalid_params)?,
            (self.clock)(),
        );
        self.record_mutation(result.map_err(Into::into))
    }
}

#[cfg(test)]
#[path = "memory_context_tests.rs"]
mod tests;
