use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use crate::{
    encode_result, invalid_params, HandlerError, ProjectsHandler, RouteAdmission, RouteKey,
};

pub(super) const ENSURE: &str = "project.ensure_unmanaged";
pub(super) const REMOVE: &str = "project.remove_unmanaged";
pub(super) const ROOT: &str = "project.unmanaged_root";

pub(super) fn write(method: &str) -> bool {
    matches!(method, ENSURE | REMOVE)
}

pub(super) fn admit(method: &str, route: &RouteAdmission) -> Result<(), HandlerError> {
    if route.is_unscoped_local()
        && match &route.principal {
            Some(Principal::Direct) => true,
            Some(Principal::Reserved { module_id }) => {
                module_id == "magic-context"
                    || (module_id == "thalamus-harness" && method == ENSURE)
            }
            _ => false,
        }
    {
        Ok(())
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            format!("{method} requires an admitted local module or Direct route"),
        ))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ensure {
    path: String,
    #[serde(default)]
    mark_opened: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Remove {
    project_ids: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    project_id: String,
}

impl ProjectsHandler {
    pub(super) async fn serve_unmanaged_write(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let route = self.admit(method, key)?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        let now = (self.clock)();
        let work: Box<dyn FnOnce() -> Result<Vec<u8>, HandlerError> + Send> = match method {
            ENSURE => {
                let request: Ensure = serde_json::from_value(params).map_err(invalid_params)?;
                // Only Direct may choose. Modules' purposes are fixed by their
                // authenticated principal, not the contents of the request.
                let mark_opened = match route.principal {
                    Some(Principal::Direct) => request.mark_opened,
                    Some(Principal::Reserved { module_id }) => module_id == "thalamus-harness",
                    _ => unreachable!("unmanaged writes require a local principal"),
                };
                Box::new(move || {
                    encode_result(store.ensure_unmanaged(&request.path, mark_opened, now)?)
                })
            }
            REMOVE => {
                let request: Remove = serde_json::from_value(params).map_err(invalid_params)?;
                Box::new(move || encode_result(store.remove_unmanaged(&request.project_ids)?))
            }
            _ => unreachable!("not an unmanaged write"),
        };
        let deadline = received + crate::agent_reads::SERVED_READ_DEADLINE;
        let expired = || {
            HandlerError::new(
                "storage_error",
                "unmanaged project deadline expired; retry to observe the committed state",
            )
        };
        // A caller can time out before a running SQLite write finishes. The
        // tracked job keeps its store handle accounted for until it is done.
        let task = crate::catalog_sql::run(self.served_reads.tracked(move || {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            work()
        }));
        timeout_at(deadline, task).await.map_err(|_| expired())?
    }

    pub(super) fn unmanaged_root(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request: Root = serde_json::from_value(params).map_err(invalid_params)?;
        let reply = self.with_store(|store| store.unmanaged_root(&request.project_id))?;
        encode_result(reply)
    }
}
