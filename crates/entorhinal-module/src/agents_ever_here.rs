use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::{invalid_params, HandlerError, ProjectsHandler, RouteAdmission};

pub(super) const METHOD: &str = "agents.ever_here";

pub(super) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.is_unscoped_local()
        && matches!(admission.principal.as_ref(), Some(Principal::Reserved { module_id }) if module_id == "callosum")
    {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "agents.ever_here requires local Connected Devices",
    ))
}

impl ProjectsHandler {
    pub(super) fn agents_ever_here(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Empty {}

        let _: Empty = serde_json::from_value(params).map_err(invalid_params)?;
        let ever =
            self.with_store(|store| store.agents_ever_here(self.health.origin.daemon_id()))?;
        serde_json::to_vec(&json!({"result":{"ever":ever}})).map_err(invalid_params)
    }
}
