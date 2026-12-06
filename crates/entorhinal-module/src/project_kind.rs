use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler};
use serde::Deserialize;
use serde_json::{json, Value};

mod seed;
pub(super) use seed::{PREVIEW_SEED, SEED};

pub(super) const LIST: &str = "project.kinds";
pub(super) const GET: &str = "project.get_domain";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyRequest {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DomainRequest {
    project_id: String,
}

impl ProjectsHandler {
    pub(super) fn project_kinds(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        if !params.is_null() {
            serde_json::from_value::<EmptyRequest>(params).map_err(invalid_params)?;
        }
        let kinds = self.with_store(|store| store.project_kinds())?;
        encode_result(json!({"kinds":kinds}))
    }

    pub(super) fn project_get_domain(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let req: DomainRequest = serde_json::from_value(params).map_err(invalid_params)?;
        let domain = self.with_store(|store| store.project_domain(&req.project_id))?;
        encode_result(json!({"project_id":req.project_id,"domain":domain}))
    }
}
