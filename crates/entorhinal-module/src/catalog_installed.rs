use entorhinal_core::RegistryStore;
use serde_json::Value;

use crate::{encode_result, HandlerError, ProjectsHandler};

pub(super) const METHOD: &str = "catalog.installed";

impl ProjectsHandler {
    pub(super) fn catalog_installed(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        if !matches!(params, Value::Object(ref fields) if fields.is_empty()) {
            return Err(HandlerError::new(
                "invalid_request",
                "catalog.installed expects an empty params object",
            ));
        }
        encode_result(self.with_store(RegistryStore::catalog_installed)?)
    }
}
