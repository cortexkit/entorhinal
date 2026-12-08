use super::*;
use entorhinal_core::catalog_agent::{CatalogPlan, CatalogSpec, CatalogTarget};

pub(crate) fn plan_id(caller: &str, package: &str, version: Option<&str>) -> String {
    let key = json!([caller, package, version]);
    format!(
        "plan:{}",
        entorhinal_catalog::sha256_hex(serde_json::to_vec(&key).expect("plan key serializes"))
    )
}

pub(super) fn create_or_read_plan(
    db: &RegistryStore,
    id: &str,
    caller: &str,
    operation: &str,
    spec: CatalogSpec,
    now: i64,
) -> Result<CatalogPlan, HandlerError> {
    db.catalog_create_plan(
        id,
        caller,
        CatalogTarget::Agent(caller.into()),
        operation,
        spec,
        now,
    )?;
    db.catalog_plan(id, caller).map_err(HandlerError::from)
}
