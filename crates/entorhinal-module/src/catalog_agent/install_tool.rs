use super::*;
use entorhinal_core::catalog_agent::{CatalogPlan, CatalogSpec, CatalogTarget};
use serde_json::Map;

pub(crate) fn plan_id(caller: &str, package: &str, version: Option<&str>) -> String {
    // Hash a tuple rather than concatenating values; a null version represents latest.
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
    // The creation receipt describes the initial pending plan, not its current state.
    db.catalog_plan(id, caller).map_err(HandlerError::from)
}

fn preparation_refusal(refusal: &Value) -> HandlerError {
    HandlerError {
        code: refusal["code"].as_str().unwrap_or("plan_failed").into(),
        message: refusal["message"]
            .as_str()
            .unwrap_or("catalog preparation refused")
            .into(),
        detail: match refusal.get("detail") {
            Some(Value::Null) => None,
            Some(detail) => Some(detail.clone()),
            None if refusal.get("package").is_some() => Some(json!({"package":refusal["package"]})),
            None => None,
        },
    }
}

impl ProjectsHandler {
    async fn prepare_install_plan(
        &self,
        id: &str,
        caller: &str,
        package: &str,
        version: Option<&str>,
        deadline: Instant,
    ) -> Result<Option<CatalogPlan>, HandlerError> {
        let store = self.with_store(|store| Ok(store.clone()))?;
        let db = store.clone();
        let agent = caller.to_owned();
        let plan_id = id.to_owned();
        let clock = self.clock;
        let spec = CatalogSpec {
            package: package.into(),
            range: version.map_or_else(|| "*".into(), |v| format!("={v}")),
        };
        let plan = catalog_sql::until(deadline, "catalog install plan", move || {
            create_or_read_plan(&db, &plan_id, &agent, "install", spec, clock())
        })
        .await?;
        if plan.state != "pending" {
            return Ok(Some(plan));
        }
        let mut completion =
            self.catalog_agent
                .start(std::sync::Arc::downgrade(&self.store), plan, clock);
        // The worker closes the channel after persisting its outcome. A timeout
        // only drops this waiter, leaving the background preparation running.
        if tokio::time::timeout_at(deadline, completion.changed())
            .await
            .is_err()
        {
            return Ok(None);
        }
        let id = id.to_owned();
        let caller = caller.to_owned();
        let plan = catalog_sql::until(deadline, "catalog install plan", move || {
            store.catalog_plan(&id, &caller).map_err(HandlerError::from)
        })
        .await?;
        Ok((plan.state != "pending").then_some(plan))
    }

    pub(crate) async fn execute_catalog_install(
        &self,
        arguments: &Map<String, Value>,
        admission: RouteAdmission,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let stamp = admission
            .scope
            .as_ref()
            .expect("tool admission requires a stamp");
        let caller = stamp
            .attributes
            .agent_id
            .as_deref()
            .expect("admitted agent");
        let package = arguments["package"].as_str().expect("validated package");
        let version = arguments.get("version").and_then(Value::as_str);
        if !names::map_name(package).is_ok_and(|name| name.canonical == package)
            || version.is_some_and(|v| v.parse::<entorhinal_catalog::semver::Version>().is_err())
        {
            return Err(HandlerError::new(
                "invalid_request",
                "give a canonical catalog package name and, optionally, one exact version",
            ));
        }
        let mut preparing = json!({"state":"preparing","package":package});
        if let Some(version) = version {
            preparing["version"] = json!(version);
        }
        let id = plan_id(caller, package, version);
        let plan = match self
            .prepare_install_plan(&id, caller, package, version, deadline)
            .await
        {
            Ok(Some(plan)) => plan,
            Ok(None) => return encode_tool_reply(preparing),
            Err(error) if error.code == "catalog_timeout" => return encode_tool_reply(preparing),
            Err(error) => return Err(error),
        };
        if plan.state == "failed" {
            return Err(preparation_refusal(
                plan.refusal.as_ref().unwrap_or(&Value::Null),
            ));
        }
        let installed_version = plan
            .closure
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|pin| pin.name == package)
            .map(|pin| pin.version.as_str())
            .ok_or_else(|| {
                HandlerError::new(
                    "invalid_reply",
                    "ready plan is missing the requested package",
                )
            })?;

        // Preparation's store handles are gone before the install opens its
        // own handles and then releases them for the consent wait.
        match Box::pin(self.install_catalog_plan(caller, stamp, &id, deadline)).await {
            Ok(body) => {
                let reply: Value = serde_json::from_slice(&body).map_err(crate::invalid_params)?;
                let generation = reply["generation_id"]
                    .as_str()
                    .ok_or_else(|| HandlerError::new("invalid_reply", "missing generation id"))?;
                encode_tool_reply(
                    json!({"state":"installed","package":package,"version":installed_version,"generation":generation}),
                )
            }
            Err(error) if matches!(error.code.as_str(), "consent_pending" | "consent_timeout") => {
                encode_tool_reply(json!({"state":"waiting_for_approval"}))
            }
            Err(error) if error.code == "consent_declined" => {
                encode_tool_reply(json!({"state":"declined"}))
            }
            Err(error) => Err(error),
        }
    }
}
