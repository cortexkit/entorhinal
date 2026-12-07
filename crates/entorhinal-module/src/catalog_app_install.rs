//! Operator-initiated package installation for an Alfonso.
use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    catalog_agent, catalog_sql, encode_result, HandlerError, ProjectsHandler, RouteKey,
};
pub(super) use entorhinal_core::catalog_agent::{APP_INSTALL, TRUST_PUBLISHER};
use entorhinal_core::{
    agent::consent::{Authorization, ConsentCommit, ConsentRequest, RequestIdentity, RequestState},
    catalog_agent::{
        app_install_plan_id, app_trust_identity, CatalogSpec, CatalogTarget, PreparedPlan,
    },
    catalog_grants::{app_untrusted_package, authorization_operation, Operation},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AppInstall {
    agent_id: String,
    package: String,
    #[serde(default)]
    version: Option<String>,
    request_key: String,
}

impl ProjectsHandler {
    pub(super) async fn catalog_app_install(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(APP_INSTALL, key)?;
        let input: AppInstall = serde_json::from_value(params).map_err(super::invalid_params)?;
        let identity = RequestIdentity {
            agent_id: input.agent_id.clone(),
            tool: APP_INSTALL.into(),
            request_key: input.request_key.clone(),
        };
        identity.validate()?;
        let args = json!(input);
        let digest = cortexkit_role_tool_provider::catalog::composition_digest(&args)
            .expect("install arguments canonicalize");
        let range = match &input.version {
            Some(version) => {
                version
                    .parse::<entorhinal_catalog::semver::Version>()
                    .map_err(|_| {
                        HandlerError::new(
                            "invalid_request",
                            "version must be an exact package version",
                        )
                    })?;
                format!("={version}")
            }
            None => "*".into(),
        };
        let _lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        let deadline = received + Duration::from_secs(60);
        let now = (self.clock)();
        let plan_id = app_install_plan_id(&input.request_key);
        let db = store.clone();
        let id = plan_id.clone();
        let spec = CatalogSpec {
            package: input.package.clone(),
            range,
        };
        let (row, plan) = catalog_sql::until(deadline, "app install request", move || {
            let row = db.consent_transaction(|tx| {
                tx.begin_request(&operator_request(identity, digest, now))
            })?;
            let plan = if row.state == RequestState::Awaiting {
                let agent = &row.identity.agent_id;
                Some(db.catalog_create_plan(
                    &id,
                    agent,
                    CatalogTarget::Agent(agent.clone()),
                    "install",
                    spec,
                    now,
                )?)
            } else {
                None
            };
            Ok((row, plan))
        })
        .await?;
        let Some(plan) = plan else {
            let outcome = row.outcome.ok_or_else(|| {
                HandlerError::new("consent_lost", "terminal install has no outcome")
            })?;
            return self
                .app_install_reply(&store, &input.agent_id, &outcome, deadline)
                .await;
        };
        // The create transition replays its original response, even after the
        // plan has been prepared. Read current state before doing network work.
        let db = store.clone();
        let id = plan.plan_id;
        let agent = input.agent_id.clone();
        let plan = catalog_sql::until(deadline, "app install plan", move || {
            Ok(db.catalog_plan(&id, &agent)?)
        })
        .await?;
        if plan.state == "pending" {
            timeout_at(
                deadline,
                catalog_agent::prepare_and_save(
                    &store,
                    &plan,
                    self.catalog_agent.consumers.as_ref(),
                    &self.catalog_agent.sources,
                    self.catalog_agent.capabilities.as_ref(),
                    self.clock,
                    false,
                ),
            )
            .await
            .map_err(|_| catalog_sql::expired("app install preparation"))??;
        }

        let db = store.clone();
        let id = plan_id.clone();
        let receipt = row.clone();
        let clock = self.clock;
        let (target, summary) = catalog_sql::until(deadline, "app install authorization", move || {
            let agent = &receipt.identity.agent_id;
            let plan = db.catalog_plan(&id, agent)?;
            let target = db.catalog_install_target(&id, agent)?;
            if plan.app_install_expired(clock()) {
                return Err(HandlerError::new("plan_stale", "app install plan has expired"));
            }
            let detail: PreparedPlan = serde_json::from_value(target["prepared"].clone()).map_err(super::invalid_params)?;
            let modules = detail.card_modules();
            if !modules.is_empty() {
                return Err(HandlerError {
                    code: "app_install_needs_card".into(),
                    message: "these consumers require an install card".into(),
                    detail: Some(json!({"modules":modules})),
                });
            }
            if authorization_operation("install", &db.catalog_pins(agent)?, plan.closure.as_deref().unwrap_or_default()) != Operation::Install {
                return Err(HandlerError::new("operation_not_yet_supported", "app install cannot change existing pins"));
            }
            if let Some(package) = app_untrusted_package(&detail.packages, &db.publisher_grants()?, agent, &plan.spec.package) {
                let fingerprint = &package.pin.publisher_fingerprint;
                let scope = entorhinal_catalog::names::map_name(&package.pin.name)
                    .expect("prepared package name is canonical").scope;
                let identity = app_trust_identity(agent, &receipt.identity.request_key, fingerprint);
                // This receipt proves that this publisher was the one refused
                // by a fully prepared install, not nominated by the app.
                db.consent_transaction(|tx| tx.begin_request(&operator_request(identity, receipt.args_digest, clock())))?;
                return Err(HandlerError {
                    code: "publisher_not_trusted".into(),
                    message: "trust this publisher for the Alfonso before installing".into(),
                    detail: Some(json!({"publisher":{"scope":format!("@{scope}"),"fingerprint":fingerprint}})),
                });
            }
            let agent = db.agent_row(agent)?.ok_or_else(|| HandlerError::new("gone", "agent disappeared"))?;
            let pins = plan.closure.as_deref().unwrap_or_default();
            let summary = install_summary(&agent.name, &plan.spec.package, pins);
            Ok((target, summary))
        }).await?;

        drop(store);
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let confirmation_deadline = received + Duration::from_secs(270);
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(confirmation_deadline, self.operator_confirmer.confirm_operation(&summary, key, APP_INSTALL)) => {
                result.map_err(|_| OperatorConfirmError::Declined)??;
            }
        }
        if *guard.cancelled.borrow() || Instant::now() >= confirmation_deadline {
            return Err(OperatorConfirmError::Declined.into());
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        let commit = ConsentCommit {
            request: row,
            authorization: Authorization::Operator,
            action: APP_INSTALL.into(),
            target: json!({"target":target}),
            granted: None,
            now_ms: (self.clock)(),
        };
        let bytes = self
            .catalog_install_write_wait(plan_id, commit, deadline)
            .await?;
        drop(guard);
        let envelope: Value = serde_json::from_slice(&bytes).map_err(super::invalid_params)?;
        let store = self.with_store(|store| Ok(store.clone()))?;
        self.app_install_reply(&store, &input.agent_id, &envelope["result"], deadline)
            .await
    }

    async fn app_install_reply(
        &self,
        store: &entorhinal_core::RegistryStore,
        agent: &str,
        outcome: &Value,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let generation = outcome["generation_id"]
            .as_str()
            .ok_or_else(|| HandlerError::new("invalid_reply", "missing install generation id"))?;
        self.prefetch_catalog(store, agent, generation, deadline)
            .await?;
        encode_result(json!({"state":"installed", "package":outcome["package"],
            "version":outcome["version"], "generation":generation}))
    }
}

pub(super) fn operator_request(
    identity: RequestIdentity,
    args_digest: String,
    now: i64,
) -> ConsentRequest {
    ConsentRequest {
        identity,
        args_digest,
        scope_ref: String::new(),
        scope_epoch: 0,
        created_at_ms: now,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    }
}

fn install_summary(
    agent: &str,
    subject: &str,
    pins: &[entorhinal_core::catalog_agent::CatalogPin],
) -> String {
    let agent = agent.chars().take(64).collect::<String>();
    let labels = std::iter::once(subject)
        .chain(
            pins.iter()
                .filter(|pin| pin.name != subject)
                .map(|p| p.name.as_str()),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let summary = format!("Install {labels} for {agent}");
    if summary.chars().count() <= 200 {
        return summary;
    }
    let subject = subject.chars().take(105).collect::<String>();
    let count = pins.len().saturating_sub(1);
    format!("Install {subject} (+{count} in closure) for {agent}")
}
