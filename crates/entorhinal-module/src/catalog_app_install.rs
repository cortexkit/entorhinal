//! Operator-initiated package installation for an Alfonso.
use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    catalog_agent, catalog_sql, encode_result, HandlerError, ProjectsHandler, RouteKey,
};
pub(super) use entorhinal_core::catalog_agent::{APP_INSTALL, TRUST_PUBLISHER};
use entorhinal_core::{
    agent::consent::{Authorization, ConsentCommit, ConsentRequest, RequestIdentity, RequestState},
    catalog_agent::{
        app_install_plan_id, app_trust_identity, mint_connect_ref, review_expired, CatalogPlan,
        CatalogReview, CatalogReviewApproval, CatalogSpec, CatalogTarget, PreparedPlan,
    },
    catalog_grants::{app_untrusted_package, authorization_operation, Operation},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

// Deliberately absent from the daemon's trusted-app confirmation bypass list.
pub(super) const APPROVE_REVIEW_WITH_PICKS: &str = "catalog.app_install_review_presence";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AppInstall {
    agent_id: String,
    package: String,
    #[serde(default)]
    version: Option<String>,
    request_key: String,
    #[serde(default, skip_serializing)]
    approve: Option<Approve>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Approve {
    pub review_digest: String,
    #[serde(default)]
    selections: Option<Value>,
}

enum AppRequest {
    Installed(Value),
    Offered(CatalogReview),
    Prepare(Box<AppPreparation>),
}

struct AppPreparation {
    row: ConsentRequest,
    plan: CatalogPlan,
    current: Option<CatalogReview>,
    saved_ref: Option<String>,
}

pub(super) fn review_changed(review: &CatalogReview) -> HandlerError {
    HandlerError {
        code: "review_changed".into(),
        message: "the install review changed".into(),
        detail: Some(review.reply()),
    }
}

impl Approve {
    pub(super) fn for_review(
        self,
        review: &CatalogReview,
        previously_shown: Option<&CatalogReview>,
        detail: &PreparedPlan,
    ) -> Result<CatalogReviewApproval, HandlerError> {
        if previously_shown.is_none_or(|shown| shown.digest != review.digest)
            || self.review_digest != review.digest
        {
            return Err(review_changed(review));
        }
        let approval = CatalogReviewApproval {
            id: review.id.clone(),
            digest: self.review_digest,
            selections: self.selections,
        };
        approval.check_selections(detail)?;
        Ok(approval)
    }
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
        let deadline = received + Duration::from_secs(60);
        let now = (self.clock)();
        let plan_id = app_install_plan_id(&input.request_key);
        let db = self.with_store(|store| Ok(store.clone()))?;
        let id = plan_id.clone();
        let spec = CatalogSpec {
            package: input.package.clone(),
            range,
        };
        let submitted = input
            .approve
            .as_ref()
            .map(|approve| approve.review_digest.clone());
        let approving = submitted.is_some();
        let loaded = catalog_sql::until(deadline, "app install request", move || {
            let row = db.consent_transaction(|tx| {
                if approving && tx.request(&identity)?.is_none() {
                    return Ok(None);
                }
                tx.begin_request(&operator_request(identity, digest, now))
                    .map(Some)
            })?;
            let row = row.ok_or_else(review_expired)?;
            let current = if let Some(review_id) = &row.elicitation_id {
                Some(
                    db.catalog_review(review_id)?
                        .ok_or_else(|| HandlerError::new("consent_lost", "missing saved review"))?,
                )
            } else {
                None
            };
            if approving && current.is_none() {
                return Err(review_expired().into());
            }
            if row.state != RequestState::Awaiting {
                if let Some((review, _)) = current
                    .as_ref()
                    .zip(submitted)
                    .filter(|(review, digest)| review.digest != *digest)
                {
                    return Err(review_changed(review));
                }
                return Ok(AppRequest::Installed(row.outcome.ok_or_else(|| {
                    HandlerError::new("consent_lost", "terminal install has no outcome")
                })?));
            }
            if let Some(review) = &current {
                review.check_expiry(now)?;
            }
            if !approving {
                if let Some(review) = current {
                    return Ok(AppRequest::Offered(review));
                }
            }
            let agent = &row.identity.agent_id;
            db.catalog_create_plan(
                &id,
                agent,
                CatalogTarget::Agent(agent.clone()),
                "install",
                spec,
                now,
            )?;
            // Creation replays its original response; prepare from the live row.
            let plan = db.catalog_plan(&id, agent)?;
            if !approving && plan.state == "ready" && plan.app_install_expired(now) {
                return Err(HandlerError::new(
                    "plan_stale",
                    "app install plan has expired",
                ));
            }
            let saved_ref = if let Some(review) = &current {
                review.connect_ref.clone()
            } else if plan.state == "ready" {
                db.catalog_prepared(&id, agent)?.connect_ref
            } else {
                None
            };
            Ok(AppRequest::Prepare(Box::new(AppPreparation {
                row,
                plan,
                current,
                saved_ref,
            })))
        })
        .await?;
        let AppPreparation {
            row,
            plan,
            current,
            saved_ref,
        } = match loaded {
            AppRequest::Installed(outcome) => {
                return self
                    .app_install_reply(&input.agent_id, &outcome, deadline)
                    .await;
            }
            AppRequest::Offered(review) => return encode_result(review.reply()),
            AppRequest::Prepare(preparation) => *preparation,
        };
        if plan.state == "pending" || approving || (plan.state == "ready" && saved_ref.is_none()) {
            let connect_ref = saved_ref.map_or_else(mint_connect_ref, Ok)?;
            timeout_at(
                deadline,
                Box::pin(self.prepare_app_install(&plan, &connect_ref)),
            )
            .await
            .map_err(|_| catalog_sql::expired("app install preparation"))??;
        }

        let db = self.with_store(|store| Ok(store.clone()))?;
        let id = plan_id.clone();
        let receipt = row.clone();
        let clock = self.clock;
        let (target, summary, review, detail) = catalog_sql::until(deadline, "app install authorization", move || {
            let agent = &receipt.identity.agent_id;
            let plan = db.catalog_plan(&id, agent)?;
            let target = db.catalog_install_target(&id, agent)?;
            if !approving && plan.app_install_expired(clock()) {
                return Err(HandlerError::new("plan_stale", "app install plan has expired"));
            }
            let detail = db.catalog_prepared(&id, agent)?;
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
            let review = if current.is_some() || !detail.card_modules().is_empty() {
                let updated = db.catalog_prepare_review(&receipt, current.as_ref(), &plan.spec.package, &detail, clock(), crate::consent::CARD_LIFETIME_MS)?;
                Some((updated, current))
            } else {
                None
            };
            let agent = db.agent_row(agent)?.ok_or_else(|| HandlerError::new("gone", "agent disappeared"))?;
            let pins = plan.closure.as_deref().unwrap_or_default();
            let summary = install_summary(&agent.name, &plan.spec.package, pins.iter());
            Ok((target, summary, review, detail))
        }).await?;

        let (review, presence) = if let Some((review, previously_shown)) = review {
            let Some(approve) = input.approve else {
                return encode_result(review.reply());
            };
            let approval = approve.for_review(&review, previously_shown.as_ref(), &detail)?;
            (Some(approval), review.presence)
        } else {
            (None, false)
        };
        drop(detail);
        let operation = if presence {
            APPROVE_REVIEW_WITH_PICKS
        } else {
            APP_INSTALL
        };
        let guard = self
            .confirm_catalog_install(key, received, &summary, operation)
            .await?;
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut target = json!({"target":target});
        if let Some(review) = review {
            target["review"] = json!(review);
        }
        let commit = ConsentCommit {
            request: row,
            authorization: Authorization::Operator,
            action: APP_INSTALL.into(),
            target,
            granted: None,
            now_ms: (self.clock)(),
        };
        let bytes = self
            .catalog_install_write_wait(plan_id, commit, deadline)
            .await?;
        drop(guard);
        let envelope: Value = serde_json::from_slice(&bytes).map_err(super::invalid_params)?;
        self.app_install_reply(&input.agent_id, &envelope["result"], deadline)
            .await
    }

    async fn prepare_app_install(
        &self,
        plan: &CatalogPlan,
        connect_ref: &str,
    ) -> Result<(), HandlerError> {
        let slot = std::sync::Arc::downgrade(&self.store);
        if plan.state == "pending" {
            return catalog_agent::prepare_and_save(
                &slot,
                plan,
                self.catalog_agent.consumers.as_ref(),
                &self.catalog_agent.sources,
                self.catalog_agent.capabilities.as_ref(),
                self.clock,
                Some(connect_ref),
            )
            .await;
        }
        let db = slot.clone();
        let agent = plan.agent_id.clone();
        let base = catalog_sql::run(move || -> Result<_, HandlerError> {
            Ok(crate::consent::open_store(&db)?.catalog_pin_digest(&agent)?)
        })
        .await?;
        let prepared = catalog_agent::prepare_for_review(
            &slot,
            plan,
            self.catalog_agent.consumers.as_ref(),
            &self.catalog_agent.sources,
            self.catalog_agent.capabilities.as_ref(),
            connect_ref,
        )
        .await?;
        let plan = plan.clone();
        let clock = self.clock;
        catalog_sql::run(move || {
            Ok(
                crate::consent::open_store(&slot)?.catalog_refresh_review_plan(
                    &plan.plan_id,
                    &plan.agent_id,
                    &base,
                    &prepared,
                    clock(),
                )?,
            )
        })
        .await
    }

    pub(super) async fn confirm_catalog_install(
        &self,
        key: RouteKey,
        received: Instant,
        summary: &str,
        operation: &str,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let confirmation_deadline = received + Duration::from_secs(270);
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(confirmation_deadline, self.operator_confirmer.confirm_operation(summary, key, operation)) => {
                result.map_err(|_| OperatorConfirmError::Declined)??;
            }
        }
        if *guard.cancelled.borrow() || Instant::now() >= confirmation_deadline {
            return Err(OperatorConfirmError::Declined.into());
        }
        Ok(guard)
    }

    async fn app_install_reply(
        &self,
        agent: &str,
        outcome: &Value,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let generation = outcome["generation_id"]
            .as_str()
            .ok_or_else(|| HandlerError::new("invalid_reply", "missing install generation id"))?;
        self.prefetch_catalog(agent, generation, deadline).await?;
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

pub(super) fn install_summary<'a>(
    agent: &str,
    subject: &str,
    pins: impl ExactSizeIterator<Item = &'a entorhinal_core::catalog_agent::CatalogPin>,
) -> String {
    let agent = agent.chars().take(64).collect::<String>();
    let count = pins.len().saturating_sub(1);
    let labels = std::iter::once(subject)
        .chain(
            pins.filter(|pin| pin.name != subject)
                .map(|p| p.name.as_str()),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let summary = format!("Install {labels} for {agent}");
    if summary.chars().count() <= 200 {
        return summary;
    }
    let subject = subject.chars().take(105).collect::<String>();
    format!("Install {subject} (+{count} in closure) for {agent}")
}
