use std::{sync::Arc, time::Duration};

use entorhinal_core::{
    agent::{
        consent::{Authorization, ConsentCommit, ConsentRequest, RequestIdentity},
        validate_project_id,
    },
    catalog_agent::{
        hire_args_digest, mint_connect_ref, review_expired, CatalogHireInstall, CatalogHireOffer,
        CatalogHireSpec, CatalogPlan, CatalogReview, CatalogSpec, PreparedPlan,
    },
    catalog_grants::app_untrusted_package,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use crate::{
    agent_ops::ConfirmationGuard,
    catalog_agent,
    catalog_app_install::{install_summary, operator_request, APPROVE_REVIEW_WITH_PICKS},
    catalog_sql, consent, encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey,
    WireRequest,
};

pub(super) use entorhinal_core::catalog_agent::HIRE_PREPARE as METHOD;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepare {
    package: String,
    version: Option<String>,
    project_id: String,
    request_key: String,
    agent_id: Option<String>,
}

fn lease_identity(request_key: &str, tool: &str) -> RequestIdentity {
    // The prepare and create keys must also serialize calls that name different agent ids.
    RequestIdentity {
        agent_id: String::new(),
        tool: tool.into(),
        request_key: request_key.into(),
    }
}

fn review_reply(agent: &str, review: &CatalogReview) -> Value {
    let mut reply = review.reply();
    reply["agent_id"] = json!(agent);
    reply
}

fn changed(agent: &str, review: &CatalogReview) -> HandlerError {
    HandlerError {
        code: "review_changed".into(),
        message: "the install review changed".into(),
        detail: Some(review_reply(agent, review)),
    }
}

fn checked_key(params: &Value) -> Result<&str, HandlerError> {
    params["request_key"]
        .as_str()
        .filter(|key| !key.is_empty())
        .ok_or_else(|| HandlerError::new("request_key_required", "request_key is required"))
}

impl ProjectsHandler {
    fn admit_hire(&self, method: &str, key: RouteKey) -> Result<(), HandlerError> {
        if !matches!(self.admission_for(key).principal, Some(Principal::Reserved { module_id }) if module_id == "prefrontal")
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "catalog hire requires reserved:prefrontal",
            ));
        }
        self.admit(method, key)?;
        Ok(())
    }

    pub(super) async fn catalog_hire_prepare(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_hire(METHOD, key)?;
        let args_digest = hire_args_digest(&params)?;
        let input: Prepare = serde_json::from_value(params).map_err(invalid_params)?;
        let project_id = validate_project_id(&input.project_id)
            .map_err(entorhinal_core::agent::AgentMutationError::from)?;
        let identity = lease_identity(&input.request_key, METHOD);
        identity.validate()?;
        let _lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let range = match input.version {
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
        let deadline = received + Duration::from_secs(60);
        let db = Arc::downgrade(&self.store);
        let request_key = input.request_key.clone();
        let requested_id = input.agent_id;
        let digest = args_digest.clone();
        let draw = self.agent_id_draw;
        let clock = self.clock;
        let (agent_id, replay) = catalog_sql::until(deadline, "hire request", move || {
            let store = consent::open_store(&db)?;
            if let Some(row) = store.catalog_hire_prepare_request(&request_key)? {
                if row.args_digest != digest {
                    return Err(HandlerError::new(
                        "request_key_conflict",
                        "request key has different arguments",
                    ));
                }
                let id = row.elicitation_id.as_deref().ok_or_else(review_expired)?;
                let review = store.catalog_review(id)?.ok_or_else(review_expired)?;
                review.check_expiry(clock())?;
                return Ok((row.identity.agent_id, Some(review)));
            }
            let agent = match requested_id {
                Some(id) => {
                    store.catalog_hire_check_id(&id)?;
                    id
                }
                None => loop {
                    let id = draw()?;
                    match store.catalog_hire_check_id(&id).map_err(HandlerError::from) {
                        Ok(()) => break id,
                        Err(error) if error.code == "agent_id_taken" => continue,
                        Err(error) => return Err(error),
                    }
                },
            };
            Ok((agent, None))
        })
        .await?;
        if let Some(review) = replay {
            return encode_result(review_reply(&agent_id, &review));
        }
        let spec = CatalogHireSpec {
            request_key: input.request_key,
            project_id,
            package: CatalogSpec {
                package: input.package,
                range,
            },
        };
        let request = operator_request(
            RequestIdentity {
                agent_id: agent_id.clone(),
                ..identity
            },
            args_digest,
            clock(),
        );
        let detail = Box::pin(self.prepare_hire_closure(
            &agent_id,
            &spec.package,
            deadline,
            &mint_connect_ref()?,
        ))
        .await?;
        let db = Arc::downgrade(&self.store);
        let review = catalog_sql::until(deadline, "hire review", move || {
            let store = consent::open_store(&db)?;
            Ok(store.catalog_prepare_hire_review(
                &request,
                None,
                &spec,
                &detail,
                clock(),
                consent::CARD_LIFETIME_MS,
            )?)
        })
        .await?;
        encode_result(review_reply(&agent_id, &review))
    }

    async fn prepare_hire_closure(
        &self,
        agent: &str,
        spec: &CatalogSpec,
        deadline: Instant,
        connect_ref: &str,
    ) -> Result<PreparedPlan, HandlerError> {
        let slot = Arc::downgrade(&self.store);
        let plan = CatalogPlan {
            // Both prepares for this id must give consumers the same check identity.
            plan_id: format!("hire-check:{agent}"),
            agent_id: agent.into(),
            operation: "install".into(),
            spec: spec.clone(),
            state: "pending".into(),
            closure: None,
            refusal: None,
            base_pin_digest: String::new(),
            created_at_ms: (self.clock)(),
            ready_at_ms: None,
        };
        let prepared = timeout_at(
            deadline,
            Box::pin(catalog_agent::prepare_hire(
                &slot,
                &plan,
                self.catalog_agent.consumers.as_ref(),
                &self.catalog_agent.sources,
                self.catalog_agent.capabilities.as_ref(),
                connect_ref,
            )),
        )
        .await
        .map_err(|_| catalog_sql::expired("hire preparation"))?
        .map_err(|mut error| {
            let detail = error
                .detail
                .as_mut()
                .filter(|_| error.code == "kind_not_allowed")
                .and_then(|reply| reply.get_mut("detail"));
            if let Some(detail) = detail {
                error.detail = Some(detail.take());
            }
            error
        })?;
        catalog_sql::until(deadline, "hire publisher trust", move || {
            let grants = consent::open_store(&slot)?.publisher_grants()?;
            if let Some(package) = app_untrusted_package(&prepared.packages, &grants, &plan.agent_id, &plan.spec.package) {
                let scope = entorhinal_catalog::names::map_name(&package.pin.name)
                    .expect("prepared package name is canonical").scope;
                return Err(HandlerError {
                    code: "publisher_not_trusted".into(),
                    message: "trust this publisher for the Alfonso before installing".into(),
                    detail: Some(json!({"publisher":{"scope":format!("@{scope}"),"fingerprint":package.pin.publisher_fingerprint}})),
                });
            }
            Ok(prepared)
        }).await
    }

    pub(super) async fn create_with_catalog_hire(
        &self,
        request: WireRequest,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_hire("agent.create", key)?;
        let fields = &request.params["install"];
        let has_approval = fields.get("approval").is_some();
        if fields.is_object() && has_approval == fields.get("ask_id").is_some() {
            return Err(HandlerError::new(
                "invalid_request",
                "provide exactly one of install.ask_id or install.approval",
            ));
        }
        let install: CatalogHireInstall =
            serde_json::from_value(fields.clone()).map_err(|error| {
                if has_approval {
                    HandlerError::new("invalid_request", error.to_string())
                } else {
                    invalid_params(error)
                }
            })?;
        install.ask_id()?;
        let request_key = checked_key(&request.params)?.to_owned();
        let identity = lease_identity(&request_key, "agent.create");
        identity.validate()?;
        let _lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let deadline = received + Duration::from_secs(60);
        let digest = hire_args_digest(&request.params)?;
        let db = Arc::downgrade(&self.store);
        let lookup = request_key.clone();
        let expected = digest.clone();
        let saved = catalog_sql::until(deadline, "checked hire", move || {
            Ok(consent::open_store(&db)?.catalog_hire_install_request(&lookup, &expected)?)
        })
        .await?;
        let (receipt, write_start, guard) = match saved {
            Some(row) => (row, received, None),
            None => {
                Box::pin(self.check_hire_approval(
                    &request.params,
                    &request_key,
                    digest,
                    &install,
                    key,
                    received,
                ))
                .await?
            }
        };

        // The ordinary create writer also resumes an uncertain hub create and
        // its residence claim. The checked receipt makes the second write replayable.
        let bytes = self.write_wait(request, key, write_start).await?;
        let mut envelope: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
        let agent = &receipt.identity.agent_id;
        if envelope["result"]["agent"]["agent_id"].as_str() != Some(agent) {
            return Err(HandlerError::new(
                "request_key_conflict",
                "request key belongs to a different create",
            ));
        }
        let deadline = write_start + Duration::from_secs(60);
        let outcome = match receipt.outcome {
            Some(outcome) => outcome,
            None => Box::pin(self.write_hire_install(receipt, install, deadline)).await?,
        };
        drop(guard);
        let generation = outcome["generation_id"]
            .as_str()
            .ok_or_else(|| HandlerError::new("invalid_reply", "missing install generation id"))?;
        let agent = envelope["result"]["agent"]["agent_id"].as_str().unwrap();
        Box::pin(self.prefetch_catalog(agent, generation, deadline)).await?;
        envelope["result"]["install"] = json!({
            "state":"installed", "package":outcome["package"],
            "version":outcome["version"], "generation":generation,
        });
        serde_json::to_vec(&envelope).map_err(invalid_params)
    }

    async fn check_hire_approval(
        &self,
        create: &Value,
        request_key: &str,
        args_digest: String,
        install: &CatalogHireInstall,
        key: RouteKey,
        received: Instant,
    ) -> Result<(ConsentRequest, Instant, Option<ConfirmationGuard>), HandlerError> {
        let deadline = received + Duration::from_secs(60);
        let db = Arc::downgrade(&self.store);
        let id = install.review_id.clone();
        let offer = catalog_sql::until(deadline, "hire offer", move || {
            Ok(consent::open_store(&db)?.catalog_hire_offer(&id)?)
        })
        .await?;
        let _lease = self
            .consent_coordinator
            .try_lease(&lease_identity(&offer.spec.request_key, METHOD))
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let agent = &offer.request.identity.agent_id;
        if create
            .get("agent_id")
            .is_some_and(|id| id.as_str() != Some(agent))
        {
            return Err(HandlerError::new(
                "invalid_request",
                "agent_id does not match the hire review",
            ));
        }
        if create["project_id"].as_str() != Some(&offer.spec.project_id) {
            return Err(HandlerError::new(
                "invalid_request",
                "project_id does not match the hire review",
            ));
        }
        let clock = self.clock;
        offer.review.check_expiry(clock())?;
        let db = Arc::downgrade(&self.store);
        let create_params = create.clone();
        let id = agent.clone();
        catalog_sql::until(deadline, "hire identity", move || {
            let store = consent::open_store(&db)?;
            store.catalog_hire_check_id(&id)?;
            Ok(store.precheck_catalog_hire_create(create_params, clock())?)
        })
        .await?;
        let new_ref;
        let connect_ref = match offer.review.connect_ref.as_deref() {
            Some(saved) => saved,
            None => {
                new_ref = mint_connect_ref()?;
                &new_ref
            }
        };
        let detail =
            Box::pin(self.prepare_hire_closure(agent, &offer.spec.package, deadline, connect_ref))
                .await?;
        let db = Arc::downgrade(&self.store);
        let review_id = install.review_id.clone();
        let review_digest = install.review_digest.clone();
        let (offer, detail) = catalog_sql::until(deadline, "refresh hire review", move || {
            let store = consent::open_store(&db)?;
            let CatalogHireOffer {
                request,
                spec,
                review,
            } = &offer;
            let current = store.catalog_prepare_hire_review(
                request,
                Some(review),
                spec,
                &detail,
                clock(),
                consent::CARD_LIFETIME_MS,
            )?;
            if current.id != review_id || current.digest != review_digest {
                return Err(changed(&request.identity.agent_id, &current));
            }
            Ok((offer, detail))
        })
        .await?;
        let (write_start, guard) = if offer.review.presence && install.ask_id()?.is_none() {
            install.approval().check_selections(&detail)?;
            let summary = install_summary(
                create["name"]
                    .as_str()
                    .unwrap_or(&offer.request.identity.agent_id),
                &offer.spec.package.package,
                detail.packages.iter().map(|package| &package.pin),
            );
            let guard = Box::pin(self.confirm_catalog_install(
                key,
                received,
                &summary,
                APPROVE_REVIEW_WITH_PICKS,
            ))
            .await?;
            (Instant::now(), Some(guard))
        } else {
            (received, None)
        };
        let db = Arc::downgrade(&self.store);
        let request_key = request_key.to_owned();
        let install = install.clone();
        let receipt = catalog_sql::until(
            write_start + Duration::from_secs(60),
            "hire approval",
            move || {
                let store = consent::open_store(&db)?;
                Ok(store.catalog_stage_hire(
                    &offer,
                    &request_key,
                    args_digest,
                    &install,
                    &detail,
                    clock(),
                )?)
            },
        )
        .await?;
        Ok((receipt, write_start, guard))
    }

    async fn write_hire_install(
        &self,
        request: ConsentRequest,
        install: CatalogHireInstall,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        let id = CatalogHireInstall::plan_id(&request.identity.request_key);
        let lookup = id.clone();
        let agent = request.identity.agent_id.clone();
        let db = Arc::downgrade(&self.store);
        let target = catalog_sql::until(deadline, "checked hire plan", move || {
            Ok(consent::open_store(&db)?.catalog_hire_install_target(&lookup, &agent)?)
        })
        .await?;
        let commit = ConsentCommit {
            action: request.identity.tool.clone(),
            request,
            authorization: Authorization::Operator,
            target: json!({"target":target, "hire":install}),
            granted: None,
            now_ms: (self.clock)(),
        };
        let bytes = Box::pin(self.catalog_install_write_wait(id, commit, deadline)).await?;
        let mut envelope: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
        Ok(envelope["result"].take())
    }
}
