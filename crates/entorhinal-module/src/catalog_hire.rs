use std::{sync::Arc, time::Duration};

use entorhinal_core::{
    agent::{
        consent::{ConsentRequest, ConsentWrite, RequestIdentity, RequestState},
        validate_project_id, validate_workspace_id, AgentMutationError,
    },
    catalog_agent::{
        hire_args_digest, mint_connect_ref, review_expired, CatalogHireInstall, CatalogHireOffer,
        CatalogHirePlacement, CatalogHireRequester, CatalogHireReviewInstall, CatalogHireSpec,
        CatalogReview, CatalogSpec, HireAlready, HirePersona, HIRE_INSTALL,
    },
    catalog_install_target::{InstallApprovalSource, InstallApprovalWrite, InstalledBy},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use crate::{
    agent_ops::ConfirmationGuard,
    catalog_app_install::{operator_request, APPROVE_REVIEW_WITH_PICKS},
    catalog_install_target::{pin_conflict, Change, Proposal},
    catalog_sql, consent, encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey,
    WireRequest,
};

pub(super) use entorhinal_core::catalog_agent::HIRE_PREPARE as METHOD;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepare {
    package: String,
    version: Option<String>,
    project_id: Option<String>,
    workspace_id: Option<String>,
    request_key: String,
    agent_id: Option<String>,
    /// `"v2"` asks for the v2 review shape, optionally bound to a requester.
    #[serde(default)]
    review: Option<String>,
    #[serde(default)]
    requested_by: Option<CatalogHireRequester>,
}

mod review_v2;

#[derive(Deserialize, Serialize)]
struct CheckedHire {
    persona: HirePersona,
    proposal: Option<Proposal>,
    approval: Option<InstallApprovalWrite>,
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

fn mismatch(what: &str) -> HandlerError {
    HandlerError::new(
        "invalid_request",
        format!("{what} does not match the hire review"),
    )
}

fn check_hire_placement(
    create: &Value,
    placement: &CatalogHirePlacement,
) -> Result<(), HandlerError> {
    match placement {
        CatalogHirePlacement::Project(id) if create["project_id"].as_str() != Some(id) => {
            Err(mismatch("project_id"))
        }
        CatalogHirePlacement::Workspace(id) => {
            if create["workspace_id"].as_str() != Some(id) {
                return Err(mismatch("workspace_id"));
            }
            if create["role"].as_str() != Some("workspace_head") || !create["project_id"].is_null()
            {
                return Err(mismatch("role and placement"));
            }
            Ok(())
        }
        _ => Ok(()),
    }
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
        let placement = match (input.project_id.as_deref(), input.workspace_id.as_deref()) {
            (Some(id), None) => validate_project_id(id).map(CatalogHirePlacement::Project),
            (None, Some(id)) => validate_workspace_id(id).map(CatalogHirePlacement::Workspace),
            _ => {
                return Err(HandlerError::new(
                    "invalid_request",
                    "provide exactly one of project_id or workspace_id",
                ));
            }
        }
        .map_err(AgentMutationError::from)?;
        let identity = lease_identity(&input.request_key, METHOD);
        identity.validate()?;
        let _lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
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
        let deadline = received + Duration::from_secs(60);
        if input.review.is_some() || input.requested_by.is_some() {
            return Box::pin(self.hire_prepare_v2(input, placement, args_digest, deadline)).await;
        }
        if self.legacy_review_retired {
            return Err(HandlerError::new(
                "review_required",
                "hire with an install review from catalog.hire_prepare {review: \"v2\"}",
            ));
        }
        let db = Arc::downgrade(&self.store);
        let request_key = input.request_key.clone();
        let requested_id = input.agent_id;
        let digest = args_digest.clone();
        let draw = self.agent_id_draw;
        let clock = self.clock;
        let checked_placement = placement.clone();
        let (agent_id, replay) = catalog_sql::until(deadline, "hire request", move || {
            let store = consent::open_store(&db)?;
            store.catalog_hire_check_placement(&checked_placement)?;
            if let Some(row) = store.catalog_hire_prepare_request(&request_key)? {
                if row.args_digest != digest {
                    return Err(HandlerError::new(
                        "request_key_conflict",
                        "request key has different arguments",
                    ));
                }
                if let Some(reply) = row.outcome {
                    return Ok((row.identity.agent_id, Some(reply)));
                }
                let id = row.elicitation_id.as_deref().ok_or_else(review_expired)?;
                let review = store.catalog_review(id)?.ok_or_else(review_expired)?;
                review.check_expiry(clock())?;
                let reply = review_reply(&row.identity.agent_id, &review);
                return Ok((row.identity.agent_id, Some(reply)));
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
        if let Some(reply) = replay {
            return encode_result(reply);
        }
        let spec = CatalogHireSpec {
            request_key: input.request_key,
            placement,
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
        let package = spec.package.package.clone();
        let change = Change::single(
            spec.request_key.clone(),
            package.clone(),
            input.version.clone(),
        )?;
        let work = self.install_work();
        let pin = work
            .db_until(deadline, "installed hire persona", {
                let package = package.clone();
                move |store| {
                    Ok(store
                        .catalog_install_selection()?
                        .closure
                        .into_iter()
                        .find(|pin| pin.name == package))
                }
            })
            .await?;
        if let Some(pin) = pin {
            if let Some(version) = input.version.filter(|version| *version != pin.version) {
                return Err(pin_conflict(
                    &package,
                    &pin.version,
                    format!("={version}"),
                    "(root)".into(),
                ));
            }
            let persona = HirePersona {
                name: pin.name,
                version: pin.version,
            };
            let reply = work
                .db_until(deadline, "save installed hire offer", move |store| {
                    Ok(store.catalog_offer_installed_hire(&request, &persona)?)
                })
                .await?;
            return encode_result(reply);
        }
        let proposal =
            Box::pin(self.prepare_hire_proposal(change, deadline, &mint_connect_ref()?)).await?;
        let detail = proposal
            .review_detail
            .expect("hire checks come from its target add");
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

    async fn prepare_hire_proposal(
        &self,
        change: Change,
        deadline: Instant,
        connect_ref: &str,
    ) -> Result<Proposal, HandlerError> {
        let work = self.install_work();
        let proposal = timeout_at(
            deadline,
            work.propose(
                change,
                (self.clock)(),
                Some(connect_ref),
                deadline,
                crate::catalog_install_target::ReviewUse::Hire,
            ),
        )
        .await
        .map_err(|_| catalog_sql::expired("hire preparation"))??;
        if proposal.serializes_review() {
            let _guard = timeout_at(deadline, self.install_review_commit.clone().lock_owned())
                .await
                .map_err(|_| catalog_sql::expired("prepare hire review"))?;
            if work
                .db_until(deadline, "pending computer install card", |store| {
                    Ok(store.catalog_pending_install_card()?.is_some())
                })
                .await?
            {
                return Err(HandlerError::new(
                    "install_review_pending",
                    "another install review is waiting for activation",
                ));
            }
        }
        Ok(proposal)
    }

    pub(super) async fn create_with_catalog_hire(
        &self,
        request: WireRequest,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_hire("agent.create", key)?;
        let fields = &request.params["install"];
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
        let has_requester = fields.get("requested_by").is_some();
        // Both review versions use the same id format. If the install has no
        // approval marker, look up the v2 review before falling back to v1.
        let review_id = if !has_requester && CatalogHireReviewInstall::matches_shape(fields) {
            fields["review_id"].as_str().map(str::to_owned)
        } else {
            None
        };
        let (saved, v2_review) = catalog_sql::until(deadline, "checked hire", move || {
            let store = consent::open_store(&db)?;
            let saved = store.catalog_hire_install_request(&lookup, &expected)?;
            let review = match review_id {
                Some(id) => store.catalog_review_v2(&id)?,
                None => None,
            };
            Ok((saved, review))
        })
        .await?;
        let uses_v2 = has_requester || v2_review.is_some();
        if self.legacy_review_retired && !uses_v2 && fields.get("persona").is_none() {
            let completed = if let Some(row) = saved
                .as_ref()
                .filter(|row| row.state == RequestState::Applied)
            {
                let agent = row.identity.agent_id.clone();
                let key = request_key.clone();
                self.install_work()
                    .db_until(deadline, "check completed legacy hire", move |store| {
                        Ok(store
                            .agent_row(&agent)?
                            .is_some_and(|row| row.request_key.as_deref() == Some(key.as_str())))
                    })
                    .await?
            } else {
                false
            };
            if !completed {
                return Err(HandlerError::new(
                    "review_required",
                    "hire with an install review from catalog.hire_prepare {review: \"v2\"}",
                ));
            }
        }
        let (receipt, write_start, guard) = match saved {
            Some(row) => (row, received, None),
            None if fields.get("persona").is_some() => {
                let already: HireAlready =
                    serde_json::from_value(fields.clone()).map_err(invalid_params)?;
                let agent = request.params["agent_id"].as_str().ok_or_else(|| {
                    HandlerError::new(
                        "invalid_request",
                        "hire with an installed persona requires agent_id",
                    )
                })?;
                let checked = CheckedHire {
                    persona: already.persona,
                    proposal: None,
                    approval: None,
                };
                let row = operator_request(
                    RequestIdentity {
                        agent_id: agent.into(),
                        tool: HIRE_INSTALL.into(),
                        request_key: request_key.clone(),
                    },
                    digest,
                    (self.clock)(),
                );
                let params = request.params.clone();
                let clock = self.clock;
                let row = self
                    .install_work()
                    .db_until(
                        received + Duration::from_secs(60),
                        "validate installed persona hire",
                        move |store| {
                            store.precheck_catalog_hire_create(params, clock())?;
                            Ok(store.catalog_stage_fleet_hire(&row, &hire_write_plan(&checked))?)
                        },
                    )
                    .await?;
                (row, received, None)
            }
            None if uses_v2 => {
                Box::pin(self.check_hire_v2(
                    &request.params,
                    &request_key,
                    digest,
                    v2_review,
                    key,
                    received,
                ))
                .await?
            }
            None => {
                let install: CatalogHireInstall = serde_json::from_value(fields.clone())
                    .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
                install.ask_id()?;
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
        let deadline = write_start + Duration::from_secs(60);
        let work = self.install_work();
        let identity = receipt.identity.clone();
        let write = work
            .db_until(deadline, "load checked hire plan", move |store| {
                Ok(store.consent_write_plan(&identity)?)
            })
            .await?
            .ok_or_else(review_expired)?;
        let checked: CheckedHire = serde_json::from_value(write.target).map_err(invalid_params)?;
        let mut generation = receipt
            .outcome
            .as_ref()
            .and_then(|saved| saved.pointer("/result/generation"))
            .cloned();
        if receipt.state != RequestState::Applied {
            if let (Some(proposal), Some(approval)) = (checked.proposal, checked.approval) {
                let change = Change::single(
                    if proposal.review_fence.is_some() {
                        format!(
                            "review-v2-hire:{}",
                            entorhinal_catalog::sha256_hex(&request_key)
                        )
                    } else {
                        format!("{request_key}:install")
                    },
                    checked.persona.name.clone(),
                    Some(checked.persona.version.clone()),
                )?;
                let bytes =
                    Box::pin(self.commit_fleet_proposal(change, proposal, approval, deadline))
                        .await?;
                let body: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
                generation = body.pointer("/result/generation").cloned();
            }
        }

        // The target edit is committed before the identity write. The ordinary
        // create writer checks the exact persona again at its own log position.
        let bytes = self.write_wait(request, key, write_start).await?;
        let mut envelope: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
        let agent = &receipt.identity.agent_id;
        if envelope["result"]["agent"]["agent_id"].as_str() != Some(agent) {
            return Err(HandlerError::new(
                "request_key_conflict",
                "request key belongs to a different create",
            ));
        }
        drop(guard);
        envelope["result"]["install"] = json!({
            "state":"installed", "package":checked.persona.name,
            "version":checked.persona.version,
        });
        if let Some(generation) = generation {
            envelope["result"]["install"]["generation"] = generation;
        }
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
            return Err(mismatch("agent_id"));
        }
        check_hire_placement(create, &offer.spec.placement)?;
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
        let package = &offer.spec.package.package;
        let version = offer
            .spec
            .package
            .range
            .strip_prefix('=')
            .map(str::to_owned);
        let change = Change::single(format!("{request_key}:install"), package.clone(), version)?;
        let mut proposal =
            Box::pin(self.prepare_hire_proposal(change, deadline, connect_ref)).await?;
        let detail = proposal
            .review_detail
            .as_deref()
            .expect("hire checks come from its target add")
            .clone();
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
        let proof = install.approval();
        proof.check_selections(&detail)?;
        let ask = install.ask_id()?;
        let (write_start, guard, source) = self
            .hire_approval_source(
                key,
                received,
                &proposal.summary,
                ask.is_some(),
                offer.review.presence,
            )
            .await?;
        let root = proposal
            .selection
            .pins
            .iter_mut()
            .find(|pin| pin.name == offer.spec.package.package)
            .expect("hire proposal has the persona");
        if let Some(ask) = ask {
            root.installed_by = InstalledBy::AgentRequest;
            root.card_id = Some(ask.into());
        }
        let persona = HirePersona {
            name: root.name.clone(),
            version: root.version.clone(),
        };
        let mut row = operator_request(
            RequestIdentity {
                agent_id: offer.request.identity.agent_id,
                tool: HIRE_INSTALL.into(),
                request_key: request_key.into(),
            },
            args_digest,
            clock(),
        );
        row.elicitation_id = Some(offer.review.id);
        let approval = InstallApprovalWrite {
            source,
            packages: proposal.third_party.clone(),
            review: Some((row.clone(), proof)),
            tool_request: None,
        };
        let checked = CheckedHire {
            persona,
            proposal: Some(proposal),
            approval: Some(approval),
        };
        let create = create.clone();
        let receipt = timeout_at(
            write_start + Duration::from_secs(60),
            self.install_work().db(move |store| {
                store.precheck_catalog_hire_create(create, clock())?;
                Ok(store.catalog_stage_fleet_hire(&row, &hire_write_plan(&checked))?)
            }),
        )
        .await
        .map_err(|_| catalog_sql::expired("checked hire"))??;
        Ok((receipt, write_start, guard))
    }

    async fn hire_approval_source(
        &self,
        key: RouteKey,
        received: Instant,
        summary: &str,
        from_ask: bool,
        presence: bool,
    ) -> Result<(Instant, Option<ConfirmationGuard>, InstallApprovalSource), HandlerError> {
        if from_ask {
            return Ok((received, None, InstallApprovalSource::HireAsk));
        }
        if !presence {
            return Ok((received, None, InstallApprovalSource::DesktopSkipped));
        }
        let guard = Box::pin(self.confirm_catalog_install(
            key,
            received,
            summary,
            APPROVE_REVIEW_WITH_PICKS,
        ))
        .await?;
        Ok((
            Instant::now(),
            Some(guard),
            InstallApprovalSource::ComputerPrompt,
        ))
    }
}

fn hire_write_plan(checked: &CheckedHire) -> ConsentWrite {
    ConsentWrite {
        tool: HIRE_INSTALL.into(),
        arguments: Value::Null,
        target: json!(checked),
        grant_class: None,
        scope_id: None,
        folder_checkout: None,
        card_policy: Default::default(),
    }
}
