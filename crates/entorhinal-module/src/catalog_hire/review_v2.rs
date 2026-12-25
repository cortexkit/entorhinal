//! Hires through an install review v2: `catalog.hire_prepare {review: "v2",
//! requested_by?}` binds a review to the new agent's id and placement.
//! Prefrontal calls `agent.create` with the review id and digest to approve it
//! on a hire ask (with `requested_by`) or for the person (without it).
use super::{
    check_hire_placement, hire_write_plan, lease_identity, mismatch, CheckedHire, Prepare,
    HIRE_INSTALL, METHOD,
};
use crate::agent_ops::ConfirmationGuard;
use crate::catalog_app_install::operator_request;
use crate::catalog_install_target::pin_conflict;
use crate::catalog_install_target::review_v2::{
    check_selections, review_changed, Binding, ReviewChange,
};
use crate::{consent, encode_result, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_catalog::Kind;
use entorhinal_core::agent::consent::{ConsentRequest, RequestIdentity};
use entorhinal_core::catalog_agent::{
    mint_connect_ref, CatalogHirePlacement, CatalogHireReviewInstall, CatalogHireSpec,
    CatalogReviewApproval, CatalogSpec, HirePersona,
};
use entorhinal_core::catalog_install_target::{InstallAdd, InstallApprovalWrite, InstalledBy};
use entorhinal_core::catalog_review_v2::{ReviewFence, StoredReview};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Deserialize, Serialize)]
struct HireBinding {
    agent_id: String,
    #[serde(flatten)]
    placement: CatalogHirePlacement,
}

enum HirePrepareStart {
    Reply(Value),
    Review {
        agent: String,
        saved: Option<Box<StoredReview>>,
    },
}

impl ProjectsHandler {
    pub(super) async fn hire_prepare_v2(
        &self,
        input: Prepare,
        placement: CatalogHirePlacement,
        args_digest: String,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        if input.review.as_deref() != Some("v2") {
            return Err(HandlerError::new(
                "invalid_request",
                "requested_by needs review: \"v2\", the only review version",
            ));
        }
        let requested_by = input.requested_by.map(|requester| requester.agent_id);
        if requested_by
            .as_deref()
            .is_some_and(|id| !entorhinal_core::agent::valid_agent_id(id))
        {
            return Err(HandlerError::new(
                "invalid_request",
                "requested_by.agent_id is not a Fonso id",
            ));
        }
        let work = self.install_work().without_trust_writes();
        let key = input.request_key.clone();
        let now = (self.clock)();
        let draw = self.agent_id_draw;
        let requested_id = input.agent_id.clone();
        let expected = args_digest.clone();
        let checked_placement = placement.clone();
        let package = input.package.clone();
        let requested_version = input.version.clone();
        let start = work
            .db_until(deadline, "hire review", move |store| {
                store.catalog_hire_check_placement(&checked_placement)?;
                // Installed-persona offers are stored in the shared prepare
                // request table: replay the saved reply for the same arguments
                // before drawing an agent id or looking at reviews.
                if let Some(row) = store.catalog_hire_prepare_request(&key)? {
                    if row.args_digest != expected {
                        return Err(HandlerError::new(
                            "request_key_conflict",
                            "request key has different arguments",
                        ));
                    }
                    if let Some(reply) = row.outcome {
                        return Ok(HirePrepareStart::Reply(reply));
                    }
                }
                if let Some(saved) = store.catalog_review_v2_for_hire(&key)? {
                    if saved.args_digest.as_deref() != Some(expected.as_str()) {
                        return Err(HandlerError::new(
                            "request_key_conflict",
                            "request key has different arguments",
                        ));
                    }
                    saved.check_current(now)?;
                    let agent = saved.internal["hire"]["agent_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    return Ok(HirePrepareStart::Review {
                        agent,
                        saved: Some(Box::new(saved)),
                    });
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
                // Offer `already` only for a persona this computer already
                // carries in a local active, degraded or ready generation. A
                // selection pin alone can arrive from another computer without
                // local approval here and still needs a review. A ready
                // generation whose consumers have not finished acknowledging
                // still counts: the persona is prepared on this computer, and
                // re-checking consumers during that switch can refuse.
                let selection = store.catalog_install_selection()?;
                if let Some(pin) = selection
                    .closure
                    .iter()
                    .find(|pin| pin.name == package && pin.kind == Kind::Persona)
                {
                    if let Some(version) = requested_version
                        .as_deref()
                        .filter(|version| *version != pin.version)
                    {
                        return Err(pin_conflict(
                            &package,
                            &pin.version,
                            format!("={version}"),
                            "(root)".into(),
                        ));
                    }
                    let covered =
                        store
                            .catalog_install_generations()?
                            .iter()
                            .any(|(generation, facts)| {
                                matches!(generation.state.as_str(), "active" | "degraded" | "ready")
                                    && !facts.skipped.contains_key(&pin.name)
                                    && generation.closure.iter().any(|held| {
                                        held.name == pin.name
                                            && held.version == pin.version
                                            && held.same_content(pin)
                                    })
                            });
                    if covered {
                        let request = operator_request(
                            RequestIdentity {
                                agent_id: agent.clone(),
                                ..lease_identity(&key, METHOD)
                            },
                            expected.clone(),
                            now,
                        );
                        let persona = HirePersona {
                            name: pin.name.clone(),
                            version: pin.version.clone(),
                        };
                        let reply = store.catalog_offer_installed_hire(&request, &persona)?;
                        return Ok(HirePrepareStart::Reply(reply));
                    }
                }
                Ok(HirePrepareStart::Review { agent, saved: None })
            })
            .await?;
        let (agent, saved) = match start {
            HirePrepareStart::Reply(reply) => return encode_result(reply),
            HirePrepareStart::Review { agent, saved } => (agent, saved),
        };
        let reply = |review: &StoredReview| {
            let mut reply = review.reply();
            reply["agent_id"] = json!(agent);
            crate::catalog_install_target::review_v2::check_review_size(&reply)?;
            encode_result(reply)
        };
        if let Some(saved) = saved {
            return reply(&saved);
        }
        let binding = Binding {
            requested_by,
            hire: Some(json!(HireBinding {
                agent_id: agent.clone(),
                placement,
            })),
        };
        let change = ReviewChange::Add(InstallAdd {
            name: input.package,
            version: input.version,
            commit: None,
            content_sha256: None,
        });
        let built = tokio::time::timeout_at(
            deadline,
            work.build_review(&change, &binding, &mint_connect_ref()?, now, deadline),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("hire review"))??;
        let stored = built.store(
            &change,
            &binding,
            Some((&input.request_key, &args_digest)),
            now,
        )?;
        let reply = reply(&stored)?;
        let saved = stored.clone();
        let clock = self.clock;
        work.db_until(deadline, "save hire review", move |store| {
            Ok(store.catalog_review_v2_save(&saved, None, None, clock)?)
        })
        .await?;
        Ok(reply)
    }

    /// Stages a v2 hire only if the review is current and its digest, requester,
    /// new agent id and project or workspace still match the create request.
    pub(super) async fn check_hire_v2(
        &self,
        create: &Value,
        request_key: &str,
        args_digest: String,
        review: Option<StoredReview>,
        key: RouteKey,
        received: Instant,
    ) -> Result<(ConsentRequest, Instant, Option<ConfirmationGuard>), HandlerError> {
        let install: CatalogHireReviewInstall =
            serde_json::from_value(create["install"].clone())
                .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let deadline = received + Duration::from_secs(60);
        let review = match review {
            Some(review) => review,
            None => self.stored_review(&install.review_id, received).await?,
        };
        let requested_by = install
            .requested_by
            .as_ref()
            .map(|requester| requester.agent_id.as_str());
        if review.requested_by.as_deref() != requested_by {
            return Err(mismatch("requested_by"));
        }
        let hire = review
            .internal
            .get("hire")
            .cloned()
            .ok_or_else(|| mismatch("the review"))?;
        let HireBinding {
            agent_id: agent,
            placement,
        } = serde_json::from_value(hire.clone()).map_err(|_| mismatch("the review"))?;
        if create
            .get("agent_id")
            .is_some_and(|id| id.as_str() != Some(agent.as_str()))
        {
            return Err(mismatch("agent_id"));
        }
        check_hire_placement(create, &placement)?;
        let now = (self.clock)();
        review.check_current(now)?;
        if review.digest != install.review_digest {
            return Err(review_changed(&review));
        }
        check_selections(&review, install.selections.as_ref())?;
        let change: ReviewChange = serde_json::from_value(review.body["change"].clone())
            .map_err(|_| HandlerError::new("consent_lost", "stored review has no change"))?;
        let binding = Binding {
            requested_by: review.requested_by.clone(),
            hire: Some(hire),
        };
        let mut proposal = self
            .recheck(&review, &change, &binding, deadline, None)
            .await?
            .built
            .proposal;
        let clock = self.clock;
        review.check_current(clock())?;
        let detail = proposal
            .review_detail
            .clone()
            .ok_or_else(|| HandlerError::new("consent_lost", "hire review has no checks"))?;
        let picks = detail.picks();
        if let Some((_, picks)) = &picks {
            picks.verify_selections(install.selections.as_ref())?;
        }
        let (Some(hire_key), Some(prepare_digest)) =
            (review.hire_key.clone(), review.args_digest.clone())
        else {
            return Err(mismatch("the review"));
        };
        let package = review.body["subject"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let version = review.body["subject"]["version"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let from_ask = requested_by.is_some();
        // As with the original hire review, picks and uncertified packages
        // require computer presence when the person approves without a hire ask.
        let (write_start, guard, source) = self
            .hire_approval_source(
                key,
                received,
                &proposal.summary,
                from_ask,
                picks.is_some() || !proposal.third_party.is_empty(),
            )
            .await?;
        let deadline = write_start + Duration::from_secs(60);
        // Record the approval proof the hire write reads, in the same tables
        // an approved hire ask uses.
        let spec = CatalogHireSpec {
            request_key: hire_key.clone(),
            placement,
            package: CatalogSpec {
                package,
                range: format!("={version}"),
            },
        };
        let prepare = operator_request(
            RequestIdentity {
                agent_id: agent.clone(),
                ..lease_identity(&hire_key, METHOD)
            },
            prepare_digest,
            now,
        );
        let create = create.clone();
        let fence = ReviewFence {
            id: review.id,
            digest: review.digest,
            attempt_key: None,
            grant_ids: vec![],
        };
        let root = proposal
            .selection
            .pins
            .iter_mut()
            .find(|pin| pin.name == spec.package.package)
            .ok_or_else(|| mismatch("the persona"))?;
        root.installed_by = if from_ask {
            InstalledBy::AgentRequest
        } else {
            InstalledBy::Person
        };
        root.card_id = Some(fence.id.clone());
        let persona = HirePersona {
            name: root.name.clone(),
            version: root.version.clone(),
        };
        proposal.review_fence = Some(fence.clone());
        let request_key = request_key.to_owned();
        let receipt = self
            .install_work()
            .db_until(deadline, "record hire review proof", move |store| {
                let now = clock();
                store
                    .catalog_review_v2(&fence.id)?
                    .ok_or_else(entorhinal_core::catalog_review_v2::review_unknown)?
                    .check_current(now)?;
                store.catalog_hire_check_id(&agent)?;
                store.precheck_catalog_hire_create(create, now)?;
                let current = match store.catalog_hire_prepare_request(&hire_key)? {
                    Some(row) => match row.elicitation_id {
                        Some(id) => store.catalog_review(&id)?,
                        None => None,
                    },
                    None => None,
                };
                let legacy = store.catalog_prepare_hire_review(
                    &prepare,
                    current.as_ref(),
                    &spec,
                    &detail,
                    now,
                    consent::CARD_LIFETIME_MS,
                )?;
                let mut row = operator_request(
                    RequestIdentity {
                        agent_id: agent,
                        tool: HIRE_INSTALL.into(),
                        request_key,
                    },
                    args_digest,
                    now,
                );
                row.elicitation_id = Some(legacy.id.clone());
                let approval = InstallApprovalWrite {
                    source,
                    packages: proposal.third_party.clone(),
                    review: Some((
                        row.clone(),
                        CatalogReviewApproval {
                            id: legacy.id,
                            digest: legacy.digest,
                            selections: install.selections,
                            grant_containers: vec![],
                        },
                    )),
                    tool_request: None,
                };
                let checked = CheckedHire {
                    persona,
                    proposal: Some(proposal),
                    approval: Some(approval),
                };
                Ok(store.catalog_stage_fleet_hire(&row, &hire_write_plan(&checked))?)
            })
            .await?;
        Ok((receipt, write_start, guard))
    }
}
