//! Hires through an install review v2: `catalog.hire_prepare {review: "v2",
//! requested_by}` stores a v2 review bound to the proposing Alfonso, the new
//! Alfonso's id and its placement, and `agent.create` with
//! `install: {review_id, review_digest, selections, requested_by}` approves it.
use super::{
    check_hire_placement, hire_write_plan, lease_identity, mismatch, CheckedHire, Prepare,
    HIRE_INSTALL, METHOD,
};
use crate::agent_ops::ConfirmationGuard;
use crate::catalog_app_install::operator_request;
use crate::catalog_install_target::review_v2::{
    check_selections, review_changed, Binding, ReviewChange,
};
use crate::{consent, encode_result, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_core::agent::consent::{ConsentRequest, RequestIdentity};
use entorhinal_core::catalog_agent::{
    mint_connect_ref, CatalogHirePlacement, CatalogHireSpec, CatalogReviewApproval, CatalogSpec,
    HirePersona,
};
use entorhinal_core::catalog_install_target::{
    InstallAdd, InstallApprovalSource, InstallApprovalWrite, InstalledBy,
};
use entorhinal_core::catalog_review_v2::ReviewFence;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RequestedBy {
    agent_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Install {
    review_id: String,
    review_digest: String,
    #[serde(default)]
    selections: Option<Value>,
    requested_by: RequestedBy,
}

#[derive(Deserialize, Serialize)]
struct HireBinding {
    agent_id: String,
    #[serde(flatten)]
    placement: CatalogHirePlacement,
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
        let requested = input
            .requested_by
            .clone()
            .ok_or_else(|| {
                HandlerError::new("invalid_request", "a v2 hire review needs requested_by")
            })?
            .agent_id;
        if !entorhinal_core::agent::valid_agent_id(&requested) {
            return Err(HandlerError::new(
                "invalid_request",
                "requested_by.agent_id is not an agent id",
            ));
        }
        let work = self.install_work().without_trust_writes();
        let key = input.request_key.clone();
        let now = (self.clock)();
        let draw = self.agent_id_draw;
        let requested_id = input.agent_id.clone();
        let expected = args_digest.clone();
        let checked_placement = placement.clone();
        let (agent, saved) = work
            .db_until(deadline, "hire review", move |store| {
                store.catalog_hire_check_placement(&checked_placement)?;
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
                    return Ok((agent, Some(saved)));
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
        let reply = |review: &entorhinal_core::catalog_review_v2::StoredReview| {
            let mut reply = review.reply();
            reply["agent_id"] = json!(agent);
            crate::catalog_install_target::review_v2::check_review_size(&reply)?;
            encode_result(reply)
        };
        if let Some(saved) = saved {
            return reply(&saved);
        }
        let binding = Binding {
            requested_by: Some(requested),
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

    /// Checks a v2 hire approval and stages the hire exactly like an approved
    /// hire ask: the review must name the same requester, Alfonso and placement,
    /// be current, and still prepare to the same digest.
    pub(super) async fn check_hire_v2(
        &self,
        create: &Value,
        request_key: &str,
        args_digest: String,
        fields: &Value,
        _key: RouteKey,
        received: Instant,
    ) -> Result<(ConsentRequest, Instant, Option<ConfirmationGuard>), HandlerError> {
        let install: Install = serde_json::from_value(fields.clone())
            .map_err(|error| HandlerError::new("invalid_request", error.to_string()))?;
        let deadline = received + Duration::from_secs(60);
        let review = self.stored_review(&install.review_id, received).await?;
        if review.requested_by.as_deref() != Some(install.requested_by.agent_id.as_str()) {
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
            .proposal;
        let clock = self.clock;
        review.check_current(clock())?;
        let detail = proposal
            .review_detail
            .clone()
            .ok_or_else(|| HandlerError::new("consent_lost", "hire review has no checks"))?;
        if let Some((_, picks)) = detail.picks() {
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
        };
        let root = proposal
            .selection
            .pins
            .iter_mut()
            .find(|pin| pin.name == spec.package.package)
            .ok_or_else(|| mismatch("the persona"))?;
        root.installed_by = InstalledBy::AgentRequest;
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
                    source: InstallApprovalSource::HireAsk,
                    packages: proposal.third_party.clone(),
                    review: Some((
                        row.clone(),
                        CatalogReviewApproval {
                            id: legacy.id,
                            digest: legacy.digest,
                            selections: install.selections,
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
        Ok((receipt, received, None))
    }
}
