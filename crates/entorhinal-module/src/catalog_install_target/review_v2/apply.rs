//! `catalog.review_apply`: the one approval of a v2 install review.
use super::{change_digest, Binding, Built, ReviewChange, APPLY, BUDGET_AFTER_CONFIRMATION};
use crate::agent_ops::{ConfirmationGuard, OperatorConfirmError};
use crate::catalog_app_install::operator_request;
use crate::catalog_install_target::SET;
use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_catalog::{jcs, sha256_hex};
use entorhinal_core::agent::consent::RequestIdentity;
use entorhinal_core::catalog_agent::{CardPicks, CatalogReviewApproval};
use entorhinal_core::catalog_install_target::{InstallApprovalSource, InstallApprovalWrite};
use entorhinal_core::catalog_review_v2::{ReviewAttempt, StoredReview};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::Duration;
use subc_protocol::scope::FederatedPeerClass;
use tokio::time::{timeout_at, Instant};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Apply {
    request_key: String,
    review_id: String,
    review_digest: String,
    #[serde(default)]
    selections: Option<Value>,
}

/// A refusal, and whether it came before anything could have been written.
/// Only those are kept as the request key's final answer; a failure during
/// the write leaves the attempt pending so the same key can resume it.
struct Failure {
    error: HandlerError,
    before_write: bool,
}

impl From<HandlerError> for Failure {
    fn from(error: HandlerError) -> Self {
        Self {
            error,
            before_write: true,
        }
    }
}

impl From<entorhinal_core::RegistryError> for Failure {
    fn from(error: entorhinal_core::RegistryError) -> Self {
        HandlerError::from(error).into()
    }
}

pub(crate) fn review_changed(review: &StoredReview) -> HandlerError {
    HandlerError {
        code: "review_changed".into(),
        message: "the install review changed; show the new review and ask again".into(),
        detail: Some(review.reply()),
    }
}

/// The consumer's own picks, without the package each section belongs to.
pub(super) fn consumer_picks(picks: &Value) -> Value {
    let mut picks = picks.clone();
    for section in picks["sections"].as_array_mut().into_iter().flatten() {
        if let Some(section) = section.as_object_mut() {
            section.remove("package");
            section.remove("version");
        }
    }
    picks
}

/// Checks `selections` against the picks the review offered.
pub(crate) fn check_selections(
    review: &StoredReview,
    selections: Option<&Value>,
) -> Result<(), HandlerError> {
    match review.internal.get("card_picks") {
        Some(picks) => {
            CardPicks::from_check(&consumer_picks(picks))?.verify_selections(selections)?;
        }
        None if selections.is_some() => {
            return Err(HandlerError::new(
                "pick_invalid",
                "the review did not offer any picks",
            ))
        }
        None => {}
    }
    Ok(())
}

fn stored_refusal(attempt: &ReviewAttempt) -> HandlerError {
    let reply = attempt.reply.clone().unwrap_or(Value::Null);
    HandlerError {
        code: attempt.code.clone().unwrap_or_else(|| "refused".into()),
        message: reply["message"].as_str().unwrap_or("refused").to_owned(),
        detail: reply.get("detail").filter(|d| !d.is_null()).cloned(),
    }
}

impl ProjectsHandler {
    pub(super) async fn review_apply(
        &self,
        params: Value,
        key: RouteKey,
        peer: Option<FederatedPeerClass>,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let input: Apply = serde_json::from_value(params).map_err(invalid_params)?;
        if input.request_key.is_empty() || input.request_key.len() > 256 {
            return Err(HandlerError::new(
                "invalid_params",
                "request_key must be 1 to 256 bytes",
            ));
        }
        let binding_digest = sha256_hex(
            jcs::to_string(
                &json!({"review_id":input.review_id,"review_digest":input.review_digest,
                "selections":input.selections}),
            )
            .map_err(|_| {
                HandlerError::new("invalid_params", "selections are not canonical JSON")
            })?,
        );
        let _lease = self
            .consent_coordinator
            .try_lease(&RequestIdentity {
                agent_id: String::new(),
                tool: APPLY.into(),
                request_key: sha256_hex(&input.request_key),
            })
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let now = (self.clock)();
        let work = self.install_work();
        let deadline = received + super::super::BUDGET;
        let attempt = ReviewAttempt {
            request_key: input.request_key.clone(),
            review_id: input.review_id.clone(),
            review_digest: input.review_digest.clone(),
            binding_digest,
            state: "pending".into(),
            code: None,
            reply: None,
            created_at_ms: now,
            updated_at_ms: now,
        };
        let (attempt, review) = work
            .db_until(deadline, "bind review attempt", move |store| {
                // A key that already finished answers from its own record,
                // even after its review is gone.
                if let Some(saved) = store.catalog_review_v2_attempt(&attempt.request_key)? {
                    if saved.state != "pending" {
                        let bound = store.catalog_review_v2_bind(&attempt, now)?;
                        return Ok((bound, None));
                    }
                }
                let review = store
                    .catalog_review_v2(&attempt.review_id)?
                    .ok_or_else(entorhinal_core::catalog_review_v2::review_unknown)?;
                Ok((store.catalog_review_v2_bind(&attempt, now)?, Some(review)))
            })
            .await?;
        match attempt.state.as_str() {
            "applied" => return encode_result(attempt.reply.unwrap_or(Value::Null)),
            "refused" => return Err(stored_refusal(&attempt)),
            _ => {}
        }
        let review = review.expect("a pending attempt has its review");
        let outcome = self.apply_review(&input, review, key, peer, received).await;
        let (state, code, reply, result) = match outcome {
            Ok(reply) => ("applied", None, reply.clone(), encode_result(reply)),
            Err(Failure {
                error,
                before_write: true,
            }) => (
                "refused",
                Some(error.code.clone()),
                json!({"message":error.message,"detail":error.detail}),
                Err(error),
            ),
            Err(Failure { error, .. }) => return Err(error),
        };
        let request_key = input.request_key.clone();
        let finished = (self.clock)();
        let saved = reply.clone();
        work.db_until(
            Instant::now() + Duration::from_secs(10),
            "finish review attempt",
            move |store| {
                Ok(store.catalog_review_v2_finish(
                    &request_key,
                    state,
                    code.as_deref(),
                    &saved,
                    finished,
                )?)
            },
        )
        .await?;
        result
    }

    /// Re-prepares the review and stores the result as its replacement if
    /// anything the person approves differs.
    pub(crate) async fn recheck(
        &self,
        review: &StoredReview,
        change: &ReviewChange,
        binding: &Binding,
        deadline: Instant,
    ) -> Result<Built, HandlerError> {
        let work = self.install_work();
        let connect_ref = review.internal["connect_ref"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let now = (self.clock)();
        let built = timeout_at(
            deadline,
            work.build_review(change, binding, &connect_ref, now, deadline),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("recheck install review"))??;
        if built.digest == review.digest {
            return Ok(built);
        }
        let hire_key = review
            .hire_key
            .as_deref()
            .zip(review.args_digest.as_deref());
        let next = built.store(change, binding, hire_key, now)?;
        let saved = next.clone();
        let old = review.id.clone();
        work.db_until(deadline, "replace changed install review", move |store| {
            Ok(store.catalog_review_v2_save(&saved, Some(&old), now)?)
        })
        .await?;
        Err(review_changed(&next))
    }

    async fn confirm_review(
        &self,
        key: RouteKey,
        summary: &str,
        operation: Option<&str>,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let deadline = Instant::now() + Duration::from_secs(270);
        let confirm = async {
            match operation {
                Some(operation) => {
                    self.operator_confirmer
                        .confirm_operation(summary, key, operation)
                        .await
                }
                None => self.operator_confirmer.confirm_operator(summary, key).await,
            }
        };
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(deadline, confirm) => {
                result.map_err(|_| OperatorConfirmError::Declined)??;
            }
        }
        if *guard.cancelled.borrow() {
            return Err(OperatorConfirmError::Declined.into());
        }
        Ok(guard)
    }

    async fn apply_review(
        &self,
        input: &Apply,
        review: StoredReview,
        key: RouteKey,
        peer: Option<FederatedPeerClass>,
        received: Instant,
    ) -> Result<Value, Failure> {
        if review.requested_by.is_some() {
            return Err(HandlerError::new(
                "review_bound_to_proposal",
                "this review belongs to an Alfonso's proposal; approve it on its card",
            )
            .into());
        }
        let now = (self.clock)();
        review.check_current(now)?;
        if review.digest != input.review_digest {
            return Err(review_changed(&review).into());
        }
        check_selections(&review, input.selections.as_ref())?;
        let change: ReviewChange = serde_json::from_value(review.body["change"].clone())
            .map_err(|_| HandlerError::new("consent_lost", "stored review has no change"))?;
        let binding = Binding::default();
        debug_assert_eq!(review.change_digest, change_digest(&change, &binding));
        // A change found before the prompt needs no confirmation at all.
        let before = self
            .recheck(&review, &change, &binding, received + super::super::BUDGET)
            .await?;
        let edit = change.change(&format!("review-apply:{}", sha256_hex(&input.request_key)))?;
        let admission = self.admission_for(key);
        let (summary, operation, source) = match peer {
            Some(FederatedPeerClass::Phone) => (
                before.proposal.summary.clone(),
                Some(SET),
                InstallApprovalSource::FedPhone,
            ),
            Some(_) => (
                format!(
                    "{}{}",
                    before.proposal.summary,
                    admission.paired_app_suffix()
                ),
                None,
                InstallApprovalSource::ComputerPrompt,
            ),
            None if before.proposal.allows_desktop_press(&edit) => (
                before.proposal.summary.clone(),
                Some(SET),
                InstallApprovalSource::DesktopSkipped,
            ),
            None => (
                before.proposal.summary.clone(),
                None,
                InstallApprovalSource::ComputerPrompt,
            ),
        };
        let _guard = Box::pin(self.confirm_review(key, &summary, operation)).await?;
        // The person may have waited: check everything again after the prompt.
        let deadline = Instant::now() + BUDGET_AFTER_CONFIRMATION;
        let after = self.recheck(&review, &change, &binding, deadline).await?;
        let mut proposal = after.proposal;
        let approval = self
            .legacy_proof(
                &edit,
                &change,
                &mut proposal,
                source,
                input.selections.clone(),
                deadline,
            )
            .await?;
        let bytes = Box::pin(self.commit_fleet_proposal(edit, proposal, approval, deadline))
            .await
            .map_err(|error| Failure {
                error,
                before_write: false,
            })?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|error| Failure {
            error: invalid_params(error),
            before_write: false,
        })?;
        Ok(
            json!({"state":"applied","generation":body["result"]["generation"],
            "pin_digest":body["result"]["pin_digest"]}),
        )
    }

    /// Records the approval the way an approved `catalog.install_target_set`
    /// review does, so consumers read the same proof and selections through
    /// `catalog.card_status` with the generation's `card_id`.
    pub(super) async fn legacy_proof(
        &self,
        edit: &crate::catalog_install_target::Change,
        change: &ReviewChange,
        proposal: &mut crate::catalog_install_target::Proposal,
        source: InstallApprovalSource,
        selections: Option<Value>,
        deadline: Instant,
    ) -> Result<InstallApprovalWrite, HandlerError> {
        let packages = proposal.third_party.clone();
        let Some(detail) = proposal.review_detail.clone() else {
            if selections.is_some() {
                return Err(HandlerError::new(
                    "pick_invalid",
                    "the review did not offer any picks",
                ));
            }
            return Ok(InstallApprovalWrite {
                source,
                packages,
                review: None,
                tool_request: None,
            });
        };
        let now = (self.clock)();
        let request = operator_request(edit.identity(), edit.digest()?, now);
        let subject = change.subject().to_owned();
        let update = proposal.update_review.clone();
        let saved_detail = detail.clone();
        let (mut request, legacy) = self
            .install_work()
            .db_until(deadline, "record install review proof", move |store| {
                let request = store.consent_transaction(|tx| tx.begin_request(&request))?;
                let current = match &request.elicitation_id {
                    Some(id) => store.catalog_review(id)?,
                    None => None,
                };
                let legacy = store.catalog_prepare_target_review(
                    &request,
                    current.as_ref(),
                    &subject,
                    &saved_detail,
                    update,
                    now,
                    crate::consent::CARD_LIFETIME_MS,
                )?;
                Ok((request, legacy))
            })
            .await?;
        let proof = CatalogReviewApproval {
            id: legacy.id.clone(),
            digest: legacy.digest.clone(),
            selections,
        };
        proof.check_selections(&detail)?;
        if let Some(connect_ref) = &legacy.connect_ref {
            let consumers: BTreeSet<_> = legacy.connection_consumers().collect();
            let kinds: Vec<_> = detail
                .checks
                .iter()
                .filter(|check| consumers.contains(check.module_id.as_str()))
                .flat_map(|check| check.kinds.iter().copied())
                .collect();
            let refs: Vec<_> = proposal
                .added
                .iter()
                .filter(|package| kinds.contains(&package.pin.kind))
                .map(|package| (package.pin.name.clone(), connect_ref.clone()))
                .collect();
            proposal.approved_connect_refs.extend(refs);
        }
        request.elicitation_id = Some(legacy.id);
        Ok(InstallApprovalWrite {
            source,
            packages,
            review: Some((request, proof)),
            tool_request: None,
        })
    }
}
