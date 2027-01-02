//! Applying v2 install reviews, including approvals on this computer.
use super::grants::{self, GrantContainerInput, SignedGrant};
use super::{
    asked_changelog, asked_flow_wording, asked_picks, change_digest, check_review_route, Binding,
    Built, CheckOptions, ReviewChange, UpdateReview, APPLY, BUDGET_AFTER_CONFIRMATION,
};
use crate::agent_ops::{ConfirmationGuard, OperatorConfirmError};
use crate::catalog_app_install::operator_request;
use crate::catalog_install_target::SET;
use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_catalog::{jcs, sha256_hex};
use entorhinal_core::agent::consent::RequestIdentity;
use entorhinal_core::catalog_agent::{CardPicks, CatalogReviewApproval};
use entorhinal_core::catalog_install_target::{InstallApprovalSource, InstallApprovalWrite};
use entorhinal_core::catalog_review_v2::{ReviewAttempt, ReviewFence, StoredReview};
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
    /// The permissions behind the ticked options, signed by the asking device.
    #[serde(default)]
    grant_containers: Option<Vec<GrantContainerInput>>,
}

impl Apply {
    /// What the request key stands for. The containers are part of it only when
    /// sent, so requests without them keep the digest they always had.
    fn binding_digest(&self) -> Result<String, HandlerError> {
        let mut binding = json!({"review_id":self.review_id,"review_digest":self.review_digest,
            "selections":self.selections});
        if let Some(containers) = &self.grant_containers {
            binding["grant_containers"] = json!(containers);
        }
        jcs::to_string(&binding)
            .map(sha256_hex)
            .map_err(|_| HandlerError::new("invalid_params", "selections are not canonical JSON"))
    }

    fn containers(&self) -> &[GrantContainerInput] {
        self.grant_containers.as_deref().unwrap_or_default()
    }
}

struct ApplyRoute {
    key: RouteKey,
    peer: Option<FederatedPeerClass>,
    checked: bool,
}

fn stored_change(review: &StoredReview) -> Result<ReviewChange, HandlerError> {
    serde_json::from_value(review.body["change"].clone())
        .map_err(|_| HandlerError::new("consent_lost", "stored review has no change"))
}

fn check_apply_kind(
    store: &entorhinal_core::RegistryStore,
    review_id: &str,
    peer: Option<FederatedPeerClass>,
    checked: bool,
) -> Result<(), HandlerError> {
    if !checked && peer.is_none() {
        return Ok(());
    }
    let review = store.catalog_review_v2(review_id)?;
    if let Some(review) = &review {
        check_review_route(review, peer.is_some())?;
    }
    if !checked && peer != Some(FederatedPeerClass::Phone) {
        return Ok(());
    }
    let review = review.ok_or_else(entorhinal_core::catalog_review_v2::review_unknown)?;
    match (checked, stored_change(&review)?) {
        (false, _) => Err(HandlerError::new(
            "use_review_apply_checked",
            "use catalog.review_apply_checked to apply a review from a phone",
        )),
        (true, ReviewChange::Remove(_)) => Err(HandlerError {
            code: "invalid_params".into(),
            message: "removal reviews cannot be applied with this operation".into(),
            detail: Some(json!({"field":"review_id"})),
        }),
        (true, _) => Ok(()),
    }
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

pub(super) fn check_complete(review: &StoredReview) -> Result<(), HandlerError> {
    if review.body["complete"] != true {
        let mut detail = json!({"packages":super::package_refs(&review.body)});
        // Reviews stored before the `incomplete` member was added have none.
        if let Some(incomplete) = review.body.get("incomplete") {
            detail["incomplete"] = incomplete.clone();
        }
        return Err(HandlerError {
            code: "review_incomplete".into(),
            message: "not every package could be checked for approval".into(),
            detail: Some(detail),
        });
    }
    Ok(())
}

pub(crate) fn check_selections(
    review: &StoredReview,
    selections: Option<&Value>,
) -> Result<(), HandlerError> {
    check_complete(review)?;
    match review.internal.get("card_picks") {
        Some(picks) => {
            CardPicks::from_review_check(picks)?.verify_selections(selections)?;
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

fn fleet_key(attempt: &ReviewAttempt) -> String {
    let name = json!([
        attempt.request_key,
        attempt.binding_digest,
        attempt.created_at_ms
    ]);
    format!(
        "{}app:{}",
        super::FLEET_KEY_PREFIX,
        sha256_hex(name.to_string())
    )
}

pub(super) fn recover_attempt(
    store: &entorhinal_core::RegistryStore,
    mut attempt: ReviewAttempt,
    now: i64,
    remember: bool,
) -> Result<ReviewAttempt, HandlerError> {
    if attempt.state != "pending" {
        return Ok(attempt);
    }
    let Some(review) = store.catalog_review_v2(&attempt.review_id)? else {
        return Ok(attempt);
    };
    let change = stored_change(&review)?;
    if matches!(change, ReviewChange::ApproveHere(_)) {
        // The local approval and the attempt outcome commit together.
        return Ok(attempt);
    }
    let fleet_key = fleet_key(&attempt);
    let digest = change.change(&fleet_key)?.digest()?;
    let bytes = match store.hub_local_reply(&fleet_key, &digest)? {
        Some(reply) => Some(reply),
        None => store.catalog_cached_install_request(&fleet_key, &digest)?,
    };
    let envelope: Value = if let Some(bytes) = bytes {
        serde_json::from_slice(&bytes).map_err(invalid_params)?
    } else if let Some(outcome) = store
        .hub_attempt(&fleet_key)?
        .and_then(|row| row.outcome)
        .filter(|outcome| {
            matches!(
                outcome.value["status"].as_str(),
                Some("refused" | "head_moved" | "superseded")
            )
        })
    {
        let error =
            crate::hub_write::reply(outcome).expect_err("terminal hub refusal has no position");
        json!({"error":{"code":error.code,"message":error.message,"detail":error.detail}})
    } else {
        return Ok(attempt);
    };
    let (state, code, reply) = if let Some(error) = envelope.get("error") {
        (
            "refused",
            error["code"].as_str().map(str::to_owned),
            error.clone(),
        )
    } else {
        let body = &envelope["result"];
        (
            "applied",
            None,
            json!({"state":"applied","generation":body["generation"],"pin_digest":body["pin_digest"]}),
        )
    };
    if remember {
        store.catalog_review_v2_finish(
            &attempt.request_key,
            state,
            code.as_deref(),
            &reply,
            now,
        )?;
    }
    attempt.state = state.into();
    attempt.code = code;
    attempt.reply = Some(reply);
    Ok(attempt)
}

impl ProjectsHandler {
    pub(super) async fn review_apply(
        &self,
        params: Value,
        key: RouteKey,
        peer: Option<FederatedPeerClass>,
        received: Instant,
        checked: bool,
    ) -> Result<Vec<u8>, HandlerError> {
        let input: Apply = serde_json::from_value(params).map_err(invalid_params)?;
        if input.request_key.is_empty() || input.request_key.len() > 256 {
            return Err(HandlerError::new(
                "invalid_params",
                "request_key must be 1 to 256 bytes",
            ));
        }
        grants::check_containers_size(input.containers())?;
        let binding_digest = input.binding_digest()?;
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
        let attempt = work
            .db_until(deadline, "bind review attempt", move |store| {
                // Refuse the wrong operation before it can bind or replay a request key.
                check_apply_kind(&store, &attempt.review_id, peer, checked)?;
                let bound = store.catalog_review_v2_bind(&attempt, now)?;
                recover_attempt(&store, bound, now, true)
            })
            .await?;
        match attempt.state.as_str() {
            "applied" => {
                self.publish_applied(&attempt, deadline).await;
                return encode_result(attempt.reply.unwrap_or(Value::Null));
            }
            "refused" => return Err(stored_refusal(&attempt)),
            _ => {}
        }
        let _lease = self
            .consent_coordinator
            .try_lease(&RequestIdentity {
                agent_id: String::new(),
                tool: APPLY.into(),
                request_key: sha256_hex(&input.request_key),
            })
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let fleet_key = fleet_key(&attempt);
        let lookup = fleet_key.clone();
        let (latest, review, saved) = work
            .db_until(deadline, "find review or authorized write", move |store| {
                let latest = store
                    .catalog_review_v2_attempt(&attempt.request_key, now)?
                    .unwrap_or(attempt);
                let latest = recover_attempt(&store, latest, now, true)?;
                let review = store.catalog_review_v2(&latest.review_id)?;
                Ok((latest, review, store.hub_install_continuation(&lookup)?))
            })
            .await?;
        if latest.state == "applied" {
            self.publish_applied(&latest, deadline).await;
            return encode_result(latest.reply.unwrap_or(Value::Null));
        }
        if latest.state == "refused" {
            return Err(stored_refusal(&latest));
        }
        let review = review.ok_or_else(entorhinal_core::catalog_review_v2::review_unknown)?;
        // A send may already have been authorized on this computer. Settle
        // that exact write rather than screening a new request or prompting.
        let resume = saved.filter(|saved| {
            saved.review_fence.as_ref().is_some_and(|fence| {
                fence.id == latest.review_id
                    && fence.digest == latest.review_digest
                    && fence.attempt_key.as_deref() == Some(latest.request_key.as_str())
            })
        });
        let outcome = match resume {
            Some(saved) => {
                self.resume_review_write(&fleet_key, &review, saved, deadline)
                    .await
            }
            None => {
                self.apply_review(
                    &input,
                    &fleet_key,
                    review,
                    ApplyRoute { key, peer, checked },
                    received,
                )
                .await
            }
        };
        let (state, code, reply, result) = match outcome {
            Ok(reply) => ("applied", None, reply.clone(), encode_result(reply)),
            Err(Failure {
                mut error,
                before_write: true,
            }) => {
                if error.code == "consumer_unavailable" {
                    // This key cannot write. The app can prepare again and retry with a new key.
                    error.detail.get_or_insert_with(|| json!({}))["retryable"] = json!(true);
                }
                (
                    "refused",
                    Some(error.code.clone()),
                    json!({"message":error.message,"detail":error.detail}),
                    Err(error),
                )
            }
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

    /// Publishes the signed permissions of an apply that committed earlier, in
    /// case this module stopped or Approvals was away at that time.
    async fn publish_applied(&self, attempt: &ReviewAttempt, deadline: Instant) {
        let fleet_key = fleet_key(attempt);
        let id = attempt.review_id.clone();
        let saved = self
            .install_work()
            .db_until(deadline, "find applied review", move |store| {
                Ok(store.catalog_review_v2(&id)?)
            })
            .await;
        // The apply itself is done, so its reply doesn't depend on this.
        let Ok(Some(review)) = saved else { return };
        let Ok(change) = stored_change(&review) else {
            return;
        };
        if let Ok(edit) = change.change(&fleet_key) {
            self.publish_grants(&review, &edit).await;
        }
    }

    /// Re-prepares the review and stores the result as its replacement if
    /// anything the person approves differs.
    pub(crate) async fn recheck(
        &self,
        review: &StoredReview,
        change: &ReviewChange,
        binding: &Binding,
        deadline: Instant,
        attempt_key: Option<&str>,
    ) -> Result<UpdateReview, HandlerError> {
        let work = self.install_work();
        let connect_ref = review.internal["connect_ref"].as_str().unwrap_or_default();
        let options = CheckOptions {
            card_words: false,
            connect_ref,
            require_known_kinds: false,
            picks: asked_picks(&review.internal),
            wording: asked_flow_wording(&review.internal),
            changelog: asked_changelog(&review.internal),
        };
        let now = (self.clock)();
        let current = timeout_at(
            deadline,
            work.build_review_with(change, binding, options, now, deadline),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("recheck install review"))??;
        if current.built.matches(review, binding)? {
            return Ok(current);
        }
        Err(self
            .replace_changed(
                review,
                change,
                binding,
                &current.built,
                deadline,
                attempt_key,
            )
            .await?)
    }

    async fn replace_changed<T>(
        &self,
        review: &StoredReview,
        change: &ReviewChange,
        binding: &Binding,
        built: &Built<T>,
        deadline: Instant,
        attempt_key: Option<&str>,
    ) -> Result<HandlerError, HandlerError> {
        let hire_key = review
            .hire_key
            .as_deref()
            .zip(review.args_digest.as_deref());
        let next = built.store(change, binding, hire_key, (self.clock)())?;
        let saved = next.clone();
        let old = review.id.clone();
        let attempt_key = attempt_key.map(str::to_owned);
        let clock = self.clock;
        self.install_work()
            .db_until(deadline, "replace changed install review", move |store| {
                Ok(store.catalog_review_v2_save(
                    &saved,
                    Some(&old),
                    attempt_key.as_deref(),
                    clock,
                )?)
            })
            .await?;
        Ok(review_changed(&next))
    }

    async fn confirm_catalog_action(
        &self,
        key: RouteKey,
        summary: &str,
        peer: Option<FederatedPeerClass>,
        direct_operation: Option<&str>,
    ) -> Result<ConfirmationGuard, HandlerError> {
        // The daemon can waive prompts for operations listed in the module
        // manifest. Only the local trusted Desktop may name one: a phone applies
        // through `catalog.review_apply_checked` and a paired Desktop always
        // prompts.
        let operation = match peer {
            Some(FederatedPeerClass::Phone | FederatedPeerClass::App) => None,
            _ => direct_operation,
        };
        self.confirm_catalog_presence(key, summary, peer, operation)
            .await
    }

    pub(crate) async fn confirm_catalog_operator(
        &self,
        key: RouteKey,
        summary: &str,
        peer: Option<FederatedPeerClass>,
    ) -> Result<ConfirmationGuard, HandlerError> {
        // Don't name a manifest operation: the daemon must prompt at every safety level.
        self.confirm_catalog_presence(key, summary, peer, None)
            .await
    }

    async fn confirm_catalog_presence(
        &self,
        key: RouteKey,
        summary: &str,
        peer: Option<FederatedPeerClass>,
        operation: Option<&str>,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let paired_summary;
        let summary = if peer == Some(FederatedPeerClass::App) {
            let admission = self.admission_for(key);
            let suffix = self.paired_prompt_suffix(admission.paired_app_device());
            paired_summary = format!("{summary}{suffix}");
            paired_summary.as_str()
        } else {
            summary
        };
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
        fleet_key: &str,
        review: StoredReview,
        route: ApplyRoute,
        received: Instant,
    ) -> Result<Value, Failure> {
        let ApplyRoute { key, peer, checked } = route;
        if review.requested_by.is_some() {
            return Err(HandlerError::new(
                "review_bound_to_proposal",
                "this review belongs to a Fonso's proposal; approve it on its card",
            )
            .into());
        }
        if review.hire_key.is_some() {
            return Err(HandlerError::new(
                "review_bound_to_proposal",
                "this review belongs to a hire; approve it with agent.create",
            )
            .into());
        }
        let now = (self.clock)();
        review.check_current(now)?;
        if review.digest != input.review_digest {
            return Err(review_changed(&review).into());
        }
        check_selections(&review, input.selections.as_ref())?;
        let signed =
            grants::match_containers(&review, input.selections.as_ref(), input.containers())?;
        let change = stored_change(&review)?;
        let binding = Binding::default();
        debug_assert_eq!(review.change_digest, change_digest(&change, &binding));
        if matches!(change, ReviewChange::ApproveHere(_)) {
            return Box::pin(
                self.apply_local_approval(input, &review, &change, key, peer, received),
            )
            .await;
        }
        // A change found before the prompt needs no confirmation at all.
        let before = self
            .recheck(
                &review,
                &change,
                &binding,
                received + super::super::BUDGET,
                Some(&input.request_key),
            )
            .await?;
        let edit = change.change(fleet_key)?;
        let allows_desktop_press = |current: &UpdateReview| {
            if edit.is_update() {
                current.changes_only_versions(input.selections.as_ref())
            } else {
                current.built.proposal.allows_desktop_press(&edit)
            }
        };
        let (direct_operation, source) = match peer {
            Some(FederatedPeerClass::Phone) => (None, InstallApprovalSource::FedPhone),
            None if !checked && allows_desktop_press(&before) => {
                (Some(SET), InstallApprovalSource::DesktopSkipped)
            }
            _ => (None, InstallApprovalSource::ComputerPrompt),
        };
        let approved = self
            .signatures_approve(&review.id, &signed, &before.built.proposal)
            .await;
        let (after, guard, source, deadline) = if approved {
            // The person passed Verify it's you when their device signed, so
            // this computer needs no second one.
            let source = match peer {
                Some(FederatedPeerClass::Phone) => InstallApprovalSource::FedPhone,
                _ => InstallApprovalSource::DesktopSkipped,
            };
            let deadline = Instant::now() + BUDGET_AFTER_CONFIRMATION;
            (before, None, source, deadline)
        } else {
            let mut guard = Box::pin(self.confirm_catalog_action(
                key,
                &before.built.proposal.summary,
                peer,
                direct_operation,
            ))
            .await?;
            // The person may have waited: check everything again after the prompt.
            let deadline = Instant::now() + BUDGET_AFTER_CONFIRMATION;
            let after = tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(HandlerError::from(OperatorConfirmError::Declined).into()),
                checked = self.recheck(&review, &change, &binding, deadline, Some(&input.request_key)) => checked?,
            };
            review.check_current((self.clock)())?;
            // The review digest leaves out whether a package asks for more. If that
            // answer changed, the daemon may have skipped a prompt it now needs.
            if direct_operation.is_some() && !allows_desktop_press(&after) {
                return Err(review_changed(&review).into());
            }
            (after, Some(guard), source, deadline)
        };
        let mut proposal = after.built.proposal;
        let grant_containers: Vec<_> = signed
            .into_iter()
            .map(|signed: SignedGrant| signed.container)
            .collect();
        proposal.review_fence = Some(ReviewFence {
            id: review.id.clone(),
            digest: review.digest.clone(),
            attempt_key: Some(input.request_key.clone()),
            grant_ids: grant_containers
                .iter()
                .map(|container| container.grant_id.clone())
                .collect(),
        });
        let mut approval = self
            .install_work()
            .legacy_proof(
                &edit,
                &change,
                &mut proposal,
                source,
                input.selections.clone(),
                deadline,
            )
            .await?;
        if let Some((_, proof)) = &mut approval.review {
            proof.grant_containers = grant_containers;
        }
        if guard
            .as_ref()
            .is_some_and(|guard| *guard.cancelled.borrow())
        {
            return Err(HandlerError::from(OperatorConfirmError::Declined).into());
        }
        let bytes =
            Box::pin(self.commit_fleet_proposal(edit.clone(), proposal, approval, deadline))
                .await
                .map_err(write_failure)?;
        let reply = applied_reply(&bytes)?;
        // Published only after the install has committed, so that a failed
        // install publishes no permission.
        self.publish_grants(&review, &edit).await;
        Ok(reply)
    }

    async fn apply_local_approval(
        &self,
        input: &Apply,
        review: &StoredReview,
        change: &ReviewChange,
        key: RouteKey,
        peer: Option<FederatedPeerClass>,
        received: Instant,
    ) -> Result<Value, Failure> {
        let binding = Binding::default();
        let connect_ref = review.internal["connect_ref"].as_str().unwrap_or_default();
        let work = self.install_work().without_trust_writes();
        let recheck = |deadline| {
            let work = &work;
            let binding = &binding;
            async move {
                let current = timeout_at(
                    deadline,
                    work.build_approval_review(
                        change,
                        binding,
                        connect_ref,
                        deadline,
                        Some(review),
                    ),
                )
                .await
                .map_err(|_| crate::catalog_sql::expired("recheck local install approval"))?;
                let built = match current {
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "approval_not_needed" | "install_lock_mismatch"
                        ) =>
                    {
                        return Err(HandlerError {
                        code: "review_changed".into(),
                        message: "the local install approval no longer matches the selection or approval state".into(),
                        detail: error.detail,
                    });
                    }
                    other => other?,
                };
                if !built.matches(review, binding)? {
                    return Err(self
                        .replace_changed(
                            review,
                            change,
                            binding,
                            &built,
                            deadline,
                            Some(&input.request_key),
                        )
                        .await?);
                }
                Ok(built.proposal)
            }
        };
        let before = recheck(received + super::super::BUDGET).await?;
        let summary = local_approval_summary(
            before.packages.len(),
            review.body["subject"]["name"].as_str().unwrap_or_default(),
            &review.digest,
        );
        let mut guard = self
            .confirm_catalog_action(key, &summary, peer, None)
            .await?;
        let deadline = Instant::now() + BUDGET_AFTER_CONFIRMATION;
        let after = tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(HandlerError::from(OperatorConfirmError::Declined).into()),
            checked = recheck(deadline) => checked?,
        };
        let fence = ReviewFence {
            id: review.id.clone(),
            digest: review.digest.clone(),
            attempt_key: Some(input.request_key.clone()),
            grant_ids: vec![],
        };
        let clock = self.clock;
        let cancelled = guard.cancelled.clone();
        let reply = work
            .db_until(deadline, "record local install approval", move |store| {
                if *cancelled.borrow() {
                    return Err(OperatorConfirmError::Declined.into());
                }
                Ok(store.catalog_record_review_install_approval(
                    after.packages,
                    &fence,
                    (&after.pin_digest, &after.incarnation_digest),
                    clock,
                )?)
            })
            .await
            .map_err(write_failure)?;
        self.commits.notify_waiters();
        Ok(reply)
    }

    async fn resume_review_write(
        &self,
        key: &str,
        review: &StoredReview,
        saved: entorhinal_core::HubContinuation,
        deadline: Instant,
    ) -> Result<Value, Failure> {
        let change: ReviewChange = serde_json::from_value(review.body["change"].clone())
            .map_err(|_| HandlerError::new("consent_lost", "stored review has no change"))?;
        let change = change.change(key)?;
        let edit = change.clone();
        let digest = change.digest()?;
        let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
            write_failure(HandlerError::new(
                "hub_not_ready",
                "hub identity writer is not installed",
            ))
        })?;
        let bytes = Box::pin(self.hub_install_target(
            log,
            super::super::HubInstall {
                key,
                digest: &digest,
                principal: "entorhinal",
                change,
                approval: None,
                saved: Some(saved),
            },
            deadline,
        ))
        .await
        .map_err(write_failure)?;
        let reply = applied_reply(&bytes)?;
        self.publish_grants(review, &edit).await;
        Ok(reply)
    }
}

fn local_approval_summary(count: usize, subject: &str, digest: &str) -> String {
    let subject = entorhinal_core::prompt_text::escape_untrusted(subject);
    format!("Approve {count} selected third-party package(s) on this computer for {subject}. Review SHA-256 {digest}")
}

#[test]
fn prompt_text_catalog_local_approval_escapes_review_subject() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Approve 1 selected third-party package(s) on this computer for Sample Name. Review SHA-256 digest",
        |name| local_approval_summary(1, name, "digest"),
    );
}

fn write_failure(error: HandlerError) -> Failure {
    let before_write = matches!(
        error.code.as_str(),
        "review_expired"
            | "review_replaced"
            | "review_unknown"
            | "review_changed"
            | "operator_approval_stale"
            | "grant_id_used"
            | "install_review_pending"
            | "package_in_use"
    );
    Failure {
        error,
        before_write,
    }
}

fn applied_reply(bytes: &[u8]) -> Result<Value, Failure> {
    let body: Value = serde_json::from_slice(bytes).map_err(|error| Failure {
        error: invalid_params(error),
        before_write: false,
    })?;
    if let Some(error) = body.get("error") {
        return Err(write_failure(HandlerError {
            code: error["code"].as_str().unwrap_or("storage_error").into(),
            message: error["message"].as_str().unwrap_or("install failed").into(),
            detail: error
                .get("detail")
                .filter(|detail| !detail.is_null())
                .cloned(),
        }));
    }
    Ok(
        json!({"state":"applied","generation":body["result"]["generation"],
            "pin_digest":body["result"]["pin_digest"]}),
    )
}

impl super::Work {
    /// Records the approval the way an approved `catalog.install_target_set`
    /// review does, so consumers read the same proof and selections through
    /// `catalog.card_status` with the generation's `card_id`.
    pub(in crate::catalog_install_target) async fn legacy_proof(
        &self,
        edit: &crate::catalog_install_target::Change,
        change: &ReviewChange,
        proposal: &mut crate::catalog_install_target::Proposal,
        source: InstallApprovalSource,
        selections: Option<Value>,
        deadline: Instant,
    ) -> Result<InstallApprovalWrite, HandlerError> {
        let packages = proposal
            .added
            .iter()
            .filter(|package| !package.root_certified)
            .map(|package| package.pin.clone())
            .collect();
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
        if let Some((_, picks)) = detail.picks() {
            picks.verify_selections(selections.as_ref())?;
        }
        let now = (self.clock)();
        let request = operator_request(edit.identity(), edit.digest()?, now);
        let subject = change.subject().to_owned();
        let update = proposal.update_review.clone();
        let saved_detail = detail.clone();
        let (mut request, legacy) = self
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
                    None,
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
            grant_containers: vec![],
        };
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
