use std::sync::Arc;

use entorhinal_core::mail_assignments::{
    AssignmentInput, AssignmentState, MailCommitReceipt, MailMutation, MailReceiptStatus,
    MailReview,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::{timeout_at, Instant};
use tokio_util::sync::CancellationToken;

use super::{
    changed, decode, hub_not_ready,
    operator::Operator,
    prepare::{inspect_store, Change, LiveReview, StoreReview},
    question::Question,
    revision, validate_id, BOUND,
};
use crate::{
    agent_ops::OperatorConfirmError,
    encode_result,
    shared_write::{hub_reply, MailPlan, MailWrite, OPERATOR_BOUND},
    HandlerError, ProjectsHandler, RouteKey,
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Commit {
    review_id: String,
    digest: String,
    request_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResultRequest {
    request_id: String,
}

fn commit_key(caller: &str, request_id: &str) -> String {
    // The local receipt and hub request tables have flat key spaces.
    // Namespacing the caller's key keeps the same request ID independent
    // across paired operators and other shared operations.
    format!(
        "{:x}",
        Sha256::digest(json!(["mail.commit", caller, request_id]).to_string())
    )
}

impl Commit {
    fn key(&self, caller: &str) -> String {
        commit_key(caller, &self.request_id)
    }

    fn proof(&self) -> String {
        format!(
            "{:x}",
            Sha256::digest(json!([self.review_id, self.digest]).to_string())
        )
    }

    fn receipt(
        &self,
        caller: &str,
        now: i64,
        status: MailReceiptStatus,
        result: &Value,
    ) -> MailCommitReceipt {
        MailCommitReceipt {
            request_id: self.key(caller),
            caller_app: caller.into(),
            review_id: self.review_id.clone(),
            digest: self.digest.clone(),
            status,
            result_json: result.to_string(),
            recorded_at_ms: now,
        }
    }
}

/// The CortexKit service refuses a longer question without showing it.
pub(super) const SUMMARY_LIMIT: usize = 200;

/// Fit a name into `limit` characters, keeping both ends: the end of an
/// address is the domain it belongs to.
fn shorten(text: &str, limit: usize) -> String {
    let chars = text.chars().collect::<Vec<_>>();
    if chars.len() <= limit {
        return text.to_owned();
    }
    let tail = (limit - 1) / 2;
    let head = limit - 1 - tail;
    chars[..head]
        .iter()
        .chain(['…'].iter())
        .chain(&chars[chars.len() - tail..])
        .collect()
}

enum Summary {
    Desktop(String),
    Phone(Question),
}

impl Summary {
    fn render(&self) -> String {
        match self {
            Self::Desktop(text) => text.clone(),
            Self::Phone(question) => question.render(),
        }
    }
}

fn summary(
    review: &MailReview,
    change: &Change,
    snapshot: &Value,
    paired: Option<(&str, &str)>,
) -> Summary {
    use entorhinal_core::prompt_text::escape_untrusted as escape;
    let address = snapshot["live"]["address"]["address"]
        .as_str()
        .unwrap_or("");
    let agent = snapshot["store"]["agent_name"]
        .as_str()
        .unwrap_or(&review.agent_id);
    // Name the limit only where this change begins it.
    let limited = snapshot["store"]["agent"]["restriction"]["broad_access_restricted"] == true;
    if let Some((computer, phone)) = paired {
        return Summary::Phone(Question::fit(
            change.kind(),
            agent,
            address,
            computer,
            phone,
            !limited,
        ));
    }
    let agent = shorten(&escape(agent), 32);
    let address = escape(address);
    let limit = if limited {
        ""
    } else {
        " It loses wider access to your mail on all your computers."
    };
    let question = |address: &str| {
        match change {
        Change::Assign(_) => format!("Let Fonso {agent} read mail from {address}?{limit}"),
        Change::Move { .. } => format!(
            "Move mail from {address} to Fonso {agent}? The Fonso that has it now loses it.{limit}"
        ),
        Change::Edit { .. } => {
            format!("Change which messages from {address} Fonso {agent} can read?")
        }
        Change::Unassign { .. } => format!("Remove a mail assignment from Fonso {agent}?"),
        Change::LiftLimit => format!("Allow {agent} to use all mail again through Gmail and Apple Mail wherever permitted across your joined computers."),
    }
    };
    let room = SUMMARY_LIMIT - question("").chars().count();
    Summary::Desktop(question(&shorten(&address, room)))
}

/// Say why the person's check failed, so that an app blames the person only
/// when a question was shown.
fn not_verified(cause: &str, reason: Option<&str>) -> HandlerError {
    let mut detail = json!({"cause":cause});
    if let Some(reason) = reason {
        detail["reason"] = json!(reason);
    }
    HandlerError {
        code: "not_verified".into(),
        message: "The mail change was not verified".into(),
        detail: Some(detail),
    }
}

fn receipt_reply(receipt: &MailCommitReceipt) -> Result<Vec<u8>, HandlerError> {
    let result: Value =
        serde_json::from_str(&receipt.result_json).map_err(crate::invalid_params)?;
    if receipt.status == MailReceiptStatus::Done {
        encode_result(result)
    } else {
        Err(changed())
    }
}

impl ProjectsHandler {
    pub(super) async fn mail_result(
        &self,
        params: Value,
        caller: String,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let request: ResultRequest = decode(params)?;
        validate_id(&request.request_id)?;
        let key = commit_key(&caller, &request.request_id);
        self.mail_sql()
            .run(deadline, super::RESULT, move |store| {
                let Some(receipt) = store.load_mail_commit_receipt(&key, &caller, None)? else {
                    return encode_result(json!({"status":"unknown"}));
                };
                let mut result: Value =
                    serde_json::from_str(&receipt.result_json).map_err(crate::invalid_params)?;
                if receipt.status == MailReceiptStatus::Done {
                    result["status"] = json!("done");
                    encode_result(result)
                } else {
                    let mut reply = json!({"status":"not_done"});
                    if let Some(code) = result.get("code") {
                        reply["code"] = code.clone();
                    }
                    encode_result(reply)
                }
            })
            .await
    }

    pub(super) async fn mail_commit(
        &self,
        params: Value,
        operator_route: Operator<'_>,
        route: RouteKey,
        disconnected: CancellationToken,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let caller = operator_route.key();
        let request: Commit = decode(params)?;
        validate_id(&request.review_id)?;
        validate_id(&request.digest)?;
        validate_id(&request.request_id)?;
        let _commit = timeout_at(received + BOUND, self.mail.commit.lock())
            .await
            .map_err(|_| HandlerError::new("busy", "Another mail review is being committed"))?;
        let sql = self.mail_sql();
        let lookup = request.clone();
        let operator = caller.clone();
        let now = (self.clock)();
        let loaded = sql
            .run(received + BOUND, super::COMMIT, move |store| {
                if let Some(receipt) = store.load_mail_commit_receipt(
                    &lookup.key(&operator),
                    &operator,
                    Some((&lookup.review_id, &lookup.digest)),
                )? {
                    return Ok(Loaded::Replay(receipt_reply(&receipt)?));
                }
                // A hub apply can finish after the caller has already lost the
                // response. Its saved hub reply is also proof of the result.
                match store.hub_local_reply(&lookup.key(&operator), &lookup.proof()) {
                    Ok(Some(body)) => return Ok(Loaded::Replay(hub_reply(body)?)),
                    Err(error) => {
                        let error: HandlerError = error.into();
                        if error.code == "request_key_conflict" {
                            return Err(request_key_reused());
                        }
                        return Err(error);
                    }
                    Ok(None) => (),
                }
                Ok(Loaded::Review(store.load_mail_review(
                    &lookup.review_id,
                    &operator,
                    &lookup.digest,
                    now,
                )?))
            })
            .await?;
        let review = match loaded {
            Loaded::Replay(bytes) => return Ok(bytes),
            Loaded::Review(review) => review,
        };
        let change: Change =
            serde_json::from_str(&review.change_json).map_err(crate::invalid_params)?;
        let snapshot: Value =
            serde_json::from_str(&review.snapshot_json).map_err(crate::invalid_params)?;
        let lifting = matches!(change, Change::LiftLimit);
        if lifting {
            let deadline = received + BOUND;
            self.mail_check_fleet(deadline).await?;
            let agent = review.agent_id.clone();
            let rows = sql
                .run(deadline, super::COMMIT, move |store| {
                    inspect_store(store, &agent, &Change::LiftLimit)
                })
                .await?;
            if snapshot["store"] != rows.fingerprint() {
                return self.mail_not_done(&request, &caller, now, deadline).await;
            }
        }
        if review.needs_presence || lifting {
            let target;
            let paired = match operator_route {
                Operator::Desktop => None,
                Operator::Phone(peer) => {
                    target = self.paired_prompt_target();
                    Some((target.as_str(), peer.peer_name.as_str()))
                }
            };
            let question = summary(&review, &change, &snapshot, paired);
            let summary = question.render();
            tokio::select! {
                biased;
                _ = disconnected.cancelled() => return Err(not_verified("route_closed", None)),
                result = timeout_at(received + OPERATOR_BOUND, self.operator_confirmer.confirm_operator(&summary, route)) => match result {
                    Ok(Ok(())) => (),
                    Ok(Err(OperatorConfirmError::Declined)) => {
                        return Err(not_verified("operator_declined", None));
                    }
                    Ok(Err(OperatorConfirmError::PresenceUnavailableWithReason(reason))) => {
                        return Err(not_verified("operator_presence_unavailable", Some(reason)));
                    }
                    Ok(Err(_)) => {
                        return Err(not_verified("operator_presence_unavailable", None));
                    }
                    Err(_) => {
                        return Err(not_verified("operator_presence_unavailable", Some("timeout")));
                    }
                },
            }
        }
        let deadline = Instant::now() + BOUND;
        let now = (self.clock)();
        if now >= review.expires_at_ms {
            return Err(HandlerError::new(
                "review_ended",
                "The mail review is no longer available",
            ));
        }
        let local = self.mail_box()?;
        let checked = async {
            self.mail_check_fleet(deadline).await?;
            let agent = review.agent_id.clone();
            let change = change.clone();
            let rows = sql
                .run(deadline, super::COMMIT, {
                    let change = change.clone();
                    move |store| inspect_store(store, &agent, &change)
                })
                .await?;
            let live = self
                .mail_live_review(&change, &rows, &local, operator_route.is_phone(), deadline)
                .await?;
            if snapshot["store"] != rows.fingerprint() || snapshot["live"] != json!(live) {
                return Err(changed());
            }
            Ok(live)
        }
        .await;
        let live = match checked {
            Ok(live) => live,
            Err(error)
                if (!lifting || error.code == "changed_since_review")
                    && matches!(
                        error.code.as_str(),
                        "changed_since_review"
                            | "address_taken"
                            | "too_many"
                            | "gone"
                            | "unknown_agent"
                            | "source_unavailable"
                            | "too_old"
                            | "computer_unreachable"
                    ) =>
            {
                return self.mail_not_done(&request, &caller, now, deadline).await;
            }
            Err(error) if error.code == "request_key_conflict" => return Err(request_key_reused()),
            Err(error) => return Err(error),
        };
        if disconnected.is_cancelled() {
            return Err(not_verified("route_closed", None));
        }
        let assignment_id = if lifting {
            String::new()
        } else {
            self.mail_id()?
        };
        let principal = crate::principal_label(self.admission_for(route).principal.as_ref());
        let device = operator_route.device();
        let verified = review.needs_presence || lifting;
        let log = self.hub_shared_log.lock().unwrap().clone();
        let saved = request.clone();
        let operator = caller.clone();
        let plan: MailPlan = Arc::new(move |store| {
            if super::sync::members_at(store, log.as_deref(), &local)? != live.members {
                return Err(changed());
            }
            let rows =
                inspect_store(store, &review.agent_id, &change).map_err(|error| {
                    match error.code.as_str() {
                        code if !lifting
                            && matches!(
                                code,
                                "changed_since_review"
                                    | "address_taken"
                                    | "too_many"
                                    | "gone"
                                    | "unknown_agent"
                            ) =>
                        {
                            changed()
                        }
                        _ => error,
                    }
                })?;
            if snapshot["store"] != rows.fingerprint() {
                return Err(changed());
            }
            let (mutation, reply) = plan_mutation(
                &review.agent_id,
                &change,
                &rows,
                &live,
                &local,
                &assignment_id,
                now,
            )?;
            let receipt = saved.receipt(&operator, now, MailReceiptStatus::Done, &reply);
            let history = super::history::for_commit(
                &receipt,
                &mutation,
                &rows,
                review.rule_change,
                device.as_deref(),
                verified,
            );
            Ok(MailWrite {
                mutation,
                reply,
                receipt: Some(receipt),
                history,
                expected_mail_generation: rows.mail_generation,
            })
        });
        let body = match self
            .write_mail_mutation(
                request.key(&caller),
                request.proof(),
                principal,
                plan,
                deadline,
            )
            .await
        {
            Ok(body) => body,
            Err(error) if error.code == "changed_since_review" || error.code == "too_old" => {
                return self.mail_not_done(&request, &caller, now, deadline).await;
            }
            Err(error) if error.code == "request_key_conflict" => return Err(request_key_reused()),
            Err(error) => return Err(error),
        };
        let result: Value = serde_json::from_slice(&body).map_err(crate::invalid_params)?;
        let receipt = request.receipt(&caller, now, MailReceiptStatus::Done, &result["result"]);
        self.mail.wake.notify_one();
        sql.run(deadline, super::COMMIT, move |store| {
            let receipt = store.finish_mail_review(&receipt)?;
            receipt_reply(&receipt)
        })
        .await
    }

    async fn mail_not_done(
        &self,
        request: &Commit,
        caller: &str,
        now: i64,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let receipt = request.receipt(
            caller,
            now,
            MailReceiptStatus::NotDone,
            &json!({"code":"changed_since_review"}),
        );
        self.mail_sql()
            .run(deadline, super::COMMIT, move |store| {
                // A different request cannot commit a review that already ended
                // in a mismatch, even if the provider later reports the original address.
                let saved = store.finish_mail_review(&receipt)?;
                receipt_reply(&saved)
            })
            .await
    }
}

fn request_key_reused() -> HandlerError {
    HandlerError::new("request_key_reused", "The request ID is already bound")
}

enum Loaded {
    Replay(Vec<u8>),
    Review(MailReview),
}

fn plan_mutation(
    agent: &str,
    change: &Change,
    rows: &StoreReview,
    live: &LiveReview,
    local: &str,
    assignment_id: &str,
    now: i64,
) -> Result<(MailMutation, Value), HandlerError> {
    let kind = change.kind();
    let current_restriction = rows.restriction();
    if matches!(change, Change::LiftLimit) {
        let next = rows.next_restriction_revision()?.to_string();
        let waiting = live
            .members
            .iter()
            .map(|(computer, _)| super::prepare::waiting(computer, &next, &rows.rows.computer_acks))
            .collect::<Vec<_>>();
        return Ok((
            MailMutation::LiftLimit {
                agent_id: agent.into(),
                expected_restriction_revision: revision(current_restriction)?,
                now_ms: now,
            },
            json!({"status":"done","agent_id":agent,"change_kind":kind,"limit":{
                "restricted":false,"restriction_revision":next,"active":[],"waiting":waiting
            }}),
        ));
    }
    let mut restriction = current_restriction.to_owned();
    let mut state = AssignmentState::Pending;
    let mut effective = None;
    let (mutation, id, revision_now) = if let Some(target) = change.target() {
        let provider_ack =
            super::sync::confirmation(&live.providers, &rows.local_acks, current_restriction);
        if rows.restricted()
            && super::sync::all_computers_confirmed(
                &live.members,
                &rows.rows.computer_acks,
                current_restriction,
            )
            && super::sync::reported_confirmation_matches(
                &provider_ack,
                &rows.rows.computer_acks,
                local,
                current_restriction,
            )
        {
            state = AssignmentState::Active;
            effective = Some(now);
        }
        if !rows.restricted() {
            restriction = rows.next_restriction_revision()?.to_string();
        }
        let assignment = AssignmentInput {
            assignment_id: assignment_id.into(),
            agent_id: agent.into(),
            source: target.source,
            module_id: target.module_id.clone(),
            computer_id: target.computer_id.clone(),
            address_id: target.address_id.clone(),
            address: live
                .address
                .as_ref()
                .ok_or_else(hub_not_ready)?
                .address
                .clone(),
            rule_json: target.rule.to_string(),
            state,
            effective_ms: effective,
            updated_at_ms: now,
        };
        let mutation = match rows.previous.as_ref() {
            Some(old) => MailMutation::Move {
                assignment,
                expected_previous_agent_id: old.agent_id.clone(),
                expected_previous_assignment_id: old.assignment_id.clone(),
                expected_previous_revision: revision(&old.revision)?,
            },
            None => MailMutation::Assign(assignment),
        };
        (mutation, assignment_id, "1".into())
    } else {
        let old = rows.previous.as_ref().ok_or_else(changed)?;
        let expected = revision(&old.revision)?;
        match change {
            Change::Edit { rule, .. } => {
                state = old.state;
                effective = (state == AssignmentState::Active).then_some(now);
                let new_revision = expected.checked_add(1).ok_or_else(changed)?;
                (
                    MailMutation::Edit {
                        assignment_id: old.assignment_id.clone(),
                        expected_revision: expected,
                        rule_json: rule.to_string(),
                        now_ms: now,
                    },
                    old.assignment_id.as_str(),
                    new_revision.to_string(),
                )
            }
            Change::Unassign { .. } => {
                // Apps decode one shape for all changes of an assignment, so a
                // removal also names the revision it ended and its state.
                let reply = json!({"status":"done","change_kind":kind,"assignment_id":old.assignment_id,
                    "revision":old.revision,"state":"removed","removed":true,"restriction_revision":restriction});
                return Ok((
                    MailMutation::Unassign {
                        assignment_id: old.assignment_id.clone(),
                        expected_revision: expected,
                        now_ms: now,
                    },
                    reply,
                ));
            }
            _ => return Err(changed()),
        }
    };
    let mut reply = json!({"status":"done","change_kind":kind,"assignment_id":id,"revision":revision_now,"state":state,"restriction_revision":restriction});
    if let Some(ms) = effective {
        reply["effective_ms"] = json!(ms);
    }
    Ok((mutation, reply))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_question_fits_the_prompt_with_the_longest_address_and_name() {
        let target = json!({"source":"gmail","module_id":"plexus","computer_id":"c","address_id":"a","rule":{"all_new":true}});
        let mut moved = target.clone();
        moved["kind"] = json!("move");
        moved["assignment_id"] = json!("a");
        moved["expected_revision"] = json!("1");
        moved["expected_owner"] = json!("b");
        let mut assign = target;
        assign["kind"] = json!("assign");
        let changes = [
            assign,
            moved,
            json!({"kind":"edit","assignment_id":"a","expected_revision":"1","rule":{"all_new":true}}),
            json!({"kind":"unassign","assignment_id":"a","expected_revision":"1"}),
            json!({"kind":"lift_limit"}),
        ];
        let name = "W".repeat(entorhinal_core::agent::limits::MAX_NAME_SCALARS);
        let address = format!("first{}@{}.last.example", "a".repeat(59), "b".repeat(176));
        assert_eq!(address.len(), 254);
        for change in changes {
            let change: Change = serde_json::from_value(change).unwrap();
            let review = MailReview {
                review_id: "r".into(),
                digest: "d".into(),
                caller_app: "app".into(),
                agent_id: "agent".into(),
                change_kind: change.kind(),
                change_json: String::new(),
                snapshot_json: String::new(),
                needs_presence: true,
                rule_change: entorhinal_core::mail_assignments::RuleChange::None,
                created_at_ms: 0,
                expires_at_ms: 1,
                consumed_request_id: None,
            };
            let snapshot =
                json!({"live":{"address":{"address":address}},"store":{"agent_name":name}});
            let text = summary(&review, &change, &snapshot, None).render();
            assert!(text.chars().count() <= SUMMARY_LIMIT, "{text}");
            assert!(text.contains(&name), "{text}");
            if change.target().is_some() || matches!(change, Change::Edit { .. }) {
                assert!(
                    text.contains("first") && text.contains(".last.example"),
                    "{text}"
                );
            }
            assert_eq!(
                change.target().is_some(),
                text.contains("loses wider access"),
                "{text}"
            );
        }
    }
}
