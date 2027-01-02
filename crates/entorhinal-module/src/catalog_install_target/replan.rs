use super::{Change, InstallApprovalWrite, Proposal, ReviewUse, Work, SET};
use crate::hub_identity_log::{SharedLog, TargetAppend, TargetReplan};
use crate::hub_write::{self, Replanned};
use crate::shared_write::{preview_local, HubPreview};
use crate::{invalid_params, HandlerError, ProjectsHandler};
use entorhinal_core::{HubContinuation, RegistryStore};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

const ALREADY_APPLIED: &str = "already_applied";

struct Confirmed {
    work: Work,
    key: String,
    principal: String,
    change: Change,
    approved: Proposal,
    approval: Option<Box<InstallApprovalWrite>>,
    clock: fn() -> i64,
}

#[cfg(test)]
pub(crate) fn batch_replan_for_test(
    work: Work,
    change: Change,
    approved: Proposal,
) -> TargetReplan {
    Arc::new(Confirmed {
        clock: work.clock,
        key: change.request_key.clone(),
        principal: "entorhinal".into(),
        work,
        change,
        approved,
        approval: None,
    })
    .replan()
}

impl Confirmed {
    fn preview(
        &self,
        store: &RegistryStore,
        membership: &super::InstallMembership,
        change: Change,
        proposal: &Proposal,
        id: &str,
    ) -> Result<HubPreview, HandlerError> {
        if let Some(approval) = &self.approval {
            store.catalog_check_fleet_proposal_request(approval)?;
        }
        let writer = store.with_principal(&self.principal);
        let preview = preview_local(store, id, None, None, self.approved.now, || {
            membership.with(true, |membership| {
                Ok(proposal.apply(&writer, change, membership, self.approved.now)?)
            })
        })?;
        Ok(match preview {
            HubPreview::Shared(body, local) => {
                let mut local = local.with_install_approval(self.approval.clone());
                local.install_replan = Some(json!(self.approved));
                local.review_fence = self.approved.review_fence.clone();
                HubPreview::Shared(body, Box::new(local))
            }
            local => local,
        })
    }

    async fn remember_noop(&self, bytes: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        if let Some(approval) = self.approval.clone() {
            let reply: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
            let now = self.approved.now;
            let review = self.approved.review_fence.clone();
            let clock = self.clock;
            self.work
                .db(move |store| {
                    if let Some(review) = review {
                        return Ok(store.catalog_record_fenced_install_noop(
                            &approval, &review, &reply, clock,
                        )?);
                    }
                    let digest = reply["result"]["pin_digest"]
                        .as_str()
                        .expect("target reply has a digest");
                    Ok(store
                        .catalog_record_local_install_approval(&approval, digest, &reply, now)?)
                })
                .await?;
        }
        Ok(bytes)
    }

    fn replan(self: &Arc<Self>) -> TargetReplan {
        let this = self.clone();
        Arc::new(move |saved, id, deadline| {
            let this = this.clone();
            Box::pin(async move {
                let change = if this.approved.review_fence.is_some()
                    && !this.change.update_roots.is_empty()
                {
                    // Batch entries carry only the resolved selection. The caller
                    // supplies the change from the fenced review, including on resume.
                    this.change.clone()
                } else {
                    let mut args = saved["edit"].clone();
                    args["request_key"] = json!(this.key);
                    Change::decode(args)?
                };
                let planned = timeout_at(deadline, this.recompute(change.clone(), deadline))
                    .await
                    .map_err(|_| crate::catalog_sql::expired("replan computer install target"))?;
                let proposal = match planned {
                    Ok(proposal) => proposal,
                    Err(error) => return Ok(Replanned::Refused(error)),
                };
                let membership = this.work.membership(deadline).await;
                let work = this.work.clone();
                let result = timeout_at(
                    deadline,
                    work.db(move |store| this.preview(&store, &membership, change, &proposal, &id)),
                )
                .await
                .map_err(|_| crate::catalog_sql::expired("replan computer install target"))?;
                Ok(match result {
                    Ok(HubPreview::Shared(body, local)) => Replanned::WithLocal(body, local),
                    Ok(HubPreview::Local(reply)) => Replanned::Refused(HandlerError {
                        code: ALREADY_APPLIED.into(),
                        message: "computer install selection is already applied".into(),
                        detail: Some(serde_json::from_slice(&reply).map_err(invalid_params)?),
                    }),
                    Err(error) => Replanned::Refused(error),
                })
            })
        })
    }

    async fn recompute(&self, change: Change, deadline: Instant) -> Result<Proposal, HandlerError> {
        let approved = &self.approved;
        if approved.review_fence.is_some() || approved.automatic.is_some() {
            // Neither a fresh resolution nor legacy consumer facts can stand
            // in for the proposal bound to the review. The preview transaction
            // checks its exact base and trust against the current log head.
            return Ok(approved.clone());
        }
        let current = self
            .work
            .db(|store| Ok(store.catalog_install_selection()?))
            .await?;
        let digest = current
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?;
        let approved_digest = approved
            .selection
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?;
        let kept_match = |latest: &super::InstallSelection| {
            approved
                .selection
                .incarnations
                .iter()
                .all(|(name, stamp)| latest.incarnations.get(name) == Some(stamp))
        };
        if digest != approved.base_pin_digest && digest == approved_digest && kept_match(&current) {
            // A peer already selected these packages. Only a new approved
            // connection reference can still require an entry.
            let mut noop = approved.clone();
            return self
                .work
                .db(move |store| {
                    noop.base_pin_digest = digest;
                    noop.base_incarnation_digest = current.incarnation_digest();
                    noop.confirmation_stamp =
                        store.catalog_install_confirmation_stamp(&current.closure)?;
                    noop.selection = current;
                    noop.update_review = None;
                    Ok(noop)
                })
                .await;
        }
        let edit = change.edit();
        let review_use = if approved.persona_review().is_some() {
            ReviewUse::App
        } else {
            ReviewUse::TextCard {
                picks_grant: approved.picks_grant,
                words: false,
            }
        };
        let mut latest = self
            .work
            .propose(
                change,
                approved.now,
                approved.connect_ref(),
                deadline,
                review_use,
            )
            .await?;
        latest.omit_connection_needs();
        let approved_review = self
            .approval
            .as_ref()
            .is_some_and(|approval| approval.review.is_some());
        if latest
            .selection
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?
            != approved_digest
            || latest.selection.incarnations != approved.selection.incarnations
            || latest.stamp != approved.stamp
            || latest.update_review != approved.update_review
            || (approved_review
                && (!latest.review_flows().eq(approved.review_flows())
                    || latest.persona_review() != approved.persona_review()))
        {
            return Err(Proposal::stale());
        }
        for root in &mut latest.selection.pins {
            if !edit.add.iter().any(|a| a.name == root.name)
                && !edit
                    .update
                    .as_ref()
                    .is_some_and(|update| update.name == root.name)
            {
                continue;
            }
            if let Some(approved) = approved
                .selection
                .pins
                .iter()
                .find(|pin| pin.name == root.name)
            {
                root.installed_by = approved.installed_by;
                root.card_id.clone_from(&approved.card_id);
            }
        }
        latest
            .approved_connect_refs
            .clone_from(&approved.approved_connect_refs);
        Ok(latest)
    }
}

pub(crate) struct HubInstall<'a> {
    pub key: &'a str,
    pub digest: &'a str,
    pub principal: &'a str,
    pub change: Change,
    pub approval: Option<(Proposal, Option<Box<InstallApprovalWrite>>)>,
    pub saved: Option<HubContinuation>,
}

impl ProjectsHandler {
    pub(crate) async fn commit_fleet_proposal(
        &self,
        change: Change,
        mut proposal: Proposal,
        approval: InstallApprovalWrite,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let work = self.install_work();
        let key = change.request_key.clone();
        let digest = change.digest()?;
        let (hub, reply, saved) = work
            .db_until(deadline, "catalog install receipt", {
                let key = key.clone();
                let digest = digest.clone();
                move |store| {
                    let hub = store.hub_log_base()?.is_some();
                    let reply = if hub {
                        store.hub_local_reply(&key, &digest)?
                    } else {
                        store.catalog_cached_install_request(&key, &digest)?
                    };
                    Ok((
                        hub,
                        reply,
                        if hub {
                            store
                                .hub_install_continuation(&key)?
                                .filter(|saved| saved.install_replan.is_some())
                        } else {
                            None
                        },
                    ))
                }
            })
            .await?;
        if let Some(reply) = reply {
            return Ok(reply);
        }
        self.health.hub.require_not_seeding()?;
        if self
            .health
            .hub
            .movement
            .join_applying
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(HandlerError::new("hub_not_ready", "joining another hub"));
        }
        let _proof_guard = if proposal.serializes_review() {
            let guard = timeout_at(deadline, self.install_review_commit.clone().lock_owned())
                .await
                .map_err(|_| crate::catalog_sql::expired("commit computer install review"))?;
            if saved.is_none()
                && work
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
            Some(guard)
        } else {
            None
        };
        proposal.omit_connection_needs();
        let now = (self.clock)();
        let reply = if hub {
            let log = self.hub_shared_log.lock().unwrap().clone().ok_or_else(|| {
                HandlerError::new("hub_not_ready", "hub identity writer is not installed")
            })?;
            Box::pin(self.hub_install_target(
                log,
                HubInstall {
                    key: &key,
                    digest: &digest,
                    principal: "entorhinal",
                    change,
                    approval: Some((proposal, Some(Box::new(approval)))),
                    saved,
                },
                deadline,
            ))
            .await?
        } else {
            let membership = work.membership(deadline).await;
            let clock = self.clock;
            let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| crate::catalog_sql::expired("commit computer install"))?;
            let health = self.health.clone();
            work.db_until(deadline, "write computer install", move |store| {
                let _writer = writer;
                if store.identity_log_status()?.state != "disabled" {
                    return Err(HandlerError::new(
                        "hub_not_ready",
                        "install requires the installed hub log",
                    ));
                }
                let reply = membership.with(false, |membership| {
                    proposal
                        .apply_with_review_fence(
                            &store.with_principal("entorhinal"),
                            change,
                            membership,
                            Some(&approval),
                            now,
                            Some(clock),
                        )
                        .map_err(HandlerError::from)
                })?;
                health.catalog.refresh_default_install_failures(&store);
                Ok(reply)
            })
            .await?
        };
        self.commits.notify_waiters();
        self.record_mutation(Ok(reply))
    }

    pub(crate) async fn hub_install_target(
        &self,
        log: Arc<dyn SharedLog>,
        install: HubInstall<'_>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.install_work()
            .hub_install_target(log, install, deadline)
            .await
    }
}

impl Work {
    pub(super) async fn hub_install_target(
        &self,
        log: Arc<dyn SharedLog>,
        install: HubInstall<'_>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let sql = &self.hub_sql;
        let attempt = sql.attempt(install.key, deadline).await?;
        let (approved, approval) = if let Some(saved) = install.saved {
            let approval = saved.install_approval().cloned().map(Box::new);
            let approved =
                serde_json::from_value(saved.install_replan.expect("target proof was checked"))
                    .map_err(invalid_params)?;
            (approved, approval)
        } else {
            install.approval.ok_or_else(|| {
                HandlerError::new(
                    "operator_approval_required",
                    "computer install plan was not confirmed",
                )
            })?
        };
        let confirmed = Arc::new(Confirmed {
            work: self.clone(),
            key: install.key.to_owned(),
            principal: install.principal.to_owned(),
            change: install.change,
            approved,
            approval,
            clock: self.clock,
        });
        let (expected, body, continuation) = if let Some(attempt) = attempt {
            (attempt.write.expected, json!({"op": SET}), None)
        } else {
            log.catch_up(deadline).await?;
            let expected = log.applied(deadline).await?;
            let membership = confirmed.work.membership(deadline).await;
            let plan = confirmed.clone();
            match sql
                .run(deadline, "preview_hub_install", move |store| {
                    plan.preview(
                        store,
                        &membership,
                        plan.change.clone(),
                        &plan.approved,
                        &hub_write::new_op_id()?,
                    )
                })
                .await?
            {
                HubPreview::Local(reply) => {
                    return timeout_at(deadline, confirmed.remember_noop(reply))
                        .await
                        .map_err(|_| {
                            crate::catalog_sql::expired("record computer install approval")
                        })?
                }
                HubPreview::Shared(body, local) => (expected, body, Some(local)),
            }
        };
        match log
            .append_target(
                TargetAppend {
                    key: install.key,
                    digest: install.digest,
                    expected,
                    body,
                    continuation: continuation.as_deref(),
                    replan: confirmed.replan(),
                },
                deadline,
            )
            .await
        {
            Err(error) if error.code == ALREADY_APPLIED => {
                let reply = error.detail.expect("install noop has reply");
                timeout_at(
                    deadline,
                    confirmed.remember_noop(reply.to_string().into_bytes()),
                )
                .await
                .map_err(|_| crate::catalog_sql::expired("record computer install approval"))?
            }
            result => result,
        }
    }
}
