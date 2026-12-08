use super::{Change, InstallApprovalWrite, Proposal, Work, SET};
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
    approved: Proposal,
    approval: Option<Box<InstallApprovalWrite>>,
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
                HubPreview::Shared(body, Box::new(local))
            }
            local => local,
        })
    }

    async fn remember_noop(&self, bytes: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
        if let Some(approval) = self.approval.clone() {
            let reply: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
            let now = self.approved.now;
            self.work
                .db(move |store| {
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
                let mut args = saved["edit"].clone();
                args["request_key"] = json!(this.key);
                let change = Change::decode(args)?;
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
            // A peer already applied this selection; record approval without appending another entry.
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
        let mut latest = self
            .work
            .propose(change, approved.now, approved.connect_ref(), deadline)
            .await?;
        latest.omit_connection_needs();
        if latest
            .selection
            .digest()
            .map_err(entorhinal_core::RegistryError::from)?
            != approved_digest
            || latest.selection.incarnations != approved.selection.incarnations
            || latest.stamp != approved.stamp
            || latest.update_review != approved.update_review
        {
            return Err(Proposal::stale());
        }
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
    pub(crate) async fn hub_install_target(
        &self,
        log: Arc<dyn SharedLog>,
        install: HubInstall<'_>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let sql = self.served_hub_sql();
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
            work: self.install_work(),
            key: install.key.to_owned(),
            principal: install.principal.to_owned(),
            approved,
            approval,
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
                        install.change,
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
