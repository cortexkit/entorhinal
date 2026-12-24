//! Background classification and application of the same review shown by the apps.

use super::{
    replan::HubInstall, review_v2, Change, InstallApprovalWrite, Proposal, Work, BUDGET, SET,
};
use crate::{catalog_sql, HandlerError};
use entorhinal_catalog::semver::Version;
use entorhinal_core::{
    catalog_auto_updates::{
        changed, AutomaticInstall, FailedActivation, ManualReason, Setting, Verdict, TRIED_OP,
    },
    catalog_install_target::{InstallApprovalSource, InstallUpdate},
    catalog_updates::Offer,
};
use std::collections::BTreeSet;
use tokio::time::{timeout_at, Instant};

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;

fn same_major(from: &str, to: &str) -> bool {
    from.parse::<Version>()
        .ok()
        .zip(to.parse::<Version>().ok())
        .is_some_and(|(from, to)| from.major == to.major)
}

fn manual(reason: ManualReason) -> (Verdict, Option<review_v2::Built>) {
    (Verdict::manual(reason), None)
}

fn automatic_after(published: Option<&str>) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(published?)
        .ok()?
        .timestamp_millis()
        .checked_add(DAY_MS)
}

fn too_new(at: i64) -> (Verdict, Option<review_v2::Built>) {
    (
        Verdict {
            automatic_after_ms: Some(at),
            ..Verdict::manual(ManualReason::TooNew)
        },
        None,
    )
}

fn review_change(offer: &Offer) -> review_v2::ReviewChange {
    review_v2::ReviewChange::Update(review_v2::ReviewUpdate::Single(InstallUpdate {
        name: offer.pin.name.clone(),
        version: Some(offer.pin.version.clone()),
        commit: None,
        content_sha256: None,
    }))
}

impl Work {
    #[cfg(test)]
    pub(crate) async fn build_automatic_review_for_test(
        &self,
        change: &review_v2::ReviewChange,
        connect_ref: &str,
    ) -> Result<(review_v2::Built, BTreeSet<(String, String)>), HandlerError> {
        let review = self
            .build_update_review(
                change,
                &review_v2::Binding::default(),
                connect_ref,
                (self.clock)(),
                Instant::now() + BUDGET,
                true,
            )
            .await?;
        Ok((review.built, review.no_new_asks))
    }

    #[cfg(test)]
    pub(crate) async fn commit_prepared_automatic_for_test(
        &self,
        change: Change,
        next: super::InstallSelection,
        authorization: AutomaticInstall,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + BUDGET;
        let work = self.with_current_residence();
        let pins = next.closure.clone();
        let (base, stamp) = work
            .db_until(deadline, "test automatic update inputs", move |store| {
                Ok((
                    store.catalog_install_selection()?,
                    store.catalog_install_confirmation_stamp(&pins)?,
                ))
            })
            .await?;
        work.commit_automatic(
            change,
            Proposal {
                base_pin_digest: base
                    .digest()
                    .map_err(entorhinal_core::RegistryError::from)?,
                base_incarnation_digest: base.incarnation_digest(),
                selection: next,
                confirmation_stamp: stamp,
                stamp: String::new(),
                summary: String::new(),
                now: (work.clock)(),
                review_detail: None,
                update_review: None,
                third_party: vec![],
                added: vec![],
                approved_connect_refs: Default::default(),
                picks_grant: false,
                review_fence: None,
                automatic: Some(authorization),
            },
            InstallApprovalWrite {
                source: InstallApprovalSource::Automatic,
                packages: vec![],
                review: None,
                tool_request: None,
            },
            deadline,
        )
        .await
    }

    pub(super) async fn record_automatic_activation_failure(
        &self,
        (pin_digest, incarnation_digest): (String, String),
        error: &HandlerError,
    ) -> Result<(), HandlerError> {
        use crate::hub_write::{self, Replanned};
        use crate::shared_write::{preview_local, HubPreview};
        if !matches!(
            error.code.as_str(),
            "consumer_refused" | "activation_blocked"
        ) {
            return Ok(());
        }
        let work = self.with_current_residence();
        let deadline = Instant::now() + BUDGET;
        let Some(computer) = work.computer(deadline).await else {
            return Ok(());
        };
        let packages = error
            .detail
            .as_ref()
            .and_then(|detail| detail["refusals"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|row| {
                let name = row["package"].as_str().or_else(|| row["name"].as_str())?;
                Some((name.to_owned(), row["version"].as_str().map(str::to_owned)))
            })
            .collect();
        let failure = FailedActivation {
            pin_digest,
            incarnation_digest,
            packages,
            computer,
        };
        let checked = failure.clone();
        let (hub, pending) = work
            .db_until(deadline, TRIED_OP, move |store| {
                Ok((
                    store.hub_log_base()?.is_some(),
                    store.catalog_has_automatic_activation_failure(&checked)?,
                ))
            })
            .await?;
        if !pending {
            return Ok(());
        }
        let now = (self.clock)();
        if hub {
            let log = self.shared_log.lock().unwrap().clone().ok_or_else(|| {
                HandlerError::new("hub_not_ready", "hub identity writer is not installed")
            })?;
            log.catch_up(deadline).await?;
            let head = log.applied(deadline).await?;
            let preview = move |store: &entorhinal_core::RegistryStore, entry_id: &str| {
                preview_local(store, entry_id, None, None, now, || {
                    Ok(store
                        .with_principal("entorhinal")
                        .catalog_record_automatic_activation_failure(&failure, now)?)
                })
            };
            let planned = preview.clone();
            let op_id = hub_write::new_op_id()?;
            let id = op_id.clone();
            let HubPreview::Shared(body, local) = work
                .hub_sql
                .run(deadline, TRIED_OP, move |store| planned(store, &id))
                .await?
            else {
                return Ok(());
            };
            let digest = hub_write::params_digest(TRIED_OP, &body)?;
            log.append_local(
                &op_id,
                &digest,
                head,
                body,
                Some(&local),
                std::sync::Arc::new(move |store, _, id| {
                    Ok(match preview(store, id) {
                        Ok(HubPreview::Shared(body, local)) => Replanned::WithLocal(body, local),
                        Ok(HubPreview::Local(_)) => Replanned::Refused(HandlerError::new(
                            "plan_stale",
                            "the activation failure is no longer pending",
                        )),
                        Err(error) => Replanned::Refused(error),
                    })
                }),
                deadline,
            )
            .await?;
        } else {
            let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| catalog_sql::expired(TRIED_OP))?;
            work.db_until(deadline, TRIED_OP, move |store| {
                let _writer = writer;
                if store.identity_log_status()?.state != "disabled" {
                    return Err(HandlerError::new(
                        "hub_not_ready",
                        "the shared registry is not ready",
                    ));
                }
                Ok(store
                    .with_principal("entorhinal")
                    .catalog_record_automatic_activation_failure(&failure, now)?)
            })
            .await?;
        }
        self.commits.notify_waiters();
        Ok(())
    }

    fn with_current_residence(&self) -> Self {
        let mut work = self.clone();
        work.residence = self
            .shared_residence
            .lock()
            .unwrap()
            .as_ref()
            .map(|running| running.service.clone());
        work
    }

    async fn switch(&self, deadline: Instant) -> Result<Option<Setting>, HandlerError> {
        let hub_ready = self
            .residence
            .as_ref()
            .is_some_and(|residence| residence.ready());
        self.db_until(deadline, "read automatic updates switch", move |store| {
            Ok(store.catalog_current_auto_updates(hub_ready)?)
        })
        .await
    }

    async fn computer(&self, deadline: Instant) -> Option<String> {
        if let Some(machine) = &self.machine_id {
            if crate::hub_membership::box_id(machine) {
                return Some(machine.clone());
            }
        }
        self.hub_switch
            .as_ref()?
            .local_box(deadline)
            .await
            .ok()
            .filter(|machine| crate::hub_membership::box_id(machine))
    }

    async fn classify(
        &self,
        offer: &Offer,
        now: i64,
        deadline: Instant,
    ) -> Result<(Verdict, Option<review_v2::Built>), HandlerError> {
        use ManualReason::*;
        if !same_major(&offer.from_version, &offer.pin.version) {
            return Ok(manual(Major));
        }
        let (unapproved, tried, published) = self
            .db_until(deadline, "read offered release facts", {
                let pin = offer.pin.clone();
                let certified = offer.first_party;
                move |store| Ok(store.catalog_auto_update_facts(&pin, certified)?)
            })
            .await?;
        let Some(after) = automatic_after(published.as_deref()) else {
            return Ok(manual(ReviewIncomplete));
        };
        if now < after {
            return Ok(too_new(after));
        }
        if unapproved {
            return Ok(manual(Publisher));
        }
        if tried {
            return Ok(manual(Tried));
        }
        let change = review_change(offer);
        let review = match timeout_at(
            deadline,
            self.build_update_review(
                &change,
                &review_v2::Binding::default(),
                &entorhinal_core::catalog_agent::mint_connect_ref()?,
                now,
                deadline,
                true,
            ),
        )
        .await
        {
            Ok(Ok(review)) => review,
            Ok(Err(error)) if error.code == "package_in_use" => return Ok(manual(Removes)),
            _ => return Ok(manual(ReviewIncomplete)),
        };
        let body = &review.built.body;
        let proposal = &review.built.proposal;
        if body["complete"] != true
            || format!(
                "{}:{}",
                proposal.base_pin_digest, proposal.base_incarnation_digest
            ) != offer.base
        {
            return Ok(manual(ReviewIncomplete));
        }
        if !proposal.selection.closure.iter().any(|pin| {
            pin.name == offer.pin.name
                && pin.version == offer.pin.version
                && pin.same_content(&offer.pin)
        }) {
            return Ok(manual(ReviewIncomplete));
        }
        let leaving = !review.old.leaving(&proposal.selection).is_empty();
        let mut facts = Vec::new();
        for (old, pin) in changed(&review.old, &proposal.selection) {
            let Some((_, certified)) = review
                .candidates
                .get(&(pin.name.clone(), pin.version.clone()))
            else {
                return Ok(manual(ReviewIncomplete));
            };
            if !body["packages"].as_array().is_some_and(|rows| {
                rows.iter()
                    .any(|row| row["name"] == pin.name && row["version"] == pin.version)
            }) {
                return Ok(manual(ReviewIncomplete));
            }
            let certified = *certified;
            let lookup = pin.clone();
            let (unapproved, tried, published) = self
                .db_until(deadline, "read reviewed release facts", move |store| {
                    Ok(store.catalog_auto_update_facts(&lookup, certified)?)
                })
                .await?;
            let Some(after) = automatic_after(published.as_deref()) else {
                return Ok(manual(ReviewIncomplete));
            };
            facts.push(ReleaseFacts {
                first_party: certified,
                major_changed: old.is_some_and(|old| !same_major(&old.version, &pin.version)),
                after,
                unapproved: unapproved || !certified && old.is_none(),
                tried,
                asks: !certified
                    && !review
                        .no_new_asks
                        .contains(&(pin.name.clone(), pin.version.clone())),
            });
        }
        if facts.is_empty() {
            return Ok(manual(ReviewIncomplete));
        }
        let verdict = eligibility(body, &facts, now, leaving, review.manual_needs);
        Ok((
            verdict,
            (verdict.automatic == Some(true)).then_some(review.built),
        ))
    }

    pub(crate) async fn check_automatic_updates(&self) -> Result<(), HandlerError> {
        let initial = self.with_current_residence();
        let deadline = Instant::now() + BUDGET;
        let to_check = initial
            .db_until(deadline, "read automatic update offers", |store| {
                Ok(store.catalog_auto_update_offers()?)
            })
            .await?;
        for offer in to_check {
            let work = self.with_current_residence();
            let deadline = Instant::now() + BUDGET;
            // An earlier offer may have moved the shared closure. Classify
            // only the release still offered against that new base.
            let name = offer.pin.name;
            let Some(offer) = work
                .db_until(deadline, "recheck automatic update offer", move |store| {
                    Ok(store
                        .catalog_auto_update_offers()?
                        .into_iter()
                        .find(|offer| offer.pin.name == name))
                })
                .await?
            else {
                continue;
            };
            let setting = work.switch(deadline).await?;
            let now = (work.clock)();
            let (verdict, built) = match work.classify(&offer, now, deadline).await {
                Ok(result) => result,
                Err(_) => manual(ManualReason::ReviewIncomplete),
            };
            let save = offer.clone();
            work.db_until(
                Instant::now() + BUDGET,
                "save automatic update verdict",
                move |store| Ok(store.catalog_save_auto_update_verdict(&save, verdict)?),
            )
            .await?;
            work.commits.notify_waiters();
            let (Some(built), Some(setting)) = (built, setting.filter(|setting| setting.on)) else {
                continue;
            };
            let deadline = Instant::now() + BUDGET;
            let Some(computer) = work.computer(deadline).await else {
                continue;
            };
            if let Err(error) = work
                .apply_automatic(&offer, built, setting, computer, deadline)
                .await
            {
                tracing::debug!(package = %offer.pin.name, code = %error.code, message = %error.message, "automatic update did not commit");
            }
        }
        Ok(())
    }

    async fn apply_automatic(
        &self,
        offer: &Offer,
        built: review_v2::Built,
        setting: Setting,
        computer: String,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let change = review_change(offer);
        let key = format!("automatic-update:{}", crate::hub_write::new_op_id()?);
        let edit = change.change(&key)?;
        let mut proposal = built.proposal;
        let first_party: BTreeSet<_> = built.body["packages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["publisher"]["first_party"] == true)
            .filter_map(|row| row["name"].as_str().map(str::to_owned))
            .collect();
        proposal.automatic = Some(AutomaticInstall {
            switch_position: setting.log_position,
            switch_fleet: setting.fleet,
            package: offer.pin.name.clone(),
            version: offer.pin.version.clone(),
            review_digest: built.digest,
            computer,
            first_party,
        });
        let guard = if proposal.serializes_review() {
            let guard = timeout_at(deadline, self.review_commit.lock())
                .await
                .map_err(|_| catalog_sql::expired("commit automatic install review"))?;
            if self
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
        let approval = self
            .legacy_proof(
                &edit,
                &change,
                &mut proposal,
                InstallApprovalSource::Automatic,
                None,
                deadline,
            )
            .await?;
        proposal.omit_connection_needs();
        self.commit_automatic(edit, proposal, approval, deadline)
            .await?;
        drop(guard);
        self.commits.notify_waiters();
        Ok(())
    }

    async fn commit_automatic(
        &self,
        change: Change,
        proposal: Proposal,
        approval: InstallApprovalWrite,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.health.hub.require_not_seeding()?;
        let hub = self
            .db_until(deadline, "check automatic update backend", |store| {
                Ok(store.hub_log_base()?.is_some())
            })
            .await?;
        if hub {
            if !self
                .residence
                .as_ref()
                .is_some_and(|residence| residence.ready())
            {
                return Err(HandlerError::new(
                    "hub_not_ready",
                    "the shared registry is not ready",
                ));
            }
            let log = self.shared_log.lock().unwrap().clone().ok_or_else(|| {
                HandlerError::new("hub_not_ready", "hub identity writer is not installed")
            })?;
            let key = change.request_key.clone();
            let digest = change.digest()?;
            self.hub_install_target(
                log,
                HubInstall {
                    key: &key,
                    digest: &digest,
                    principal: "entorhinal",
                    change,
                    approval: Some((proposal, Some(Box::new(approval)))),
                    saved: None,
                },
                deadline,
            )
            .await?;
        } else {
            let membership = self.membership(deadline).await;
            let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| catalog_sql::expired(SET))?;
            let now = (self.clock)();
            self.db_until(deadline, "write automatic update", move |store| {
                let _writer = writer;
                if store.identity_log_status()?.state != "disabled" {
                    return Err(HandlerError::new(
                        "hub_not_ready",
                        "the shared registry is not ready",
                    ));
                }
                membership.with(false, |membership| {
                    Ok(proposal.apply_approved(
                        &store.with_principal("entorhinal"),
                        change,
                        membership,
                        Some(&approval),
                        now,
                    )?)
                })
            })
            .await?;
        }
        Ok(())
    }
}

struct ReleaseFacts {
    first_party: bool,
    major_changed: bool,
    after: i64,
    unapproved: bool,
    tried: bool,
    asks: bool,
}

fn eligibility(
    body: &serde_json::Value,
    facts: &[ReleaseFacts],
    now: i64,
    leaving: bool,
    manual_needs: bool,
) -> Verdict {
    use ManualReason::*;
    if facts.iter().any(|facts| facts.major_changed) {
        return Verdict::manual(Major);
    }
    if let Some(after) = facts
        .iter()
        .map(|facts| facts.after)
        .filter(|after| *after > now)
        .max()
    {
        return too_new(after).0;
    }
    if facts.iter().any(|facts| facts.unapproved) {
        return Verdict::manual(Publisher);
    }
    if body.get("picks").is_some() {
        return Verdict::manual(Picks);
    }
    if manual_needs {
        return Verdict::manual(Needs);
    }
    if leaving {
        return Verdict::manual(Removes);
    }
    if facts.iter().any(|facts| !facts.first_party && facts.asks) {
        return Verdict::manual(Asks);
    }
    if facts.iter().any(|facts| facts.tried) {
        return Verdict::manual(Tried);
    }
    Verdict {
        automatic: Some(true),
        ..Verdict::default()
    }
}
