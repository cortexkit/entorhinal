use super::{DefaultWork, HubPreview};
use crate::catalog_install_target::review_v2::signed_default_review_required;
use crate::catalog_install_target::{
    prepared_packages, Change, InstalledBy, ReviewUse, DEFAULT_CAPABILITY_MISSING, SET,
};
use crate::hub_identity_log::TargetAppend;
use crate::hub_write::{new_op_id, params_digest, Replanned};
use crate::{catalog_sql, encode_result, invalid_params, HandlerError};
use entorhinal_catalog::defaults::InstallEntry;
use entorhinal_core::catalog_default_install::Failure;
use entorhinal_core::catalog_install_target::InstallPinRequest;
use entorhinal_core::RegistryStore;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

const SKIPPED: &str = "default_install_already_handled";

impl DefaultWork {
    #[cfg(test)]
    pub(crate) async fn reconcile_signed_installs(&self) -> Result<(), HandlerError> {
        self.reconcile_signed_installs_except(&[], &[])
            .await
            .map(|_| ())
    }

    /// Installs the pending signed defaults. Packages held for a person are
    /// not retried, and the original refusal stays recorded. Capability skips
    /// stay pending but unrecorded, so another computer can install them or
    /// this one can retry when its providers change.
    pub(crate) async fn reconcile_signed_installs_except(
        &self,
        held: &[Failure],
        capability_skipped: &[(String, String)],
    ) -> Result<Vec<(String, String)>, HandlerError> {
        let entries = self
            .sql
            .run(
                Instant::now() + Duration::from_secs(3),
                "read signed default installs",
                |store| Ok(store.pending_default_installs()?),
            )
            .await?;
        let pass = self.for_pass();
        let mut failures = Vec::new();
        let mut skipped = Vec::new();
        for entry in entries {
            if let Some(failure) = held
                .iter()
                .find(|failure| failure.name == entry.name && failure.version == entry.version)
            {
                failures.push(failure.clone());
                continue;
            }
            if capability_skipped
                .iter()
                .any(|(name, version)| *name == entry.name && *version == entry.version)
            {
                skipped.push((entry.name, entry.version));
                continue;
            }
            let deadline = Instant::now() + Duration::from_secs(30);
            let result = timeout_at(deadline, pass.apply_signed_install(entry.clone(), deadline))
                .await
                .unwrap_or_else(|_| Err(catalog_sql::expired(SET)));
            match result {
                Ok(()) => (),
                Err(error) if error.code == SKIPPED => (),
                Err(error) if error.code == DEFAULT_CAPABILITY_MISSING => {
                    skipped.push((entry.name, entry.version));
                }
                Err(error) => failures.push(Failure {
                    name: entry.name,
                    version: entry.version,
                    module_id: super::super::failure_module(&error),
                    code: error.code,
                }),
            }
        }
        let health = self.health.clone();
        let changed = self
            .sql
            .run(
                Instant::now() + Duration::from_secs(3),
                "record signed default install failures",
                move |store| {
                    let changed = store.record_default_install_failures(&failures)?;
                    health.catalog.refresh_default_install_failures(store);
                    Ok(changed)
                },
            )
            .await?;
        if changed {
            self.work.commits.notify_waiters();
        }
        Ok(skipped)
    }

    fn check_install_fleet(&self) -> Result<(), HandlerError> {
        self.health.hub.require_not_seeding()?;
        if self
            .health
            .hub
            .movement
            .join_applying
            .load(Ordering::Acquire)
        {
            return Err(super::hub_not_ready());
        }
        Ok(())
    }

    async fn apply_signed_install(
        &self,
        entry: InstallEntry,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.check_install_fleet()?;
        let digest = params_digest(SET, &json!({"signed_default":entry}))?;
        let (hub, key) = self
            .sql
            .run(deadline, "signed default install receipt", {
                let digest = digest.clone();
                move |store| {
                    if store.pending_hub_join()?.is_some() {
                        return Err(super::hub_not_ready());
                    }
                    let hub = store.identity_log_status()?.state;
                    let key = store
                        .open_hub_attempts("local:catalog.install_target_set")?
                        .into_iter()
                        .find(|attempt| attempt.write.params_digest == digest)
                        .map(|attempt| attempt.write.request_key);
                    Ok((hub, key))
                }
            })
            .await?;
        let plan = SignedInstall {
            work: self.clone(),
            entry,
            key: key.map_or_else(new_op_id, Ok)?,
            digest,
        };
        if hub == "disabled" {
            if self.health.hub.movement.connection().hub.is_some() {
                return Err(super::hub_not_ready());
            }
            let Some(request) = plan.request(deadline).await? else {
                return Ok(());
            };
            let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| catalog_sql::expired(SET))?;
            let now = (self.clock)();
            let reply = self
                .sql
                .run(deadline, "write signed default install", move |store| {
                    let _writer = writer;
                    plan.work.check_install_fleet()?;
                    if plan.work.health.hub.movement.connection().hub.is_some()
                        || store.pending_hub_join()?.is_some()
                        || store.identity_log_status()?.state != "disabled"
                    {
                        return Err(super::hub_not_ready());
                    }
                    plan.write(store, request, now)
                })
                .await?;
            return self.signed_install_reply(reply);
        }
        if hub != "enabled" {
            return Err(super::hub_not_ready());
        }
        let log = self
            .log
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(super::hub_not_ready)?;
        let (expected, body, local) =
            if let Some(attempt) = self.sql.attempt(&plan.key, deadline).await? {
                (attempt.write.expected, json!({"op":SET}), None)
            } else {
                log.catch_up(deadline).await?;
                let expected = log.applied(deadline).await?;
                match plan.preview(new_op_id()?, deadline).await? {
                    HubPreview::Local(reply) => return self.signed_install_reply(reply),
                    HubPreview::Shared(body, local) => (expected, body, Some(local)),
                }
            };
        let replan = plan.clone();
        let reply = log
            .append_target(
                TargetAppend {
                    key: &plan.key,
                    digest: &plan.digest,
                    expected,
                    body,
                    continuation: local.as_deref(),
                    replan: Arc::new(move |_, id, deadline| {
                        let plan = replan.clone();
                        Box::pin(async move {
                            Ok(match plan.preview(id, deadline).await {
                                Ok(HubPreview::Shared(body, local)) => {
                                    Replanned::WithLocal(body, local)
                                }
                                Ok(HubPreview::Local(_)) => Replanned::Refused(HandlerError::new(
                                    SKIPPED,
                                    "the fleet already handled this default",
                                )),
                                Err(error) => Replanned::Refused(error),
                            })
                        })
                    }),
                },
                deadline,
            )
            .await?;
        self.signed_install_reply(reply)
    }

    fn signed_install_reply(&self, reply: Vec<u8>) -> Result<(), HandlerError> {
        let reply: Value = serde_json::from_slice(&reply).map_err(invalid_params)?;
        if let Some(error) = reply.get("error") {
            return Err(HandlerError {
                code: error["code"].as_str().unwrap_or("storage_error").into(),
                message: error["message"]
                    .as_str()
                    .unwrap_or("signed default install refused")
                    .into(),
                detail: error.get("detail").cloned(),
            });
        }
        if reply["result"]["noop"] == false {
            self.work.commits.notify_waiters();
        }
        Ok(())
    }
}

#[derive(Clone)]
struct SignedInstall {
    work: DefaultWork,
    entry: InstallEntry,
    key: String,
    digest: String,
}

impl SignedInstall {
    async fn request(&self, deadline: Instant) -> Result<Option<InstallPinRequest>, HandlerError> {
        let entry = self.entry.clone();
        if !self
            .work
            .sql
            .run(deadline, "check fleet default history", move |store| {
                Ok(store.pending_default_installs()?.contains(&entry))
            })
            .await?
        {
            return Ok(None);
        }
        let change = Change::single(
            self.key.clone(),
            self.entry.name.clone(),
            Some(self.entry.version.clone()),
        )?;
        let work = &self.work.work;
        let now = (self.work.clock)();
        let (old, plan) = work
            .resolve_signed_default_change(&change, now, deadline)
            .await?;
        // A locked dependency at any version also counts as already installed.
        if old.closure.iter().any(|pin| pin.name == self.entry.name) {
            return Ok(None);
        }
        // Check the publisher of each added or updated release before opening
        // any package consumer.
        if prepared_packages(&plan.selection, &plan.candidates)
            .iter()
            .filter(|package| !package.root_certified)
            .any(|package| {
                package.pin.name == self.entry.name
                    || !old.closure.iter().any(|held| {
                        held.name == package.pin.name && held.same_content(&package.pin)
                    })
            })
        {
            return Err(HandlerError::new(
                "publisher_trust_required",
                "a signed default and its new or updated dependencies require CortexKit-certified publishers",
            ));
        }
        if !old.allows_default_addition(&plan.selection) {
            return Err(signed_default_review_required());
        }
        let lifted: Vec<_> = plan
            .selection
            .closure
            .iter()
            .filter(|new| {
                old.closure
                    .iter()
                    .any(|held| held.name == new.name && !held.same_content(new))
            })
            .cloned()
            .collect();
        let mut proposal = if lifted.is_empty() {
            let (proposal, _) = work
                .propose_resolved(change, (old, plan), now, None, deadline, ReviewUse::App)
                .await?;
            if proposal.review_detail.as_ref().is_some_and(|detail| {
                detail
                    .checks
                    .iter()
                    .any(|check| check.picks.is_some() || !check.needs.is_empty())
            }) {
                return Err(signed_default_review_required());
            }
            proposal
        } else {
            let review = work
                .build_signed_default_review(change, (old, plan), now, deadline)
                .await?;
            if !review.allows_default_lifts(&lifted) {
                return Err(signed_default_review_required());
            }
            review.built.proposal
        };
        let root = proposal
            .selection
            .pins
            .iter_mut()
            .find(|pin| pin.name == self.entry.name && pin.version == self.entry.version)
            .ok_or_else(|| {
                HandlerError::new(
                    "plan_stale",
                    "the resolved selection does not contain the exact signed default",
                )
            })?;
        root.installed_by = InstalledBy::Default;
        Ok(Some(InstallPinRequest {
            request_key: self.key.clone(),
            request_digest: self.digest.clone(),
            base_pin_digest: proposal.base_pin_digest,
            base_incarnation_digest: proposal.base_incarnation_digest,
            selection: proposal.selection,
            confirmation_stamp: proposal.confirmation_stamp,
        }))
    }

    async fn preview(&self, id: String, deadline: Instant) -> Result<HubPreview, HandlerError> {
        let Some(request) = self.request(deadline).await? else {
            return Ok(HubPreview::Local(encode_result(json!({"noop":true}))?));
        };
        let plan = self.clone();
        let now = (self.work.clock)();
        self.work
            .sql
            .run(deadline, "preview signed default install", move |store| {
                plan.work.check_install_fleet()?;
                if store.pending_hub_join()?.is_some() {
                    return Err(super::hub_not_ready());
                }
                super::preview_local(store, &id, None, None, now, || {
                    plan.write(store, request, now)
                })
            })
            .await
    }

    fn write(
        &self,
        store: &RegistryStore,
        request: InstallPinRequest,
        now: i64,
    ) -> Result<Vec<u8>, HandlerError> {
        Ok(store
            .with_principal("entorhinal")
            .catalog_add_default_install_pin(request, self.entry.clone(), now)?)
    }
}
