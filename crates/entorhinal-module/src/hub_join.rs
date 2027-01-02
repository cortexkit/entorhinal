//! Joining a different registry must not replace the current keys at review time.

use std::{
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use entorhinal_core::{
    agent::OPERATOR_SUMMARY_LIMIT,
    hub_join::{JoinPlan, PendingJoin},
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::{timeout_at, Instant};

use crate::{fleet_record::SealedBody, hub_move::HubRef, HandlerError, ProjectsHandler, RouteKey};

pub(super) mod fetch;
pub(super) mod log_cache;
pub(super) mod timing;
pub(super) mod wait;

pub(super) const REPORT: &str = "hub.join_report";
pub(super) const APPLY: &str = "hub.join_apply";
pub(super) const STATUS: &str = "hub.join_status";
pub(super) const HISTORY: &str = "hub.join_history";
pub(super) const CANCEL: &str = "hub.join_cancel";
/// Join operations that change state; both are Direct only.
pub(super) const WRITES: &[&str] = &[APPLY, CANCEL];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Target {
    pub hub: HubRef,
    pub fleet: String,
    pub old_fleet: String,
}

// A key source opens a sealed body only when its associated data matches the
// authenticated record header, as the vault does for the selected fleet.
pub(super) struct Sealed<'a> {
    pub aad: &'a [u8],
    pub body: &'a SealedBody,
}

#[async_trait]
pub(super) trait JoinKeys: Send + Sync {
    async fn name_current(&self, fleet: &str) -> Result<(), HandlerError>;
    async fn verify_current(&self, fleet: &str) -> Result<(), HandlerError> {
        self.name_current(fleet).await
    }
    /// Remember `fleet` as the name of the vault's current fleet without
    /// asking the vault, so a later `fleet_unnamed` refusal can name it. A
    /// join resumed after a restart knows the old fleet only from its saved
    /// plan, because naming otherwise happens when the hub tail connects.
    fn remember_current(&self, _fleet: &str) {}
    async fn request(&self, fleet: &str, through_epoch: u64) -> Result<(), HandlerError>;
    async fn status(&self, fleet: &str) -> Result<Vec<u64>, HandlerError>;
    async fn import(&self, fleet: &str, wrap: &Value) -> Result<(), HandlerError>;
    async fn open(
        &self,
        fleet: &str,
        epoch: u64,
        sealed: Sealed<'_>,
    ) -> Result<Vec<u8>, HandlerError>;
    async fn adopt(&self, fleet: &str) -> Result<(), HandlerError>;
    async fn drop(&self, fleet: &str) -> Result<(), HandlerError>;
}

pub(super) fn keys_pending() -> HandlerError {
    HandlerError::new(
        "join_keys_pending",
        "waiting for keys from a computer in the fleet",
    )
}

pub(super) fn removed() -> HandlerError {
    HandlerError::new(
        "join_member_removed",
        "this computer was removed from that fleet; readmit it first",
    )
}

/// The key source before the vault route is known. Every key step waits, and
/// naming and dropping have nothing to change.
struct Unavailable;

#[async_trait]
impl JoinKeys for Unavailable {
    async fn name_current(&self, _fleet: &str) -> Result<(), HandlerError> {
        Ok(())
    }

    async fn verify_current(&self, _fleet: &str) -> Result<(), HandlerError> {
        Err(unavailable())
    }

    async fn request(&self, _fleet: &str, _through_epoch: u64) -> Result<(), HandlerError> {
        Err(keys_pending())
    }

    async fn status(&self, _fleet: &str) -> Result<Vec<u64>, HandlerError> {
        Err(keys_pending())
    }

    async fn import(&self, _fleet: &str, _wrap: &Value) -> Result<(), HandlerError> {
        Err(keys_pending())
    }

    async fn open(
        &self,
        _fleet: &str,
        _epoch: u64,
        _sealed: Sealed<'_>,
    ) -> Result<Vec<u8>, HandlerError> {
        Err(keys_pending())
    }

    async fn adopt(&self, _fleet: &str) -> Result<(), HandlerError> {
        Err(keys_pending())
    }

    async fn drop(&self, _fleet: &str) -> Result<(), HandlerError> {
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct KeySource(Mutex<Option<Arc<dyn JoinKeys>>>);

impl KeySource {
    pub fn get(&self) -> Arc<dyn JoinKeys> {
        self.ready().unwrap_or_else(|| Arc::new(Unavailable))
    }

    pub fn ready(&self) -> Option<Arc<dyn JoinKeys>> {
        self.0.lock().unwrap().clone()
    }

    /// Replace the key source. The daemon installs the vault-backed source each
    /// time it builds the hub identity log.
    pub fn set(&self, keys: Arc<dyn JoinKeys>) {
        *self.0.lock().unwrap() = Some(keys);
    }

    #[cfg(test)]
    pub fn reset(&self) {
        *self.0.lock().unwrap() = None;
    }
}

pub(super) fn scoped_refusal(error: HandlerError) -> HandlerError {
    if matches!(
        error.code.as_str(),
        "fleet_unnamed" | "epoch_key_unavailable"
    ) {
        keys_pending()
    } else {
        error
    }
}

/// Refusals that retrying cannot change. From the vault: it names a different
/// current fleet, this computer is not among the target fleet's key holders,
/// the fleet to drop is still current, or the vault refused or cannot store
/// the target's keys. From the join itself: the saved target or plan no
/// longer matches the hub (`join_report_changed`), the plan cannot be read
/// (`invalid_params`), the bus now serves a different hub
/// (`join_hub_replaced`), a saved record or residence claim conflicts with
/// the selected fleet, or a Fonso has to be restored from an archive on this
/// computer or in the selected fleet first. The background resume stops retrying a join that hits
/// one; the next `hub.join_apply` tries again, and `hub.join_cancel` can
/// withdraw a join that has not started changing anything.
pub(super) fn stops_join(error: &HandlerError) -> bool {
    matches!(
        error.code.as_str(),
        "fleet_name_conflict"
            | "fleet_members_mismatch"
            | "fleet_is_current"
            | "fleet_wrap_refused"
            | "fleet_epoch_capacity"
            | "fleet_epoch_open_failed"
            | "fleet_epoch_not_pending"
            | "join_report_changed"
            | "invalid_params"
            | "join_hub_replaced"
            | "join_record_refused"
            | "join_agent_name_unavailable"
            | "join_agent_held_in_fleet"
            | "join_archived_agents_present"
            | "join_agent_archived_in_fleet"
    )
}

pub(super) fn hub_replaced() -> HandlerError {
    HandlerError::new(
        "join_hub_replaced",
        "the bus now serves a different hub than the one this join applies to; switch back to it, or cancel the join if it has not started changing anything",
    )
}

pub(super) fn unavailable() -> HandlerError {
    HandlerError::new("hub_unavailable", "the selected hub is unavailable")
}

pub(super) fn changed() -> HandlerError {
    HandlerError::new(
        "join_report_changed",
        "the join report changed; review it again",
    )
}

pub(super) fn not_cancellable() -> HandlerError {
    HandlerError::new(
        "join_not_cancellable",
        "this join has started changing this computer's keys or registry; it can only finish",
    )
}

fn no_join() -> HandlerError {
    HandlerError::new("no_join_pending", "there is no hub join waiting for review")
}

fn report_has_nothing_to_review(report: &Value) -> bool {
    report["profile_differs"] == false
        && [
            "agents",
            "projects",
            "workspaces",
            "staying",
            "dropped_packages",
        ]
        .iter()
        .all(|key| report[key].as_array().is_some_and(Vec::is_empty))
}

fn cancel_summary(report: &Value) -> String {
    let names: Vec<_> = report["fleet_computers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(entorhinal_core::prompt_text::escape_untrusted)
        .collect();
    const AFTER: &str = "? Nothing on this computer has changed yet.";
    // As in the apply prompt, show at most three names. If they do not fit,
    // omit whole names rather than cutting a computer's name in the middle.
    for shown in (1..=names.len().min(3)).rev() {
        let remaining = names.len() - shown;
        let list = match (remaining, &names[..shown]) {
            (0, [a]) => a.clone(),
            (0, [a, b]) => format!("{a} and {b}"),
            (0, [a, b, c]) => format!("{a}, {b} and {c}"),
            (_, names) => format!("{}, …and {remaining} more", names.join(", ")),
        };
        let summary = format!("Don't sync with {list} after all{AFTER}");
        if summary.chars().count() <= OPERATOR_SUMMARY_LIMIT {
            return summary;
        }
    }
    format!("Don't sync with the other computers after all{AFTER}")
}

#[test]
fn prompt_text_join_cancel_escapes_computer_name() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Don't sync with Sample Name after all? Nothing on this computer has changed yet.",
        |name| cancel_summary(&json!({"fleet_computers":[name]})),
    );
}

#[test]
fn hub_join_cancel_summary_shortens_long_computer_list() {
    let first = "é".repeat(50);
    let second = "界".repeat(50);
    let report = json!({"fleet_computers":[first, second, "Z".repeat(50), "Spare"]});
    let summary = cancel_summary(&report);
    assert!(summary.chars().count() <= OPERATOR_SUMMARY_LIMIT);
    assert_eq!(
        summary,
        format!("Don't sync with {first}, {second}, …and 2 more after all? Nothing on this computer has changed yet.")
    );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Apply {
    report_digest: String,
}

impl ProjectsHandler {
    pub(super) fn hub_join_status(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
        self.wake_uninstalled_catch_up();
        let movement = &self.health.hub.movement;
        let (pending, done) =
            self.with_store(|store| Ok((store.pending_hub_join()?, store.hub_join_result()?)))?;
        let result = if let Some(pending) = pending {
            json!({"state":"applying","hub_id":pending.hub_id,"id_changes":[]})
        } else if let Some(target) = movement.join_target() {
            json!({"state":"join_pending","hub_id":target.hub.id,"id_changes":[]})
        } else if let Some(done) = done {
            json!({"state":"done","hub_id":done.hub_id,"id_changes":done.id_changes,"done_at_ms":done.done_at_ms})
        } else {
            json!({"state":"none","hub_id":null,"id_changes":[]})
        };
        crate::encode_result(result)
    }

    pub(super) fn hub_join_history(&self, mut params: Value) -> Result<Vec<u8>, HandlerError> {
        let restored_from = params
            .as_object_mut()
            .and_then(|map| map.remove("restored_from"));
        // Check the remaining request the same way as before so unknown
        // members still get the same refusal as hub.join_status.
        let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let restored_from: bool =
            serde_json::from_value(restored_from.unwrap_or(Value::Bool(false)))
                .map_err(crate::invalid_params)?;
        let result = self.with_store(|store| {
            let joins = store.hub_join_history()?;
            let mut result = json!({"joins":joins,"incarnation":self.incarnation});
            if restored_from {
                let entries = entorhinal_core::restored_joins::read(store.store_folder())
                    .unwrap_or_else(|error| {
                        tracing::warn!(%error, "could not read restored-joins.json");
                        Vec::new()
                    });
                result["restored_from"] = json!(entries);
            }
            Ok(result)
        })?;
        crate::encode_result(result)
    }

    pub(super) async fn hub_join_report(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let mut attempt = wait::Attempt::new(
            &self.health.hub.movement.join_wait,
            wait::Operation::Report,
            received,
        );
        let result = self
            .read_join_report(params, key, received, &mut attempt)
            .await;
        attempt.finish(&result);
        result
    }

    async fn read_join_report(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
        attempt: &mut wait::Attempt<'_>,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(REPORT, key)?;
        let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
        attempt.step = "stored_report";
        let deadline = received + crate::catch_up::READ_DEADLINE;
        if let Some(pending) = self.with_store(|s| s.pending_hub_join())? {
            let mut report = pending.plan["report"].clone();
            report["state"] = "applying".into();
            return crate::encode_result(report);
        }
        if self.health.hub.movement.join_target().is_none() {
            let hub = &self.health.hub;
            let log_state = self
                .health
                .log_state
                .load(std::sync::atomic::Ordering::Acquire);
            if matches!(log_state, 4..=6) || (hub.bucket_was_reset() && !hub.movement.seeding()) {
                return Err(no_join());
            }
            let (done, installed) =
                self.with_store(|s| Ok((s.hub_join_result()?, s.installed_hub_id()?)))?;
            let done = done
                .filter(|done| installed.as_deref() == Some(done.hub_id.as_str()))
                .ok_or_else(no_join)?;
            return crate::encode_result(done.report);
        }
        let review_started = Instant::now();
        let (target, mut plan) = self.build_join_report(deadline, attempt, true).await?;
        let reviews = review_started.elapsed();
        attempt.step = "report";
        // Auto-complete without a review only for a genuinely empty Direct
        // registry: no agents, projects, workspaces, profile difference, or
        // installed packages that would be wiped silently, and never from a
        // non-Direct or flow-scoped read caller.
        let admission = self.admission_for(key);
        let can_auto_complete = admission.principal == Some(subc_protocol::Principal::Direct)
            && admission.flow_id.is_none()
            && report_has_nothing_to_review(&plan.report)
            && self.with_store(|s| Ok(s.catalog_install_selection()?.pins.is_empty()))?;
        if can_auto_complete {
            plan.report["summary"] = json!([]);
            attempt.step = "save";
            let pending = self.save_hub_join(&target, plan, deadline, true).await?;
            attempt.step = "apply";
            let mut timings = timing::Steps {
                reviews,
                ..Default::default()
            };
            let result = Box::pin(self.run_hub_join(pending, &mut timings)).await;
            timings.log(REPORT, received, &result);
            result?;
            let done = self
                .with_store(|s| s.hub_join_result())?
                .ok_or_else(no_join)?;
            return crate::encode_result(done.report);
        }
        crate::encode_result(plan.report)
    }

    async fn build_join_report(
        &self,
        deadline: Instant,
        attempt: &mut wait::Attempt<'_>,
        retry_invalidated_reader: bool,
    ) -> Result<(Target, JoinPlan), HandlerError> {
        attempt.step = "selected_hub";
        let movement = &self.health.hub.movement;
        let target = movement.join_target().ok_or_else(no_join)?;
        let same_target = || {
            movement.join_target().as_ref() == Some(&target)
                && movement.connection().hub.as_ref() == Some(&target.hub)
        };
        let report = async {
            if movement.connection().hub.as_ref() != Some(&target.hub) {
                return Err(unavailable());
            }
            attempt.step = "settle_local_writes";
            self.served_hub_sql()
                .run(deadline, "hub_join_pending_writes", |s| {
                    Ok(s.require_hub_join_settled()?)
                })
                .await?;
            attempt.step = "active_log";
            let log = self
                .hub_shared_log
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(unavailable)?;
            attempt.step = "replay_review";
            let mut plan = log.join_plan(&target, (self.clock)(), deadline).await;
            if retry_invalidated_reader
                && plan.as_ref().is_err_and(log_cache::generation_changed)
                && Instant::now() < deadline
            {
                if !same_target() {
                    return Err(changed());
                }
                // Nothing has been shown to the operator yet. Reopen the same
                // list rather than asking them to review a report they never saw.
                plan = log.join_plan(&target, (self.clock)(), deadline).await;
            }
            let plan = plan.map_err(log_cache::report_error)?;
            attempt.step = "recheck_target";
            if !same_target() {
                return Err(changed());
            }
            Ok(plan)
        }
        .await;
        movement.for_current_join(&target, || movement.join_wait.report_result(&report));
        Ok((target, report?))
    }

    pub(super) async fn hub_join_apply(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let mut attempt = wait::Attempt::new(
            &self.health.hub.movement.join_wait,
            wait::Operation::Apply,
            received,
        );
        let mut timings = timing::Steps::default();
        let result = self
            .apply_join_report(params, key, received, &mut attempt, &mut timings)
            .await;
        timings.log(APPLY, received, &result);
        attempt.finish(&result);
        result
    }

    async fn apply_join_report(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
        attempt: &mut wait::Attempt<'_>,
        timings: &mut timing::Steps,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(APPLY, key)?;
        self.require_no_hub_leave()?;
        let request: Apply = serde_json::from_value(params).map_err(crate::invalid_params)?;
        attempt.step = "stored_report";
        if let Some(pending) = self.with_store(|s| s.pending_hub_join())? {
            if pending.plan["report"]["report_digest"] != request.report_digest {
                return Err(changed());
            }
            attempt.step = "apply";
            return Box::pin(self.run_hub_join(pending, timings)).await;
        }
        let (target, plan) = timing::Steps::measure(
            &mut timings.reviews,
            self.build_join_report(received + crate::catch_up::READ_DEADLINE, attempt, false),
        )
        .await?;
        attempt.step = "verify_report";
        if plan.report["report_digest"] != request.report_digest {
            return Err(changed());
        }
        let summary = plan.report["summary"][0].as_str().ok_or_else(changed)?;
        attempt.step = "confirmation";
        let confirmed = timing::Steps::measure(
            &mut timings.confirmation,
            self.confirm_move_control(summary, key, received),
        )
        .await;
        let confirmation = match confirmed {
            Ok(confirmation) => confirmation,
            Err(error) => {
                if error.code == "operator_declined" {
                    self.drop_declined_keys(&target).await;
                }
                return Err(error);
            }
        };
        let recheck = Instant::now() + crate::catch_up::READ_DEADLINE;
        let (same_target, plan) = timing::Steps::measure(
            &mut timings.reviews,
            self.build_join_report(recheck, attempt, false),
        )
        .await?;
        attempt.step = "verify_report";
        if same_target != target || plan.report["report_digest"] != request.report_digest {
            return Err(changed());
        }
        if *confirmation.cancelled.borrow() {
            attempt.step = "confirmation";
            self.drop_declined_keys(&target).await;
            return Err(crate::agent_ops::OperatorConfirmError::Declined.into());
        }
        attempt.step = "save";
        let pending = self.save_hub_join(&target, plan, recheck, false).await?;
        if pending.plan["report"]["report_digest"] != request.report_digest {
            return Err(changed());
        }
        attempt.step = "apply";
        Box::pin(self.run_hub_join(pending, timings)).await
    }

    /// Withdraw a confirmed join that has not changed anything yet: it is at
    /// checkpoint 0, so the vault still treats the old fleet as current and the
    /// registry is untouched. The target's held keys are released, as after a
    /// declined review, and the join returns to `join_pending` while the bus
    /// serves the selected hub.
    pub(super) async fn hub_join_cancel(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(CANCEL, key)?;
        self.require_no_hub_leave()?;
        let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let pending = self
            .with_store(|s| s.pending_hub_join())?
            .ok_or_else(no_join)?;
        if pending.step != 0 {
            return Err(not_cancellable());
        }
        let summary = cancel_summary(&pending.plan["report"]);
        let confirmation = self.confirm_move_control(&summary, key, received).await?;
        let deadline = Instant::now() + crate::catch_up::READ_DEADLINE;
        let movement = &self.health.hub.movement;
        // The background resume holds this lock for each attempt, so the
        // checkpoint read below cannot move while the keys are released.
        let _join = timeout_at(deadline, movement.join_worker.lock())
            .await
            .map_err(|_| unavailable())?;
        self.require_no_hub_leave()?;
        let current = self.with_store(|s| s.pending_hub_join())?;
        if current
            .as_ref()
            .map(|p| (&p.hub_id, &p.fleet_id, &p.join_id, p.step))
            != Some((&pending.hub_id, &pending.fleet_id, &pending.join_id, 0))
        {
            return Err(not_cancellable());
        }
        if *confirmation.cancelled.borrow() {
            return Err(crate::agent_ops::OperatorConfirmError::Declined.into());
        }
        let mut fetch = timeout_at(deadline, movement.join_fetch.lock())
            .await
            .map_err(|_| unavailable())?;
        fetch.stop().await;
        let keys = movement.join_keys.get();
        // Adoption is the first change, and it is recorded by advancing past
        // checkpoint 0. If the vault already made the target fleet current
        // without that record, it refuses this drop with `fleet_is_current`,
        // and the join can only go forward.
        JoinKeys::drop(keys.as_ref(), &pending.fleet_id)
            .await
            .map_err(|error| {
                if error.code == "fleet_is_current" {
                    not_cancellable()
                } else {
                    error
                }
            })?;
        if !self.with_store(|s| s.cancel_hub_join())? {
            return Err(not_cancellable());
        }
        movement.clear_join_log(&pending.hub_id, &pending.fleet_id);
        drop(fetch);
        movement.join_applying.store(false, Ordering::Release);
        movement.join_changes.fetch_add(1, Ordering::Release);
        self.commits.notify_waiters();
        self.start_catch_up();
        self.catch_up_wake.notify_one();
        crate::encode_result(json!({"cancelled":true,"hub_id":pending.hub_id}))
    }

    async fn drop_declined_keys(&self, target: &Target) {
        let movement = &self.health.hub.movement;
        let mut fetch = movement.join_fetch.lock().await;
        if movement.fetches_keys_for(target) && self.require_no_hub_leave().is_ok() {
            fetch.stop().await;
            let keys = movement.join_keys.get();
            if let Err(error) = JoinKeys::drop(keys.as_ref(), &target.fleet).await {
                tracing::warn!(code = %error.code, "could not release preview keys after a declined join");
            }
            movement.clear_join_log(&target.hub.id, &target.fleet);
        }
    }

    async fn save_hub_join(
        &self,
        target: &Target,
        plan: JoinPlan,
        deadline: Instant,
        without_review: bool,
    ) -> Result<PendingJoin, HandlerError> {
        let _guard = timeout_at(deadline, self.writer.lock())
            .await
            .map_err(|_| unavailable())?;
        let movement = &self.health.hub.movement;
        let _fetch = timeout_at(deadline, movement.join_fetch.lock())
            .await
            .map_err(|_| unavailable())?;
        if !movement.fetches_keys_for(target) {
            return Err(changed());
        }
        let saved = json!(plan);
        let pending = self
            .with_store(|s| {
                // A package can be selected while the report is being read.
                // Check under the writer lock before committing an unreviewed join.
                if without_review && !s.catalog_install_selection()?.pins.is_empty() {
                    return Ok(None);
                }
                s.begin_hub_join(&target.hub.id, &target.fleet, &target.old_fleet, &saved)?;
                s.pending_hub_join()
            })?
            .ok_or_else(changed)?;
        movement.join_applying.store(true, Ordering::Release);
        movement.join_changes.fetch_add(1, Ordering::Release);
        self.commits.notify_waiters();
        Ok(pending)
    }

    async fn run_hub_join(
        &self,
        pending: PendingJoin,
        timings: &mut timing::Steps,
    ) -> Result<Vec<u8>, HandlerError> {
        let runtime = crate::hub_switch::Runtime::new(self);
        let deadline = Instant::now() + Duration::from_secs(60);
        let active = self.hub_shared_log.lock().unwrap().clone();
        let result = match (&self.hub_switch, active) {
            (Some(switch), _) => {
                Box::pin(switch.resume_join(&runtime, pending, deadline, timings)).await
            }
            (None, Some(log)) => log.resume_join(&runtime, pending, deadline, timings).await,
            (None, None) => Err(unavailable()),
        };
        if result.is_err() {
            self.start_catch_up();
            self.catch_up_wake.notify_one();
        }
        crate::encode_result(json!({"id_changes":result?}))
    }
}

#[test]
fn hub_join_report_auto_completion_requires_no_package_losses() {
    let mut report = json!({
        "profile_differs":false,"agents":[],"projects":[],"workspaces":[],"staying":[],
        "dropped_packages":[],"dropped_pins":[],
    });
    assert!(report_has_nothing_to_review(&report));
    report["dropped_packages"] =
        json!([{"name":"@example/assistant","version":"1.0.0","used_by":[]}]);
    assert!(!report_has_nothing_to_review(&report));
}
