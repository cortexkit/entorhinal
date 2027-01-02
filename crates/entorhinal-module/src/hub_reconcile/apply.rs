use entorhinal_core::hub_reconcile::{validate_choices, PendingReconcile};
use serde_json::json;
use tokio::time::timeout_at;

use crate::{catch_up::READ_DEADLINE, hub_identity_log::reconcile::Review, hub_switch::Runtime};

use super::*;

pub(super) fn stale() -> HandlerError {
    HandlerError::new(
        "reconcile_report_stale",
        "Something changed since this review. Look at it again.",
    )
}

fn planned(item: &Value, request: &Apply) -> bool {
    let choice = item["entry_id"]
        .as_str()
        .and_then(|id| request.choices.get(id));
    match item["category"].as_str() {
        Some("own_change") => choice != Some(&Choice::Drop),
        Some("own_destructive") => choice == Some(&Choice::ApplyAgain),
        Some("self_attested_republish") => item["default_action"] == "republish",
        _ => false,
    }
}

fn summary(report: &Value, request: &Apply) -> Result<String, HandlerError> {
    let items = report["items"].as_array().ok_or_else(stale)?;
    let count = |category: &str, chosen: bool| {
        items
            .iter()
            .filter(|item| item["category"] == category && planned(item, request) == chosen)
            .count()
    };
    Ok(question(
        count("own_change", true),
        count("own_change", false) + count("other_computer_change", false),
        count("own_destructive", true),
        count("own_destructive", false),
    ))
}

/// The Verify it's you question, which may have at most 200 characters. Counts
/// of zero are left out.
fn question(kept: usize, left: usize, repeated: usize, untouched: usize) -> String {
    let changes = |count| match count {
        1 => "1 change".to_owned(),
        _ => format!("{count} changes"),
    };
    let mut parts = vec!["Sync this computer with your main computer again?".to_owned()];
    if kept > 0 {
        parts.push(format!("Kept from this computer: {}.", changes(kept)));
    }
    match (kept, left) {
        (_, 0) => {}
        // Only the first count names what is counted.
        (0, _) => parts.push(format!("Left out: {}.", changes(left))),
        _ => parts.push(format!("Left out: {left}.")),
    }
    if repeated > 0 {
        parts.push(format!("Removed on all computers: {repeated}."));
    }
    if untouched > 0 {
        parts.push(format!("Not removed again: {untouched}."));
    }
    parts.push("A copy of what it has now is kept.".into());
    parts.join(" ")
}

#[test]
fn hub_reconcile_question_leaves_out_zero_counts_and_stays_short() {
    for ((kept, left, repeated, untouched), expected) in [
        (
            (2, 1, 0, 0),
            "Sync this computer with your main computer again? Kept from this computer: 2 changes. Left out: 1. A copy of what it has now is kept.",
        ),
        (
            (1, 0, 1, 0),
            "Sync this computer with your main computer again? Kept from this computer: 1 change. Removed on all computers: 1. A copy of what it has now is kept.",
        ),
        (
            (0, 1, 0, 3),
            "Sync this computer with your main computer again? Left out: 1 change. Not removed again: 3. A copy of what it has now is kept.",
        ),
        (
            (0, 0, 0, 0),
            "Sync this computer with your main computer again? A copy of what it has now is kept.",
        ),
    ] {
        assert_eq!(question(kept, left, repeated, untouched), expected);
    }
    let longest = question(99_999, 99_999, 99_999, 99_999);
    let limit = entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT;
    assert!(longest.chars().count() <= limit, "{longest}");
}

fn recovery_plan(
    incident: &Incident,
    report: &Value,
    digest: &str,
) -> Result<(String, Vec<String>), HandlerError> {
    let id = entorhinal_catalog::sha256_hex(format!(
        "ck-permission-recovery/v1\n{}\n{digest}",
        incident.identity.incident_id
    ));
    let witnesses: Vec<String> =
        serde_json::from_value(report["witnesses"].clone()).map_err(|_| stale())?;
    if !callosum::valid_witnesses(&witnesses)
        || witnesses.binary_search(&incident.identity.origin).is_err()
    {
        return Err(stale());
    }
    match (&incident.recovery_id, &incident.witnesses_json) {
        (None, None) => (),
        (Some(saved), Some(prior)) if saved == &id && *prior == json!(witnesses) => (),
        _ => return Err(callosum::conflict()),
    }
    Ok((id, witnesses))
}

impl ProjectsHandler {
    pub(crate) async fn hub_reconcile_apply(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(APPLY, key)?;
        self.require_no_hub_leave()?;
        let request: Apply = serde_json::from_value(params).map_err(crate::invalid_params)?;
        if !entorhinal_catalog::is_hex(&request.report_digest, 64)
            || request
                .choices
                .keys()
                .any(|id| !entorhinal_catalog::is_hex(id, 32))
        {
            return Err(HandlerError::new(
                "invalid_params",
                "A split-history apply needs a report digest and valid entry IDs",
            ));
        }
        let runtime = Runtime::new(self);
        let sql = self.served_hub_sql();
        let deadline = received + READ_DEADLINE;
        let incident = self.reconcile_incident(deadline).await?;
        let client = self.permission_recovery.as_ref();
        require_capability(client, deadline).await?;
        require_no_checkpoint(&sql, deadline).await?;
        let log = self.reconcile_log()?;
        let live = log.reconcile_report(deadline).await?;
        validate_choices(&request.report_digest, &live, &request.choices)?;
        recovery_plan(&incident, &live, &request.report_digest)?;
        acknowledge_hold(&sql, client, &incident, deadline).await?;
        let confirmation = self
            .confirm_move_control(&summary(&live, &request)?, key, received)
            .await?;

        let deadline = Instant::now() + READ_DEADLINE;
        let _join = timeout_at(deadline, runtime.health.hub.movement.join_worker.lock())
            .await
            .map_err(|_| busy())?;
        let _writer = timeout_at(deadline, runtime.writer.lock())
            .await
            .map_err(|_| busy())?;
        self.require_no_hub_leave()?;
        require_capability(client, deadline).await?;
        require_no_checkpoint(&sql, deadline).await?;
        let current = self
            .reconcile_incident(deadline)
            .await
            .map_err(stale_if_resolved)?;
        if current.identity != incident.identity || !current.hold_acknowledged {
            return Err(stale());
        }
        let connection = runtime.health.hub.movement.connection();
        if connection.moving
            || connection.hub.as_ref().map(|hub| hub.id.as_str()) != Some(&current.identity.hub_id)
        {
            return Err(stale());
        }
        let reviewed = log
            .reconcile_review(deadline)
            .await
            .map_err(stale_if_resolved)?;
        validate_choices(&request.report_digest, &reviewed.report, &request.choices)?;
        if *confirmation.cancelled.borrow() {
            return Err(crate::agent_ops::OperatorConfirmError::Declined.into());
        }
        let (recovery_id, witnesses) =
            recovery_plan(&current, &reviewed.report, &request.report_digest)?;
        let id = current.identity.incident_id.clone();
        {
            let position = reviewed.report["hub_head"].as_u64().ok_or_else(stale)?;
            let episodes: Vec<_> = witnesses
                .iter()
                .map(|id| reviewed.surviving_episodes.get(id).copied())
                .collect();
            let intents = crate::hub_recovery::origin_intents(
                &current.identity,
                &recovery_id,
                position,
                &witnesses,
                &episodes,
            )?;
            let (id, recovery_id, witnesses) = (id.clone(), recovery_id.clone(), witnesses.clone());
            sql.apply(
                deadline,
                "record_permission_recovery_start_plan",
                move |store| {
                    Ok(store.record_start_plan_with_intents(
                        &id,
                        &recovery_id,
                        &witnesses,
                        &intents,
                    )?)
                },
            )
            .await?;
        }
        let start = client
            .start(
                &current.identity,
                &recovery_id,
                &witnesses,
                deadline.min(Instant::now() + CALL_BUDGET),
            )
            .await?;
        if let HoldOutcome::Finished(phase) = start {
            crate::hub_recovery::finish(&sql, &id, phase, deadline).await?;
        }
        if !(matches!(start, HoldOutcome::Finished(_)) && current.start_acknowledged) {
            require_held(start)?;
        }
        sql.apply(deadline, "record_permission_recovery_start", move |store| {
            Ok(store.record_start_acknowledged(&id, &recovery_id, &witnesses)?)
        })
        .await?;

        runtime.stop_for_join().await;
        let now = (self.clock)();
        let health = runtime.health.clone();
        let running = sql
            .apply(
                deadline,
                "save_reconcile_backup_and_checkpoint",
                move |store| {
                    let (mut checkpoint, fonsos) = checkpoint(reviewed, request, &current)?;
                    checkpoint.plan["roots"] = store.capture_reconcile_roots()?;
                    checkpoint.backup_path =
                        store.preserve_pre_reconcile_backup(now, &checkpoint.report_digest)?;
                    health.hub.movement.with_connection(|active| {
                        if *active != connection {
                            return Err(stale());
                        }
                        Ok(store.reset_for_reconcile(&checkpoint, &fonsos)?)
                    })
                },
            )
            .await;
        if running.is_ok() {
            runtime.health.hub.finish_move(incident.identity.hub_id);
        }
        self.schedule_catch_up();
        self.catch_up_wake.notify_one();
        crate::encode_result(super::status::progress_reply(&running?))
    }
}

fn stale_if_resolved(error: HandlerError) -> HandlerError {
    if error.code == "reconcile_not_needed" {
        stale()
    } else {
        error
    }
}

async fn require_capability(
    client: &dyn PermissionRecoveryClient,
    deadline: Instant,
) -> Result<(), HandlerError> {
    if client
        .advertises_permission_recovery(deadline.min(Instant::now() + CALL_BUDGET))
        .await?
    {
        Ok(())
    } else {
        Err(callosum::unavailable())
    }
}

async fn require_no_checkpoint(
    sql: &crate::hub_write::HubSql,
    deadline: Instant,
) -> Result<(), HandlerError> {
    sql.run(deadline, "check_pending_reconcile", |store| {
        if store.pending_hub_reconcile()?.is_some() {
            return Err(busy());
        }
        Ok(())
    })
    .await
}

fn checkpoint(
    reviewed: Review,
    request: Apply,
    incident: &Incident,
) -> Result<(PendingReconcile, Vec<String>), HandlerError> {
    let report = reviewed.report;
    let items = report["items"].as_array().ok_or_else(stale)?;
    let automatic = report["automatic"].as_array().ok_or_else(stale)?;
    let ids: std::collections::BTreeSet<_> = items
        .iter()
        .chain(automatic)
        .filter(|item| planned(item, &request))
        .filter_map(|item| item["entry_id"].as_str())
        .collect();
    let entries: Vec<_> = reviewed
        .entries
        .into_iter()
        .filter(|(id, _)| ids.contains(id.as_str()))
        .collect();
    if entries.len() != ids.len() {
        return Err(stale());
    }
    let mut surviving_fonsos: std::collections::BTreeSet<_> =
        reviewed.surviving_fonsos.into_iter().collect();
    for (_, body) in &entries {
        let agents = body["agents"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_else(|| std::slice::from_ref(body));
        for agent in agents.iter().filter(|agent| agent["op"] == "agent.create") {
            if let Some(id) = agent["agent_id"].as_str().filter(|id| {
                reviewed
                    .local_session_agents
                    .iter()
                    .any(|local| local == *id)
            }) {
                surviving_fonsos.insert(id.to_owned());
            }
        }
    }
    Ok((
        PendingReconcile {
            incident_id: incident.identity.incident_id.clone(),
            fleet_id: incident.identity.fleet_id.clone(),
            hub_id: incident.identity.hub_id.clone(),
            report_digest: request.report_digest,
            common_prefix: report["common_prefix"].as_u64().ok_or_else(stale)?,
            target_hub_head: report["hub_head"].as_u64().ok_or_else(stale)?,
            target_tip_sha256: report["target_tip_sha256"]
                .as_str()
                .ok_or_else(stale)?
                .to_owned(),
            backup_path: Default::default(),
            step: 0,
            plan: json!({"choices":request.choices,"entries":entries,"prefix_sha256":report["prefix_sha256"],"hub_branch_sha256":report["hub_branch_sha256"],
            "target_membership":report["target_membership"],"committed_epoch":report["committed_epoch"],"outcomes":{},"machine_name":reviewed.machine_name}),
        },
        surviving_fonsos.into_iter().collect(),
    ))
}
