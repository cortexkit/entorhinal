//! Restore inventory and the joined-fleet engine. Only the read is served here;
//! the batch engine is internal until core can authorize it against the confirmed plan.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use entorhinal_core::store_restore::{LiveFonso, LocalOriginCheck, RestoreInventory};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::Principal;
use tokio::time::Instant;

use crate::{
    encode_result, hub_residence::Residence, HandlerError, ProjectsHandler, RouteAdmission,
    RouteKey,
};

pub(super) const HERE: &str = "restore.here";
const DISPLAY_LIMIT: usize = 200;

pub(super) fn admit_here(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "restore.here is not accepted on flow-scoped routes",
        ));
    }
    if admission.principal != Some(Principal::Direct) {
        return Err(HandlerError::new(
            "caller_forbidden",
            "restore.here requires Direct",
        ));
    }
    Ok(())
}

fn not_ready() -> HandlerError {
    HandlerError::new(
        "hub_not_ready",
        "hub identity log and residence watch must be current",
    )
}

fn identities(fonsos: &[LiveFonso]) -> Value {
    json!({
        "ids": fonsos.iter().map(|f| &f.agent_id).collect::<Vec<_>>(),
        "names": fonsos.iter().map(|f| &f.name).collect::<Vec<_>>(),
    })
}

fn origin_refusal(fonsos: &[LiveFonso]) -> HandlerError {
    let mut error = HandlerError::new(
        "fonso_not_made_here",
        "one or more Fonsos were not made on this computer",
    );
    error.detail = Some(identities(fonsos));
    error
}

fn here_rows(fonsos: &[LiveFonso], local_counts: Option<&RestoreInventory>) -> Vec<Value> {
    let mut rows = Vec::new();
    if !fonsos.is_empty() {
        let mut row = identities(&fonsos[..fonsos.len().min(DISPLAY_LIMIT)]);
        row["what"] = json!("fonsos");
        row["count"] = json!(fonsos.len());
        if fonsos.len() > DISPLAY_LIMIT {
            let mut ids = Sha256::new();
            for fonso in fonsos {
                ids.update(fonso.agent_id.as_bytes());
                ids.update(b"\n");
            }
            row["ids_sha256"] = json!(format!("{:x}", ids.finalize()));
        }
        rows.push(row);
    }
    if let Some(inventory) = local_counts {
        for (what, count) in [
            ("projects", inventory.projects),
            ("workspaces", inventory.workspaces),
            ("packages", inventory.packages),
        ] {
            if count != 0 {
                rows.push(json!({"what": what, "count": count}));
            }
        }
    }
    rows
}

impl ProjectsHandler {
    pub(super) async fn serve_restore_here(
        &self,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        admit_here(&self.admission_for(route))?;
        if !params.as_object().is_some_and(serde_json::Map::is_empty) {
            return Err(HandlerError::new(
                "invalid_request",
                "restore.here expects an empty object",
            ));
        }
        let deadline = received + Duration::from_secs(5);
        let local = self
            .served_hub_sql()
            .run(deadline, "restore_here", |store| {
                Ok(store.inspect_local_restore_inventory()?)
            })
            .await?;
        let outcome = if let Some((inventory, origin)) = local {
            match origin {
                LocalOriginCheck::MadeHere(fonsos) => Ok(here_rows(&fonsos, Some(&inventory))),
                LocalOriginCheck::NotMadeHere(bad) => Err(origin_refusal(&bad)),
            }
        } else {
            let service = self.ready_restore_residence(deadline).await?;
            self.scan_joined_restore(&service, None, None, deadline)
                .await
                .map(|check| here_rows(&check.made_here, None))
        };
        match outcome {
            Ok(rows) => encode_result(json!({"here_now": rows})),
            Err(error) if error.code == "fonso_not_made_here" => encode_result(json!({
                "here_now": [], "refused": {"code": error.code, "values": error.detail},
            })),
            Err(error) => Err(error),
        }
    }

    async fn ready_restore_residence(
        &self,
        deadline: Instant,
    ) -> Result<Arc<Residence>, HandlerError> {
        let service = self
            .residence()
            .filter(|service| service.ready())
            .ok_or_else(not_ready)?;
        let log = self
            .hub_shared_log
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(not_ready)?;
        log.catch_up(deadline).await.map_err(|_| not_ready())?;
        if !service.ready() {
            return Err(not_ready());
        }
        Ok(service)
    }

    async fn restore_origin(
        &self,
        service: &Residence,
        agent: &str,
        run: Option<&str>,
        deadline: Instant,
    ) -> Result<RestoreOrigin, HandlerError> {
        let claim = service.restore_claim(agent, deadline).await?;
        let Some((record, entry_id)) = claim else {
            return Ok(RestoreOrigin::Unclaimed);
        };
        if record.computer() == Some(service.box_id()) {
            if let Some(run) = run {
                let request = take_key(run, agent);
                let attempt = self.served_hub_sql().attempt(&request, deadline).await?;
                if attempt.is_some_and(|attempt| {
                    attempt.write.step == crate::hub_residence::TAKE
                        && attempt.op_ids.iter().any(|sent| sent.op_id == entry_id)
                }) {
                    return Ok(RestoreOrigin::TakenByRun);
                }
            }
            if record.is_unmoved_create()
                && service
                    .agent_creator(agent, i64::MAX, deadline)
                    .await?
                    .is_some_and(|(creator, _)| creator == service.box_id())
            {
                Ok(RestoreOrigin::MadeHere(entry_id))
            } else {
                Ok(RestoreOrigin::NotMadeHere)
            }
        } else if let Some(holder) = record.computer() {
            Ok(RestoreOrigin::Elsewhere(holder.into()))
        } else {
            Ok(RestoreOrigin::Archived(
                record.archive_writer().unwrap_or_default().into(),
            ))
        }
    }

    async fn scan_joined_restore(
        &self,
        service: &Residence,
        run: Option<&str>,
        lost_machine_id: Option<&str>,
        deadline: Instant,
    ) -> Result<JoinedRestoreTakeCheck, HandlerError> {
        let lost = lost_machine_id.map(str::to_owned);
        let (fonsos, lost_boxes) = self
            .served_hub_sql()
            .run(deadline, "restore_fleet_inventory", move |store| {
                if store.identity_log_status()?.state != "enabled" {
                    return Err(not_ready());
                }
                let mut boxes = BTreeSet::new();
                if let Some(lost) = lost {
                    boxes.extend(store.authors_for_box(&lost)?);
                    boxes.insert(lost);
                }
                Ok((store.restore_inventory()?.fonsos, boxes))
            })
            .await?;
        let mut check = JoinedRestoreTakeCheck {
            lost_boxes,
            ..Default::default()
        };
        let mut bad = Vec::new();
        for fonso in fonsos {
            let agent = &fonso.agent_id;
            match self.restore_origin(service, agent, run, deadline).await? {
                RestoreOrigin::MadeHere(_) => check.made_here.push(fonso),
                RestoreOrigin::NotMadeHere => bad.push(fonso),
                RestoreOrigin::TakenByRun => check.target_agent_ids.push(fonso.agent_id),
                RestoreOrigin::Elsewhere(holder) if check.lost_boxes.contains(&holder) => {
                    check.target_agent_ids.push(fonso.agent_id);
                }
                RestoreOrigin::Unclaimed
                    if !check.lost_boxes.is_empty()
                        && service
                            .agent_creator(agent, i64::MAX, deadline)
                            .await?
                            .is_some_and(|(creator, _)| check.lost_boxes.contains(&creator)) =>
                {
                    check.target_agent_ids.push(fonso.agent_id);
                }
                RestoreOrigin::Archived(writer)
                    if !check.lost_boxes.is_empty()
                        && (check.lost_boxes.contains(&writer)
                            || service
                                .agent_creator(agent, i64::MAX, deadline)
                                .await?
                                .is_some_and(|(creator, _)| {
                                    check.lost_boxes.contains(&creator)
                                })) =>
                {
                    check.skipped_archived.push(fonso.agent_id);
                }
                _ => {}
            }
        }
        if !service.ready() {
            return Err(not_ready());
        }
        if bad.is_empty() {
            Ok(check)
        } else {
            Err(origin_refusal(&bad))
        }
    }
}

enum RestoreOrigin {
    Unclaimed,
    MadeHere(String),
    NotMadeHere,
    TakenByRun,
    Elsewhere(String),
    Archived(String),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct JoinedRestoreTakeCheck {
    pub(super) target_agent_ids: Vec<String>,
    pub(super) made_here: Vec<LiveFonso>,
    pub(super) skipped_archived: Vec<String>,
    lost_boxes: BTreeSet<String>,
}

fn take_key(run: &str, agent: &str) -> String {
    format!("restore:{run}:take:{agent}")
}

#[derive(Debug, Default, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "joined restore is not dispatched until authorization is wired"
)]
pub(super) struct JoinedRestoreTakeResult {
    pub(super) retired: Vec<String>,
    pub(super) taken: Vec<String>,
    pub(super) already_here: Vec<String>,
    pub(super) skipped_archived: Vec<String>,
}

#[allow(
    dead_code,
    reason = "joined restore is not dispatched until authorization is wired"
)]
impl ProjectsHandler {
    pub(super) async fn check_joined_restore_take(
        &self,
        restore_run: &str,
        lost_machine_id: &str,
        deadline: Instant,
    ) -> Result<JoinedRestoreTakeCheck, HandlerError> {
        let service = self.ready_restore_residence(deadline).await?;
        self.scan_joined_restore(&service, Some(restore_run), Some(lost_machine_id), deadline)
            .await
    }

    pub(super) async fn execute_joined_restore_take(
        &self,
        restore_run: &str,
        lost_machine_id: &str,
        confirmed_retire_ids: &BTreeSet<String>,
        deadline: Instant,
    ) -> Result<JoinedRestoreTakeResult, HandlerError> {
        self.require_not_replaced()?;
        let check = self
            .check_joined_restore_take(restore_run, lost_machine_id, deadline)
            .await?;
        let retire_ids: BTreeSet<_> = check.made_here.iter().map(|f| f.agent_id.clone()).collect();
        if !retire_ids.is_subset(confirmed_retire_ids) {
            return Err(HandlerError::new(
                "plan_changed",
                "a Fonso made here was not confirmed for retirement",
            ));
        }
        let order = self
            .served_hub_sql()
            .run(deadline, "restore_retirement_order", move |store| {
                let mut reports = Vec::new();
                let mut remaining = BTreeSet::new();
                for fonso in store.restore_inventory()?.fonsos {
                    if let Some(row) = store
                        .agent_row(&fonso.agent_id)?
                        .filter(|row| row.gone().is_none())
                    {
                        if retire_ids.contains(&row.agent_id) {
                            remaining.insert(row.agent_id.clone());
                        }
                        if let Some(supervisor) = row.supervisor_agent_id {
                            reports.push((row.agent_id, supervisor));
                        }
                    }
                }
                retirement_order(remaining, reports)
            })
            .await?;
        let mut result = JoinedRestoreTakeResult {
            skipped_archived: check.skipped_archived,
            ..Default::default()
        };
        for agent in order {
            self.require_not_replaced()?;
            let service = self.ready_restore_residence(deadline).await?;
            let id = agent.clone();
            let row = self
                .served_hub_sql()
                .run(deadline, "restore_retirement_target", move |store| {
                    Ok(store.agent_row(&id)?.filter(|row| row.gone().is_none()))
                })
                .await?;
            let Some(row) = row else {
                continue;
            };
            match self
                .restore_origin(&service, &agent, Some(restore_run), deadline)
                .await?
            {
                RestoreOrigin::MadeHere(entry_id) => {
                    service
                        .fence_restore_retirement(&agent, &entry_id, deadline)
                        .await?;
                }
                RestoreOrigin::NotMadeHere => {
                    return Err(origin_refusal(&[LiveFonso {
                        agent_id: agent,
                        name: row.name,
                    }]))
                }
                _ => continue,
            }
            self.retire_for_restore(
                &agent,
                format!("restore:{restore_run}:retire:{agent}"),
                deadline,
            )
            .await?;
            result.retired.push(agent);
        }
        for agent in check.target_agent_ids {
            let mut waiting: Option<(Instant, HandlerError)> = None;
            loop {
                self.require_not_replaced()?;
                let service = self
                    .residence()
                    .filter(|service| service.ready())
                    .ok_or_else(not_ready)?;
                let bound = waiting.as_ref().map_or(deadline, |(bound, _)| *bound);
                let plan = async {
                    if service
                        .restore_claim(&agent, bound)
                        .await?
                        .is_some_and(|(record, _)| record.computer() == Some(service.box_id()))
                    {
                        return Ok(None);
                    }
                    service
                        .restore_take_plan(&agent, &check.lost_boxes, bound)
                        .await
                        .map(Some)
                };
                match tokio::time::timeout_at(bound, plan).await {
                    Ok(Ok(None)) => {
                        result.already_here.push(agent);
                        break;
                    }
                    Ok(Ok(Some(plan))) => {
                        service
                            .write_restore_take(
                                &agent,
                                take_key(restore_run, &agent),
                                plan,
                                &check.lost_boxes,
                                deadline,
                            )
                            .await?;
                        result.taken.push(agent);
                        break;
                    }
                    Ok(Err(error)) if error.code == "holder_is_member" => {
                        let (bound, refusal) = waiting.get_or_insert_with(|| {
                            (
                                (Instant::now() + Duration::from_secs(60)).min(deadline),
                                error,
                            )
                        });
                        if Instant::now() >= *bound {
                            return Err(refusal.clone());
                        }
                        tokio::select! {
                            _ = self.commits.notified() => {},
                            _ = tokio::time::sleep_until((Instant::now() + Duration::from_millis(100)).min(*bound)) => {},
                        }
                    }
                    Ok(Err(error)) => {
                        return Err(waiting
                            .filter(|_| Instant::now() >= bound)
                            .map_or(error, |(_, refusal)| refusal))
                    }
                    Err(_) => return Err(waiting.map_or_else(not_ready, |(_, refusal)| refusal)),
                }
            }
        }
        Ok(result)
    }
}

#[allow(
    dead_code,
    reason = "joined restore is not dispatched until authorization is wired"
)]
fn retirement_order(
    mut pending: BTreeSet<String>,
    mut reports: Vec<(String, String)>,
) -> Result<Vec<String>, HandlerError> {
    let mut order = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let leaf = pending
            .iter()
            .find(|&id| !reports.iter().any(|(_, supervisor)| supervisor == id))
            .cloned()
            .ok_or_else(|| {
                HandlerError::new(
                    "has_reports",
                    "a Fonso to retire still has live reports outside the retirement set",
                )
            })?;
        pending.remove(&leaf);
        reports.retain(|(report, _)| report != &leaf);
        order.push(leaf);
    }
    Ok(order)
}

#[cfg(test)]
mod tests;
