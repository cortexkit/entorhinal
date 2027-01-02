use std::collections::{BTreeMap, BTreeSet};

use tokio::time::{timeout_at, Duration, Instant};

use crate::{
    hub_reconcile::callosum::{
        self, PermissionRecoveryClient, PermissionRecoveryStatus, TerminalPhase, CALL_BUDGET,
    },
    hub_write::HubSql,
    HandlerError,
};

use super::{record::Kind, Body, Service};

const STATUS_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) async fn finish(
    sql: &HubSql,
    incident: &str,
    phase: TerminalPhase,
    deadline: Instant,
) -> Result<bool, HandlerError> {
    let _guard = timeout_at(deadline, sql.recovery_status().lock())
        .await
        .map_err(|_| callosum::unavailable())?;
    persist_finish(sql, incident, phase, deadline).await
}

async fn persist_finish(
    sql: &HubSql,
    incident: &str,
    phase: TerminalPhase,
    deadline: Instant,
) -> Result<bool, HandlerError> {
    let id = incident.to_owned();
    let now = sql.now_ms();
    let notify = sql.clone();
    sql.apply(deadline, "finish_hub_recovery", move |store| {
        let changed = store.finish_hub_recovery(&id, phase.as_str(), now)?;
        if changed {
            notify.recovery_pending().notify_one();
        }
        Ok(changed)
    })
    .await
}

pub(crate) enum StatusLookup {
    Finished,
    /// The installed Connected Devices doesn't know permission recovery, so it
    /// hasn't paused anything either.
    Unsupported,
    Current(Option<PermissionRecoveryStatus>),
}

pub(crate) async fn status(
    sql: &HubSql,
    client: &dyn PermissionRecoveryClient,
    id: &str,
    deadline: Instant,
) -> Result<StatusLookup, HandlerError> {
    // Both the worker and the operator can finish recovery. Recheck under the
    // same gate that saves completion before making another status request.
    let Ok(_guard) = timeout_at(deadline, sql.recovery_status().lock()).await else {
        return Ok(StatusLookup::Current(None));
    };
    if finished(sql, id, deadline).await? {
        return Ok(StatusLookup::Finished);
    }
    let budget = deadline.min(Instant::now() + CALL_BUDGET);
    let reply = match timeout_at(budget, client.advertises_permission_recovery(budget)).await {
        Ok(Ok(true)) => match timeout_at(budget, client.status(id, budget)).await {
            Ok(Ok(None)) => {
                let (id, now) = (id.to_owned(), sql.now_ms());
                let ended = sql
                    .apply(deadline, "finish_unknown_hub_recovery", move |store| {
                        Ok(store.finish_unknown_hub_recovery(&id, now)?)
                    })
                    .await?;
                if ended {
                    sql.recovery_pending().notify_one();
                    return Ok(StatusLookup::Finished);
                }
                None
            }
            reply => reply.ok().and_then(|reply| reply.ok().flatten()),
        },
        Ok(Ok(false)) => return Ok(StatusLookup::Unsupported),
        _ => None,
    };
    if let Some(phase) = reply
        .as_ref()
        .and_then(PermissionRecoveryStatus::terminal_phase)
    {
        persist_finish(sql, id, phase, deadline).await?;
    }
    Ok(StatusLookup::Current(reply))
}

pub(crate) async fn finished(
    sql: &HubSql,
    id: &str,
    deadline: Instant,
) -> Result<bool, HandlerError> {
    let id = id.to_owned();
    sql.run(deadline, "hub_recovery_finished", move |store| {
        Ok(store.hub_recovery_finished(&id)?)
    })
    .await
}

#[derive(Default)]
pub(crate) struct RecoveryPoll(BTreeMap<String, LastPoll>);

struct LastPoll {
    at: Instant,
    revision: u64,
    missing: Vec<String>,
    paused: bool,
}

impl RecoveryPoll {
    pub(crate) async fn run(
        &mut self,
        sql: &HubSql,
        client: &dyn PermissionRecoveryClient,
        health: &super::Health,
        own: &str,
        deadline: Instant,
    ) -> Result<Option<Instant>, HandlerError> {
        let incidents = sql
            .run(deadline, "open_hub_recovery_incidents", |store| {
                Ok(store.hub_recovery_incidents(false)?)
            })
            .await?;
        let open: BTreeSet<_> = incidents
            .iter()
            .map(|row| row.incident_id.as_str())
            .collect();
        self.0.retain(|id, _| open.contains(id.as_str()));
        let mut next = None;
        let mut missing_by_hub = BTreeMap::<String, BTreeSet<String>>::new();
        for incident in incidents {
            let id = incident.incident_id;
            let now = Instant::now();
            let previous = self.0.get(&id);
            if previous.is_none_or(|p| {
                p.revision != incident.fact_revision || now >= p.at + STATUS_INTERVAL
            }) {
                let (reply, paused) = match status(sql, client, &id, deadline).await? {
                    StatusLookup::Finished => continue,
                    StatusLookup::Unsupported => (None, false),
                    StatusLookup::Current(reply) => (reply, true),
                };
                if reply
                    .as_ref()
                    .is_some_and(|status| status.terminal_phase().is_some())
                {
                    self.0.remove(&id);
                    continue;
                }
                // A failed read can't close the recovery or invalidate the last
                // list of computers that Connected Devices asked us to wait for.
                let missing = reply.map_or_else(
                    || previous.map(|p| p.missing.clone()).unwrap_or_default(),
                    |status| status.missing_witnesses().to_vec(),
                );
                self.0.insert(
                    id.clone(),
                    LastPoll {
                        at: now,
                        revision: incident.fact_revision,
                        missing,
                        paused,
                    },
                );
            }
            let current = &self.0[&id];
            let due = current.at + STATUS_INTERVAL;
            next = Some(next.map_or(due, |at: Instant| at.min(due)));
            if current.paused {
                missing_by_hub
                    .entry(incident.hub_id)
                    .or_default()
                    .extend(current.missing.iter().cloned());
            }
        }
        let names = if missing_by_hub.values().any(|ids| !ids.is_empty()) {
            sql.run(deadline, "hub_recovery_computer_names", |store| {
                Ok(store.reconcile_member_names()?)
            })
            .await?
        } else {
            BTreeMap::new()
        };
        health.replace(own, &names, &missing_by_hub);
        Ok(next)
    }
}

impl Service<'_> {
    pub(super) async fn ignores(
        &self,
        body: &Body,
        include_settled: bool,
    ) -> Result<bool, HandlerError> {
        self.ignores_record(body, include_settled && body.kind == Kind::Page)
            .await
    }

    pub(super) async fn page_settled(&self, body: &Body) -> Result<bool, HandlerError> {
        self.ignores_record(body, true).await
    }

    async fn ignores_record(&self, body: &Body, page: bool) -> Result<bool, HandlerError> {
        let id = body.str("incident_id").to_owned();
        let hub = body.str("hub_id").to_owned();
        let fleet = body.str("fleet_id").to_owned();
        let page_start = page.then(|| body.str("recovery_id").to_owned());
        self.sql
            .run(self.deadline, "hub_recovery_ignored", move |store| {
                Ok(store.hub_recovery_ignored(&id, &hub, &fleet, page_start.as_deref())?)
            })
            .await
    }
}
