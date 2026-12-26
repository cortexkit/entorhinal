//! Data waiting on this computer for a module it didn't run when the Fonso
//! arrived. Once that module runs here and can read carried streams, its data
//! is imported and activated (a late import); once the Fonso is retired or
//! merged, its waiting streams are discarded through Backup and Restore. A
//! later arrival that replaces a waiting row queues the older row's other
//! streams for the same discard.
//!
//! A late import holds the Fonso's move slot through its waiting row's
//! `importing` mark, which survives a restart: a crash mid-import resumes the
//! same import, and move or archive admission refuses until it settles. The
//! row is deleted only after `activate` succeeded, because the participant
//! checks `agent.waiting_for` before both calls.
//!
//! Nothing here polls. A pass runs at start, when the daemon's catalog
//! changes, when a move writes waiting rows, and when the journal commits (a
//! retire arrives that way). A row is looked at again only once its module's
//! daemon entries changed since its last settled attempt; only an attempt
//! that failed transiently is retried on a timer, with backoff.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cortexkit_role_agent_data::{
    describe::CARRIED_IMPORT, errors::DriverAction, refs::CutId, request::CarriedKind,
};
use entorhinal_core::agent_waiting::{
    LateClaim, WaitingDiscard, WaitingReason, WaitingRefusal, WaitingRow,
};
use subc_client_rs::{CatalogList, SupervisorListResponse};

use crate::{
    door_client::DoorError,
    move_driver::{
        backoff, cut_not_ready, cut_wait_expired, participant_action, retry_wait, Worker,
        CUT_NOT_READY_NOTE,
    },
    move_receiver::carried_member,
    participant_client::{AgentRef, ClientError, CutRequest, ParticipantClient, Refs, Refusal},
    participant_discovery::Participant,
    HandlerError,
};

/// Refusals of `cut.discard_waiting` that mean this computer sent a request
/// Backup and Restore will never accept. Retrying cannot help, so the stream
/// is held with a warning until the module restarts.
const DISCARD_HOLDS: [&str; 3] = [
    "caller_forbidden",
    "invalid_request",
    "stream_label_too_long",
];

/// A waiting row: (agent, module, cut).
type RowKey = (String, String, String);

/// What a failed late import means for its row.
enum Settle {
    /// Try the same import again later; the row's reason stays.
    Retry,
    /// The module can't read the cut yet: try again later, until the deadline
    /// makes this refusal the row's reason.
    CutNotReady(WaitingRefusal),
    /// Keep the row waiting with this reason until the module changes.
    Wait(WaitingReason),
}

/// The timed retry of a transient failure.
#[derive(Default)]
struct Backoff {
    attempts: i64,
    /// When to try again, in ms.
    retry_at: i64,
    /// When the module first answered that it can't read the row's cut yet.
    /// Any other failure ends that wait.
    cut_not_ready_since: Option<i64>,
}

#[derive(Default)]
pub(crate) struct LateImports {
    /// Each configured module's daemon entries as last read, as an opaque
    /// fingerprint, or `None` for a module that isn't enabled and ready.
    /// Cleared by a catalog change, so the next pass reads the lists again.
    entries: Option<BTreeMap<String, Option<String>>>,
    /// The module's fingerprint when each row last settled (imported nothing
    /// and needs no retry). The row is looked at again only once it differs.
    settled: BTreeMap<RowKey, Option<String>>,
    /// Backoff for transient failures, per row (`""`), per discarded stream,
    /// or for reading the daemon's lists (`daemon_lists`).
    retry: BTreeMap<(RowKey, String), Backoff>,
    /// Discards refused for good, by stream, with the refusal code.
    held: BTreeMap<(RowKey, String), String>,
}

pub(crate) async fn run(
    worker: Worker,
    mut catalog: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    commits: Arc<tokio::sync::Notify>,
) {
    let mut imports = LateImports::default();
    loop {
        // Arm the wake-ups before the pass so a change during it is not lost.
        let rows_written = worker.wake.waiting.notified();
        let committed = commits.notified();
        tokio::pin!(rows_written, committed);
        rows_written.as_mut().enable();
        committed.as_mut().enable();
        let Some(slot) = worker.store.upgrade() else {
            return;
        };
        let local = slot
            .lock()
            .unwrap()
            .clone()
            .is_some_and(|store| !store.is_foreign());
        drop(slot);
        let retry = if local {
            imports.pass(&worker).await.unwrap_or_else(|error| {
                tracing::debug!(target: "move_driver", code = %error.code, "late import pass failed");
                Some(backoff(1))
            })
        } else {
            None
        };
        tokio::select! {
            changed = catalog_changed(&mut catalog) => {
                if changed {
                    imports.catalog_changed();
                } else {
                    catalog = None;
                }
            }
            () = &mut rows_written => {}
            () = &mut committed => {}
            () = tokio::time::sleep(retry.unwrap_or_default()), if retry.is_some() => {}
        }
    }
}

/// Waits for the next catalog notice; false once the watch is gone.
async fn catalog_changed(catalog: &mut Option<tokio::sync::watch::Receiver<Option<u64>>>) -> bool {
    match catalog {
        Some(changes) => changes.changed().await.is_ok(),
        None => std::future::pending().await,
    }
}

/// Each configured module's fingerprint: its supervisor and catalog entries
/// when it is enabled and ready, else `None`. A new build, a restart or a
/// state change alters the entries and so the fingerprint.
fn fingerprints(
    supervisor: &SupervisorListResponse,
    catalog: &CatalogList,
) -> BTreeMap<String, Option<String>> {
    supervisor
        .modules
        .iter()
        .map(|configured| {
            let entry = catalog
                .modules
                .iter()
                .find(|entry| entry.module_id == configured.module_id);
            let running = configured.enabled && entry.is_some_and(|entry| entry.ready);
            let fingerprint = running.then(|| {
                format!(
                    "{:?}|{}",
                    configured,
                    serde_json::to_string(&entry).unwrap_or_default()
                )
            });
            (configured.module_id.clone(), fingerprint)
        })
        .collect()
}

fn late_request(row: &WaitingRow) -> Result<CutRequest, &'static str> {
    let refs = Refs::new(
        row.refs
            .iter()
            .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
            .collect(),
    )
    .map_err(|_| "invalid_refs")?;
    let cut = CutId::new(row.cut_id.clone()).map_err(|_| "invalid_cut_id")?;
    Ok(CutRequest::new(refs, cut).with_carried(carried_member(
        CarriedKind::Late,
        &row.agent_id,
        &row.streams,
    )?))
}

fn settle(op: &str, error: ClientError) -> Settle {
    let failed = |code: String, message: Option<String>| {
        Settle::Wait(WaitingReason::ImportFailed {
            detail: WaitingRefusal { code, message },
        })
    };
    match error {
        ClientError::OutcomeUnknown => Settle::Retry,
        // `cut_import_pending` is Backup and Restore's code for the same wait.
        // It isn't one of the participant contract's codes, so the client
        // reports it as a violation.
        ClientError::Refused(Refusal { code, message, .. })
        | ClientError::ContractViolation { code, message, .. }
            if op == "agent_data.import" && cut_not_ready(&code) =>
        {
            Settle::CutNotReady(WaitingRefusal { code, message })
        }
        ClientError::Refused(refusal) if refusal.code == "incompatible_version" => {
            Settle::Wait(WaitingReason::FormatUnreadable)
        }
        ClientError::Refused(refusal)
            if matches!(
                participant_action(op, &refusal.code),
                Some(
                    DriverAction::Retry
                        | DriverAction::RetryLater
                        | DriverAction::RetryWithinStep
                        // An operator clears the condition, not the module, so
                        // no catalog change follows: retry on the timer.
                        | DriverAction::RetryAfterOperator
                )
            ) =>
        {
            Settle::Retry
        }
        ClientError::Refused(refusal) => failed(refusal.code, refusal.message),
        ClientError::ContractViolation { code, message, .. } => failed(code, message),
        ClientError::InvalidReply(message) => failed("invalid_reply".into(), Some(message)),
    }
}

impl LateImports {
    fn waiting_out(&self, id: &(RowKey, String), now: i64) -> bool {
        self.retry
            .get(id)
            .is_some_and(|retry| retry_wait(now, retry.retry_at).is_some())
    }

    fn back_off(&mut self, id: (RowKey, String), now: i64) {
        let retry = self.retry.entry(id).or_default();
        retry.attempts = retry.attempts.saturating_add(1);
        retry.retry_at = now.saturating_add(backoff(retry.attempts).as_millis() as i64);
        retry.cut_not_ready_since = None;
    }

    /// Schedule another try for a row whose module can't read the cut yet.
    /// Once it has said so until the deadline, return the reason to settle the
    /// row with instead.
    fn wait_for_cut(
        &mut self,
        id: (RowKey, String),
        mut refusal: WaitingRefusal,
        now: i64,
    ) -> Option<WaitingReason> {
        // A start in the future was saved before the clock was set back. Keeping
        // it would extend the deadline by that change, so the wait starts again.
        let since = self
            .retry
            .get(&id)
            .and_then(|retry| retry.cut_not_ready_since)
            .map_or(now, |since| since.min(now));
        if cut_wait_expired(since, now) {
            refusal
                .message
                .get_or_insert_with(|| CUT_NOT_READY_NOTE.into());
            return Some(WaitingReason::ImportFailed { detail: refusal });
        }
        self.back_off(id.clone(), now);
        self.retry.entry(id).or_default().cut_not_ready_since = Some(since);
        None
    }

    /// The daemon's catalog changed: read its lists again on the next pass.
    pub(crate) fn catalog_changed(&mut self) {
        self.entries = None;
    }

    /// One look at every waiting row on this computer. Returns how long until
    /// the earliest timed retry of a transient failure, if one is pending.
    pub(crate) async fn pass(&mut self, worker: &Worker) -> Result<Option<Duration>, HandlerError> {
        let rows = worker.sql(|store| store.list_agent_waiting()).await?;
        let queued = worker.sql(|store| store.list_waiting_discards()).await?;
        let now = (worker.clock)();
        let keys: Vec<RowKey> = rows
            .iter()
            .map(|row| (row.agent_id.clone(), row.module.clone(), row.cut_id.clone()))
            .collect();
        let queued_ids: Vec<_> = queued.iter().map(queued_id).collect();
        // Forget rows that are gone, so a row written again starts fresh.
        self.settled.retain(|key, _| keys.contains(key));
        let lists_id = (
            (String::new(), "daemon_lists".into(), String::new()),
            String::new(),
        );
        self.retry
            .retain(|id, _| keys.contains(&id.0) || *id == lists_id || queued_ids.contains(id));
        self.discard_queued(worker, queued, now).await?;
        if self.entries.is_none() && rows.iter().any(|row| !row.retired) {
            if self.waiting_out(&lists_id, now) {
                return Ok(self.next_retry(now));
            }
            let lists = match worker.discovery.supervisor_list().await {
                Ok(supervisor) => worker
                    .discovery
                    .catalog_list()
                    .await
                    .ok()
                    .map(|catalog| (supervisor, catalog)),
                Err(_) => None,
            };
            match lists {
                Some((supervisor, catalog)) => {
                    self.retry.remove(&lists_id);
                    self.entries = Some(fingerprints(&supervisor, &catalog));
                }
                None => {
                    self.back_off(lists_id, now);
                    return Ok(self.next_retry(now));
                }
            }
        }
        for (row, key) in rows.iter().zip(keys) {
            if row.retired {
                self.discard(worker, row, &key, now).await?;
                continue;
            }
            let fingerprint = self
                .entries
                .as_ref()
                .and_then(|entries| entries.get(&row.module).cloned())
                .flatten();
            if !row.importing {
                let retry_id = (key.clone(), String::new());
                if self.retry.contains_key(&retry_id) {
                    if self.waiting_out(&retry_id, now) {
                        continue;
                    }
                } else if self.settled.get(&key) == Some(&fingerprint) {
                    continue;
                }
            }
            let Some(fingerprint) = fingerprint else {
                let (agent, module, cut) = key.clone();
                if row.importing {
                    worker
                        .sql(move |s| {
                            s.finish_late_import(
                                &agent,
                                &module,
                                &cut,
                                Some(WaitingReason::NotInstalled),
                            )
                        })
                        .await?;
                } else if row.reason != WaitingReason::NotInstalled {
                    worker
                        .sql(move |s| {
                            s.set_agent_waiting_reason(
                                &agent,
                                &module,
                                &cut,
                                WaitingReason::NotInstalled,
                            )
                        })
                        .await?;
                }
                self.retry.remove(&(key.clone(), String::new()));
                self.settled.insert(key, None);
                continue;
            };
            self.late_import(worker, row, key, fingerprint, now).await?;
        }
        Ok(self.next_retry(now))
    }

    fn next_retry(&self, now: i64) -> Option<Duration> {
        self.retry
            .iter()
            .filter(|(id, _)| !self.held.contains_key(id))
            .map(|(_, retry)| retry_wait(now, retry.retry_at).unwrap_or_default())
            .min()
    }

    async fn late_import(
        &mut self,
        worker: &Worker,
        row: &WaitingRow,
        key: RowKey,
        fingerprint: String,
        now: i64,
    ) -> Result<(), HandlerError> {
        let retry_id = (key.clone(), String::new());
        let Ok(transport) = worker.discovery.open_participant(&row.module).await else {
            self.back_off(retry_id, now);
            return Ok(());
        };
        let client = ParticipantClient::new(&Participant {
            module_id: row.module.clone(),
            transport,
        });
        let Ok(description) = client.describe().await else {
            self.back_off(retry_id, now);
            return Ok(());
        };
        let (agent, module, cut) = key.clone();
        let readable = description
            .features
            .as_ref()
            .is_some_and(|features| features.iter().any(|f| f == CARRIED_IMPORT));
        if !readable {
            // The module runs but can't take carried streams: nothing is sent.
            self.retry.remove(&retry_id);
            self.settled.insert(key, Some(fingerprint));
            worker
                .sql(move |s| {
                    s.finish_late_import(
                        &agent,
                        &module,
                        &cut,
                        Some(WaitingReason::FormatUnreadable),
                    )
                })
                .await?;
            return Ok(());
        }
        if !row.importing {
            let (agent, module, cut) = key.clone();
            let claim = match worker.hub() {
                // Without the hub's claim view nobody can say the Fonso is
                // held here; the hub attaches shortly after start.
                None => LateClaim::Busy,
                Some(hub) => {
                    worker
                        .sql(move |s| {
                            hub.with_context(|context| {
                                s.claim_late_import(&agent, &module, &cut, context)
                            })
                        })
                        .await?
                }
            };
            match claim {
                LateClaim::Claimed => {}
                // A move, archive or restore of the Fonso is open, or its
                // claim can't be read yet; both end without a catalog change,
                // so look again later.
                LateClaim::Busy => {
                    self.back_off(retry_id, now);
                    return Ok(());
                }
                // Held elsewhere, terminal (the next pass discards it), or the
                // row changed: nothing to retry on a timer.
                LateClaim::HeldElsewhere | LateClaim::Terminal | LateClaim::Stale => {
                    self.retry.remove(&retry_id);
                    self.settled.insert(key, Some(fingerprint));
                    return Ok(());
                }
            }
        }
        let outcome = match late_request(row) {
            Err(code) => Settle::Wait(WaitingReason::ImportFailed {
                detail: WaitingRefusal {
                    code: "plan_malformed".into(),
                    message: Some(code.into()),
                },
            }),
            Ok(request) => match client.import(&request).await {
                Err(error) => settle("agent_data.import", error),
                Ok(_) => {
                    // A retire or merge may have landed while the import ran:
                    // a terminal Fonso's data is discarded, never activated.
                    let agent_id = row.agent_id.clone();
                    if worker.sql(move |s| s.agent_terminal(&agent_id)).await? {
                        self.retry.remove(&retry_id);
                        self.settled.remove(&key);
                        worker
                            .sql(move |s| s.release_late_import(&agent, &module, &cut))
                            .await?;
                        tracing::info!(target: "move_driver", agent_id = %row.agent_id,
                            module = %row.module, "Fonso ended during a late import; discarding");
                        return Ok(());
                    }
                    match client.activate(&request).await {
                        Err(error) => settle("agent_data.activate", error),
                        Ok(_) => {
                            self.settled.remove(&key);
                            self.retry.remove(&retry_id);
                            worker
                                .sql(move |s| s.finish_late_import(&agent, &module, &cut, None))
                                .await?;
                            tracing::info!(target: "move_driver", agent_id = %row.agent_id,
                                module = %row.module, "imported waiting data");
                            return Ok(());
                        }
                    }
                }
            },
        };
        let settled = match outcome {
            Settle::Retry => {
                self.back_off(retry_id.clone(), now);
                None
            }
            Settle::CutNotReady(refusal) => self.wait_for_cut(retry_id.clone(), refusal, now),
            Settle::Wait(reason) => Some(reason),
        };
        match settled {
            None => {
                worker
                    .sql(move |s| s.release_late_import(&agent, &module, &cut))
                    .await?;
            }
            Some(reason) => {
                self.retry.remove(&retry_id);
                self.settled.insert(key, Some(fingerprint));
                worker
                    .sql(move |s| s.finish_late_import(&agent, &module, &cut, Some(reason)))
                    .await?;
            }
        }
        Ok(())
    }

    /// Discard each waiting stream of a retired Fonso, then its row. A stream
    /// Backup and Restore no longer holds as waiting (`not_waiting`) is done
    /// too: its module owns it now, or no move delivered it.
    async fn discard(
        &mut self,
        worker: &Worker,
        row: &WaitingRow,
        key: &RowKey,
        now: i64,
    ) -> Result<(), HandlerError> {
        if row.streams.is_empty() {
            let (agent, module, cut) = key.clone();
            worker
                .sql(move |s| s.remove_empty_waiting(&agent, &module, &cut))
                .await?;
            return Ok(());
        }
        for stream in &row.streams {
            let id = (key.clone(), stream.session_ref.clone());
            if !self
                .discard_stream(worker, &row.agent_id, &row.module, id, now)
                .await
            {
                continue;
            }
            let (agent, module, cut) = key.clone();
            let session_ref = stream.session_ref.clone();
            worker
                .sql(move |s| s.discarded_waiting_stream(&agent, &module, &cut, &session_ref))
                .await?;
        }
        Ok(())
    }

    /// Discard the streams an older waiting row named that a later arrival's
    /// row replaced and no longer names, under the same rules as a retired
    /// Fonso's streams.
    async fn discard_queued(
        &mut self,
        worker: &Worker,
        queued: Vec<WaitingDiscard>,
        now: i64,
    ) -> Result<(), HandlerError> {
        for discard in queued {
            let id = queued_id(&discard);
            if self
                .discard_stream(worker, &discard.agent_id, &discard.module, id, now)
                .await
            {
                worker
                    .sql(move |s| s.waiting_discard_done(&discard))
                    .await?;
            }
        }
        Ok(())
    }

    /// Ask Backup and Restore to discard one waiting stream. True once the
    /// stream is done: discarded, or no longer held as waiting there
    /// (`not_waiting`: its module owns it now, or no move delivered it).
    async fn discard_stream(
        &mut self,
        worker: &Worker,
        agent_id: &str,
        module: &str,
        id: (RowKey, String),
        now: i64,
    ) -> bool {
        if self.held.contains_key(&id) || self.waiting_out(&id, now) {
            return false;
        }
        match worker.door.discard_waiting(&id.1, module).await {
            Ok(_) => {}
            Err(DoorError::Refused { code, .. }) if code == "not_waiting" => {}
            Err(DoorError::Refused { code, .. }) if DISCARD_HOLDS.contains(&code.as_str()) => {
                tracing::warn!(target: "move_driver", %code, %agent_id, %module,
                    session_ref = %id.1, "Backup and Restore refused to discard a waiting stream");
                self.held.insert(id, code);
                return false;
            }
            Err(_) => {
                self.back_off(id, now);
                return false;
            }
        }
        self.retry.remove(&id);
        true
    }
}

/// The retry and hold key of a queued discard. A cut id is hex, so the
/// `queued` marker never names a row.
fn queued_id(discard: &WaitingDiscard) -> (RowKey, String) {
    (
        (
            discard.agent_id.clone(),
            discard.module.clone(),
            "queued".into(),
        ),
        discard.session_ref.clone(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_scheduled_before_the_clock_was_set_back_runs_now() {
        let mut imports = LateImports::default();
        let id = |agent: &str| -> (RowKey, String) {
            (
                (agent.to_owned(), "module".into(), "cut".into()),
                String::new(),
            )
        };
        let now = 86_400_000;
        imports.back_off(id("a"), now);
        assert!(imports.waiting_out(&id("a"), now));
        assert_eq!(imports.next_retry(now), Some(backoff(1)));

        let set_back = 1_000;
        assert!(!imports.waiting_out(&id("a"), set_back));
        assert_eq!(imports.next_retry(set_back), Some(Duration::ZERO));
        // The next failure schedules a normal wait on the corrected clock.
        imports.back_off(id("a"), set_back);
        assert!(imports.waiting_out(&id("a"), set_back));
        assert_eq!(imports.next_retry(set_back), Some(backoff(2)));
    }

    #[test]
    fn a_cut_wait_begun_before_the_clock_was_set_back_starts_again() {
        use crate::move_driver::CUT_NOT_READY_DEADLINE_MS;
        let mut imports = LateImports::default();
        let mut wait = |now: i64| {
            let id = (
                ("agent".into(), "module".into(), "cut".into()),
                String::new(),
            );
            let refusal = WaitingRefusal {
                code: "cut_not_ready".into(),
                message: None,
            };
            imports.wait_for_cut(id, refusal, now)
        };
        assert!(wait(86_400_000).is_none());

        let set_back = 1_000;
        assert!(wait(set_back).is_none());
        assert!(wait(set_back + CUT_NOT_READY_DEADLINE_MS - 1).is_none());
        assert!(matches!(
            wait(set_back + CUT_NOT_READY_DEADLINE_MS),
            Some(WaitingReason::ImportFailed { .. })
        ));
    }

    /// A condition only the operator clears (an external resource missing)
    /// brings no catalog change, so a late import refused that way retries on
    /// the timer instead of waiting for the module to change.
    #[test]
    fn a_refusal_the_operator_clears_retries_on_the_timer() {
        let code = "external_not_present";
        assert!(matches!(
            participant_action("agent_data.import", code),
            Some(DriverAction::RetryAfterOperator)
        ));
        let refused = ClientError::Refused(Refusal {
            code: code.into(),
            detail: None,
            message: None,
        });
        assert!(matches!(
            settle("agent_data.import", refused),
            Settle::Retry
        ));
    }
}
