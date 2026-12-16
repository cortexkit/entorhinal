//! Data waiting on this computer for a module it didn't run when the Fonso
//! arrived. Once that module runs here and can read carried streams, its data
//! is imported and activated (a late import); once the Fonso is retired, its
//! waiting streams are discarded through Backup and Restore.
//!
//! A late import holds the Fonso's move slot through its waiting row's
//! `importing` mark, which survives a restart: a crash mid-import resumes the
//! same import, and move or archive admission refuses until it settles. The
//! row is deleted only after `activate` succeeded, because the participant
//! checks `agent.waiting_for` before both calls.

use std::collections::BTreeMap;
use std::time::Duration;

use cortexkit_role_agent_data::{
    describe::CARRIED_IMPORT, errors::DriverAction, refs::CutId, request::CarriedKind,
};
use entorhinal_core::agent_waiting::{WaitingReason, WaitingRefusal, WaitingRow};

use crate::{
    door_client::DoorError,
    move_driver::{backoff, participant_action, Worker},
    move_receiver::carried_member,
    participant_client::{AgentRef, ClientError, CutRequest, ParticipantClient, Refs},
    participant_discovery::Participant,
    HandlerError,
};

const PASS: Duration = Duration::from_secs(15);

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
    /// Keep the row waiting with this reason until the module changes.
    Wait(WaitingReason),
}

#[derive(Default)]
pub(crate) struct LateImports {
    /// The module's `describe` reply when its row last failed for a reason
    /// only a different module build can fix. The row is retried only once
    /// the module answers differently (or after a restart).
    failed: BTreeMap<RowKey, String>,
    /// Backoff for transient failures, per row (`""`) or per discarded
    /// stream: (attempts, next try in ms).
    retry: BTreeMap<(RowKey, String), (i64, i64)>,
    /// Discards refused for good, by stream, with the refusal code.
    held: BTreeMap<(RowKey, String), String>,
}

pub(crate) async fn run(worker: Worker) {
    let mut imports = LateImports::default();
    let mut interval = tokio::time::interval(PASS);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(slot) = worker.store.upgrade() else {
            return;
        };
        let local = slot
            .lock()
            .unwrap()
            .clone()
            .is_some_and(|store| !store.is_foreign());
        drop(slot);
        if local {
            if let Err(error) = imports.pass(&worker).await {
                tracing::debug!(target: "move_driver", code = %error.code, "late import pass failed");
            }
        }
    }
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
        ClientError::Refused(refusal) if refusal.code == "incompatible_version" => {
            Settle::Wait(WaitingReason::FormatUnreadable)
        }
        ClientError::Refused(refusal)
            if matches!(
                participant_action(op, &refusal.code),
                Some(
                    DriverAction::Retry | DriverAction::RetryLater | DriverAction::RetryWithinStep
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
        self.retry.get(id).is_some_and(|(_, at)| now < *at)
    }

    fn back_off(&mut self, id: (RowKey, String), now: i64) {
        let entry = self.retry.entry(id).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = now.saturating_add(backoff(entry.0).as_millis() as i64);
    }

    /// One look at every waiting row on this computer.
    pub(crate) async fn pass(&mut self, worker: &Worker) -> Result<(), HandlerError> {
        let rows = worker.sql(|store| store.list_agent_waiting()).await?;
        let now = (worker.clock)();
        let mut lists = None;
        for row in rows {
            let key = (row.agent_id.clone(), row.module.clone(), row.cut_id.clone());
            if row.retired {
                self.discard(worker, &row, &key, now).await?;
                continue;
            }
            if lists.is_none() {
                let unavailable =
                    |error| HandlerError::new("unavailable", format!("daemon list: {error:?}"));
                lists = Some((
                    worker
                        .discovery
                        .supervisor_list()
                        .await
                        .map_err(unavailable)?,
                    worker.discovery.catalog_list().await.map_err(unavailable)?,
                ));
            }
            let (supervisor, catalog) = lists.as_ref().unwrap();
            let running = supervisor
                .modules
                .iter()
                .any(|m| m.module_id == row.module && m.enabled)
                && catalog
                    .modules
                    .iter()
                    .any(|m| m.module_id == row.module && m.ready);
            if !running {
                self.failed.remove(&key);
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
                continue;
            }
            if !row.importing && self.waiting_out(&(key.clone(), String::new()), now) {
                continue;
            }
            self.late_import(worker, &row, key, now).await?;
        }
        Ok(())
    }

    async fn late_import(
        &mut self,
        worker: &Worker,
        row: &WaitingRow,
        key: RowKey,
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
        let fingerprint = serde_json::to_string(&description).unwrap_or_default();
        if !row.importing && self.failed.get(&key) == Some(&fingerprint) {
            return Ok(());
        }
        let (agent, module, cut) = key.clone();
        let readable = description
            .features
            .as_ref()
            .is_some_and(|features| features.iter().any(|f| f == CARRIED_IMPORT));
        if !readable {
            // The module runs but can't take carried streams: nothing is sent.
            self.failed.insert(key, fingerprint);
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
            if !worker
                .sql(move |s| s.claim_late_import(&agent, &module, &cut))
                .await?
            {
                return Ok(());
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
                Ok(_) => match client.activate(&request).await {
                    Err(error) => settle("agent_data.activate", error),
                    Ok(_) => {
                        self.failed.remove(&key);
                        self.retry.remove(&retry_id);
                        worker
                            .sql(move |s| s.finish_late_import(&agent, &module, &cut, None))
                            .await?;
                        tracing::info!(target: "move_driver", agent_id = %row.agent_id,
                            module = %row.module, "imported waiting data");
                        return Ok(());
                    }
                },
            },
        };
        match outcome {
            Settle::Retry => {
                self.back_off(retry_id, now);
                worker
                    .sql(move |s| s.release_late_import(&agent, &module, &cut))
                    .await?;
            }
            Settle::Wait(reason) => {
                self.failed.insert(key, fingerprint);
                self.retry.remove(&retry_id);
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
            if self.held.contains_key(&id) || self.waiting_out(&id, now) {
                continue;
            }
            match worker
                .door
                .discard_waiting(&stream.session_ref, &row.module)
                .await
            {
                Ok(_) => {}
                Err(DoorError::Refused { code, .. }) if code == "not_waiting" => {}
                Err(DoorError::Refused { code, .. }) if DISCARD_HOLDS.contains(&code.as_str()) => {
                    tracing::warn!(target: "move_driver", %code, agent_id = %row.agent_id,
                        module = %row.module, session_ref = %stream.session_ref,
                        "Backup and Restore refused to discard a retired Fonso's waiting stream");
                    self.held.insert(id, code);
                    continue;
                }
                Err(_) => {
                    self.back_off(id, now);
                    continue;
                }
            }
            self.retry.remove(&id);
            let (agent, module, cut) = key.clone();
            let session_ref = stream.session_ref.clone();
            worker
                .sql(move |s| s.discarded_waiting_stream(&agent, &module, &cut, &session_ref))
                .await?;
        }
        Ok(())
    }
}
