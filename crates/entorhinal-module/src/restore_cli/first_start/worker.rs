use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

use cortexkit_restore::{
    answer::{codes, HereNow},
    folder::{Refusal, Restored, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME},
    run::{Phase, RestoreRunReply},
    What,
};
use entorhinal_core::store_restore::LiveFonso;
use subc_client_rs::ModuleHandle;
use tokio::time::{self, Instant};

use super::{
    authority::retire_names,
    project_folders,
    state::{atomic_json, remove, sync_folder, Stage, Work},
};
use crate::{restore_ops::confirmed_retire_ids, HandlerError, ProjectsHandler, MODULE_ID};

const START_BUDGET: Duration = Duration::from_secs(60);
pub(super) const RETRY: Duration = Duration::from_secs(2);

#[async_trait::async_trait]
pub(super) trait Service: Send + Sync {
    async fn restore_run(&self, run: &str) -> Result<RestoreRunReply, HandlerError>;
    async fn mark_done(&self, run: &str, code: &str) -> Result<bool, String>;
}

#[async_trait::async_trait]
impl Service for ModuleHandle {
    async fn restore_run(&self, run: &str) -> Result<RestoreRunReply, HandlerError> {
        let value = self
            .restore_run(run)
            .await
            .map_err(|error| HandlerError::new(codes::RUN_UNKNOWN, error.to_string()))?;
        RestoreRunReply::from_value(value)
            .map_err(|error| HandlerError::new(codes::RUN_UNKNOWN, error.to_string()))
    }

    async fn mark_done(&self, run: &str, code: &str) -> Result<bool, String> {
        self.restore_own_todo(run, code, true)
            .await
            .map_err(|error| error.to_string())
    }
}

/// A takeover that a restore left for this start. The SDK calls the HELLO_ACK
/// hook, which names the data folder, before it hands out the connection that
/// the takeover asks the service with, so it can only start once both are there.
pub(crate) struct PendingTakeover {
    handler: Weak<ProjectsHandler>,
    data: Mutex<Option<PathBuf>>,
}

impl PendingTakeover {
    pub(crate) fn new(handler: &Arc<ProjectsHandler>) -> Self {
        Self {
            handler: Arc::downgrade(handler),
            data: Mutex::default(),
        }
    }

    pub(crate) fn acknowledged(&self, ack: &subc_protocol::ModuleHelloAckBody) {
        let Ok(descriptor) = crate::descriptor_from_ack(ack) else {
            return;
        };
        let cortexkit_store_types::StorageBackend::Sqlite { path } = descriptor.backend else {
            return;
        };
        *self.data.lock().unwrap() = Path::new(&path).parent().map(Path::to_owned);
    }

    pub(crate) fn start(&self, module: ModuleHandle) {
        let Some(data) = self.data.lock().unwrap().take() else {
            return;
        };
        let handler = self.handler.clone();
        let started = Instant::now();
        tokio::spawn(async move {
            if let Err(error) = drive(handler, &data, &module, started).await {
                tracing::warn!(%error, "could not finish the pending restore work");
            }
        });
    }
}

pub(super) async fn drive(
    handler: Weak<ProjectsHandler>,
    data: &Path,
    service: &dyn Service,
    started: Instant,
) -> io::Result<()> {
    let mut marker = match Restored::take(data) {
        Ok(marker) => marker,
        Err(error) => return Restored::refuse_in(data, error.code()).map_err(io::Error::other),
    };
    let mut work = match Work::read(data) {
        Ok(Some(work)) => work,
        Ok(None) if marker.is_none() => return Ok(()),
        Err(error) if marker.is_none() => return Err(error),
        Ok(None) | Err(_) => {
            return refuse(
                data,
                marker.as_ref(),
                HandlerError::new(
                    codes::RUN_UNKNOWN,
                    "The pending Fonso restore is missing its confirmed plan.",
                ),
            );
        }
    };
    if matches!(work.stage, Stage::FoldersOnly) {
        return project_folders::finish_replacement(data, service, &work, handler).await;
    }
    if marker.as_ref().is_some_and(|marker| {
        marker.handoff.module != MODULE_ID
            || marker
                .handoff
                .restore_run
                .as_deref()
                .is_some_and(|run| run != work.run)
    }) {
        return refuse(
            data,
            marker.as_ref(),
            HandlerError::new(
                codes::RUN_UNKNOWN,
                "The pending Fonso restore does not match the confirmed plan.",
            ),
        );
    }
    if matches!(work.stage, Stage::Cancelled { .. }) {
        for file in [RESTORED_NAME, REFUSED_NAME, PROGRESS_NAME] {
            remove(data, file)?;
        }
        return Ok(());
    }
    if marker.is_some() && Restored::refusal(data).map_err(io::Error::other)?.is_some() {
        return Ok(());
    }
    let mut heartbeat = time::interval(Duration::from_secs(10));
    if matches!(
        work.stage,
        Stage::Prepared | Stage::Authorized { deferred: false }
    ) {
        let Some(marker) = marker.as_ref() else {
            return Ok(());
        };
        let authorized = async {
            let reply = service.restore_run(&work.run).await?;
            let (plan, step) = reply
                .verify_step_for(&work.run, MODULE_ID)
                .map_err(|error| HandlerError::new(codes::RUN_UNKNOWN, error.to_string()))?;
            if !matches!(step.phase, Phase::Place | Phase::Start)
                || reply.plan_sha256.as_deref() != Some(&work.plan_digest)
                || step
                    .document_sha256
                    .as_deref()
                    .is_some_and(|digest| digest != work.document_digest)
                || plan
                    .lost
                    .as_ref()
                    .is_some_and(|lost| lost.machine_id != work.lost)
                || plan.here.machine_id == work.lost
            {
                return Err(HandlerError::new(
                    codes::RUN_UNKNOWN,
                    "The pending Fonso restore does not match the confirmed plan.",
                ));
            }
            let rows = if work.projected.is_empty() {
                Vec::new()
            } else {
                vec![
                    HereNow::from_all(What::FONSOS, work.projected.clone(), None).map_err(
                        |error| HandlerError::new(codes::RUN_UNKNOWN, error.to_string()),
                    )?,
                ]
            };
            let projected: Vec<_> = work
                .projected
                .iter()
                .map(|id| LiveFonso {
                    agent_id: id.clone(),
                    name: String::new(),
                })
                .collect();
            let confirmed = confirmed_retire_ids(plan, &rows, &projected)
                .map_err(|error| HandlerError::new(error.code(), error.to_string()))?;
            if confirmed != work.confirmed || retire_names(plan, &rows) != work.retire_names {
                return Err(HandlerError::new(
                    codes::PLAN_CHANGED,
                    "The pending retirements do not match the confirmed plan.",
                ));
            }
            Ok(())
        };
        let authorized = time::timeout_at(started + START_BUDGET, authorized);
        tokio::pin!(authorized);
        let outcome = loop {
            tokio::select! {
                result = &mut authorized => break result,
                _ = heartbeat.tick() => marker.write_progress(0, None, What::FONSOS).map_err(io::Error::other)?,
            }
        };
        match outcome {
            Ok(Ok(())) => (),
            Ok(Err(error)) => return refuse(data, Some(marker), error),
            Err(_) => {
                return refuse(
                    data,
                    Some(marker),
                    HandlerError::new(
                        codes::RUN_UNKNOWN,
                        "The service could not confirm the pending Fonso restore in time.",
                    ),
                )
            }
        }
        if matches!(work.stage, Stage::Prepared) {
            work.stage = Stage::Authorized { deferred: false };
            work.write(data)?;
        }
    }
    if let Stage::Authorized { deferred } = work.stage {
        if marker.is_none() && !deferred {
            return Ok(());
        }
        if deferred {
            clear_marker(data, &mut marker)?;
        }
        loop {
            let outcome = {
                let Some(handler) = handler.upgrade() else {
                    return Ok(());
                };
                let ready = AtomicBool::new(false);
                let attempt = take(&handler, &work, &ready);
                tokio::pin!(attempt);
                loop {
                    tokio::select! {
                        biased;
                        result = &mut attempt => break result,
                        _ = heartbeat.tick(), if marker.is_some() => {
                            if let Some(marker) = &marker {
                                marker.write_progress(0, None, What::FONSOS).map_err(io::Error::other)?;
                            }
                        }
                        _ = time::sleep_until(started + START_BUDGET), if marker.is_some() && !ready.load(Ordering::Relaxed) => {
                            if !ready.load(Ordering::Relaxed) {
                                break Err(HandlerError::new("hub_not_ready", "The restore will finish when this computer can reach your main computer."));
                            }
                        }
                    }
                }
            };
            match outcome {
                Ok((took, projects)) => {
                    work.stage = Stage::Complete {
                        took,
                        marked: false,
                    };
                    work.project_folders = projects;
                    work.write(data)?;
                    break;
                }
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "hub_not_ready" | "hub_unavailable" | "store_unavailable"
                    ) =>
                {
                    if marker.is_some() && Instant::now() >= started + START_BUDGET {
                        work.stage = Stage::Authorized { deferred: true };
                        work.write(data)?;
                        clear_marker(data, &mut marker)?;
                    }
                    time::sleep(RETRY).await;
                }
                Err(error) => {
                    refuse(data, marker.as_ref(), error)?;
                    work.stage = Stage::Refused;
                    return work.write(data);
                }
            }
        }
    }
    if matches!(work.stage, Stage::Complete { .. }) {
        clear_marker(data, &mut marker)?;
        let watch = project_folders::wait_for_folders(handler, work.project_folders.clone(), None);
        project_folders::finish(data, service, &mut work, watch).await?;
    }
    Ok(())
}

async fn take(
    handler: &ProjectsHandler,
    work: &Work,
    ready: &AtomicBool,
) -> Result<(bool, Option<BTreeSet<String>>), HandlerError> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let fleet = handler
        .served_hub_sql()
        .run(deadline, "restore_start_fleet", |store| {
            Ok(store.restore_fleet()?.id)
        })
        .await?;
    if fleet.as_deref() != Some(&work.fleet) {
        return Err(HandlerError::new(
            codes::PLAN_CHANGED,
            "The computers that this one is in sync with changed before it could take over Fonsos.",
        ));
    }
    let check = handler
        .check_joined_restore_take(
            &work.run,
            &work.lost,
            Some(&work.confirmed),
            work.lived_there.as_ref(),
            deadline,
        )
        .await?;
    ready.store(true, Ordering::Relaxed);
    for fonso in check.made_here {
        if work
            .retire_names
            .get(&fonso.agent_id)
            .is_some_and(|names| !names.contains(&fonso.name))
        {
            let mut error = HandlerError::new(
                codes::PLAN_CHANGED,
                "A Fonso's name changed after the restore was confirmed.",
            );
            error.detail = Some(serde_json::json!({"ids":[fonso.agent_id], "names":[fonso.name]}));
            return Err(error);
        }
    }
    let result = handler
        .execute_joined_restore_take(
            &work.run,
            &work.lost,
            &work.confirmed,
            true,
            work.lived_there.as_ref(),
            deadline,
        )
        .await?;
    let projects = project_folders::after_take(handler, &work.project_folders, &result).await?;
    Ok((
        !result.taken.is_empty() || !result.already_here.is_empty(),
        projects,
    ))
}

fn clear_marker(data: &Path, marker: &mut Option<Restored>) -> io::Result<()> {
    if let Some(marker) = marker.take() {
        marker.done().map_err(io::Error::other)?;
        sync_folder(data)?;
    }
    remove(data, PROGRESS_NAME)
}

fn refuse(data: &Path, marker: Option<&Restored>, error: HandlerError) -> io::Result<()> {
    let mut refusal = Refusal::new(error.code);
    if let Some(detail) = error.detail {
        refusal.causes = detail.get("causes").cloned();
        if let Some(values) = detail.get("values").and_then(serde_json::Value::as_object) {
            refusal.values.extend(values.clone());
        } else {
            for key in ["names", "ids"] {
                if let Some(value) = detail.get(key) {
                    refusal.values.insert(key.into(), value.clone());
                }
            }
        }
    }
    if let Some(marker) = marker {
        marker.refuse_with(&refusal).map_err(io::Error::other)
    } else {
        atomic_json(&data.join(REFUSED_NAME), &refusal)
    }
}

#[cfg(test)]
mod tests;
