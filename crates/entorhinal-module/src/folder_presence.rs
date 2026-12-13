//! Publish local folder facts independently of the writes that register folders.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use entorhinal_core::folder_presence::OP;
use tokio::{
    sync::Notify,
    time::{sleep, Instant},
};

use crate::{hub_identity_log::SharedLog, hub_write::HubSql, HandlerError, ProjectsHandler};

pub(super) const METHOD: &str = "project.computers";
const BUDGET: Duration = Duration::from_secs(8);
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

pub(super) struct Worker {
    machine: String,
    sql: HubSql,
    commits: Arc<Notify>,
    log: Arc<Mutex<Option<Arc<dyn SharedLog>>>>,
    #[cfg(test)]
    idle: Arc<Notify>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Pass {
    Idle,
    Progress,
    Waiting,
}

impl ProjectsHandler {
    pub(super) fn folder_presence_worker(&self) -> Option<Worker> {
        if self.health.origin.is_foreign() {
            return None;
        }
        Some(Worker {
            machine: self.health.origin.daemon_id()?.into(),
            sql: self.hub_sql(),
            commits: self.commits.clone(),
            log: self.hub_shared_log.clone(),
            #[cfg(test)]
            idle: Arc::default(),
        })
    }

    #[cfg(not(test))]
    pub(super) fn start_folder_presence(&self) {
        let mut task = self.folder_presence_task.lock().unwrap();
        if task.is_none() {
            if let Some(worker) = self.folder_presence_worker() {
                *task = Some(tokio::spawn(worker.run()));
            }
        }
    }

    #[cfg(test)]
    pub(super) fn start_folder_presence_observing_idle(&self) -> Arc<Notify> {
        let worker = self.folder_presence_worker().expect("local store fixture");
        let idle = worker.idle.clone();
        let mut task = self.folder_presence_task.lock().unwrap();
        assert!(task.is_none());
        *task = Some(tokio::spawn(worker.run()));
        idle
    }

    pub(super) async fn stop_folder_presence(&self) {
        let task = self.folder_presence_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
            self.hub_sql.wait().await;
        }
    }
}

impl Worker {
    async fn run(self) {
        let mut backoff = INITIAL_BACKOFF;
        while self.sql.available() {
            let commit = self.commits.notified();
            let result = self.reconcile().await;
            if let Err(error) = &result {
                tracing::debug!(code = %error.code, message = %error.message, "folder presence will retry");
            }
            match result {
                Ok(Pass::Progress) => backoff = INITIAL_BACKOFF,
                Ok(Pass::Idle) => {
                    backoff = INITIAL_BACKOFF;
                    #[cfg(test)]
                    self.idle.notify_one();
                    commit.await;
                }
                Ok(Pass::Waiting) | Err(_) => {
                    // Retry a missing advertisement or unreachable hub without
                    // putting either condition on the foreground health path.
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    pub(super) async fn reconcile(&self) -> Result<Pass, HandlerError> {
        let deadline = Instant::now() + BUDGET;
        let machine = self.machine.clone();
        let own_digest =
            crate::hub_write::params_digest(OP, &serde_json::json!({"machine":machine}))?;
        let (state, dirty, pending) = self
            .sql
            .run(deadline, "read folder presence", move |store| {
                if store.is_foreign() {
                    return Ok((None, false, None));
                }
                let state = store.identity_log_status()?.state;
                let dirty = store.folder_presence_changes(&machine)?.is_some();
                let pending = if state == "enabled" {
                    // A store restored onto this computer can retain attempts
                    // created by its previous owner. Never resend those.
                    store
                        .open_hub_attempts(OP)?
                        .into_iter()
                        .find(|attempt| attempt.write.params_digest == own_digest)
                } else {
                    None
                };
                Ok((Some(state), dirty, pending))
            })
            .await?;
        if !dirty && pending.is_none() {
            return Ok(Pass::Idle);
        }

        let changed = match state.as_deref() {
            Some("disabled") => {
                let machine = self.machine.clone();
                self.sql
                    .apply(deadline, "write local folder presence", move |store| {
                        Ok(store.write_local_folder_presence(&machine)?)
                    })
                    .await?
            }
            Some("enabled") => {
                let log = self.log.lock().unwrap().clone();
                let Some(log) = log else {
                    return Ok(Pass::Waiting);
                };
                match crate::shared_write::write_folder_presence(
                    log.as_ref(),
                    &self.sql,
                    &self.machine,
                    pending,
                    deadline,
                )
                .await
                {
                    Ok(changed) => changed,
                    Err(error) if error.code == "peer_build_too_old" => return Ok(Pass::Waiting),
                    Err(error) => return Err(error),
                }
            }
            _ => return Ok(Pass::Waiting),
        };
        if changed {
            self.commits.notify_waiters();
            Ok(Pass::Progress)
        } else {
            Ok(Pass::Idle)
        }
    }
}
