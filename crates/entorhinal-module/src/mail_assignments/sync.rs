use std::{future::pending, sync::Arc, time::Duration};

use entorhinal_core::{
    mail_assignments::{
        AssignmentState, MailAckReason, MailAckStatus, MailComputerAck, MailLocalProviderAck,
        MailMutation,
    },
    RegistryStore,
};
use serde_json::json;
use tokio::{sync::watch, time::Instant};

use super::{
    changed, hub_not_ready,
    provider_client::{waiting_reason, Availability, Providers},
    revision, BOUND,
};
use crate::{
    hub_identity_log::{hub_sequence, SharedLog},
    shared_write::{MailPlan, MailWrite},
    HandlerError, ProjectsHandler,
};

const FIRST_RETRY: Duration = Duration::from_secs(5);
const MAX_RETRY: Duration = Duration::from_secs(60);

async fn watch_changed<T>(watch: &mut Option<watch::Receiver<T>>) -> bool {
    let Some(receiver) = watch else {
        return pending().await;
    };
    if receiver.changed().await.is_ok() {
        true
    } else {
        *watch = None;
        false
    }
}

fn retry_after(needs_retry: bool, catalog_live: bool, retry: Duration) -> Option<Duration> {
    if needs_retry {
        Some(retry)
    } else {
        (!catalog_live).then_some(MAX_RETRY)
    }
}

fn next_retry(retry: Duration) -> Duration {
    (retry * 2).min(MAX_RETRY)
}

async fn retry_timer(delay: Option<Duration>) {
    match delay {
        Some(delay) => tokio::time::sleep(delay).await,
        None => pending().await,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Confirmation {
    status: MailAckStatus,
    reason: Option<MailAckReason>,
    module: Option<String>,
    providers: Vec<String>,
}

impl Confirmation {
    fn unknown() -> Self {
        Self {
            status: MailAckStatus::Waiting,
            reason: Some(MailAckReason::NotConfirmed),
            module: None,
            providers: Vec::new(),
        }
    }

    fn matches(&self, ack: &MailComputerAck, rev: &str) -> bool {
        ack.restriction_revision == rev
            && ack.status == self.status
            && ack.reason == self.reason
            && ack.module_id == self.module
            && ack.provider_set == self.providers
    }
}

pub(super) fn confirmation(
    providers: &Providers,
    acks: &[MailLocalProviderAck],
    restriction: &str,
) -> Confirmation {
    let mut report = Confirmation {
        status: MailAckStatus::Confirmed,
        reason: None,
        module: None,
        providers: providers.keys().cloned().collect(),
    };
    let rev = restriction.parse::<i64>().unwrap_or(i64::MAX);
    for (module, state) in providers {
        let enforced = match state {
            Availability::Ready {
                incarnation,
                spawn,
                last_exit_ms,
            } => acks.iter().any(|ack| {
                if &ack.module_id != module || ack.restriction_revision < rev {
                    return false;
                }
                if let (Some(live_inc), Some(live_spawn)) = (incarnation.as_deref(), *spawn) {
                    ack.daemon_incarnation.as_deref() == Some(live_inc)
                        && ack.spawn_generation == Some(live_spawn)
                } else {
                    last_exit_ms.is_none_or(|exited| {
                        u64::try_from(ack.acked_at_ms).is_ok_and(|at| at > exited)
                    })
                }
            }),
            _ => false,
        };
        if !enforced {
            report.status = MailAckStatus::Waiting;
            report.reason = Some(waiting_reason(state));
            report.module = Some(module.clone());
            break;
        }
    }
    report
}

pub(super) fn all_computers_confirmed(
    active_members: &[(String, u64)],
    acks: &[MailComputerAck],
    restriction_revision: &str,
) -> bool {
    let Ok(rev) = revision(restriction_revision) else {
        return false;
    };
    !active_members.is_empty()
        && active_members.iter().all(|(id, episode)| {
            acks.iter().any(|ack| {
                &ack.computer_id == id
                    && ack.writer_episode.unwrap_or_default() == *episode
                    && ack.status == MailAckStatus::Confirmed
                    && revision(&ack.restriction_revision).is_ok_and(|acked| acked >= rev)
            })
        })
}

pub(super) fn reported_confirmation_matches(
    confirmation: &Confirmation,
    acks: &[MailComputerAck],
    local: &str,
    rev: &str,
) -> bool {
    confirmation.status == MailAckStatus::Confirmed
        && acks
            .iter()
            .any(|ack| ack.computer_id == local && confirmation.matches(ack, rev))
}

pub(super) fn members_at(
    store: &RegistryStore,
    log: Option<&dyn SharedLog>,
    local: &str,
) -> Result<Vec<(String, u64)>, HandlerError> {
    let status = store.identity_log_status()?;
    match (status.state.as_str(), log) {
        ("disabled", None) => Ok(vec![(local.into(), 0)]),
        ("enabled", Some(log)) => {
            let base = store.hub_log_base()?.ok_or_else(hub_not_ready)?;
            log.mail_members(hub_sequence(base, status.last_applied_position)?)
                .ok_or_else(hub_not_ready)
        }
        _ => Err(hub_not_ready()),
    }
}

impl ProjectsHandler {
    pub(crate) fn start_mail_sync(&self) {
        if self.admit_store_write().is_err()
            || self.mail_box().is_err()
            || self.store.lock().unwrap().is_none()
        {
            return;
        }
        self.start_mail_history();
        let mut task = self.mail.task.lock().unwrap();
        let Some(handler) = self.this.get().cloned() else {
            return;
        };
        if task.is_some() {
            return;
        }
        let commits = self.commits.clone();
        let wake = self.mail.wake.clone();
        let mut catalog = self.provider_resolver.catalog_changes();
        let mut catalog_liveness = self.provider_resolver.catalog_watch_liveness();
        *task = Some(tokio::spawn(async move {
            let mut retry = FIRST_RETRY;
            loop {
                let changed = commits.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let (mut membership, needs_retry) = {
                    let Some(handler) = handler.upgrade() else {
                        return;
                    };
                    let membership = handler
                        .hub_shared_log
                        .lock()
                        .unwrap()
                        .as_ref()
                        .and_then(|log| log.mail_membership_changes());
                    let needs_retry = match handler.mail_sync_pass().await {
                        Ok(pending) => pending,
                        Err(error) => {
                            tracing::debug!(code = %error.code, "mail restriction reconciliation deferred");
                            true
                        }
                    };
                    (membership, needs_retry)
                };
                if !needs_retry {
                    retry = FIRST_RETRY;
                }
                let catalog_live = catalog_liveness.as_ref().is_some_and(|live| *live.borrow());
                let delay = retry_after(needs_retry, catalog_live, retry);
                tokio::select! {
                    _ = wake.notified() => { retry = FIRST_RETRY; },
                    _ = changed => {},
                    _ = watch_changed(&mut catalog) => { retry = FIRST_RETRY; },
                    _ = watch_changed(&mut catalog_liveness) => { retry = FIRST_RETRY; },
                    _ = async {
                        if !watch_changed(&mut membership).await {
                            pending::<()>().await;
                        }
                    } => {
                        retry = FIRST_RETRY;
                        commits.notify_waiters();
                    },
                    _ = retry_timer(delay) => if needs_retry { retry = next_retry(retry); },
                }
            }
        }));
    }

    pub(crate) async fn stop_mail_sync(&self) {
        self.stop_mail_history().await;
        let task = self.mail.task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }

    pub(super) async fn mail_sync_pass(&self) -> Result<bool, HandlerError> {
        self.admit_store_write()?;
        let local = self.mail_box()?;
        let sql = self.mail_sql();
        let mut cursor = None;
        let mut providers = None;
        let mut needs_retry = false;
        loop {
            let after = cursor.clone();
            let page = sql
                .run(Instant::now() + BOUND, "mail_sync_scan", move |store| {
                    Ok(store.mail_restrictions_page(after.as_deref(), 128)?)
                })
                .await?;
            if page.restrictions.is_empty() {
                break;
            }
            if providers.is_none() {
                providers = Some(Arc::new(
                    self.mail_providers(Instant::now() + BOUND).await.ok(),
                ));
            }
            // Providers confirm restored access at the lifted revision too.
            for restriction in page.restrictions {
                needs_retry |= self
                    .sync_mail_agent(
                        &local,
                        restriction.agent_id,
                        providers.as_ref().unwrap().clone(),
                    )
                    .await?;
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        Ok(needs_retry)
    }

    async fn sync_mail_agent(
        &self,
        local: &str,
        agent: String,
        providers: Arc<Option<Providers>>,
    ) -> Result<bool, HandlerError> {
        let now = (self.clock)();
        let computer = local.to_owned();
        let agent_id = agent.clone();
        let discovered = providers.clone();
        let log = self.hub_shared_log.lock().unwrap().clone();
        let confirm: MailPlan = Arc::new(move |store| {
            let members = members_at(store, log.as_deref(), &computer)?;
            let episode = members
                .iter()
                .find(|(member, _)| member == &computer)
                .map(|(_, ep)| *ep)
                .ok_or_else(hub_not_ready)?;
            let rows = store.mail_assignments_for_agent(&agent_id)?;
            let rev = rows
                .restriction
                .as_ref()
                .map(|r| r.restriction_revision.as_str())
                .ok_or_else(changed)?;
            let cached = store.list_mail_local_provider_acks(&agent_id)?;
            let status = discovered
                .as_ref()
                .as_ref()
                .map_or_else(Confirmation::unknown, |set| confirmation(set, &cached, rev));
            if rows.computer_acks.iter().any(|ack| {
                ack.computer_id == computer
                    && ack.writer_episode.unwrap_or_default() == episode
                    && status.matches(ack, rev)
            }) {
                return Err(unchanged());
            }
            Ok(MailWrite {
                mutation: MailMutation::ComputerAck {
                    agent_id: agent_id.clone(),
                    computer_id: computer.clone(),
                    restriction_revision: revision(rev)?,
                    status: status.status,
                    reason: status.reason,
                    module_id: status.module,
                    provider_set_json: json!(status.providers).to_string(),
                    updated_at_ms: now,
                },
                reply: json!({"restriction_revision":rev}),
                receipt: None,
                history: Vec::new(),
                expected_mail_generation: None,
            })
        });
        self.sync_mail_write(confirm).await?;
        let Some(providers) = providers.as_ref() else {
            return Ok(true);
        };
        let deadline = Instant::now() + BOUND;
        let id = agent.clone();
        let rows = self
            .mail_sql()
            .run(deadline, "mail_sync_pending", move |store| {
                Ok(store.mail_assignments_for_agent(&id)?)
            })
            .await?;
        // The confirmation above records the local provider acknowledgements.
        // Remote confirmations arrive as journal commits, which wake this worker.
        let needs_retry = rows.restriction.as_ref().is_some_and(|restriction| {
            !rows.computer_acks.iter().any(|ack| {
                ack.computer_id == local
                    && ack.restriction_revision == restriction.restriction_revision
                    && ack.status == MailAckStatus::Confirmed
            })
        });
        for assignment in rows.assignments.into_iter().filter(|row| {
            row.computer_id == local
                && row.state == AssignmentState::Pending
                && providers
                    .get(&row.module_id)
                    .is_some_and(|provider| provider.ready())
        }) {
            let log = self.hub_shared_log.lock().unwrap().clone();
            let local = local.to_owned();
            let providers = providers.clone();
            let agent = agent.clone();
            let effective_ms = (self.clock)().max(assignment.updated_at_ms);
            let activate: MailPlan = Arc::new(move |store| {
                let members = members_at(store, log.as_deref(), &local)?;
                let rows = store.mail_assignments_for_agent(&agent)?;
                let rev = rows
                    .restriction
                    .as_ref()
                    .map_or("0", |r| r.restriction_revision.as_str());
                let cached = store.list_mail_local_provider_acks(&agent)?;
                let status = confirmation(&providers, &cached, rev);
                if !all_computers_confirmed(&members, &rows.computer_acks, rev)
                    || !reported_confirmation_matches(&status, &rows.computer_acks, &local, rev)
                {
                    return Err(unchanged());
                }
                Ok(MailWrite {
                    mutation: MailMutation::Activate {
                        assignment_id: assignment.assignment_id.clone(),
                        expected_revision: revision(&assignment.revision)?,
                        effective_ms,
                    },
                    reply: json!({"assignment_id":assignment.assignment_id,"revision":assignment.revision}),
                    receipt: None,
                    history: Vec::new(),
                    expected_mail_generation: None,
                })
            });
            self.sync_mail_write(activate).await?;
        }
        Ok(needs_retry)
    }

    async fn sync_mail_write(&self, plan: MailPlan) -> Result<(), HandlerError> {
        let key = crate::hub_write::new_op_id()?;
        match self
            .write_mail_mutation(
                key.clone(),
                key,
                "entorhinal".into(),
                plan,
                Instant::now() + BOUND,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "mail_unchanged" | "changed_since_review"
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

fn unchanged() -> HandlerError {
    HandlerError::new(
        "mail_unchanged",
        "No mail confirmation or activation is ready to change",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn settled_mail_only_sets_a_fallback_timer_when_the_catalog_watch_is_down() {
        let settled = retry_timer(retry_after(false, true, FIRST_RETRY));
        tokio::pin!(settled);
        assert!(futures_util::poll!(&mut settled).is_pending());
        tokio::time::advance(MAX_RETRY * 2).await;
        assert!(futures_util::poll!(&mut settled).is_pending());

        let fallback = retry_timer(retry_after(false, false, FIRST_RETRY));
        tokio::pin!(fallback);
        assert!(futures_util::poll!(&mut fallback).is_pending());
        tokio::time::advance(MAX_RETRY - Duration::from_secs(1)).await;
        assert!(futures_util::poll!(&mut fallback).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        fallback.await;
    }

    #[test]
    fn incomplete_mail_retries_at_five_seconds_and_backs_off_to_one_minute() {
        let mut retry = FIRST_RETRY;
        for seconds in [5, 10, 20, 40, 60, 60] {
            let expected = Some(Duration::from_secs(seconds));
            assert_eq!(retry_after(true, true, retry), expected);
            assert_eq!(retry_after(true, false, retry), expected);
            retry = next_retry(retry);
        }
    }
}
