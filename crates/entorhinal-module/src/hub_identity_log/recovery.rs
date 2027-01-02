use crate::hub_membership::RecoveryHistory;
use crate::hub_recovery::{self, OriginIntents, Proof, Request, Service};
use entorhinal_core::hub_recovery::RecoverySnapshot;

use super::*;

const FIRST_RETRY: Duration = Duration::from_secs(2);
const MAX_RETRY: Duration = Duration::from_secs(60);
const FOLLOW_BUDGET: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Wake {
    Start,
    Evidence,
    Pending,
    Registry,
    Membership,
    Status,
    Maintenance,
    Retry,
}

impl Wake {
    fn new_work(self) -> bool {
        matches!(self, Self::Start | Self::Evidence | Self::Pending)
    }
}

#[derive(Default)]
struct Pass {
    pending: bool,
    advanced: bool,
}

struct Retry {
    delay: Duration,
    at: Option<Instant>,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            delay: FIRST_RETRY,
            at: None,
        }
    }
}

impl Retry {
    fn finish(&mut self, wake: Wake, pass: Pass) {
        if !pass.pending {
            *self = Self::default();
        } else if wake.new_work() || pass.advanced || self.at.is_none() {
            self.delay = FIRST_RETRY;
            self.at = Some(Instant::now() + self.delay);
        } else if wake == Wake::Retry {
            self.delay = (self.delay * 2).min(MAX_RETRY);
            self.at = Some(Instant::now() + self.delay);
        }
    }

    async fn wait(&self, signals: impl Future<Output = Wake>) -> Wake {
        if let Some(at) = self.at {
            tokio::select! {
                wake = signals => wake,
                _ = tokio::time::sleep_until(at) => Wake::Retry,
            }
        } else {
            signals.await
        }
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(super) async fn run_recovery(
        &self,
        request: Request,
        sql: HubSql,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        let snapshot =
            hub_recovery::snapshot(&sql, deadline)
                .await
                .map_err(|error| match &request {
                    Request::Outgoing(_) => {
                        HandlerError::new("not_ready", "Permission recovery storage is not ready")
                    }
                    Request::Ingest(_) => hub_recovery::hub_not_ready(),
                    _ => error,
                })?;
        self.follow_membership(&snapshot, deadline.min(Instant::now() + FOLLOW_BUDGET))
            .await;
        let bucket = if let (false, Some(hub), Some(fleet)) = (
            matches!(&request, Request::Outgoing(_)),
            &snapshot.hub_id,
            &snapshot.fleet_id,
        ) {
            let budget = deadline.min(Instant::now() + FOLLOW_BUDGET);
            self.link
                .transport
                .recovery_bucket(hub, fleet, budget)
                .await
                .ok()
        } else {
            None
        };
        Service {
            sql,
            snapshot,
            membership: self.membership.as_ref(),
            signer: self.link.signer.as_ref(),
            vault: self.link.vault.as_ref(),
            machine: self.membership.own_box(),
            bucket,
            deadline,
        }
        .run(request)
        .await
    }

    /// The ordinary tail extends the membership proof only for membership
    /// entries, so any other entry leaves the proof behind the applied list,
    /// and a record judged against it would wait until the next reconnect.
    /// When this fails, the caller finds the proof not ready and retries.
    async fn follow_membership(&self, snapshot: &RecoverySnapshot, deadline: Instant) {
        let applied = snapshot.applied_log_position;
        if self
            .membership
            .through()
            .is_none_or(|through| through >= applied)
        {
            return;
        }
        let followed = async {
            let fenced = self
                .sql
                .run(deadline, "hub_recovery_fenced", |store| {
                    Ok(store.hub_reconcile_incident()?.is_some())
                })
                .await?;
            // This computer's proof still follows the lost branch then. Reading
            // on in the surviving list would mix the two.
            if !fenced {
                self.membership.discover_cached(applied, deadline).await?;
            }
            Ok::<_, HandlerError>(())
        };
        if let Err(error) = followed.await {
            tracing::debug!(
                code = error.code,
                "membership proof did not follow the applied list"
            );
        }
    }

    fn recovery_service<'a>(
        &'a self,
        snapshot: RecoverySnapshot,
        membership: &'a dyn Proof,
        deadline: Instant,
    ) -> Service<'a> {
        Service {
            sql: self.sql.clone(),
            snapshot,
            membership,
            signer: self.link.signer.as_ref(),
            vault: self.link.vault.as_ref(),
            machine: self.membership.own_box(),
            bucket: None,
            deadline,
        }
    }

    pub(crate) async fn observe_recovery(
        &self,
        key: &str,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let scope = hub_recovery::snapshot(&self.sql, deadline).await?;
        let fenced = self
            .sql
            .run(deadline, "hub_recovery_fenced", |store| {
                Ok(store.hub_reconcile_incident()?.is_some())
            })
            .await?;
        self.follow_membership(&scope, deadline).await;
        let service = self.recovery_service(scope, self.membership.as_ref(), deadline);
        if fenced {
            service.stage_bucket(key, bytes).await?;
        } else {
            service.observe_bucket(key, bytes).await?;
        }
        Ok(())
    }

    pub(crate) async fn drive_recovery(self: Arc<Self>) {
        let mut membership = self.membership.changes();
        let mut history = RecoveryHistory::default();
        let mut retry = Retry::default();
        let mut polling = hub_recovery::RecoveryPoll::default();
        let mut status_due = None;
        let mut wake = Wake::Start;
        let mut previous = None;
        loop {
            if !self.sql.available() {
                return;
            }
            let committed = self.commits.notified();
            let changed = self.sql.recovery_changed().notified();
            let pending = self.sql.recovery_pending().notified();
            tokio::pin!(committed, changed, pending);
            committed.as_mut().enable();
            changed.as_mut().enable();
            pending.as_mut().enable();
            let snapshot = hub_recovery::snapshot(&self.sql, Instant::now() + READ_BUDGET).await;
            let outcome = match snapshot {
                // Ordinary registry writes can wake this task without advancing
                // the membership proof or adding any recovery work.
                Ok(snapshot) if wake == Wake::Registry && previous.as_ref() == Some(&snapshot) => {
                    None
                }
                Ok(snapshot) => {
                    previous = Some(snapshot.clone());
                    let try_delivery = wake.new_work() || wake == Wake::Retry || retry.at.is_none();
                    Some(
                        self.recovery_pass(snapshot, &mut history, try_delivery)
                            .await,
                    )
                }
                Err(error) => Some(Err(error)),
            };
            match outcome {
                None => (),
                Some(Ok(pass)) => {
                    retry.finish(wake, pass);
                    match polling
                        .run(
                            &self.sql,
                            self.permission_recovery.as_ref(),
                            &self.health.recovery,
                            self.membership.own_box(),
                            Instant::now() + READ_BUDGET,
                        )
                        .await
                    {
                        Ok(next) => status_due = next,
                        Err(error) => {
                            tracing::debug!(
                                code = error.code,
                                "permission recovery status deferred"
                            );
                            status_due = status_due.map(|_| Instant::now() + MAX_RETRY);
                        }
                    }
                    if let Err(error) = self
                        .recovery_clean(matches!(wake, Wake::Start | Wake::Maintenance))
                        .await
                    {
                        tracing::debug!(code = error.code, "permission recovery cleaning deferred");
                    }
                }
                Some(Err(error)) => {
                    tracing::debug!(code = error.code, "permission recovery work deferred");
                    retry.finish(
                        wake,
                        Pass {
                            pending: true,
                            advanced: false,
                        },
                    );
                }
            }
            wake = retry
                .wait(next_signal(
                    pending,
                    changed,
                    async {
                        tokio::select! {
                            _ = membership.changed() => Wake::Membership,
                            _ = self.sql.recovery_maintenance().notified() => Wake::Maintenance,
                            _ = at_status(status_due) => Wake::Status,
                        }
                    },
                    committed,
                ))
                .await;
        }
    }

    async fn recovery_clean(&self, maintenance: bool) -> Result<(), HandlerError> {
        let deadline = Instant::now() + READ_BUDGET;
        let incidents = self
            .sql
            .run(deadline, "hub_recovery_cleaning_incidents", |store| {
                let mut rows = store.hub_recovery_incidents(false)?;
                rows.extend(store.hub_recovery_incidents(true)?);
                Ok(rows)
            })
            .await?;
        if incidents.is_empty() {
            return Ok(());
        }
        let snapshot = hub_recovery::snapshot(&self.sql, deadline).await?;
        let fenced = self
            .sql
            .run(deadline, "hub_recovery_cleaning_fenced", |store| {
                Ok(store.hub_reconcile_incident()?.is_some())
            })
            .await?;
        for incident in incidents {
            let (hub, fleet) = (&incident.hub_id, &incident.fleet_id);
            let now = self.sql.now_ms();
            let expires = maintenance
                && incident.finished_at.is_some_and(|at| {
                    at <= now.saturating_sub(entorhinal_core::hub_recovery::RECOVERY_RETENTION_MS)
                });
            if snapshot.hub_id.as_ref() != Some(hub) || snapshot.fleet_id.as_ref() != Some(fleet) {
                if expires
                    && snapshot
                        .hub_id
                        .as_ref()
                        .is_some_and(|installed| installed != hub)
                {
                    // This evidence belongs to a hub we no longer use. Its
                    // bucket is outside the installed connection's authority.
                    let id = incident.incident_id;
                    self.sql
                        .apply(deadline, "expire_disconnected_recovery", move |store| {
                            Ok(store.expire_hub_recovery(&id, now)?)
                        })
                        .await?;
                }
                continue;
            }
            if fenced {
                // A removal on the lost branch cannot justify deleting that
                // computer's evidence. Wait for the repaired list to be applied.
                continue;
            }
            let service = self.recovery_service(
                snapshot.clone(),
                self.membership.as_ref(),
                Instant::now() + READ_BUDGET,
            );
            let id = incident.incident_id.clone();
            let unsettled = self
                .sql
                .run(deadline, "hub_recovery_unsettled_starts", move |store| {
                    Ok(!store.hub_recovery_starts_to_clean(&id)?.is_empty())
                })
                .await?;
            let starts = if expires || !unsettled {
                Vec::new()
            } else {
                self.follow_membership(&snapshot, service.deadline).await;
                service.settled_starts(&incident.incident_id).await?
            };
            if expires || (incident.finished_at.is_some() && !starts.is_empty()) {
                let bucket = self
                    .link
                    .transport
                    .recovery_bucket(hub, fleet, service.deadline)
                    .await?;
                if expires {
                    service.expire(bucket.as_ref(), &incident, now).await?;
                } else {
                    for start in starts {
                        service.clean_pages(bucket.as_ref(), start).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn recovery_pass(
        &self,
        snapshot: RecoverySnapshot,
        history: &mut RecoveryHistory<T>,
        try_delivery: bool,
    ) -> Result<Pass, HandlerError> {
        let deadline = Instant::now() + READ_BUDGET;
        let mut pass = Pass::default();
        let (Some(hub), Some(fleet)) = (snapshot.hub_id.as_deref(), snapshot.fleet_id.as_deref())
        else {
            return Ok(pass);
        };
        let incident = self
            .sql
            .run(deadline, "hub_recovery_local_incident", |store| {
                Ok(store.hub_reconcile_incident()?)
            })
            .await?;
        let own = self.box_id.to_string();
        if let Some(incident) = incident.as_ref().filter(|incident| {
            incident.identity.origin == own
                && incident.identity.hub_id == hub
                && incident.identity.fleet_id == fleet
        }) {
            let intent = hub_recovery::hold_intent(&incident.identity)?;
            let identity = incident.identity.clone();
            if let Err(error) = self
                .sql
                .apply(deadline, "save_detected_hold_intent", move |store| {
                    store.save_reconcile_hold_intent(&identity, intent)?;
                    Ok(())
                })
                .await
            {
                tracing::debug!(
                    code = error.code,
                    "could not retain local permission recovery hold yet"
                );
                pass.pending = true;
            }
        }
        let (own, own_id) = (own.clone(), own);
        let intents = self
            .sql
            .run(deadline, "hub_recovery_intents", move |store| {
                Ok(OriginIntents::new(store.hub_recovery_intents(&own)?))
            })
            .await?;
        if incident.is_none() {
            let own = own_id.clone();
            if intents.holds().next().is_some()
                || intents.starts().next().is_some()
                || self
                    .sql
                    .run(deadline, "has_hub_recovery_work", move |store| {
                        Ok(store.has_hub_recovery_work(&own)?)
                    })
                    .await?
            {
                self.follow_membership(&snapshot, deadline).await;
            }
        }
        let private = incident
            .as_ref()
            .map(|_| self.link.transport.for_reconcile(hub, Arc::default()));
        if private.is_some() {
            history.select(hub, fleet);
        } else {
            *history = RecoveryHistory::default();
        }
        let mut tried_fenced_view = false;
        let mut checked_fenced_view = false;
        let mut after = String::new();
        let mut saw_work = intents.holds().next().is_some() || intents.starts().next().is_some();
        loop {
            let (own, last) = (own_id.clone(), after.clone());
            let work = self
                .sql
                .run(
                    Instant::now() + READ_BUDGET,
                    "hub_recovery_work",
                    move |store| Ok(store.hub_recovery_work(&own, &last)?),
                )
                .await?;
            saw_work |= !work.is_empty();
            if try_delivery
                && !tried_fenced_view
                && (intents.holds().next().is_some() || work.iter().any(|w| w.waiting))
            {
                if let Some(private) = &private {
                    tried_fenced_view = true;
                    let before = history.position();
                    checked_fenced_view = self
                        .fenced_recovery_view(&snapshot, private.clone(), history)
                        .await
                        .is_ok();
                    pass.advanced |= history.position() > before;
                }
            }
            if after.is_empty() {
                if let (Some(incident), Some((proof, head))) =
                    (&incident, history.proof().filter(|_| checked_fenced_view))
                {
                    let mut surviving = snapshot.clone();
                    surviving.applied_log_position = head;
                    let service =
                        self.recovery_service(surviving, proof, Instant::now() + READ_BUDGET);
                    if let Some(episode) = proof
                        .episode_at(&own_id, head)
                        .filter(|ep| proof.own_signing_ep(head) == Some(*ep))
                    {
                        for hold in intents.holds().filter(|hold| {
                            hold.str("incident_id") == incident.identity.incident_id
                                && service.scope(hold)
                        }) {
                            match service.sign_origin(hold, episode).await {
                                Ok(()) => pass.advanced = true,
                                Err(error) => tracing::debug!(
                                    code = error.code,
                                    "local permission recovery hold signing deferred"
                                ),
                            }
                        }
                    }
                } else if incident.is_none() {
                    match self
                        .recovery_service(
                            snapshot.clone(),
                            self.membership.as_ref(),
                            Instant::now() + READ_BUDGET,
                        )
                        .sign_intents(&intents)
                        .await
                    {
                        Ok(signed) => pass.advanced |= signed,
                        Err(error) => tracing::debug!(
                            code = error.code,
                            "local permission recovery start signing deferred"
                        ),
                    }
                }
            }
            if work.is_empty() {
                break;
            }
            let transport = private.as_deref().unwrap_or(self.link.transport.as_ref());
            let bucket = if try_delivery && work.iter().any(|row| row.publish) {
                transport
                    .recovery_bucket(hub, fleet, Instant::now() + READ_BUDGET)
                    .await
                    .ok()
            } else {
                None
            };
            for row in work {
                after.clone_from(&row.key);
                if (!try_delivery && !row.waiting)
                    || (row.waiting
                        && private.is_some()
                        && (!checked_fenced_view || history.proof().is_none()))
                {
                    continue;
                }
                let mut scope = snapshot.clone();
                let proof =
                    if let Some((proof, head)) = history.proof().filter(|_| checked_fenced_view) {
                        scope.applied_log_position = scope.applied_log_position.min(head);
                        proof
                    } else {
                        self.membership.as_ref()
                    };
                let service = self.recovery_service(scope, proof, Instant::now() + READ_BUDGET);
                match service
                    .drive_work(row, self.permission_recovery.as_ref(), bucket.as_deref())
                    .await
                {
                    Ok(advanced) => pass.advanced |= advanced,
                    Err(error) => tracing::debug!(
                        code = error.code,
                        "permission recovery record remains pending"
                    ),
                }
            }
        }
        if saw_work {
            pass.pending |= self
                .sql
                .run(
                    Instant::now() + READ_BUDGET,
                    "has_hub_recovery_work",
                    move |store| Ok(store.has_hub_recovery_work(&own_id)?),
                )
                .await?;
        }
        Ok(pass)
    }

    async fn fenced_recovery_view(
        &self,
        snapshot: &RecoverySnapshot,
        private: Arc<T>,
        history: &mut RecoveryHistory<T>,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + Duration::from_secs(15);
        let fleet = snapshot
            .fleet_id
            .as_deref()
            .ok_or_else(hub_recovery::hub_not_ready)?;
        let first = self
            .sql
            .run(deadline, "hub_recovery_first_entry", |store| {
                let base = store
                    .hub_log_base()?
                    .ok_or_else(hub_recovery::hub_not_ready)?;
                store
                    .hub_log_wire(base + 1)?
                    .ok_or_else(hub_recovery::hub_not_ready)
            })
            .await?;
        self.membership
            .recovery_view(history, private, fleet, &first, deadline)
            .await
    }
}

/// New evidence comes first and a registry commit last. Saving evidence signals
/// both, and a pass woken by a commit alone is skipped if the snapshot is the
/// same. Choosing the commit would drop the evidence signal with that pass.
async fn next_signal(
    pending: impl Future<Output = ()>,
    changed: impl Future<Output = ()>,
    other: impl Future<Output = Wake>,
    committed: impl Future<Output = ()>,
) -> Wake {
    tokio::select! {
        biased;
        () = pending => Wake::Pending,
        () = changed => Wake::Evidence,
        wake = other => wake,
        () = committed => Wake::Registry,
    }
}

async fn at_status(due: Option<Instant>) {
    match due {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn hub_recovery_idle_worker_runs_no_further_pass_until_signalled() {
        let (scans, mut counted) = tokio::sync::mpsc::unbounded_channel();
        let work = Arc::new(Notify::new());
        let task = tokio::spawn({
            let work = work.clone();
            async move {
                let mut retry = Retry::default();
                let mut wake = Wake::Start;
                loop {
                    scans.send(wake).unwrap();
                    retry.finish(wake, Pass::default());
                    wake = retry
                        .wait(async {
                            work.notified().await;
                            Wake::Pending
                        })
                        .await;
                }
            }
        });
        assert!(matches!(counted.recv().await, Some(Wake::Start)));
        tokio::time::advance(MAX_RETRY * 3).await;
        assert!(matches!(
            counted.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        work.notify_one();
        assert!(matches!(counted.recv().await, Some(Wake::Pending)));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn hub_recovery_evidence_is_never_dropped_for_a_commit_that_arrives_with_it() {
        let (pending, committed) = (Notify::new(), Notify::new());
        for _ in 0..64 {
            pending.notify_one();
            committed.notify_one();
            let evidence = pending.notified();
            tokio::pin!(evidence);
            // As in the worker, which takes the permit before its pass.
            evidence.as_mut().enable();
            let wake = next_signal(
                evidence,
                std::future::pending(),
                std::future::pending(),
                committed.notified(),
            )
            .await;
            assert!(matches!(wake, Wake::Pending));
        }
    }

    #[test]
    fn hub_recovery_retry_doubles_only_after_unsuccessful_retries_and_ignores_registry_noise() {
        let stalled = || Pass {
            pending: true,
            advanced: false,
        };
        let mut retry = Retry::default();
        retry.finish(Wake::Start, stalled());
        assert_eq!(retry.delay, FIRST_RETRY);
        retry.finish(Wake::Retry, stalled());
        assert_eq!(retry.delay, FIRST_RETRY * 2);
        let next = retry.at;
        retry.finish(Wake::Registry, stalled());
        assert_eq!(retry.at, next);
        for _ in 0..10 {
            retry.finish(Wake::Retry, stalled());
        }
        assert_eq!(retry.delay, MAX_RETRY);
        retry.finish(
            Wake::Membership,
            Pass {
                pending: true,
                advanced: true,
            },
        );
        assert_eq!(retry.delay, FIRST_RETRY);
        retry.finish(Wake::Registry, Pass::default());
        assert!(retry.at.is_none());
    }
}
