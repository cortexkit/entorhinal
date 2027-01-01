use crate::hub_recovery::{self, OriginIntents, Proof, Request, Service};
use entorhinal_core::hub_recovery::RecoverySnapshot;

use super::*;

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
        let bucket = if let (false, Some(hub), Some(fleet)) = (
            matches!(&request, Request::Outgoing(_)),
            &snapshot.hub_id,
            &snapshot.fleet_id,
        ) {
            let budget = deadline.min(Instant::now() + Duration::from_secs(2));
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
        loop {
            if !self.sql.available() {
                return;
            }
            let committed = self.commits.notified();
            let changed = self.sql.recovery_changed().notified();
            tokio::pin!(committed, changed);
            committed.as_mut().enable();
            changed.as_mut().enable();
            match self.recovery_pass().await {
                Ok(()) => (),
                Err(error) => {
                    tracing::debug!(code = error.code, "permission recovery work deferred")
                }
            }
            tokio::select! {
                _ = committed => (),
                _ = changed => (),
                _ = membership.changed() => (),
                _ = tokio::time::sleep(Duration::from_secs(2)) => (),
            }
        }
    }

    async fn recovery_pass(&self) -> Result<(), HandlerError> {
        let deadline = Instant::now() + READ_BUDGET;
        let snapshot = hub_recovery::snapshot(&self.sql, deadline).await?;
        let (Some(hub), Some(fleet)) = (snapshot.hub_id.as_deref(), snapshot.fleet_id.as_deref())
        else {
            return Ok(());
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
            let hub = hub.to_owned();
            let fleet = fleet.to_owned();
            if let Err(error) = self
                .sql
                .apply(deadline, "save_detected_hold_intent", move |store| {
                    Ok(store.save_hub_recovery_intent(&hub, &fleet, intent)?)
                })
                .await
            {
                tracing::debug!(
                    code = error.code,
                    "could not retain local permission recovery hold yet"
                );
            }
        }
        let (own, own_id) = (own.clone(), own);
        let intents = self
            .sql
            .run(deadline, "hub_recovery_intents", move |store| {
                Ok(OriginIntents::new(store.hub_recovery_intents(&own)?))
            })
            .await?;
        let private = incident
            .as_ref()
            .map(|_| self.link.transport.for_reconcile(hub, Arc::default()));
        let mut fenced_view = None;
        let mut tried_fenced_view = false;
        let mut after = String::new();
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
            if !tried_fenced_view
                && (intents.holds().next().is_some() || work.iter().any(|w| w.waiting))
            {
                if let Some(private) = &private {
                    tried_fenced_view = true;
                    fenced_view = self
                        .fenced_recovery_view(&snapshot, private.clone())
                        .await
                        .ok();
                }
            }
            if after.is_empty() {
                if let (Some(incident), Some((proof, head))) = (&incident, &fenced_view) {
                    let mut surviving = snapshot.clone();
                    surviving.applied_log_position = *head;
                    let service =
                        self.recovery_service(surviving, proof, Instant::now() + READ_BUDGET);
                    if let Some(episode) = proof
                        .episode_at(&own_id, *head)
                        .filter(|ep| proof.own_signing_ep(*head) == Some(*ep))
                    {
                        for hold in intents.holds().filter(|hold| {
                            hold.str("incident_id") == incident.identity.incident_id
                                && service.scope(hold)
                        }) {
                            if let Err(error) = service.sign_origin(hold, episode).await {
                                tracing::debug!(
                                    code = error.code,
                                    "local permission recovery hold signing deferred"
                                );
                            }
                        }
                    }
                } else if incident.is_none() {
                    if let Err(error) = self
                        .recovery_service(
                            snapshot.clone(),
                            self.membership.as_ref(),
                            Instant::now() + READ_BUDGET,
                        )
                        .sign_intents(&intents)
                        .await
                    {
                        tracing::debug!(
                            code = error.code,
                            "local permission recovery start signing deferred"
                        );
                    }
                }
            }
            if work.is_empty() {
                break;
            }
            let transport = private.as_deref().unwrap_or(self.link.transport.as_ref());
            let bucket = if work.iter().any(|row| row.publish) {
                transport
                    .recovery_bucket(hub, fleet, Instant::now() + READ_BUDGET)
                    .await
                    .ok()
            } else {
                None
            };
            for row in work {
                after.clone_from(&row.key);
                if row.waiting && private.is_some() && fenced_view.is_none() {
                    continue;
                }
                let mut scope = snapshot.clone();
                let proof = if let Some((proof, head)) = &fenced_view {
                    scope.applied_log_position = scope.applied_log_position.min(*head);
                    proof
                } else {
                    self.membership.as_ref()
                };
                let service = self.recovery_service(scope, proof, Instant::now() + READ_BUDGET);
                if let Err(error) = service
                    .drive_work(row, self.permission_recovery.as_ref(), bucket.as_deref())
                    .await
                {
                    tracing::debug!(
                        code = error.code,
                        "permission recovery record remains pending"
                    );
                }
            }
        }
        Ok(())
    }

    async fn fenced_recovery_view(
        &self,
        snapshot: &RecoverySnapshot,
        private: Arc<T>,
    ) -> Result<(Membership<T>, u64), HandlerError> {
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
            .recovery_view(private, fleet, &first, deadline)
            .await
    }
}
