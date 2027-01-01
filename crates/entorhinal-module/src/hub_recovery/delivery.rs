use entorhinal_core::{
    hub_reconcile::IncidentIdentity,
    hub_recovery::{RecordOutcome, RecoverySettlement, RecoveryWork, StoredRecoveryRecord},
};
use tokio::time::{timeout_at, Instant};

use crate::{
    hub_reconcile::callosum::{HoldOutcome, PermissionRecoveryClient, CALL_BUDGET},
    HandlerError,
};

use super::{
    hub_not_ready, not_ready,
    record::{self, Body, Kind},
    service::{capacity, conflict, scope_mismatch, START_KEY_LIMIT},
    Bucket, Service,
};

impl Service<'_> {
    async fn stored_start(&self, body: &Body) -> Result<Option<Body>, HandlerError> {
        let signer = matches!(body.kind, Kind::Hold).then(|| body.signer());
        let prefix = signer.map_or_else(
            || record::start_prefix(body.str("incident_id"), body.str("recovery_id")),
            |_| format!("recovery.start.{}.", body.str("incident_id")),
        );
        let keys = self
            .sql
            .run(self.deadline, "hub_recovery_delivery_start", move |store| {
                Ok(store.hub_recovery_keys(&prefix, START_KEY_LIMIT)?)
            })
            .await?;
        let mut selected = None;
        for key in keys {
            if signer.is_some_and(|id| key.rsplit('.').next() != Some(id)) {
                continue;
            }
            if let Some(StoredRecoveryRecord::Verified { envelope, .. }) = self.stored(&key).await?
            {
                let start = self.verify(None, &key, &envelope)?;
                if selected.is_some() {
                    return Err(conflict());
                }
                selected = Some(start);
            }
        }
        Ok(selected)
    }

    pub(super) async fn verify_delivery(
        &self,
        key: &str,
        bytes: &[u8],
    ) -> Result<Body, HandlerError> {
        let (_, candidate) = record::decode(key, bytes)?;
        if !self.scope(&candidate) {
            return Err(scope_mismatch());
        }
        if matches!(candidate.kind, Kind::Hold | Kind::Start) {
            let result = self.verify(None, key, bytes);
            if candidate.kind != Kind::Hold
                || !result.as_ref().is_err_and(|e| e.code == "writer_unknown")
            {
                return result;
            }
        }
        let start = self.stored_start(&candidate).await?;
        self.verify(start.as_ref(), key, bytes)
    }

    pub(crate) async fn observe_bucket(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<(), HandlerError> {
        let (_, candidate) = record::decode(key, &bytes)?;
        if self.ignores(&candidate, false).await? {
            return Ok(());
        }
        match self.verify_delivery(key, &bytes).await {
            Ok(body) => match self.save(&body, bytes, true).await? {
                RecordOutcome::Stored(_) | RecordOutcome::Conflict | RecordOutcome::Ignored => {
                    Ok(())
                }
                RecordOutcome::Capacity => Err(capacity()),
                RecordOutcome::ScopeChanged => Err(hub_not_ready()),
            },
            Err(error) if matches!(error.code.as_str(), "writer_unknown" | "not_ready") => {
                self.stage_bucket(key, bytes).await
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn stage_bucket(&self, key: &str, bytes: Vec<u8>) -> Result<(), HandlerError> {
        let (_, body) = record::decode(key, &bytes)?;
        if !self.scope(&body) {
            return Err(scope_mismatch());
        }
        if self.ignores(&body, false).await? {
            return Ok(());
        }
        if body.kind == Kind::Page && self.page_settled(&body).await? {
            self.verify_delivery(key, &bytes).await?;
            return Ok(());
        }
        let hub = body.str("hub_id").to_owned();
        let fleet = body.str("fleet_id").to_owned();
        let row = body.row(bytes);
        let sql = self.sql.clone();
        self.sql
            .apply(self.deadline, "keep_hub_recovery_waiting", move |store| {
                if store.keep_hub_recovery_waiting(&hub, &fleet, &row)? {
                    sql.recovery_pending().notify_one();
                }
                Ok(())
            })
            .await
    }

    pub(super) async fn publish_saved(
        &self,
        bucket: &dyn Bucket,
        key: &str,
        bytes: &[u8],
    ) -> Result<(), HandlerError> {
        let (_, body) = record::decode(key, bytes)?;
        if !self.scope(&body) {
            return Err(scope_mismatch());
        }
        if self.ignores(&body, true).await? {
            return Ok(());
        }
        if body.kind == Kind::Start && body.signer() == self.machine {
            let incident = body.str("incident_id").to_owned();
            let fenced = self
                .sql
                .run(self.deadline, "hub_recovery_start_fence", move |store| {
                    Ok(store
                        .hub_reconcile_incident()?
                        .is_some_and(|open| open.identity.incident_id == incident))
                })
                .await?;
            if fenced {
                return Err(not_ready());
            }
        }
        for _ in 0..8 {
            if let Some(entry) = bucket.entry(key, self.deadline).await? {
                let Some(remote) = entry.value else {
                    return Ok(());
                };
                if remote == bytes {
                    return Ok(());
                }
                let existing = self.verify_delivery(key, &remote).await?;
                return match self.save(&existing, remote, true).await? {
                    RecordOutcome::Stored(_) if existing.digest() == body.digest() => Ok(()),
                    RecordOutcome::Ignored => Ok(()),
                    RecordOutcome::Capacity => Err(capacity()),
                    RecordOutcome::ScopeChanged => Err(hub_not_ready()),
                    _ => Err(conflict()),
                };
            }
            let quota = bucket.quota(self.deadline).await?;
            if bucket.write_bytes(key, bytes.len(), quota) > quota.remaining {
                return Err(capacity());
            }
            if bucket
                .create(key, bytes.to_vec(), quota, self.deadline)
                .await?
            {
                return Ok(());
            }
        }
        Err(hub_not_ready())
    }

    pub(super) async fn settle_work(
        &self,
        key: &str,
        bytes: Vec<u8>,
        settlement: RecoverySettlement,
    ) -> Result<(), HandlerError> {
        let key = key.to_owned();
        let hub = self.snapshot.hub_id.clone().ok_or_else(hub_not_ready)?;
        let fleet = self.snapshot.fleet_id.clone().ok_or_else(hub_not_ready)?;
        self.sql
            .apply(self.deadline, "settle_hub_recovery_work", move |store| {
                Ok(store.settle_hub_recovery_work(&hub, &fleet, &key, &bytes, settlement)?)
            })
            .await
    }

    pub(crate) async fn drive_work(
        &self,
        work: RecoveryWork,
        client: &dyn PermissionRecoveryClient,
        bucket: Option<&dyn Bucket>,
    ) -> Result<bool, HandlerError> {
        let RecoveryWork {
            key,
            envelope,
            waiting,
            publish,
            handoff,
        } = work;
        if waiting {
            match self.verify_delivery(&key, &envelope).await {
                Ok(body) => {
                    return Ok(matches!(
                        self.save(&body, envelope, true).await?,
                        RecordOutcome::Stored(_) | RecordOutcome::Conflict | RecordOutcome::Ignored
                    ));
                }
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "invalid_params" | "signature_invalid" | "recovery_scope_mismatch"
                    ) =>
                {
                    self.settle_work(&key, envelope, RecoverySettlement::DiscardWaiting)
                        .await?;
                }
                Err(error) => return Err(error),
            }
            return Ok(true);
        }
        let (_, body) = record::decode(&key, &envelope)?;
        let mut advanced = false;
        if handoff && self.scope(&body) {
            if let Some(settlement) = self.handoff(&body, client).await? {
                self.settle_work(&key, envelope.clone(), settlement).await?;
                advanced = true;
            }
        }
        if publish {
            let _guard = timeout_at(self.deadline, self.sql.recovery_writer().lock())
                .await
                .map_err(|_| hub_not_ready())?;
            let bucket = bucket.ok_or_else(hub_not_ready)?;
            self.publish_saved(bucket, &key, &envelope).await?;
            self.settle_work(&key, envelope, RecoverySettlement::Published)
                .await?;
            advanced = true;
        }
        Ok(advanced)
    }

    async fn handoff(
        &self,
        body: &Body,
        client: &dyn PermissionRecoveryClient,
    ) -> Result<Option<RecoverySettlement>, HandlerError> {
        let incident = IncidentIdentity {
            incident_id: body.str("incident_id").into(),
            fleet_id: body.str("fleet_id").into(),
            hub_id: body.str("hub_id").into(),
            origin: body.signer().into(),
        };
        if super::finished(&self.sql, &incident.incident_id, self.deadline).await? {
            return Ok(Some(RecoverySettlement::HandedOff));
        }
        if body.kind == Kind::Start {
            let hold = record::key(Kind::Hold, &incident.incident_id, &incident.origin, None);
            match self
                .sql
                .run(self.deadline, "hub_recovery_hold_handoff", move |store| {
                    Ok(store.hub_recovery_hold_handoff(&hold)?)
                })
                .await?
            {
                Some(true) => (),
                Some(false) => return Ok(Some(RecoverySettlement::HandoffRefused)),
                None => return Ok(None),
            }
        }
        let deadline = self.deadline.min(Instant::now() + CALL_BUDGET);
        let outcome = timeout_at(deadline, async {
            if !client.advertises_permission_recovery(deadline).await? {
                return Ok(None);
            }
            match body.kind {
                Kind::Hold => client.hold(&incident, deadline).await.map(Some),
                Kind::Start => {
                    let witnesses: Vec<_> = body.witnesses().map(|(id, _)| id.to_owned()).collect();
                    client
                        .start(&incident, body.str("recovery_id"), &witnesses, deadline)
                        .await
                        .map(Some)
                }
                _ => Ok(None),
            }
        })
        .await;
        match outcome {
            Ok(Ok(Some(HoldOutcome::Held))) => Ok(Some(RecoverySettlement::HandedOff)),
            Ok(Ok(Some(HoldOutcome::Finished(phase)))) => {
                super::finish(&self.sql, &incident.incident_id, phase, self.deadline).await?;
                Ok(Some(RecoverySettlement::HandedOff))
            }
            Ok(Err(error)) if error.code == "recovery_conflict" => {
                tracing::warn!(
                    incident_id = incident.incident_id,
                    "Connected Devices refused a conflicting permission recovery record"
                );
                Ok(Some(RecoverySettlement::HandoffRefused))
            }
            _ => Ok(None),
        }
    }
}
