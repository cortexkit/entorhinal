use entorhinal_core::hub_recovery::{RecoveryIncident, PAGE_LIMIT, RECOVERY_RETENTION_MS};
use futures_util::{stream, StreamExt, TryStreamExt};
use tokio::time::timeout_at;

use crate::HandlerError;

use super::{
    hub_not_ready,
    record::{self, Kind},
    Body, Bucket, ReadParams, Service,
};

pub(crate) struct SettledStart {
    body: Body,
    page_signers: Vec<String>,
}

impl Service<'_> {
    pub(crate) async fn settled_starts(&self, id: &str) -> Result<Vec<SettledStart>, HandlerError> {
        let id = id.to_owned();
        let starts = self
            .sql
            .run(
                self.deadline,
                "hub_recovery_starts_to_clean",
                move |store| Ok(store.hub_recovery_starts_to_clean(&id)?),
            )
            .await?;
        let mut settled = Vec::new();
        for (key, envelope) in starts {
            if let Ok(start) = self.verify(None, &key, &envelope) {
                if let Some(page_signers) = self.settled(&start).await? {
                    settled.push(SettledStart {
                        body: start,
                        page_signers,
                    });
                }
            }
        }
        Ok(settled)
    }

    async fn settled(&self, start: &Body) -> Result<Option<Vec<String>>, HandlerError> {
        let incident_id = start.str("incident_id");
        let recovery_id = start.str("recovery_id");
        let mut page_signers = vec![self.machine.to_owned()];
        for (signer, _) in start.witnesses() {
            let reply = self
                .witness(ReadParams {
                    incident_id: incident_id.into(),
                    recovery_id: recovery_id.into(),
                    signer: signer.into(),
                    index: None,
                })
                .await?;
            let removed = reply["state"] == "verified_removed";
            if !removed && reply["done"] != true {
                return Ok(None);
            }
            if removed && start.signer() == self.machine && signer != self.machine {
                page_signers.push(signer.into());
            }
        }
        let (id, hub, fleet, recovery) = (
            incident_id.to_owned(),
            start.str("hub_id").to_owned(),
            start.str("fleet_id").to_owned(),
            recovery_id.to_owned(),
        );
        let revision = self.snapshot.revision;
        // Don't decide a start is settled while a local publisher can still
        // send a page based on the earlier state.
        let _writer = timeout_at(self.deadline, self.sql.recovery_writer().lock())
            .await
            .map_err(|_| hub_not_ready())?;
        let latched = self
            .sql
            .apply(self.deadline, "mark_hub_recovery_settled", move |store| {
                Ok(store.mark_hub_recovery_settled(&id, &hub, &fleet, &recovery, revision)?)
            })
            .await?;
        Ok(latched.then_some(page_signers))
    }

    pub(crate) async fn clean_pages(
        &self,
        bucket: &dyn Bucket,
        start: SettledStart,
    ) -> Result<(), HandlerError> {
        let _writer = timeout_at(self.deadline, self.sql.recovery_writer().lock())
            .await
            .map_err(|_| hub_not_ready())?;
        let body = start.body;
        let (id, hub, fleet, recovery) = (
            body.str("incident_id").to_owned(),
            body.str("hub_id").to_owned(),
            body.str("fleet_id").to_owned(),
            body.str("recovery_id").to_owned(),
        );
        if !super::finished(&self.sql, &id, self.deadline).await? {
            return Ok(());
        }
        for signer in start.page_signers {
            let prefix = format!("{}.", record::key(Kind::Page, &recovery, &signer, None));
            let keys = bucket
                .keys(&prefix, PAGE_LIMIT as usize, self.deadline)
                .await?;
            stream::iter(keys)
                .map(|key| async { self.delete_verified(bucket, key, Some(&body), None).await })
                .buffer_unordered(32)
                .try_for_each(|()| async { Ok(()) })
                .await?;
        }
        self.sql
            .apply(self.deadline, "clean_hub_recovery_pages", move |store| {
                Ok(store.clean_hub_recovery_pages(&id, &hub, &fleet, &recovery)?)
            })
            .await
    }

    pub(crate) async fn expire(
        &self,
        bucket: &dyn Bucket,
        incident: &RecoveryIncident,
        now: i64,
    ) -> Result<(), HandlerError> {
        if !incident
            .finished_at
            .is_some_and(|at| at <= now.saturating_sub(RECOVERY_RETENTION_MS))
        {
            return Ok(());
        }
        let _writer = timeout_at(self.deadline, self.sql.recovery_writer().lock())
            .await
            .map_err(|_| hub_not_ready())?;
        let (id, own) = (incident.incident_id.clone(), self.machine.to_owned());
        let records = self
            .sql
            .run(
                self.deadline,
                "hub_recovery_records_to_expire",
                move |store| Ok(store.hub_recovery_owned_records(&id, &own)?),
            )
            .await?;
        // Confirm reachability even if this computer did not sign a record.
        bucket.quota(self.deadline).await?;
        stream::iter(records)
            .map(|(key, verified)| async move {
                self.delete_verified(bucket, key, None, Some(&verified))
                    .await
            })
            .buffer_unordered(32)
            .try_for_each(|()| async { Ok(()) })
            .await?;
        let id = incident.incident_id.clone();
        self.sql
            .apply(self.deadline, "expire_hub_recovery", move |store| {
                Ok(store.expire_hub_recovery(&id, now)?)
            })
            .await
    }

    async fn delete_verified(
        &self,
        bucket: &dyn Bucket,
        key: String,
        start: Option<&Body>,
        known: Option<&[u8]>,
    ) -> Result<(), HandlerError> {
        let Some(entry) = bucket.entry(&key, self.deadline).await? else {
            return Ok(());
        };
        let Some(bytes) = entry.value else {
            return Ok(());
        };
        if known == Some(bytes.as_slice())
            || (known.is_none() && self.verify(start, &key, &bytes).is_ok())
        {
            // A replacement may have arrived after the read; don't delete it.
            bucket.delete(&key, entry.revision, self.deadline).await?;
        }
        Ok(())
    }
}
