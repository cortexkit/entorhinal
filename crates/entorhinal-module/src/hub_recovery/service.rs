use cortexkit_claustrum_client::CredentialResolver;
use entorhinal_core::hub_recovery::{
    RecordOutcome, RecoverySnapshot, StoredRecoveryRecord, ENVELOPE_LIMIT, PAGE_LIMIT,
};
use futures_util::{stream, StreamExt, TryStreamExt};
use serde_json::{json, Value};
use tokio::time::{timeout_at, Instant};

use crate::{
    fleet_record::{self, vault::EpochVault, UnverifiedRecord},
    hub_write::HubSql,
    HandlerError,
};

use super::{
    hub_not_ready, not_ready,
    record::{self, Body, Kind, Pages},
    Bucket, ReadParams, Request,
};

pub(in crate::hub_recovery) const START_KEY_LIMIT: u32 = 64;

pub(crate) trait Proof: Send + Sync {
    fn ready(&self, applied: u64) -> bool;
    fn own_signing_ep(&self, applied: u64) -> Option<u64>;
    fn episode_at(&self, box_id: &str, position: u64) -> Option<u64>;
    fn first_admitted(&self, box_id: &str, start: u64, applied: u64) -> Option<u64>;
    fn closed_at(&self, box_id: &str, episode: u64, applied: u64) -> Option<u64>;
    fn signed(&self, envelope: &UnverifiedRecord, applied: u64) -> Result<(), HandlerError>;
}

pub(crate) struct Service<'a> {
    pub sql: HubSql,
    pub snapshot: RecoverySnapshot,
    pub membership: &'a dyn Proof,
    pub signer: &'a dyn CredentialResolver,
    pub vault: &'a dyn EpochVault,
    pub machine: &'a str,
    pub bucket: Option<Box<dyn Bucket>>,
    pub deadline: Instant,
}

pub(super) fn unknown_start() -> HandlerError {
    HandlerError::new(
        "recovery_unknown",
        "The permission recovery hold and start are not known",
    )
}

pub(super) fn scope_mismatch() -> HandlerError {
    HandlerError::new(
        "recovery_scope_mismatch",
        "The record is outside the confirmed permission recovery scope",
    )
}

pub(super) fn conflict() -> HandlerError {
    HandlerError::new(
        "recovery_conflict",
        "A different permission recovery body already occupies this key",
    )
}

pub(super) fn capacity() -> HandlerError {
    HandlerError::new(
        "recovery_capacity",
        "The hub bucket has no room for this permission recovery write",
    )
}

fn vault_unavailable() -> HandlerError {
    HandlerError::new(
        "vault_unavailable",
        "Permission recovery could not sign the record",
    )
}

pub(super) fn too_large() -> HandlerError {
    HandlerError::new(
        "recovery_envelope_too_large",
        "The signed permission recovery envelope exceeds 15872 bytes",
    )
}

pub(super) async fn unknown(sql: &HubSql, deadline: Instant) -> Result<Value, HandlerError> {
    let s = snapshot(sql, deadline).await?;
    Ok(witness_reply(&s, "unknown", "unknown", false))
}

pub(crate) async fn snapshot(
    sql: &HubSql,
    deadline: Instant,
) -> Result<RecoverySnapshot, HandlerError> {
    sql.run(deadline, "hub_recovery_snapshot", |store| {
        Ok(store.hub_recovery_snapshot()?)
    })
    .await
}

impl Service<'_> {
    pub(crate) async fn run(self, request: Request) -> Result<Value, HandlerError> {
        match request {
            Request::Publish {
                incident_id,
                recovery_id,
                body,
                check_only,
                total_bytes_needed,
            } => {
                self.publish(
                    &incident_id,
                    &recovery_id,
                    body,
                    check_only,
                    total_bytes_needed,
                )
                .await
            }
            Request::Read(p) => {
                let start = self
                    .start(&p.incident_id, &p.recovery_id)
                    .await?
                    .ok_or_else(not_ready)?;
                let kind = if p.index.is_some() {
                    Kind::Page
                } else {
                    Kind::Receipt
                };
                let key = record::key(kind, &p.recovery_id, &p.signer, p.index);
                let body = self
                    .read_evidence(&start, &key)
                    .await?
                    .ok_or_else(not_ready)?;
                if !self.same_scope(&snapshot(&self.sql, self.deadline).await?) {
                    return Err(not_ready());
                }
                Ok(json!({"body":body.value}))
            }
            Request::Witness(p) => self.witness(p).await,
            Request::Outgoing(p) => self.outgoing(p).await,
            Request::Ingest(p) => self.ingest(p).await,
        }
    }

    pub(super) fn applied(&self) -> u64 {
        self.snapshot.applied_log_position
    }

    pub(crate) fn scope(&self, body: &Body) -> bool {
        self.snapshot.fleet_id.as_deref() == Some(body.str("fleet_id"))
            && self.snapshot.hub_id.as_deref() == Some(body.str("hub_id"))
    }

    fn same_scope(&self, latest: &RecoverySnapshot) -> bool {
        latest.hub_id == self.snapshot.hub_id
            && latest.fleet_id == self.snapshot.fleet_id
            && latest.applied_log_position >= self.applied()
    }

    pub(super) async fn stored(
        &self,
        key: &str,
    ) -> Result<Option<StoredRecoveryRecord>, HandlerError> {
        let key = key.to_owned();
        self.sql
            .run(self.deadline, "hub_recovery_record", move |store| {
                Ok(store.hub_recovery_record(&key)?)
            })
            .await
    }

    pub(super) async fn save(
        &self,
        body: &Body,
        bytes: Vec<u8>,
        received: bool,
    ) -> Result<RecordOutcome, HandlerError> {
        let row = body.row(bytes);
        let hub = body.str("hub_id").to_owned();
        let fleet = body.str("fleet_id").to_owned();
        let sql = self.sql.clone();
        self.sql
            .apply(self.deadline, "save_hub_recovery_record", move |store| {
                let (outcome, new_fact) =
                    store.save_hub_recovery_record_with_change(&hub, &fleet, &row, received)?;
                if new_fact {
                    sql.recovery_changed().notify_waiters();
                    // The worker needs a permit even if it is between passes.
                    sql.recovery_pending().notify_one();
                }
                Ok(outcome)
            })
            .await
    }

    async fn keys(&self, prefix: &str, limit: u32) -> Result<Vec<String>, HandlerError> {
        let remote = match &self.bucket {
            Some(bucket) => bucket
                .keys(prefix, limit as usize, self.deadline)
                .await
                .unwrap_or_default(),
            None => Vec::new(),
        };
        let prefix = prefix.to_owned();
        let mut keys = self
            .sql
            .run(self.deadline, "hub_recovery_keys", move |store| {
                Ok(store.hub_recovery_keys(&prefix, limit)?)
            })
            .await?;
        keys.extend(remote);
        keys.sort_unstable();
        keys.dedup();
        Ok(keys)
    }

    fn episode(&self, start: &Body, signer: &str) -> Option<u64> {
        match start.witness(signer)? {
            Some(episode) => Some(episode),
            None => self
                .membership
                .first_admitted(signer, start.start_position(), self.applied()),
        }
    }

    pub(super) fn verify(
        &self,
        context: Option<&Body>,
        key: &str,
        bytes: &[u8],
    ) -> Result<Body, HandlerError> {
        let (envelope, body) = record::decode(key, bytes)?;
        if !self.scope(&body) {
            return Err(scope_mismatch());
        }
        if !self.membership.ready(self.applied()) {
            return Err(not_ready());
        }
        let author = body.signer();
        let episode = match body.kind {
            Kind::Hold => match context {
                Some(start) if start.same_incident(&body) && start.signer() == author => {
                    self.episode(start, author)
                }
                Some(_) => return Err(scope_mismatch()),
                None => self.membership.episode_at(author, self.applied()),
            },
            Kind::Start => {
                let position = body.start_position();
                if position > self.applied() {
                    return Err(not_ready());
                }
                if body.witnesses().any(|(id, ep)| {
                    ep.is_some_and(|ep| self.membership.episode_at(id, position) != Some(ep))
                }) {
                    return Err(super::relay::writer_unknown());
                }
                self.episode(&body, author)
            }
            _ => {
                let start = context.ok_or_else(not_ready)?;
                if !start.covers(&body) {
                    return Err(scope_mismatch());
                }
                self.episode(start, author)
            }
        };
        if episode != Some(envelope.header().writer_ep) {
            return Err(super::relay::writer_unknown());
        }
        self.membership.signed(&envelope, self.applied())?;
        Ok(body)
    }

    pub(super) async fn load(&self, start: &Body, key: &str) -> Result<Option<Body>, HandlerError> {
        let stored = self.stored(key).await?;
        if stored == Some(StoredRecoveryRecord::Conflict) {
            return Ok(None);
        }
        let remote = match &self.bucket {
            Some(bucket) => bucket.get(key, self.deadline).await.ok().flatten(),
            None => None,
        };
        if let Some((bytes, body)) = remote.and_then(|bytes| {
            self.verify(Some(start), key, &bytes)
                .ok()
                .map(|body| (bytes, body))
        }) {
            match self.save(&body, bytes, true).await? {
                RecordOutcome::Stored(_) => return Ok(Some(body)),
                // A page kept until this computer finishes may still be read
                // locally, but a relayed copy must not restore one it dropped.
                RecordOutcome::Ignored => (),
                _ => return Ok(None),
            }
        }
        Ok(match stored {
            Some(StoredRecoveryRecord::Verified { envelope, .. }) => {
                self.verify(Some(start), key, &envelope).ok()
            }
            _ => None,
        })
    }

    async fn start(&self, incident: &str, recovery: &str) -> Result<Option<Body>, HandlerError> {
        if !self.membership.ready(self.applied()) {
            return Ok(None);
        }
        let mut selected = None;
        for key in self
            .keys(&record::start_prefix(incident, recovery), START_KEY_LIMIT)
            .await?
        {
            let stored = self.stored(&key).await?;
            if stored == Some(StoredRecoveryRecord::Conflict) {
                continue;
            }
            let remote = match &self.bucket {
                Some(bucket) => bucket.get(&key, self.deadline).await.ok().flatten(),
                None => None,
            };
            let from_bucket = remote.is_some();
            let Some(bytes) = remote.or(match stored {
                Some(StoredRecoveryRecord::Verified { envelope, .. }) => Some(envelope),
                _ => None,
            }) else {
                continue;
            };
            let Ok(start) = self.verify(None, &key, &bytes) else {
                continue;
            };
            let hold_key = record::key(Kind::Hold, incident, start.signer(), None);
            if self.load(&start, &hold_key).await?.is_none() {
                continue;
            }
            if from_bucket
                && !matches!(
                    self.save(&start, bytes, true).await?,
                    RecordOutcome::Stored(_)
                )
            {
                continue;
            }
            if selected.is_some() {
                return Ok(None);
            }
            selected = Some(start);
        }
        Ok(selected)
    }

    async fn read_evidence(&self, start: &Body, key: &str) -> Result<Option<Body>, HandlerError> {
        self.load(start, key).await
    }

    async fn publish(
        &self,
        incident: &str,
        recovery: &str,
        body: Body,
        check_only: bool,
        total: u64,
    ) -> Result<Value, HandlerError> {
        let start = self
            .start(incident, recovery)
            .await?
            .ok_or_else(unknown_start)?;
        let episode = self
            .episode(&start, self.machine)
            .filter(|episode| {
                self.membership.episode_at(self.machine, self.applied()) == Some(*episode)
            })
            .ok_or_else(scope_mismatch)?;
        if body.signer() != self.machine || !start.covers(&body) || !self.scope(&body) {
            return Err(scope_mismatch());
        }
        let key = body.key();
        if self.ignores(&body, true).await? && !check_only {
            return Ok(json!({}));
        }
        let bucket = self.bucket.as_deref().ok_or_else(hub_not_ready)?;
        let remote = bucket.entry(&key, self.deadline).await?;
        if remote.as_ref().is_some_and(|entry| entry.value.is_none())
            || self.ignores(&body, true).await?
        {
            return self
                .skipped_publish(&body, episode, bucket, check_only)
                .await;
        }
        let digest = body.digest();
        let local = match self.stored(&key).await? {
            Some(StoredRecoveryRecord::Verified {
                envelope,
                body_sha256,
            }) if digest == body_sha256 => {
                self.verify(Some(&start), &key, &envelope)
                    .map_err(|_| hub_not_ready())?;
                Some(envelope)
            }
            Some(_) => return Err(conflict()),
            None => None,
        };
        if let Some(remote) = remote.and_then(|entry| entry.value) {
            if !check_only {
                self.settle(&start, &key, &digest, remote).await?;
                return Ok(json!({}));
            }
            let existing = self
                .verify(Some(&start), &key, &remote)
                .map_err(|_| conflict())?;
            if existing.digest() != digest {
                return Err(conflict());
            }
            let quota = bucket.quota(self.deadline).await?;
            if total > quota.remaining {
                return Err(capacity());
            }
            return Ok(
                json!({"signed_bytes":local.as_ref().unwrap_or(&remote).len(),"remaining_kv_bytes":quota.remaining}),
            );
        }
        let mut header = None;
        let size = if let Some(bytes) = &local {
            bytes.len()
        } else {
            let next = body.header(episode)?;
            let size = fleet_record::unsealed_size(&next, &body.value)?;
            header = Some(next);
            size
        };
        #[cfg(test)]
        let size = if check_only {
            bucket.scripted_preflight_size().unwrap_or(size)
        } else {
            size
        };
        if size > ENVELOPE_LIMIT {
            return Err(too_large());
        }
        let mut quota = bucket.quota(self.deadline).await?;
        // The preflight batch is measured in envelope bytes. The actual put
        // also accounts for the bytes JetStream adds to the stream storage.
        let required = if check_only {
            size as u64
        } else {
            bucket.write_bytes(&key, size, quota)
        };
        if total.max(required) > quota.remaining {
            return Err(capacity());
        }
        let bytes = match local {
            Some(bytes) => bytes,
            None => {
                let header = header.expect("new envelope has a header");
                let bytes = timeout_at(
                    self.deadline,
                    fleet_record::prepare(self.signer, self.vault, &header, &body.value),
                )
                .await
                .map_err(|_| vault_unavailable())?
                .map_err(|_| vault_unavailable())?
                .into_bytes();
                self.verify(Some(&start), &key, &bytes)
                    .map_err(|_| hub_not_ready())?;
                bytes
            }
        };
        if check_only {
            return Ok(json!({"signed_bytes":size,"remaining_kv_bytes":quota.remaining}));
        }
        let bytes = match self.save(&body, bytes, false).await? {
            RecordOutcome::Stored(bytes) => bytes,
            RecordOutcome::Ignored => return Ok(json!({})),
            RecordOutcome::Conflict => return Err(conflict()),
            RecordOutcome::Capacity => return Err(capacity()),
            RecordOutcome::ScopeChanged => return Err(hub_not_ready()),
        };
        // Never prepare a second envelope after the first one was committed.
        // A refused compare-and-swap is not an ambiguous send. Inspect the key and refresh
        // quota before trying the same bytes against the new stream position.
        for _ in 0..8 {
            if bucket
                .create(&key, bytes.clone(), quota, self.deadline)
                .await?
            {
                let _ = self
                    .settle_work(
                        &key,
                        bytes,
                        entorhinal_core::hub_recovery::RecoverySettlement::Published,
                    )
                    .await;
                return Ok(json!({}));
            }
            if let Some(entry) = bucket.entry(&key, self.deadline).await? {
                if let Some(remote) = entry.value {
                    self.settle(&start, &key, &digest, remote).await?;
                }
                self.settle_work(
                    &key,
                    bytes,
                    entorhinal_core::hub_recovery::RecoverySettlement::Published,
                )
                .await?;
                return Ok(json!({}));
            }
            quota = bucket.quota(self.deadline).await?;
            if total.max(bucket.write_bytes(&key, bytes.len(), quota)) > quota.remaining {
                return Err(capacity());
            }
        }
        Err(hub_not_ready())
    }

    async fn skipped_publish(
        &self,
        body: &Body,
        episode: u64,
        bucket: &dyn Bucket,
        check_only: bool,
    ) -> Result<Value, HandlerError> {
        if !check_only {
            return Ok(json!({}));
        }
        let header = body.header(episode)?;
        Ok(
            json!({"signed_bytes":fleet_record::unsealed_size(&header, &body.value)?,
                  "remaining_kv_bytes":bucket.quota(self.deadline).await?.remaining}),
        )
    }

    async fn settle(
        &self,
        start: &Body,
        key: &str,
        digest: &str,
        remote: Vec<u8>,
    ) -> Result<(), HandlerError> {
        let body = self
            .verify(Some(start), key, &remote)
            .map_err(|_| conflict())?;
        match self.save(&body, remote, true).await? {
            RecordOutcome::Stored(_) if body.digest() == digest => Ok(()),
            RecordOutcome::Ignored => Ok(()),
            RecordOutcome::Capacity => Err(capacity()),
            RecordOutcome::ScopeChanged => Err(hub_not_ready()),
            _ => Err(conflict()),
        }
    }

    pub(super) async fn witness(&self, p: ReadParams) -> Result<Value, HandlerError> {
        let Some(start) = self.start(&p.incident_id, &p.recovery_id).await? else {
            return Ok(witness_reply(&self.snapshot, "unknown", "unknown", false));
        };
        let Some(selected) = start.witness(&p.signer) else {
            return Ok(witness_reply(&self.snapshot, "unknown", "unknown", false));
        };
        let Some(ep) = self.episode(&start, &p.signer) else {
            return Ok(witness_reply(
                &self.snapshot,
                "not_admitted",
                "absent",
                false,
            ));
        };
        let removal = self.membership.closed_at(&p.signer, ep, self.applied());
        let entry = if let Some(seq) = removal {
            self.sql
                .run(self.deadline, "hub_recovery_removal_entry", move |store| {
                    Ok(store.hub_recovery_removal_entry(seq)?)
                })
                .await?
        } else {
            None
        };
        let state = match (removal, &entry) {
            (Some(_), Some(_)) => "verified_removed",
            (None, _)
                if self.membership.episode_at(&p.signer, self.applied()) == Some(ep)
                    || selected.is_none() =>
            {
                "active_member"
            }
            _ => "unknown",
        };
        let done = self
            .read_evidence(
                &start,
                &record::key(Kind::Done, &p.recovery_id, &p.signer, None),
            )
            .await?
            .is_some();
        let receipt = self.receipt_state(&p, &start).await?;
        let latest = snapshot(&self.sql, self.deadline).await?;
        if !self.same_scope(&latest) {
            return Ok(witness_reply(&latest, "unknown", "unknown", false));
        }
        let mut reply = witness_reply(&self.snapshot, state, receipt, done);
        reply["recovery_revision"] = latest.revision.into();
        if let (Some(seq), Some(entry)) = (removal, entry) {
            reply["removal_log_position"] = seq.into();
            reply["removal_entry_id"] = entry.into();
        }
        Ok(reply)
    }

    pub(super) async fn receipt_state(
        &self,
        p: &ReadParams,
        start: &Body,
    ) -> Result<&'static str, HandlerError> {
        let receipt_key = record::key(Kind::Receipt, &p.recovery_id, &p.signer, None);
        let receipt = self.read_evidence(start, &receipt_key).await?;
        let page_prefix = format!(
            "{}.",
            record::key(Kind::Page, &p.recovery_id, &p.signer, None)
        );
        let Some(receipt) = receipt else {
            for key in self.keys(&page_prefix, PAGE_LIMIT as u32).await? {
                if self.read_evidence(start, &key).await?.is_some() {
                    return Ok("partial");
                }
            }
            return Ok(
                if self.stored(&receipt_key).await? == Some(StoredRecoveryRecord::Conflict) {
                    "unknown"
                } else {
                    "absent"
                },
            );
        };
        let digest = receipt.digest();
        if self.page_settled(&receipt).await? {
            let (key, digest) = (receipt_key.clone(), digest.clone());
            if self
                .sql
                .run(
                    self.deadline,
                    "hub_recovery_receipt_verified",
                    move |store| Ok(store.hub_recovery_receipt_verified(&key, &digest)?),
                )
                .await?
            {
                return Ok("verified");
            }
        }
        let count = record::number(&receipt.value["page_count"]).expect("validated receipt count");
        let mut pages = Pages::default();
        let mut loaded = stream::iter(0..count)
            .map(|index| {
                let key = format!("{page_prefix}{index}");
                async move { self.read_evidence(start, &key).await }
            })
            .buffered(32);
        while let Some(page) = loaded.try_next().await? {
            let Some(page) = page else {
                return Ok("partial");
            };
            if !pages.add(&page) {
                return Ok("unknown");
            }
        }
        if !pages.matches(&receipt) {
            return Ok("unknown");
        }
        for key in self.keys(&page_prefix, PAGE_LIMIT as u32).await? {
            if key
                .strip_prefix(&page_prefix)
                .and_then(|i| i.parse::<u64>().ok())
                .is_some_and(|i| i >= count)
                && self.read_evidence(start, &key).await?.is_some()
            {
                return Ok("unknown");
            }
        }
        self.sql
            .apply(
                self.deadline,
                "mark_hub_recovery_receipt_verified",
                move |store| Ok(store.mark_hub_recovery_receipt_verified(&receipt_key, &digest)?),
            )
            .await?;
        Ok("verified")
    }
}

fn witness_reply(s: &RecoverySnapshot, state: &str, receipt: &str, done: bool) -> Value {
    json!({"state":state,"receipt_state":receipt,"done":done,
           "applied_log_position":s.applied_log_position,"recovery_revision":s.revision})
}
