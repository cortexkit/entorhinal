//! The signed epoch register, its writer fence, and removal-driven rotation.
#![allow(dead_code)]

pub(super) mod joining;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use entorhinal_core::hub_store::{HubEpochSource, HubOwnMint};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    sync::{Mutex, Notify},
    time::{timeout_at, Instant},
};

use crate::{
    fleet_record::{
        vault::{EpochControl, EpochStatus, EpochVault, PendingMint},
        UnverifiedRecord, LOG_KEY,
    },
    hub_identity_log::{wait_for_applied, IdentityLog, LogTransport},
    hub_membership::{box_id, Membership, Removed, Sight},
    hub_transport::{Feed, FeedEvent, KvDelivery},
    hub_write::{self, Payload, Step, Transport, Trust},
    HandlerError, HealthGauges,
};

const KEY: &str = "epoch";
const RECOVERY: Duration = Duration::from_secs(60);
const BUDGET: Duration = Duration::from_secs(25);
/// A rotation was put off because Callosum's roster left out a computer that no
/// removal names. The roster can omit a live computer, for example one that is
/// not paired with this one or while Callosum starts, so nothing was written.
pub(super) const MEMBERS_INCOMPLETE: &str = "fleet_members_incomplete";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum State {
    Pending,
    Committed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct DropBox {
    #[serde(rename = "box")]
    box_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    removal_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Epoch {
    e: u64,
    state: State,
    minter: String,
    mint_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_e: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_mint_id: Option<String>,
    base_recipients: BTreeSet<String>,
    recipients: BTreeSet<String>,
    removed: Vec<DropBox>,
}

impl Epoch {
    fn validate(&self) -> Result<(), HandlerError> {
        let mut ids = BTreeSet::new();
        let mut removed = BTreeSet::new();
        let base_valid = match (self.base_e, self.base_mint_id.as_deref()) {
            (None, None) => self.e == 1 && self.base_recipients.is_empty(),
            (Some(base), Some(id)) => {
                base > 0
                    && base.checked_add(1) == Some(self.e)
                    && mint_id(id)
                    && !self.base_recipients.is_empty()
            }
            _ => false,
        };
        if !(1..=u32::MAX as u64).contains(&self.e)
            || !base_valid
            || !mint_id(&self.mint_id)
            || !self.recipients.contains(&self.minter)
            || self.recipients.len() > 64
            || self.base_recipients.len() > 64
            || !self
                .recipients
                .iter()
                .chain(&self.base_recipients)
                .all(|id| box_id(id))
            || self.removed.iter().any(|entry| {
                !box_id(&entry.box_id)
                    || !removed.insert(&entry.box_id)
                    || entry
                        .removal_id
                        .as_ref()
                        .is_some_and(|id| id.is_empty() || !ids.insert(id))
            })
        {
            return Err(invalid("invalid epoch value"));
        }
        Ok(())
    }

    fn accepts(&self, next: &Self) -> bool {
        if self.e != next.e {
            return next.e > self.e;
        }
        if self.base_e != next.base_e
            || self.base_mint_id != next.base_mint_id
            || self.base_recipients != next.base_recipients
        {
            return false;
        }
        if self.mint_id != next.mint_id {
            return self.state == State::Pending
                && self
                    .removed
                    .iter()
                    .all(|removed| next.removed.contains(removed));
        }
        if self.minter != next.minter || self.removed != next.removed {
            return false;
        }
        match (self.state, next.state) {
            (State::Pending, State::Committed) => self.recipients.is_subset(&next.recipients),
            (State::Committed, State::Committed) => {
                self.recipients.len() < next.recipients.len()
                    && self.recipients.is_subset(&next.recipients)
            }
            _ => false,
        }
    }

    fn mint(&self) -> PendingMint {
        PendingMint {
            epoch: self.e,
            mint_id: self.mint_id.clone(),
        }
    }

    fn committed_key(&self) -> Option<(u64, &str)> {
        match self.state {
            State::Committed => Some((self.e, &self.mint_id)),
            State::Pending => self.base_e.zip(self.base_mint_id.as_deref()),
        }
    }

    fn contains_removal(&self, removal_id: &str) -> bool {
        self.removed
            .iter()
            .any(|entry| entry.removal_id.as_deref() == Some(removal_id))
    }
}

pub(super) fn committed_seed_epoch(body: &Value) -> Result<u64, HandlerError> {
    let epoch: Epoch =
        serde_json::from_value(body.clone()).map_err(|_| invalid("invalid epoch body"))?;
    epoch.validate()?;
    Ok(epoch.committed_key().map_or(0, |(e, _)| e))
}

// Callosum may add fields to `device_removed.v1`, so unknown ones are ignored.
#[derive(Deserialize)]
struct RemovalEvent {
    fingerprint: String,
    box_id: Option<String>,
    removal_id: String,
}

impl RemovalEvent {
    fn decode(bytes: &[u8]) -> Result<Self, HandlerError> {
        let event: Self =
            serde_json::from_slice(bytes).map_err(|_| invalid("invalid device_removed body"))?;
        if !box_id(&event.fingerprint)
            || event.box_id.as_deref().is_some_and(|id| !box_id(id))
            || event.removal_id.is_empty()
        {
            return Err(invalid("invalid device_removed identifiers"));
        }
        Ok(event)
    }

    fn decode_all(items: &[&[u8]]) -> Result<Vec<Self>, HandlerError> {
        items.iter().map(|bytes| Self::decode(bytes)).collect()
    }
}

/// A removal that needs a new epoch, with the removed device's fingerprint.
type PendingRemoval = (DropBox, String);

/// What a well-formed removal event asked of this hub.
enum Removal {
    /// The hub needs nothing more for this event: any epoch rotation and
    /// `member.removed` entry it called for are stored.
    Settled,
    /// Nothing links the device to a computer, as for a removed phone.
    UnknownBox,
    OwnBox,
}

impl Removal {
    fn into_result(self) -> Result<(), HandlerError> {
        match self {
            Self::Settled => Ok(()),
            Self::UnknownBox => Err(HandlerError::new(
                "removal_box_unknown",
                "device removal has no known box id",
            )),
            Self::OwnBox => Err(HandlerError::new(
                "member_episode_invalid",
                "removed box cannot rotate its own fleet epoch",
            )),
        }
    }
}

/// `device_removed` reads the bus controller's `m_entorhinal` durable for
/// `ck.{acct}.event.callosum.device_removed.v1` into `RemovalIntake::deliver_batch`.
pub(super) struct Controller<T, U> {
    log: Arc<IdentityLog<T, U>>,
    reader: Arc<EpochReader<T>>,
    changing: Mutex<()>,
}

#[async_trait::async_trait]
pub(super) trait RemovalIntake: Send + Sync {
    /// `Ok` means the removal is stored and its event can be acknowledged.
    /// `record_invalid` means the event itself is malformed;
    /// `removal_box_unknown` and `member_episode_invalid` mean this hub has
    /// nothing to do for it. Any other error leaves the event for a retry.
    async fn deliver(&self, bytes: &[u8], deadline: Instant) -> Result<(), HandlerError> {
        self.deliver_batch(&[bytes], deadline).await
    }

    /// Store several removals together, in one new epoch if any of them needs
    /// one. `Ok` means every event can be acknowledged. Events this hub has
    /// nothing to do for are skipped, unless one was delivered alone. After an
    /// error, no event may be acknowledged.
    async fn deliver_batch(&self, items: &[&[u8]], deadline: Instant) -> Result<(), HandlerError>;
}

#[async_trait::async_trait]
impl<T: LogTransport, U: Trust + Send + Sync + 'static> RemovalIntake for Controller<T, U> {
    async fn deliver_batch(&self, items: &[&[u8]], deadline: Instant) -> Result<(), HandlerError> {
        let events = RemovalEvent::decode_all(items)?;
        self.remove_batch(&events, deadline)
            .await
            .map_err(retryable)?
            .into_result()
    }
}

/// Hub records can fail with the same codes that tell the event reader to
/// discard an event. A sound event must survive those failures, or the removed
/// computer would keep access to the fleet key.
fn retryable(error: HandlerError) -> HandlerError {
    if matches!(
        error.code.as_str(),
        "record_invalid" | "member_episode_invalid" | "removal_box_unknown"
    ) {
        HandlerError::new(
            "hub_unavailable",
            format!("hub state refused: {}: {}", error.code, error.message),
        )
    } else {
        error
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Controller<T, U> {
    pub(super) fn new(log: Arc<IdentityLog<T, U>>) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            reader: log.epoch.clone()?,
            log,
            changing: Mutex::new(()),
        }))
    }

    pub(super) async fn deliver(
        &self,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        // Boxed so the rotation's large state doesn't grow the caller's future.
        Box::pin(self.deliver_batch(&[bytes], deadline)).await
    }

    pub(super) async fn deliver_batch(
        &self,
        items: &[&[u8]],
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.remove_batch(&RemovalEvent::decode_all(items)?, deadline)
            .await?
            .into_result()
    }

    /// Apply every removal in `events`. Computers removed at the same time leave
    /// Callosum's roster together, and a rotation for only one of them is
    /// refused because the others are missing, so they must share one rotation.
    async fn remove_batch(
        &self,
        events: &[RemovalEvent],
        deadline: Instant,
    ) -> Result<Removal, HandlerError> {
        // Only an event delivered alone reports why it needs no hub change.
        let alone = events.len() == 1;
        // A removed computer can lose its hub access, so recognize its own
        // removal before reading the hub.
        let others: Vec<_> = events
            .iter()
            .filter(|event| event.box_id.as_ref() != Some(&self.reader.own_box))
            .collect();
        if others.is_empty() {
            return Ok(if alone {
                Removal::OwnBox
            } else {
                Removal::Settled
            });
        }
        let _guard = timeout_at(deadline, self.changing.lock())
            .await
            .map_err(|_| busy())?;
        // Read the register before the log head. The next mint is allowed only
        // after the previous mint's removals have been appended.
        let observed = self.reader.read(deadline).await?.ok_or_else(unavailable)?;
        let applied = self.caught_up(deadline).await?;
        let mut pending: Vec<PendingRemoval> = Vec::new();
        for event in others {
            let listed = observed.epoch.contains_removal(&event.removal_id);
            if listed && observed.epoch.state == State::Pending {
                return Err(rotation_pending());
            }
            if self
                .reader
                .membership
                .removal_applied("", 0, Some(&event.removal_id), applied)
            {
                continue;
            }
            if listed {
                // The epoch was committed, but its minter may have stopped before
                // it appended the removal.
                self.reader.ensure(&observed, deadline).await?;
                self.append_missing(&observed, deadline).await?;
                continue;
            }
            let Some(box_id) = self.removed_box(event, applied, deadline).await? else {
                if alone {
                    return Ok(Removal::UnknownBox);
                }
                continue;
            };
            if box_id == self.reader.own_box {
                if alone {
                    return Ok(Removal::OwnBox);
                }
                continue;
            }
            let removal = DropBox {
                box_id,
                removal_id: Some(event.removal_id.clone()),
            };
            pending.push((removal, event.fingerprint.clone()));
        }
        self.rotate_for_removals(&observed, &pending, applied, deadline)
            .await?;
        Ok(Removal::Settled)
    }

    /// The computer a removal names. `None` when nothing links the device to
    /// a computer.
    async fn removed_box(
        &self,
        event: &RemovalEvent,
        applied: u64,
        deadline: Instant,
    ) -> Result<Option<String>, HandlerError> {
        if let Some(id) = &event.box_id {
            return Ok(Some(id.clone()));
        }
        let peers = timeout_at(deadline, self.log.peer_keys().fleet_peers())
            .await
            .unwrap_or_else(|_| Err(busy()));
        let paired = peers.as_ref().ok().and_then(|peers| {
            peers
                .iter()
                .find_map(|(id, fp)| (*fp == event.fingerprint).then(|| id.clone()))
        });
        let known = paired.or_else(|| {
            self.reader
                .membership
                .box_for_fingerprint(&event.fingerprint, applied)
        });
        if known.is_none() {
            // Without the roster this could still be a computer.
            peers?;
        }
        Ok(known)
    }

    /// Store removals the register does not list yet, with at most one rotation.
    async fn rotate_for_removals(
        &self,
        observed: &Observed,
        removals: &[PendingRemoval],
        applied: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let mut open = Vec::new();
        for (removal, fingerprint) in removals {
            if let Some((_, epoch, None)) =
                self.reader.membership.removed_at(&removal.box_id, applied)
            {
                self.append_removal(removal, epoch, deadline).await?;
            } else {
                open.push((removal, fingerprint));
            }
        }
        if open.is_empty() {
            return Ok(());
        }
        if observed.epoch.state == State::Pending {
            return Err(rotation_pending());
        }
        self.reconcile(Some(observed), deadline).await?;
        self.append_missing(observed, deadline).await?;
        let mut rotating: Vec<PendingRemoval> = Vec::new();
        for (removal, fingerprint) in open {
            if observed.epoch.recipients.contains(&removal.box_id) {
                rotating.push((removal.clone(), fingerprint.clone()));
            } else if !self.never_joined(&removal.box_id, applied) {
                self.append_removal(removal, observed.epoch.e, deadline)
                    .await?;
            }
        }
        if rotating.is_empty() {
            return Ok(());
        }
        self.reader.ensure(observed, deadline).await?;
        self.rotate(Some(observed), &rotating, deadline).await
    }

    /// Whether this hub knows the box is absent and has no record of it: no
    /// admission, no place in the current roster and no verified key. A closed
    /// episode or an unloaded membership view is not proof, so both are `false`.
    fn never_joined(&self, box_id: &str, applied: u64) -> bool {
        let membership = &self.reader.membership;
        membership.open_episode(box_id, applied) == Some(0)
            && membership.current_member_episode(box_id, applied).is_none()
            && membership.history(box_id, 0).is_empty()
    }

    async fn retry_reseed_removals(&self, deadline: Instant) -> Result<(), HandlerError> {
        let removals = self
            .reader
            .sql
            .run(deadline, "requeued_hub_removals", |store| {
                Ok(store.requeued_hub_removals()?)
            })
            .await?;
        if removals.is_empty() {
            return Ok(());
        }
        let _guard = timeout_at(deadline, self.changing.lock())
            .await
            .map_err(|_| busy())?;
        let observed = self.reader.read(deadline).await?.ok_or_else(unavailable)?;
        let applied = self.caught_up(deadline).await?;
        let mut pending: Vec<PendingRemoval> = Vec::new();
        for queued in &removals {
            let removal: DropBox = serde_json::from_value(queued.clone())
                .map_err(|_| invalid("invalid requeued removal"))?;
            if !(observed.epoch.state == State::Committed
                && observed.epoch.removed.contains(&removal))
                && !self.reader.membership.removal_applied(
                    &removal.box_id,
                    observed.epoch.e,
                    removal.removal_id.as_deref(),
                    applied,
                )
            {
                let fingerprint = self
                    .reader
                    .membership
                    .current_anchor(&removal.box_id)
                    .map_or_else(|| removal.box_id.clone(), |peer| peer.fingerprint);
                pending.push((removal, fingerprint));
            }
        }
        // One lost mint can requeue several computers. Rotate for them together,
        // because the roster omits all of them.
        self.rotate_for_removals(&observed, &pending, applied, deadline)
            .await?;
        for queued in removals {
            self.reader
                .sql
                .run(deadline, "finish_requeued_hub_removal", move |store| {
                    Ok(store.finish_requeued_hub_removal(&queued)?)
                })
                .await?;
        }
        Ok(())
    }

    /// Mint the first shared key epoch. Only the hub switch may call this (the
    /// operator's `ck projects log enable` on a fresh account, or the cutover
    /// from engram); recovery and removal handling never create epoch 1.
    pub(super) async fn bootstrap(&self, deadline: Instant) -> Result<(), HandlerError> {
        let _guard = timeout_at(deadline, self.changing.lock())
            .await
            .map_err(|_| busy())?;
        let observed = self.reader.read(deadline).await?;
        self.reconcile(observed.as_ref(), deadline).await?;
        // Re-read after `reconcile`: an unacknowledged `epoch.pending:` attempt
        // left behind by an earlier timed-out bootstrap may just have been
        // published to `KV_residence`, and a previous process may already have
        // left our own `State::Pending` epoch 1 there. Supersede only our own
        // interrupted mint; another computer's in-flight mint stays untouched.
        let observed = self.reader.read(deadline).await?;
        match observed {
            None => self.rotate(None, &[], deadline).await,
            Some(observed) if observed.epoch.state == State::Committed => {
                self.reader.ensure(&observed, deadline).await
            }
            Some(observed)
                if observed.epoch.state == State::Pending
                    && observed.epoch.minter == self.reader.own_box =>
            {
                self.rotate(Some(&observed), &[], deadline).await
            }
            Some(_) => Err(unavailable()),
        }
    }

    async fn caught_up(&self, deadline: Instant) -> Result<u64, HandlerError> {
        let head = self.log.log_head(deadline).await?;
        wait_for_applied(&self.log, head, deadline).await?;
        self.log.applied_sequence(deadline).await
    }

    async fn append_missing(
        &self,
        current: &Observed,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        for removal in &current.epoch.removed {
            self.append_removal(removal, current.epoch.e, deadline)
                .await?;
        }
        Ok(())
    }

    async fn append_removal(
        &self,
        removal: &DropBox,
        epoch: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let identity = match &removal.removal_id {
            Some(id) => json!([id]),
            None => json!([removal.box_id, epoch]),
        };
        let digest = hub_write::params_digest("member.removed", &identity)?;
        let entry_id = &digest[..32];
        loop {
            let applied = self.caught_up(deadline).await?;
            if self.reader.membership.removal_applied(
                &removal.box_id,
                epoch,
                removal.removal_id.as_deref(),
                applied,
            ) {
                return Ok(());
            }
            let (closing_episode, closing_epoch) =
                match self.reader.membership.removed_at(&removal.box_id, applied) {
                    Some((episode, old_epoch, None)) => (episode, old_epoch),
                    // Another removal event already closed this episode. A
                    // second one for the same computer has nothing to add.
                    Some((_, _, Some(_))) => return Ok(()),
                    None => (
                        self.reader
                            .membership
                            .open_episode(&removal.box_id, applied)
                            .ok_or_else(|| {
                                HandlerError::new(
                                    "hub_membership_stale",
                                    "hub membership view is not loaded",
                                )
                            })?,
                        epoch,
                    ),
                };
            let body = serde_json::to_value(Removed {
                box_id: removal.box_id.clone(),
                removal_id: removal.removal_id.clone(),
                epoch: closing_epoch,
                key_history: self
                    .reader
                    .membership
                    .history(&removal.box_id, closing_episode),
            })
            .expect("serializable removal");
            let request_key = format!("epoch.removed:{entry_id}:{applied}");
            match self
                .log
                .write_epoch_step(
                    &request_key,
                    &digest,
                    &Step {
                        name: "member.removed".into(),
                        key: LOG_KEY.into(),
                        expected: applied,
                        payload: Payload::Record {
                            kind: "member.removed".into(),
                            body,
                            snapshot_id: Some(entry_id.into()),
                        },
                    },
                    deadline,
                )
                .await
            {
                Ok(landed) => {
                    wait_for_applied(
                        &self.log,
                        landed
                            .position
                            .ok_or_else(|| invalid("missing removal position"))?,
                        deadline,
                    )
                    .await?;
                    return Ok(());
                }
                Err(error) if error.code == "head_moved" && Instant::now() < deadline => continue,
                Err(error) => return Err(error),
            }
        }
    }

    async fn put(
        &self,
        request_key: &str,
        key: &str,
        expected: u64,
        body: Value,
        deadline: Instant,
    ) -> Result<u64, HandlerError> {
        let kind = key.split('.').next().expect("key kind");
        let digest = hub_write::params_digest(key, &body)?;
        self.log
            .write_epoch_step(
                request_key,
                &digest,
                &Step {
                    name: kind.into(),
                    key: key.into(),
                    expected,
                    payload: Payload::Record {
                        kind: kind.into(),
                        body,
                        snapshot_id: None,
                    },
                },
                deadline,
            )
            .await?
            .position
            .ok_or_else(|| invalid("missing epoch write revision"))
    }

    async fn rotate(
        &self,
        previous: Option<&Observed>,
        events: &[PendingRemoval],
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let installed = self.reader.health.hub.movement.installed_id();
        self.log.writer_episode(deadline).await?;
        let applied = self.caught_up(deadline).await?;
        let own_box = &self.reader.own_box;
        let state = previous.map(|previous| &previous.epoch);
        let (e, base_e, base_mint_id, base_recipients, mut removed) = match state {
            Some(state) if state.state == State::Pending => (
                state.e,
                state.base_e,
                state.base_mint_id.clone(),
                state.base_recipients.clone(),
                state.removed.clone(),
            ),
            Some(state) => (
                state.e + 1,
                Some(state.e),
                Some(state.mint_id.clone()),
                state.recipients.clone(),
                Vec::new(),
            ),
            None => (1, None, None, BTreeSet::new(), Vec::new()),
        };
        let roster = timeout_at(deadline, self.log.peer_keys().fleet_peers())
            .await
            .map_err(|_| busy())??;
        let mut peers: BTreeMap<_, _> = roster.iter().cloned().collect();
        if peers.len() != roster.len()
            || roster
                .iter()
                .map(|(_, fp)| fp)
                .collect::<BTreeSet<_>>()
                .len()
                != roster.len()
        {
            return Err(invalid("duplicate Callosum fleet identity"));
        }
        let fingerprint = timeout_at(deadline, self.log.peer_keys().own_fingerprint())
            .await
            .map_err(|_| busy())??;
        if !box_id(&fingerprint) {
            return Err(invalid("invalid local Callosum fingerprint"));
        }
        peers.insert(own_box.clone(), fingerprint.clone());
        let counted = peers.clone();
        for (removal, fingerprint) in events {
            peers.retain(|id, peer| {
                *id == *own_box || (id != &removal.box_id && peer != fingerprint)
            });
            if !removed.iter().any(|item| item.box_id == removal.box_id) {
                removed.push(removal.clone());
            }
        }
        // Absence from the roster does not prove a removal: Callosum also omits
        // live computers. Wait instead of expelling one.
        let missing: Vec<String> = base_recipients
            .iter()
            .filter(|id| {
                !peers.contains_key(*id)
                    && !removed.iter().any(|removal| &removal.box_id == *id)
                    && self.reader.membership.removed_at(id, applied).is_none()
            })
            .cloned()
            .collect();
        if !missing.is_empty() {
            tracing::warn!(
                missing = ?missing,
                epoch = e,
                "fleet key rotation is deferred: this computer's peer roster is missing fleet members that were not removed"
            );
            return Err(HandlerError::new(
                MEMBERS_INCOMPLETE,
                format!(
                    "open fleet members missing from local peer roster: {}",
                    missing.join(", ")
                ),
            ));
        }
        // A box's return to the roster does not authorize a wrap while its
        // membership removal is still in effect.
        peers.retain(|id, _| self.reader.membership.removed_at(id, applied).is_none());
        for removal in &removed {
            if !self.reader.membership.removal_applied(
                &removal.box_id,
                e,
                removal.removal_id.as_deref(),
                applied,
            ) {
                peers.remove(&removal.box_id);
            }
        }
        if !peers.contains_key(own_box) {
            return Err(HandlerError::new(
                "member_episode_invalid",
                "removed box cannot supersede a mint",
            ));
        }
        let members: Vec<_> = peers
            .values()
            .map(|fp| format!("fed-computer:{fp}"))
            .collect();
        let excluded: Vec<_> = counted
            .iter()
            .filter(|(id, _)| !peers.contains_key(*id))
            .map(|(_, fp)| format!("fed-computer:{fp}"))
            .collect();
        // Until this point the old mint is still usable, so drop it only once
        // nothing but the vault can refuse the new one.
        let superseded = previous
            .filter(|old| old.epoch.state == State::Pending && old.epoch.minter == *own_box);
        if let Some(old) = superseded {
            self.discard(&old.epoch.mint(), deadline).await?;
        }
        let vault = self.reader.control();
        let result = timeout_at(deadline, async {
            match vault.mint(&members, &excluded).await {
                Err(error) if !excluded.is_empty() && error.code == "invalid_params" => {
                    vault.mint(&members, &[]).await
                }
                result => result,
            }
        })
        .await
        .map_err(|_| busy())?;
        let minted = match result {
            Ok(minted) => minted,
            Err(error)
                if error.code == "fleet_members_mismatch"
                    && !excluded.is_empty()
                    && state.is_some_and(|state| state.state == State::Pending) =>
            {
                self.append_missing(previous.expect("pending epoch"), deadline)
                    .await?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let mint = minted.mint();
        let pending = Epoch {
            e,
            state: State::Pending,
            minter: own_box.clone(),
            mint_id: mint.mint_id.clone(),
            base_e,
            base_mint_id,
            base_recipients,
            recipients: peers.keys().cloned().collect(),
            removed,
        };
        let by_member: BTreeMap<_, _> = peers
            .iter()
            .filter(|(id, _)| *id != own_box)
            .map(|(id, fp)| (format!("fed-computer:{fp}"), id))
            .collect();
        let produced: BTreeSet<_> = minted.wraps.iter().map(|wrap| &wrap.member_id).collect();
        if mint.epoch != e
            || produced.len() != minted.wraps.len()
            || !by_member.keys().eq(produced)
            || pending.validate().is_err()
        {
            timeout_at(deadline, self.reader.control().discard(&mint))
                .await
                .map_err(|_| busy())??;
            return Err(invalid("vault minted an unexpected epoch or recipients"));
        }
        let expected = previous.map_or(0, |old| old.revision);
        if let (Some(installed), Some(base)) = (installed, pending.base_e) {
            let mint_id = mint.mint_id.clone();
            self.reader
                .sql
                .run(deadline, "note_hub_seed_mint", move |store| {
                    Ok(store.note_hub_seed_mint(&installed, base, &mint_id)?)
                })
                .await?;
        }
        let revision = match self
            .put(
                &format!("epoch.pending:{}", mint.mint_id),
                KEY,
                expected,
                json!(pending),
                deadline,
            )
            .await
        {
            Ok(revision) => revision,
            Err(error) => return self.settle_lost_mint(&mint, error, deadline).await,
        };
        self.reader
            .record_own_mint(
                HubOwnMint {
                    epoch: e,
                    mint_id: mint.mint_id.clone(),
                    committed: false,
                    revision,
                },
                deadline,
            )
            .await?;
        // When superseding epoch >= 2, `base_mint_id` is already committed so
        // hub delete policy allows cleaning abandoned wraps before committing
        // the replacement. During initial epoch-1 bootstrap no mint is
        // committed yet, so defer deleting the abandoned wraps until the new
        // epoch-1 mint commits.
        if let Some(old) = superseded.filter(|old| old.epoch.base_mint_id.is_some()) {
            self.reader.read(deadline).await?;
            self.delete_wraps(&old.epoch.mint(), deadline).await?;
        }
        for wrapped in minted.wraps {
            let id = by_member[&wrapped.member_id];
            let key = wrap_key(e, &mint.mint_id, id);
            self.put(
                &key,
                &key,
                0,
                json!({"v":1,"epoch":e,"mint_id":mint.mint_id,"to":id,"wrap":wrapped.wrap}),
                deadline,
            )
            .await?;
        }
        let committed = Epoch {
            state: State::Committed,
            ..pending
        };
        match self
            .put(
                &format!("epoch.commit:{}", mint.mint_id),
                KEY,
                revision,
                json!(committed),
                deadline,
            )
            .await
        {
            Ok(revision) => {
                let observed = Observed {
                    revision,
                    epoch: committed,
                };
                self.reader.ensure(&observed, deadline).await?;
                if let Some(old) = superseded.filter(|old| old.epoch.base_mint_id.is_none()) {
                    self.reader.read(deadline).await?;
                    self.delete_wraps(&old.epoch.mint(), deadline).await?;
                }
                self.append_missing(&observed, deadline).await
            }
            Err(error) => self.settle_lost_mint(&mint, error, deadline).await,
        }
    }

    async fn settle_lost_mint(
        &self,
        mint: &PendingMint,
        error: HandlerError,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let current = self.reader.read(deadline).await?;
        if let Some(current) = current {
            if current.epoch.mint_id == mint.mint_id {
                if current.epoch.state == State::Committed {
                    self.reader.ensure(&current, deadline).await?;
                    return self.append_missing(&current, deadline).await;
                }
            } else if current.epoch.e >= mint.epoch {
                self.reconcile(Some(&current), deadline).await?;
                if current.epoch.state == State::Committed {
                    self.reader.ensure(&current, deadline).await?;
                    if let Some(attempt) = self
                        .reader
                        .sql
                        .attempt(&format!("epoch.pending:{}", mint.mint_id), deadline)
                        .await?
                    {
                        let own = UnverifiedRecord::parse(KEY, &attempt.write.value)?;
                        let own: Epoch = serde_json::from_value(
                            own.unsealed()
                                .ok_or_else(|| invalid("missing mint attempt body"))?
                                .clone(),
                        )
                        .map_err(|_| invalid("invalid mint attempt body"))?;
                        if own
                            .removed
                            .iter()
                            .all(|removal| current.epoch.removed.contains(removal))
                        {
                            // The winning minter may have stopped before it
                            // appended the removals.
                            return self.append_missing(&current, deadline).await;
                        }
                    }
                }
            }
        }
        Err(error)
    }

    async fn discard(&self, mint: &PendingMint, deadline: Instant) -> Result<(), HandlerError> {
        timeout_at(deadline, self.reader.control().discard(mint))
            .await
            .map_err(|_| busy())??;
        Ok(())
    }

    async fn delete_wraps(
        &self,
        mint: &PendingMint,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let Some(attempt) = self
            .reader
            .sql
            .attempt(&format!("epoch.pending:{}", mint.mint_id), deadline)
            .await?
        else {
            return Ok(());
        };
        let signed = UnverifiedRecord::parse(KEY, &attempt.write.value)?;
        let Some(body) = signed.unsealed() else {
            return Err(invalid("missing abandoned mint body"));
        };
        let epoch: Epoch = serde_json::from_value(body.clone())
            .map_err(|_| invalid("invalid abandoned mint body"))?;
        if epoch.minter != self.reader.own_box
            || epoch.e != mint.epoch
            || epoch.mint_id != mint.mint_id
        {
            return Err(invalid("abandoned mint does not belong to this box"));
        }
        for id in epoch
            .recipients
            .iter()
            .filter(|id| *id != &self.reader.own_box)
        {
            let key = wrap_key(epoch.e, &epoch.mint_id, id);
            let Some(entry) = self.reader.transport.kv_fence_entry(&key, deadline).await? else {
                continue;
            };
            if entry.value.is_none() {
                continue;
            }
            let request = format!("delete.{key}");
            let digest = hub_write::params_digest(&request, &json!(entry.revision))?;
            self.log
                .write_epoch_step(
                    &request,
                    &digest,
                    &Step {
                        name: "epoch.wrap_delete".into(),
                        key,
                        expected: entry.revision,
                        payload: Payload::Delete,
                    },
                    deadline,
                )
                .await?;
        }
        Ok(())
    }

    async fn reconcile(
        &self,
        current: Option<&Observed>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let status = self.reader.status(deadline).await?;
        let saved = self
            .reader
            .sql
            .run(deadline, "hub_own_mint", |store| Ok(store.hub_own_mint()?))
            .await?;
        let pending = status.pending.as_ref().cloned().or_else(|| {
            saved
                .as_ref()
                .filter(|saved| !saved.committed)
                .map(|saved| PendingMint {
                    epoch: saved.epoch,
                    mint_id: saved.mint_id.clone(),
                })
        });
        let Some(mint) = pending else {
            return Ok(());
        };
        if let Some(current) = current {
            let epoch = &current.epoch;
            if epoch.mint_id == mint.mint_id && epoch.e == mint.epoch {
                return if epoch.state == State::Committed {
                    self.reader.ensure(current, deadline).await
                } else {
                    Ok(())
                };
            }
            if epoch.base_e == Some(mint.epoch)
                && epoch.base_mint_id.as_deref() == Some(&mint.mint_id)
            {
                // The next mint read this one committed before the local vault
                // finished. Retain that key before importing a newer epoch.
                timeout_at(deadline, self.reader.control().commit(&mint))
                    .await
                    .map_err(|_| busy())??;
                let _ = self.reader.status(deadline).await;
                self.reader
                    .sql
                    .run(deadline, "record_hub_held_epochs", move |store| {
                        store.record_hub_held_epochs(
                            HubEpochSource::Mint(&mint.mint_id),
                            &[mint.epoch],
                        )?;
                        Ok(store.clear_hub_own_mint(mint.epoch, &mint.mint_id)?)
                    })
                    .await?;
                return Ok(());
            }
        }
        let request_key = format!("epoch.pending:{}", mint.mint_id);
        if let Some(attempt) = self.reader.sql.attempt(&request_key, deadline).await? {
            if attempt.outcome.is_none()
                && attempt.write.expected == current.map_or(0, |entry| entry.revision)
            {
                // Settle the unacknowledged pending write before discarding its
                // key. If it lands, the live watch will recover the missing wraps.
                let saved = UnverifiedRecord::parse(KEY, &attempt.write.value)?;
                let body = saved
                    .unsealed()
                    .ok_or_else(|| invalid("missing pending mint body"))?;
                self.put(
                    &request_key,
                    KEY,
                    attempt.write.expected,
                    body.clone(),
                    deadline,
                )
                .await?;
                return Ok(());
            }
        }
        self.discard(&mint, deadline).await?;
        self.delete_wraps(&mint, deadline).await?;
        self.reader
            .sql
            .run(deadline, "clear_hub_own_mint", move |store| {
                Ok(store.clear_hub_own_mint(mint.epoch, &mint.mint_id)?)
            })
            .await?;
        Ok(())
    }

    async fn observe(&self, deadline: Instant) -> Result<Option<Observed>, HandlerError> {
        let _guard = timeout_at(deadline, self.changing.lock())
            .await
            .map_err(|_| busy())?;
        let current = self.reader.read(deadline).await?;
        self.reconcile(current.as_ref(), deadline).await?;
        if let Some(current) = current
            .as_ref()
            .filter(|current| current.epoch.state == State::Committed)
        {
            // A new/re-paired box may need the join flow rather than a wrap for
            // this mint. Its absence does not stop observation of the epoch.
            if current.epoch.recipients.contains(&self.reader.own_box)
                && (current.epoch.minter == self.reader.own_box
                    || self.reader.has_epoch(1, deadline).await?)
            {
                if let Err(error) = self.reader.ensure(current, deadline).await {
                    if error.code != "epoch_key_unavailable" {
                        return Err(error);
                    }
                }
            }
            if current.epoch.minter == self.reader.own_box
                && self.log.writer_episode(deadline).await.is_ok()
            {
                self.append_missing(current, deadline).await?;
            }
        }
        Ok(current)
    }

    pub(super) async fn recover(
        &self,
        revision: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let _guard = timeout_at(deadline, self.changing.lock())
            .await
            .map_err(|_| busy())?;
        let Some(current) = self
            .reader
            .read(deadline)
            .await?
            .filter(|current| current.revision == revision)
        else {
            return Ok(());
        };
        self.log.writer_episode(deadline).await?;
        self.reconcile(Some(&current), deadline).await?;
        match current.epoch.state {
            State::Pending => self.rotate(Some(&current), &[], deadline).await,
            State::Committed => self.append_missing(&current, deadline).await,
        }
    }

    /// `removal_wake` retries a device removal that is waiting for the roster.
    pub(super) async fn watch(&self, feed: Feed<KvDelivery>, removal_wake: Arc<Notify>) {
        self.watch_for(
            feed,
            RECOVERY,
            &removal_wake,
            #[cfg(test)]
            None,
        )
        .await;
    }

    pub(super) async fn watch_for(
        &self,
        mut feed: Feed<KvDelivery>,
        recovery_delay: Duration,
        removal_wake: &Notify,
        #[cfg(test)] mut startup_settled: Option<tokio::sync::oneshot::Sender<()>>,
    ) {
        let mut live = false;
        let mut observed = None;
        let mut retry_on_membership = false;
        let mut awaiting_writer_key = false;
        let mut anchors = self.reader.membership.changes();
        let mut joins = JoinQueue::default();
        let mut hub_installs = self.reader.health.hub.movement.installs();
        loop {
            if !self.reader.sql.available() {
                return;
            }
            let timer = observed.as_ref().and_then(Observation::deadline);
            let join = joins.next();
            let join_deadline = join.as_ref().map(|(_, job)| job.at);
            #[cfg(test)]
            let startup_idle =
                startup_settled.is_some() && live && join_deadline.is_none() && timer.is_none();
            let changed = tokio::select! {
                biased;
                event = feed.next_event() => match event {
                    event @ (FeedEvent::BucketReset | FeedEvent::Disconnected) => {
                        if matches!(event, FeedEvent::BucketReset) {
                            self.reader.health.hub.wait_for_new_bucket().await;
                            feed.replay();
                        }
                        live = false;
                        observed = None;
                        retry_on_membership = false;
                        awaiting_writer_key = false;
                        joins = JoinQueue::default();
                        false
                    }
                    FeedEvent::Connected => false,
                    FeedEvent::Item(KvDelivery::CaughtUp) => {
                        live = true;
                        observed = None;
                        joins.wake(None);
                        let installs = self.reader.health.hub.movement.installs();
                        if installs != hub_installs {
                            hub_installs = installs;
                            if let Err(error) = self.joins(Instant::now() + BUDGET).await {
                                tracing::debug!(code = error.code, "fleet joins will retry on the new hub");
                            }
                        }
                        true
                    }
                    FeedEvent::Item(KvDelivery::Entry(entry)) => {
                        if entry.key == KEY {
                            joins.wake_all();
                        } else if let Some(peer) = entry.key.strip_prefix("wrapreq.").filter(|id| box_id(id)) {
                            if peer == self.reader.own_box {
                                joins.wake(None);
                            } else if entry.operation == async_nats::jetstream::kv::Operation::Put {
                                if joins.requests.insert(peer.to_owned(), entry.revision) != Some(entry.revision) {
                                    let key = Some(peer.to_owned());
                                    joins.pending.remove(&key);
                                    joins.wake(key);
                                }
                            } else {
                                joins.requests.remove(peer);
                                joins.pending.remove(&Some(peer.to_owned()));
                            }
                        } else if entry.key.strip_prefix("wrapjoin.").and_then(|key| key.split('.').next()) == Some(&self.reader.own_box) {
                            joins.wake(None);
                        }
                        entry.key == KEY || entry.key.ends_with(&format!(".{}", self.reader.own_box)) && entry.key.starts_with("wrap.")
                    }
                },
                _ = self.reader.membership_changed.notified(), if live => {
                    removal_wake.notify_one();
                    joins.wake_all();
                    if retry_on_membership {
                        retry_on_membership = false;
                        if let Some(watch) = observed.as_mut() { watch.retry(Instant::now()); }
                    }
                    awaiting_writer_key
                },
                Ok(()) = anchors.changed(), if live => awaiting_writer_key,
                _ = async { tokio::time::sleep_until(timer.expect("armed timer")).await }, if live && timer.is_some() => {
                    let watch = observed.as_mut().expect("armed observation");
                    watch.recovered = true;
                    if let Err(error) = self.recover(watch.revision, Instant::now() + BUDGET).await {
                        tracing::debug!(code = error.code, "fleet epoch recovery deferred");
                        let mismatch = error.code == "fleet_members_mismatch";
                        retry_on_membership |= mismatch || error.code == MEMBERS_INCOMPLETE;
                        // Callosum can answer with an empty roster after a failed
                        // read and send no update once it recovers, so a missing
                        // member also needs the timer.
                        if !mismatch { watch.retry(Instant::now() + Duration::from_secs(5)); }
                    }
                    false
                },
                _ = self.reader.ready.notified(), if live => {
                    joins.wake_all();
                    observed.is_none()
                },
                _ = async {
                    #[cfg(test)]
                    if startup_idle {
                        // The biased select has checked for ready feed and membership updates.
                        // No work or retry is outstanding; report idle without waking the loop.
                        let _ = startup_settled.take().expect("startup observer").send(());
                        return std::future::pending().await;
                    }
                    tokio::time::sleep_until(join_deadline.expect("scheduled join")).await
                }, if {
                    let scheduled = live && join_deadline.is_some();
                    #[cfg(test)]
                    let scheduled = scheduled || startup_idle;
                    scheduled
                } => {
                    let (peer, job) = join.expect("scheduled join");
                    joins.pending.remove(&peer);
                    let work = async {
                        let deadline = Instant::now() + BUDGET;
                        self.join_work(peer.as_deref(), deadline).await?;
                        if peer.is_none() {
                            self.retry_reseed_removals(deadline).await?;
                        }
                        Ok::<_, HandlerError>(())
                    };
                    if let Err(error) = work.await {
                        tracing::warn!(code = error.code, message = error.message, box_id = peer.as_deref().unwrap_or(&self.reader.own_box), "fleet join reconciliation deferred");
                        if !matches!(error.code.as_str(), "record_invalid" | "signature_invalid" | "member_episode_invalid") {
                            joins.pending.insert(peer, JoinJob {
                                at: Instant::now() + job.backoff,
                                backoff: (job.backoff * 2).min(Duration::from_secs(300)),
                            });
                        }
                    }
                    false
                },
            };
            if live && changed {
                awaiting_writer_key = false;
                let deadline = Instant::now() + BUDGET;
                match self.observe(deadline).await {
                    Ok(Some(current)) => {
                        if observed
                            .as_ref()
                            .is_none_or(|watch| watch.revision != current.revision)
                        {
                            let applied = if current.epoch.state != State::Pending
                                && !current.epoch.removed.is_empty()
                            {
                                self.log.applied_sequence(deadline).await.ok()
                            } else {
                                None
                            };
                            let needs_recovery = current.epoch.state == State::Pending
                                || current.epoch.removed.iter().any(|removal| {
                                    applied.is_some_and(|applied| {
                                        !self.reader.membership.removal_applied(
                                            &removal.box_id,
                                            current.epoch.e,
                                            removal.removal_id.as_deref(),
                                            applied,
                                        )
                                    })
                                });
                            observed = Some(Observation::new(
                                current.revision,
                                Instant::now(),
                                needs_recovery.then_some(recovery_delay),
                            ));
                            retry_on_membership = false;
                        }
                    }
                    Ok(None) => observed = None,
                    Err(error) => {
                        awaiting_writer_key = error.code == "writer_unknown";
                        tracing::debug!(code = error.code, "fleet epoch observation deferred")
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
struct JoinJob {
    at: Instant,
    backoff: Duration,
}

#[derive(Default)]
struct JoinQueue {
    requests: BTreeMap<String, u64>,
    // None is this computer's import/request job; each other box retries on its own schedule.
    pending: BTreeMap<Option<String>, JoinJob>,
}

impl JoinQueue {
    fn next(&self) -> Option<(Option<String>, JoinJob)> {
        self.pending
            .iter()
            .min_by_key(|(_, job)| job.at)
            .map(|(key, job)| (key.clone(), *job))
    }

    fn wake(&mut self, peer: Option<String>) {
        self.pending.entry(peer).or_insert_with(|| JoinJob {
            at: Instant::now(),
            backoff: Duration::from_secs(1),
        });
    }

    fn wake_all(&mut self) {
        self.wake(None);
        for peer in self.requests.keys().cloned().collect::<Vec<_>>() {
            self.wake(Some(peer));
        }
    }
}

struct Observation {
    revision: u64,
    due: Option<Instant>,
    recovered: bool,
}

impl Observation {
    fn new(revision: u64, now: Instant, recovery: Option<Duration>) -> Self {
        Self {
            revision,
            due: recovery.map(|delay| now + delay),
            recovered: false,
        }
    }

    fn deadline(&self) -> Option<Instant> {
        if self.recovered {
            None
        } else {
            self.due
        }
    }

    fn retry(&mut self, at: Instant) {
        self.due = Some(at);
        self.recovered = false;
    }
}

fn mint_id(value: &str) -> bool {
    value.len() == 22
        && URL_SAFE_NO_PAD
            .decode(value)
            .is_ok_and(|bytes| bytes.len() == 16)
}

fn invalid(message: &str) -> HandlerError {
    HandlerError::new("record_invalid", message)
}

fn rotation_pending() -> HandlerError {
    HandlerError::new(
        "epoch_rotation_pending",
        "removal will be retried after the pending mint",
    )
}

fn unavailable() -> HandlerError {
    HandlerError::new(
        "epoch_key_unavailable",
        "writer does not hold the committed fleet epoch",
    )
}

fn busy() -> HandlerError {
    HandlerError::new("hub_unavailable", "fleet epoch operation timed out")
}

fn wrap_key(e: u64, mint: &str, box_id: &str) -> String {
    format!("wrap.{e}.{mint}.{box_id}")
}

#[derive(Clone)]
struct Observed {
    revision: u64,
    epoch: Epoch,
}

/// All paths that read the epoch register share the same accepted predecessor.
/// The writer uses a direct read even when the watch has already seen the value.
pub(super) struct EpochReader<T> {
    pub transport: Arc<T>,
    pub membership: Arc<Membership<T>>,
    pub sql: hub_write::HubSql,
    pub vault: Arc<dyn EpochVault>,
    pub own_box: String,
    pub base: i64,
    reading: Mutex<()>,
    reading_status: Mutex<()>,
    importing: Mutex<()>,
    health: Arc<HealthGauges>,
    pub ready: Notify,
    pub membership_changed: Notify,
}

impl<T: Transport> EpochReader<T> {
    pub(super) fn new(
        transport: Arc<T>,
        membership: Arc<Membership<T>>,
        sql: hub_write::HubSql,
        vault: Arc<dyn EpochVault>,
        own_box: String,
        base: i64,
        health: Arc<HealthGauges>,
    ) -> Self {
        Self {
            transport,
            membership,
            sql,
            vault,
            own_box,
            base,
            reading: Mutex::new(()),
            reading_status: Mutex::new(()),
            importing: Mutex::new(()),
            health,
            ready: Notify::new(),
            membership_changed: Notify::new(),
        }
    }

    fn control(&self) -> &dyn EpochControl {
        self.vault
            .control()
            .expect("epoch lifecycle requires a vault controller")
    }

    async fn status(&self, deadline: Instant) -> Result<EpochStatus, HandlerError> {
        let _guard = timeout_at(deadline, self.reading_status.lock())
            .await
            .map_err(|_| busy())?;
        let result = match timeout_at(deadline, self.control().status()).await {
            Ok(result) => result,
            Err(_) => Err(busy()),
        };
        self.health.fleet_epoch.set_highest_held(
            result
                .as_ref()
                .ok()
                .and_then(|status| status.held.iter().copied().max()),
        );
        result
    }

    async fn applied(&self, deadline: Instant) -> Result<u64, HandlerError> {
        crate::hub_identity_log::applied_sequence(&self.sql, self.base, deadline).await
    }

    async fn has_epoch(&self, epoch: u64, deadline: Instant) -> Result<bool, HandlerError> {
        self.sql
            .run(deadline, "hub_has_epoch", move |store| {
                Ok(store.hub_has_epoch(epoch)?)
            })
            .await
    }

    async fn holds_epoch(
        &self,
        epoch: u64,
        mint: &str,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let mint = mint.to_owned();
        self.sql
            .run(deadline, "hub_holds_epoch", move |store| {
                Ok(store.hub_holds_epoch(epoch, &mint)?)
            })
            .await
    }

    async fn record_own_mint(
        &self,
        mint: HubOwnMint,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.sql
            .run(deadline, "record_hub_own_mint", move |store| {
                Ok(store.record_hub_own_mint(&mint)?)
            })
            .await
    }

    async fn read(&self, deadline: Instant) -> Result<Option<Observed>, HandlerError> {
        self.health.hub.require_bucket()?;
        let _guard = timeout_at(deadline, self.reading.lock())
            .await
            .map_err(|_| busy())?;
        self.health.hub.require_bucket()?;
        let observed = self.read_record(None, deadline).await;
        match &observed {
            Ok(entry) => self.health.fleet_epoch.set_current(
                entry
                    .as_ref()
                    .and_then(|entry| entry.epoch.committed_key().map(|(e, _)| e)),
            ),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "record_invalid"
                        | "signature_invalid"
                        | "member_episode_invalid"
                        | "writer_unknown"
                ) =>
            {
                self.health.fleet_epoch.set_current(None);
            }
            Err(_) => {}
        }
        observed
    }

    pub(super) async fn pause_reads_for_install(
        &self,
        deadline: Instant,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, HandlerError> {
        timeout_at(deadline, self.reading.lock())
            .await
            .map_err(|_| busy())
    }

    pub(super) async fn join_committed_epoch(
        &self,
        head: u64,
        deadline: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        Ok(self
            .read_record(Some(head), deadline)
            .await?
            .filter(|current| current.epoch.state == State::Committed)
            .map(|current| current.epoch.e))
    }

    async fn read_record(
        &self,
        discovered: Option<u64>,
        deadline: Instant,
    ) -> Result<Option<Observed>, HandlerError> {
        let previous = self.sql.cached(KEY, deadline).await?;
        let Some(entry) = self.transport.kv_fence_entry(KEY, deadline).await? else {
            return if previous.is_none() {
                Ok(None)
            } else {
                Err(invalid("epoch register disappeared"))
            };
        };
        if let Some(old) = &previous {
            if entry.revision < old.revision {
                return Err(invalid("epoch register revision went backwards"));
            }
            if entry.revision == old.revision {
                if old.integrity_failed {
                    return Err(invalid("epoch register failed integrity checks"));
                }
                if old.accepted_revision == Some(entry.revision) {
                    if old.value != entry.value {
                        return Err(invalid("epoch register failed integrity checks"));
                    }
                    let epoch = serde_json::from_value(
                        old.body
                            .clone()
                            .ok_or_else(|| invalid("missing epoch body"))?,
                    )
                    .map_err(|_| invalid("invalid stored epoch"))?;
                    return Ok(Some(Observed {
                        revision: entry.revision,
                        epoch,
                    }));
                }
            }
        }
        let decoded = async {
            let bytes = entry
                .value
                .as_ref()
                .ok_or_else(|| invalid("epoch cannot be deleted"))?;
            let old = previous
                .and_then(|row| row.body)
                .map(serde_json::from_value::<Epoch>)
                .transpose()
                .map_err(|_| invalid("invalid stored epoch"))?;
            let sight = if old.is_some() {
                Sight::ReplacesCached
            } else {
                Sight::FirstOrAfterGap
            };
            let (record, _) = self
                .membership
                .verify_kv(
                    UnverifiedRecord::parse(KEY, bytes)?,
                    match discovered {
                        Some(head) => head,
                        None => self.applied(deadline).await?,
                    },
                    sight,
                    deadline,
                )
                .await?;
            let body = record
                .unsealed()
                .ok_or_else(|| invalid("epoch must be unsealed"))?;
            let epoch: Epoch =
                serde_json::from_value(body.clone()).map_err(|_| invalid("invalid epoch body"))?;
            epoch.validate()?;
            let join = old.as_ref().is_some_and(|old| {
                old.e == epoch.e
                    && old.mint_id == epoch.mint_id
                    && old.state == State::Committed
                    && epoch.state == State::Committed
            });
            if !join && epoch.state == State::Pending && record.header().writer != epoch.minter {
                return Err(invalid("invalid epoch transition"));
            }
            let reseed = if let Some(old) = old.as_ref().filter(|old| !old.accepts(&epoch)) {
                Some(
                    self.reseed_race(old, &epoch, deadline)
                        .await?
                        .ok_or_else(|| invalid("invalid epoch transition"))?,
                )
            } else {
                None
            };
            let bytes = bytes.clone();
            let body = body.clone();
            let revision = entry.revision;
            let queued = self
                .sql
                .run(deadline, "record_hub_kv", move |store| {
                    if let Some(race) = reseed {
                        if store.record_hub_epoch_after_reseed(
                            revision,
                            &bytes,
                            &body,
                            crate::unix_millis(),
                            &race,
                        )? {
                            return Ok(true);
                        }
                        return Err(invalid("epoch reseed marker changed"));
                    }
                    store.record_hub_kv(
                        KEY,
                        revision,
                        Some((&bytes, Some(&body))),
                        crate::unix_millis(),
                    )?;
                    Ok(false)
                })
                .await?;
            if queued {
                self.ready.notify_one();
            }
            Ok(Some(Observed {
                revision: entry.revision,
                epoch,
            }))
        }
        .await;
        if let Err(error) = &decoded {
            let revision = entry.revision;
            match error.code.as_str() {
                "writer_unknown" => {
                    self.sql
                        .run(deadline, "hold_hub_kv", move |store| {
                            Ok(store.hold_hub_kv(KEY, revision)?)
                        })
                        .await?
                }
                "record_invalid" | "signature_invalid" | "member_episode_invalid" => {
                    self.sql
                        .run(deadline, "record_hub_kv", move |store| {
                            Ok(store.record_hub_kv(KEY, revision, None, crate::unix_millis())?)
                        })
                        .await?;
                }
                _ => {}
            }
        }
        decoded
    }

    async fn reseed_race(
        &self,
        old: &Epoch,
        winner: &Epoch,
        deadline: Instant,
    ) -> Result<Option<entorhinal_core::hub_move::HubEpochReseedRace>, HandlerError> {
        let Some(base) = old.base_e else {
            return Ok(None);
        };
        // Only our pending mint started from the just-installed hub's saved
        // base can lose to a different committed mint at the same epoch.
        // Requeue unabsorbed removals in the transaction accepting the winner
        // so neither a failed retry nor a restart can lose an exclusion.
        if old.state != State::Pending
            || old.minter != self.own_box
            || winner.state != State::Committed
            || old.e != winner.e
            || old.mint_id == winner.mint_id
            || old.base_e != winner.base_e
            || old.base_mint_id != winner.base_mint_id
            || old.base_recipients != winner.base_recipients
        {
            return Ok(None);
        }
        let mint_id = old.mint_id.clone();
        let check = mint_id.clone();
        if !self
            .sql
            .run(deadline, "matches_hub_seed_mint", move |store| {
                Ok(store.matches_hub_seed_mint(base, &check)?)
            })
            .await?
        {
            return Ok(None);
        }
        Ok(Some(entorhinal_core::hub_move::HubEpochReseedRace {
            base,
            mint_id,
            removals: old
                .removed
                .iter()
                .filter(|removed| !winner.removed.contains(removed))
                .map(|removed| json!(removed))
                .collect(),
        }))
    }

    pub(super) async fn fence(&self, deadline: Instant) -> Result<u64, HandlerError> {
        let observed = self.read(deadline).await?.ok_or_else(unavailable)?;
        let (e, mint) = observed.epoch.committed_key().ok_or_else(unavailable)?;
        if !self.holds_epoch(e, mint, deadline).await? {
            // A pending value has no new committed key to import. The named
            // base is usable only with previously recorded provenance.
            if observed.epoch.state != State::Committed {
                return Err(unavailable());
            }
            self.ensure(&observed, deadline).await?;
        }
        self.holds_epoch(e, mint, deadline)
            .await?
            .then_some(e)
            .ok_or_else(unavailable)
    }

    pub(super) async fn require_for_open(
        &self,
        epoch: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        if !self.has_epoch(epoch, deadline).await? {
            // A box without its first epoch needs a join wrap, not just the
            // latest mint's key.
            if !self.has_epoch(1, deadline).await? {
                return Err(unavailable());
            }
            self.fence(deadline).await?;
            if !self.has_epoch(epoch, deadline).await? {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    pub(super) async fn admission_wrap_imported(
        &self,
        request_id: &str,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        if self
            .sql
            .attempt(&format!("join.request:{request_id}"), deadline)
            .await?
            .is_none()
        {
            // A wiped box can restore keys with a new request in the same episode.
            return Ok(true);
        }
        let key = format!("wrapjoin.{}.{request_id}", self.own_box);
        Ok(self
            .sql
            .cached(&key, deadline)
            .await?
            .is_some_and(|row| row.body.is_some()))
    }

    async fn ensure(&self, observed: &Observed, deadline: Instant) -> Result<(), HandlerError> {
        let epoch = &observed.epoch;
        if epoch.state != State::Committed {
            return Err(unavailable());
        }
        let _guard = timeout_at(deadline, self.importing.lock())
            .await
            .map_err(|_| busy())?;
        if self.holds_epoch(epoch.e, &epoch.mint_id, deadline).await? {
            return Ok(());
        }
        if epoch.minter == self.own_box {
            timeout_at(deadline, self.control().commit(&epoch.mint()))
                .await
                .map_err(|_| busy())??;
            let _ = self.status(deadline).await;
            self.record_own_mint(
                HubOwnMint {
                    epoch: epoch.e,
                    mint_id: epoch.mint_id.clone(),
                    committed: true,
                    revision: observed.revision,
                },
                deadline,
            )
            .await?;
        } else {
            let key = wrap_key(epoch.e, &epoch.mint_id, &self.own_box);
            let entry = self
                .transport
                .kv_entry(&key, deadline)
                .await?
                .and_then(|entry| entry.value)
                .ok_or_else(unavailable)?;
            let (record, _) = self
                .membership
                .verify_kv(
                    UnverifiedRecord::parse(&key, &entry)?,
                    self.applied(deadline).await?,
                    Sight::FirstOrAfterGap,
                    deadline,
                )
                .await?;
            let body = record
                .unsealed()
                .ok_or_else(|| invalid("wrap must be unsealed"))?;
            if record.header().writer != epoch.minter
                || body["v"] != 1
                || body["epoch"] != epoch.e
                || body["mint_id"] != epoch.mint_id
                || body["to"] != self.own_box
            {
                return Err(invalid("wrap does not match the committed mint"));
            }
            let wrap = body
                .get("wrap")
                .ok_or_else(|| invalid("missing epoch wrap"))?;
            let imported = timeout_at(deadline, self.control().import(wrap))
                .await
                .map_err(|_| busy())??;
            let _ = self.status(deadline).await;
            if imported.epochs.as_slice() != [epoch.e]
                && !(imported.already_held && imported.epochs.is_empty())
            {
                return Err(invalid("vault imported a different fleet epoch"));
            }
        }
        let e = epoch.e;
        let mint_id = epoch.mint_id.clone();
        self.sql
            .run(deadline, "record_hub_held_epochs", move |store| {
                Ok(store.record_hub_held_epochs(HubEpochSource::Mint(&mint_id), &[e])?)
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "0123456789abcdef0123456789abcdef";
    const B: &str = "fedcba9876543210fedcba9876543210";
    const C: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    struct EpochOnly(Vec<u8>);

    impl Transport for EpochOnly {
        async fn log_entry(&self, _: u64, _: Instant) -> Result<Option<Vec<u8>>, HandlerError> {
            Ok(None)
        }
        async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
            Ok(0)
        }
        async fn kv_entry(
            &self,
            _: &str,
            _: Instant,
        ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
            unreachable!("the epoch register must be read from the leader")
        }
        async fn kv_fence_entry(
            &self,
            key: &str,
            _: Instant,
        ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
            Ok((key == KEY).then(|| hub_write::KvEntry {
                revision: 5,
                value: Some(self.0.clone()),
            }))
        }
        async fn send(
            &self,
            _: &entorhinal_core::hub_store::HubAttemptWrite,
            _: &str,
            _: Instant,
        ) -> Result<Option<u64>, HandlerError> {
            unreachable!()
        }
    }

    #[derive(Default)]
    struct LiveRoster(std::sync::Mutex<Vec<crate::hub_membership::PeerAnchor>>);

    #[async_trait::async_trait]
    impl crate::hub_membership::PeerKeysRead for LiveRoster {
        async fn peer_keys_read(
            &self,
        ) -> Result<Vec<crate::hub_membership::PeerAnchor>, HandlerError> {
            Ok(self.0.lock().unwrap().clone())
        }
        async fn own_fingerprint(&self) -> Result<String, HandlerError> {
            Ok("self-fingerprint".into())
        }
    }

    async fn read_epoch_after_anchor_arrives(
        bad_signature: bool,
    ) -> (HandlerError, Result<Option<Observed>, HandlerError>) {
        use crate::hub_write::tests::TestKeys;
        use cortexkit_claustrum_client::ClaustrumCredentialResolver;

        let (path, descriptor) = crate::tests::scratch_descriptor("epoch-anchor-arrives");
        let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
        store.apply_entry("agent.cutover", "{}", "test", None, |tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=0,last_seen_head=0", [])?;
            Ok(())
        }).unwrap();
        let own = Arc::new(TestKeys::new());
        let minter = Arc::new(TestKeys::with_seed(51));
        let minter_signer = ClaustrumCredentialResolver::with_target(minter.clone(), 0);
        let epoch = Epoch {
            e: 1,
            state: State::Committed,
            minter: C.into(),
            mint_id: URL_SAFE_NO_PAD.encode([5; 16]),
            base_e: None,
            base_mint_id: None,
            base_recipients: BTreeSet::new(),
            recipients: [C].map(str::to_owned).into(),
            removed: vec![],
        };
        let mut bytes = crate::fleet_record::prepare(
            &minter_signer,
            own.as_ref(),
            &crate::fleet_record::Header {
                kind: KEY.into(),
                key: KEY.into(),
                writer: C.into(),
                writer_ep: 0,
                entry_id: "00000000000000000000000000000051".into(),
            },
            &json!(epoch),
        )
        .await
        .unwrap()
        .into_bytes();
        let roster = Arc::new(LiveRoster::default());
        if bad_signature {
            let mut envelope: Value = serde_json::from_slice(&bytes).unwrap();
            envelope["sig"] = json!("00".repeat(64));
            bytes = entorhinal_catalog::jcs::to_string(&envelope)
                .unwrap()
                .into_bytes();
            roster
                .0
                .lock()
                .unwrap()
                .push(crate::hub_membership::tests::anchor(C, &minter));
        }
        let transport = Arc::new(EpochOnly(bytes));
        let slot = Arc::new(std::sync::Mutex::new(Some(store)));
        let sql = hub_write::HubSql::new(&slot, Arc::default());
        let membership = Arc::new(Membership::new(
            transport.clone(),
            sql.clone(),
            crate::hub_membership::AnchorSource {
                own_box: A.into(),
                peers: roster.clone(),
                signer: Arc::new(ClaustrumCredentialResolver::with_target(own.clone(), 0)),
            },
        ));
        let deadline = Instant::now() + BUDGET;
        membership.discover(0, deadline).await.unwrap();
        let reader = EpochReader::new(
            transport,
            membership.clone(),
            sql,
            own,
            A.into(),
            0,
            Arc::new(HealthGauges::default()),
        );
        let first = reader
            .read(deadline)
            .await
            .err()
            .expect("initial revision must not verify");
        *roster.0.lock().unwrap() = vec![crate::hub_membership::tests::anchor(C, &minter)];
        if !bad_signature {
            membership.discover(0, deadline).await.unwrap();
        }
        let second = reader.read(deadline).await;
        drop(reader);
        drop(membership);
        drop(slot);
        let _ = std::fs::remove_dir_all(&path);
        (first, second)
    }

    #[tokio::test]
    async fn hub_audit_regression_epoch_rereads_unchanged_revision_after_anchor_arrives() {
        let (first, second) = read_epoch_after_anchor_arrives(false).await;
        assert!(
            second.as_ref().is_ok_and(Option::is_some),
            "epoch register stays refused: {:?}",
            second.err().map(|e| (e.code, e.message))
        );
        assert_eq!(first.code, "writer_unknown");
    }

    #[tokio::test]
    async fn hub_audit_regression_epoch_keeps_bad_signature_refused() {
        let (first, second) = read_epoch_after_anchor_arrives(true).await;
        assert_eq!(first.code, "signature_invalid");
        assert_eq!(second.err().unwrap().code, "record_invalid");
    }

    fn pending() -> Epoch {
        Epoch {
            e: 2,
            state: State::Pending,
            minter: A.into(),
            mint_id: URL_SAFE_NO_PAD.encode([1; 16]),
            base_e: Some(1),
            base_mint_id: Some(URL_SAFE_NO_PAD.encode([2; 16])),
            base_recipients: [A, B].map(str::to_owned).into(),
            recipients: [A].map(str::to_owned).into(),
            removed: vec![DropBox {
                box_id: B.into(),
                removal_id: Some("100:permanent:7".into()),
            }],
        }
    }

    #[test]
    fn hub_epoch_accepts_only_commit_join_and_pending_supersession_at_same_epoch() {
        let pending = pending();
        pending.validate().unwrap();
        let committed = Epoch {
            state: State::Committed,
            ..pending.clone()
        };
        assert!(pending.accepts(&committed));
        assert!(!committed.accepts(&pending));
        assert!(!committed.accepts(&committed));
        let mut joined = committed.clone();
        joined.recipients.insert(C.into());
        assert!(committed.accepts(&joined));
        assert!(!joined.accepts(&committed));
        let mut winner = Epoch {
            mint_id: URL_SAFE_NO_PAD.encode([3; 16]),
            ..pending.clone()
        };
        assert!(pending.accepts(&winner));
        winner.state = State::Committed;
        assert!(pending.accepts(&winner));
        assert!(!committed.accepts(&winner));
        winner.removed.clear();
        assert!(!pending.accepts(&winner));
        let mut forged = joined;
        forged.base_mint_id = Some(URL_SAFE_NO_PAD.encode([4; 16]));
        assert!(!committed.accepts(&forged));
    }

    #[test]
    fn hub_epoch_removal_intake_decodes_callosum_vectors_with_or_without_box_id() {
        // A permanent removal and a supersession, each carrying a box id. Copied
        // from callosum's test-vectors/device-removed-v1/box-id-cases.json (tag
        // device-removed-vectors-v1.1).
        let one = RemovalEvent::decode(br#"{"fingerprint":"72cd6e8422c407fb6d098690f1130b7d","removal_id":"100:permanent:7","box_id":"0123456789abcdef0123456789abcdef"}"#).unwrap();
        let two = RemovalEvent::decode(br#"{"fingerprint":"75877bb41d393b5fb8455ce60ecd8dda","removal_id":"200:9:8","box_id":"0123456789abcdef0123456789abcdef"}"#).unwrap();
        assert_eq!(one.box_id.as_deref(), Some(A));
        assert_ne!(one.removal_id, two.removal_id);
        let old = RemovalEvent::decode(
            br#"{"fingerprint":"72cd6e8422c407fb6d098690f1130b7d","removal_id":"100:permanent:7"}"#,
        )
        .unwrap();
        assert!(old.box_id.is_none());
        assert_eq!(old.removal_id, one.removal_id);
    }

    #[test]
    fn hub_epoch_removal_intake_ignores_fields_callosum_adds_later() {
        let event = RemovalEvent::decode(br#"{"fingerprint":"72cd6e8422c407fb6d098690f1130b7d","removal_id":"100:permanent:7","box_id":"0123456789abcdef0123456789abcdef","removed_at_ms":1,"reason":{"code":"lost"}}"#).unwrap();
        assert_eq!(event.box_id.as_deref(), Some(A));
        assert_eq!(event.removal_id, "100:permanent:7");
    }

    /// A bucket value and its revision; `None` marks a deleted key.
    type Revisioned = (u64, Option<Vec<u8>>);

    /// The shared hub, held in memory: the identity log and the epoch bucket.
    #[derive(Default)]
    struct MemoryHub {
        log: std::sync::Mutex<Vec<Vec<u8>>>,
        kv: std::sync::Mutex<BTreeMap<String, Revisioned>>,
        appended: Notify,
        mints: std::sync::atomic::AtomicU64,
    }

    impl MemoryHub {
        fn register(&self) -> (u64, Epoch) {
            let kv = self.kv.lock().unwrap();
            let (revision, value) = &kv[KEY];
            let record = UnverifiedRecord::parse(KEY, value.as_ref().unwrap()).unwrap();
            let epoch = serde_json::from_value(record.unsealed().unwrap().clone()).unwrap();
            (*revision, epoch)
        }

        /// The bodies of every log entry of this kind.
        fn logged(&self, kind: &str) -> Vec<Value> {
            self.log
                .lock()
                .unwrap()
                .iter()
                .map(|bytes| UnverifiedRecord::parse(LOG_KEY, bytes).unwrap())
                .filter(|record| record.header().kind == kind)
                .map(|record| record.unsealed().unwrap().clone())
                .collect()
        }

        /// The box and removal id of every `member.removed` entry.
        fn removals(&self) -> Vec<(String, String)> {
            self.logged("member.removed")
                .iter()
                .map(|body| {
                    let text = |key: &str| body[key].as_str().unwrap().to_owned();
                    (text("box_id"), text("removal_id"))
                })
                .collect()
        }

        /// The keys stored under this prefix, parts of a join response included.
        fn keys(&self, prefix: &str) -> Vec<String> {
            let kv = self.kv.lock().unwrap();
            kv.keys()
                .filter(|key| key.starts_with(prefix))
                .cloned()
                .collect()
        }
    }

    type Hold = (
        &'static str,
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );
    type WrapHold = (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );

    /// One computer's connection to the hub.
    struct MemoryLink {
        hub: Arc<MemoryHub>,
        health: Arc<HealthGauges>,
        /// Refuse writes whose request key starts with this.
        refuse: std::sync::Mutex<Option<&'static str>>,
        /// Hold the next write whose request key starts with the first value.
        hold: std::sync::Mutex<Option<Hold>>,
    }

    impl Transport for MemoryLink {
        async fn log_entry(
            &self,
            sequence: u64,
            _: Instant,
        ) -> Result<Option<Vec<u8>>, HandlerError> {
            let log = self.hub.log.lock().unwrap();
            Ok(log.get(sequence as usize - 1).cloned())
        }
        async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
            Ok(self.hub.log.lock().unwrap().len() as u64)
        }
        async fn kv_entry(
            &self,
            key: &str,
            deadline: Instant,
        ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
            self.kv_fence_entry(key, deadline).await
        }
        async fn kv_fence_entry(
            &self,
            key: &str,
            _: Instant,
        ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
            let kv = self.hub.kv.lock().unwrap();
            Ok(kv.get(key).map(|(revision, value)| hub_write::KvEntry {
                revision: *revision,
                value: value.clone(),
            }))
        }
        async fn send(
            &self,
            write: &entorhinal_core::hub_store::HubAttemptWrite,
            _: &str,
            _: Instant,
        ) -> Result<Option<u64>, HandlerError> {
            let matches = |prefix: &str| write.request_key.starts_with(prefix);
            if self.refuse.lock().unwrap().is_some_and(matches) {
                return Err(HandlerError::new("hub_write_refused", "fixture refusal"));
            }
            let held = self
                .hold
                .lock()
                .unwrap()
                .take_if(|(prefix, ..)| matches(prefix));
            if let Some((_, reached, release)) = held {
                reached.send(()).unwrap();
                release.await.unwrap();
            }
            if write.key == LOG_KEY {
                let mut log = self.hub.log.lock().unwrap();
                if log.len() as u64 != write.expected {
                    return Err(hub_write::moved());
                }
                log.push(write.value.clone());
                self.hub.appended.notify_waiters();
                return Ok(Some(log.len() as u64));
            }
            let mut kv = self.hub.kv.lock().unwrap();
            if kv.get(&write.key).map_or(0, |(revision, _)| *revision) != write.expected {
                return Err(HandlerError::new("revision_moved", "fixture revision"));
            }
            let revision = kv.values().map(|(revision, _)| *revision).max();
            let revision = revision.unwrap_or(0) + 1;
            let value = (!write.value.is_empty()).then(|| write.value.clone());
            let landed = value.as_ref().map(|_| revision);
            kv.insert(write.key.clone(), (revision, value));
            Ok(landed)
        }
    }

    impl LogTransport for MemoryLink {
        fn tail(self: &Arc<Self>, applied: u64) -> Feed<crate::hub_transport::LogDelivery> {
            let hub = self.hub.clone();
            crate::hub_transport::test_tail_feed(self.health.clone(), applied, move |cursor| {
                futures_util::stream::unfold((hub.clone(), cursor), |(hub, cursor)| async move {
                    let sequence = cursor + 1;
                    let bytes = loop {
                        let appended = hub.appended.notified();
                        tokio::pin!(appended);
                        appended.as_mut().enable();
                        let entry = hub.log.lock().unwrap().get(cursor as usize).cloned();
                        if let Some(bytes) = entry {
                            break bytes;
                        }
                        appended.await;
                    };
                    let delivery = crate::hub_transport::LogDelivery { sequence, bytes };
                    Some((Some(delivery), (hub, sequence)))
                })
            })
        }
    }

    type Paired = Arc<std::sync::Mutex<Vec<crate::hub_membership::PeerAnchor>>>;

    struct Peers {
        own: String,
        paired: Paired,
        offline: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl crate::hub_membership::PeerKeysRead for Peers {
        async fn peer_keys_read(
            &self,
        ) -> Result<Vec<crate::hub_membership::PeerAnchor>, HandlerError> {
            if self.offline.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(HandlerError::new("callosum_unavailable", "fixture outage"));
            }
            Ok(self.paired.lock().unwrap().clone())
        }
        async fn own_fingerprint(&self) -> Result<String, HandlerError> {
            Ok(self.own.clone())
        }
    }

    struct MemoryVault {
        own: String,
        hub: Arc<MemoryHub>,
        keys: std::sync::Mutex<(BTreeSet<u64>, Option<PendingMint>)>,
        /// Refuse the next join wrap with `fleet_members_mismatch`.
        refuse_wrap: std::sync::atomic::AtomicBool,
        /// Every member a join wrap was asked for, refused or not.
        wraps_asked: std::sync::Mutex<Vec<String>>,
        /// Hold the next join wrap until released.
        hold_wrap: std::sync::Mutex<Option<WrapHold>>,
    }

    #[async_trait::async_trait]
    impl EpochVault for MemoryVault {
        fn control(&self) -> Option<&dyn EpochControl> {
            Some(self)
        }
        async fn seal(
            &self,
            _: &[u8],
            _: &[u8],
        ) -> Result<crate::fleet_record::SealedBody, HandlerError> {
            unreachable!("removals write only unsealed records")
        }
        async fn open(
            &self,
            _: &[u8],
            _: &crate::fleet_record::SealedBody,
        ) -> Result<Vec<u8>, HandlerError> {
            unreachable!("removals read only unsealed records")
        }
    }

    #[async_trait::async_trait]
    impl EpochControl for MemoryVault {
        async fn status(&self) -> Result<EpochStatus, HandlerError> {
            let keys = self.keys.lock().unwrap();
            Ok(EpochStatus {
                current: keys.0.last().copied(),
                held: keys.0.iter().copied().collect(),
                pending: keys.1.clone(),
                sealing_blocked_by: vec![],
            })
        }
        async fn mint(
            &self,
            members: &[String],
            _: &[String],
        ) -> Result<crate::fleet_record::vault::Minted, HandlerError> {
            let mut keys = self.keys.lock().unwrap();
            assert!(keys.1.is_none(), "discard a pending mint first");
            let epoch = keys.0.last().copied().unwrap_or(0) + 1;
            let mint = self
                .hub
                .mints
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mint_id = URL_SAFE_NO_PAD.encode(u128::from(mint).to_be_bytes());
            keys.1 = Some(PendingMint {
                epoch,
                mint_id: mint_id.clone(),
            });
            let own = format!("fed-computer:{}", self.own);
            Ok(crate::fleet_record::vault::Minted {
                epoch,
                mint_id,
                wraps: members
                    .iter()
                    .filter(|member| **member != own)
                    .map(|member| crate::fleet_record::vault::MintedWrap {
                        member_id: member.clone(),
                        wrap: json!({ "fixture_epoch": epoch }),
                    })
                    .collect(),
            })
        }
        async fn commit(&self, mint: &PendingMint) -> Result<(), HandlerError> {
            let mut keys = self.keys.lock().unwrap();
            if keys.0.insert(mint.epoch) {
                assert_eq!(keys.1.take().unwrap().mint_id, mint.mint_id);
            }
            Ok(())
        }
        async fn discard(&self, mint: &PendingMint) -> Result<(), HandlerError> {
            let mut keys = self.keys.lock().unwrap();
            keys.1.take_if(|pending| pending.mint_id == mint.mint_id);
            Ok(())
        }
        async fn import(
            &self,
            wrap: &Value,
        ) -> Result<crate::fleet_record::vault::Imported, HandlerError> {
            let epoch = wrap["fixture_epoch"].as_u64().unwrap();
            let added = self.keys.lock().unwrap().0.insert(epoch);
            Ok(crate::fleet_record::vault::Imported {
                epochs: added.then_some(epoch).into_iter().collect(),
                already_held: !added,
            })
        }
        async fn wrap_for(&self, member_id: &str) -> Result<Value, HandlerError> {
            self.wraps_asked.lock().unwrap().push(member_id.into());
            let held = self.hold_wrap.lock().unwrap().take();
            if let Some((reached, release)) = held {
                reached.send(()).unwrap();
                release.await.unwrap();
            }
            if self
                .refuse_wrap
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(HandlerError::new(
                    "fleet_members_mismatch",
                    "fixture still lists the member as removed",
                ));
            }
            Ok(json!({ "to": member_id }))
        }
    }

    struct Computer {
        handler: crate::ProjectsHandler,
        link: Arc<MemoryLink>,
        peers: Arc<Peers>,
        vault: Arc<MemoryVault>,
        controller: Arc<Controller<MemoryLink, crate::hub_write::tests::TestKeys>>,
        path: std::path::PathBuf,
    }

    impl Computer {
        async fn new(hub: &Arc<MemoryHub>, paired: &Paired, own: &str) -> Self {
            let (path, descriptor) = crate::tests::scratch_descriptor("epoch-removal");
            let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
            store.apply_entry("agent.cutover", "{}", "test", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=0,last_seen_head=0", [])?;
                Ok(())
            }).unwrap();
            let handler = crate::ProjectsHandler::with_runtime(own.into(), || 700);
            *handler.store.lock().unwrap() = Some(store);
            let link = Arc::new(MemoryLink {
                hub: hub.clone(),
                health: handler.health.clone(),
                refuse: std::sync::Mutex::default(),
                hold: std::sync::Mutex::default(),
            });
            let peers = Arc::new(Peers {
                own: own.into(),
                paired: paired.clone(),
                offline: false.into(),
            });
            let keys = Arc::new(crate::hub_write::tests::TestKeys::new());
            let signer = cortexkit_claustrum_client::ClaustrumCredentialResolver::with_target(
                keys.clone(),
                0,
            );
            let vault = Arc::new(MemoryVault {
                own: own.into(),
                hub: hub.clone(),
                keys: std::sync::Mutex::default(),
                refuse_wrap: false.into(),
                wraps_asked: std::sync::Mutex::default(),
                hold_wrap: std::sync::Mutex::default(),
            });
            let log = handler
                .activate_hub_identity_log(
                    own.parse().unwrap(),
                    crate::hub_identity_log::Link {
                        transport: link.clone(),
                        trust: keys,
                        signer: Arc::new(signer),
                        vault: vault.clone(),
                        peers: peers.clone(),
                    },
                )
                .unwrap();
            timeout_at(within(), async {
                while !log.membership_ready() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("membership is ready");
            Self {
                handler,
                link,
                peers,
                vault,
                controller: Controller::new(Arc::new(log)).unwrap(),
                path,
            }
        }

        async fn deliver(&self, box_id: &str, removal_id: &str) -> Result<(), HandlerError> {
            self.controller
                .deliver(&removal(box_id, removal_id), within())
                .await
        }

        async fn write(&self, name: &str, key: &str, expected: u64, body: Value) {
            let step = Step {
                name: name.into(),
                key: key.into(),
                expected,
                payload: Payload::Record {
                    kind: name.into(),
                    body,
                    snapshot_id: None,
                },
            };
            self.controller
                .log
                .write_epoch_step(&format!("fixture.{name}"), "digest", &step, within())
                .await
                .unwrap();
            self.controller.caught_up(within()).await.unwrap();
        }

        async fn stop(self) {
            crate::tests::stop_store_tasks(&self.handler).await;
            drop(self.controller);
            drop(self.handler);
            std::fs::remove_dir_all(self.path).unwrap();
        }
    }

    fn within() -> Instant {
        Instant::now() + Duration::from_secs(15)
    }

    fn removal(box_id: &str, removal_id: &str) -> Vec<u8> {
        json!({"box_id":box_id,"fingerprint":box_id,"removal_id":removal_id})
            .to_string()
            .into_bytes()
    }

    fn pair(paired: &Paired, boxes: &[&str]) {
        let keys = crate::hub_write::tests::TestKeys::new();
        *paired.lock().unwrap() = boxes
            .iter()
            .map(|id| crate::hub_membership::PeerAnchor {
                fingerprint: (*id).into(),
                ..crate::hub_membership::tests::anchor(id, &keys)
            })
            .collect();
    }

    /// A hub at epoch 1 shared by A, B and C, seen from A.
    async fn shared_hub() -> (Arc<MemoryHub>, Paired, Computer) {
        let hub = Arc::new(MemoryHub::default());
        let paired = Paired::default();
        pair(&paired, &[A, B, C]);
        let a = Computer::new(&hub, &paired, A).await;
        a.controller.bootstrap(within()).await.unwrap();
        assert_eq!(hub.register().1.e, 1);
        (hub, paired, a)
    }

    fn one(box_id: &str, removal_id: &str) -> Vec<(String, String)> {
        vec![(box_id.into(), removal_id.into())]
    }

    #[tokio::test]
    async fn hub_epoch_redelivery_appends_the_removal_a_crash_left_out() {
        let (hub, paired, a) = shared_hub().await;
        pair(&paired, &[A, B]);
        // The epoch commits, then the minter stops before the log append.
        *a.link.refuse.lock().unwrap() = Some("epoch.removed:");
        a.deliver(C, "100:permanent:7").await.unwrap_err();
        let committed = hub.register();
        assert_eq!((committed.1.e, committed.1.state), (2, State::Committed));
        assert!(hub.removals().is_empty());
        a.deliver(C, "100:permanent:7").await.unwrap_err();

        *a.link.refuse.lock().unwrap() = None;
        a.deliver(C, "100:permanent:7").await.unwrap();
        assert_eq!(hub.removals(), one(C, "100:permanent:7"));
        assert_eq!(hub.register().0, committed.0);
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_redelivery_waits_for_its_own_pending_mint() {
        let (hub, paired, a) = shared_hub().await;
        pair(&paired, &[A, B]);
        *a.link.refuse.lock().unwrap() = Some("epoch.commit:");
        a.deliver(C, "100:permanent:7").await.unwrap_err();
        assert_eq!(hub.register().1.state, State::Pending);
        *a.link.refuse.lock().unwrap() = None;
        let error = a.deliver(C, "100:permanent:7").await.unwrap_err();
        assert_eq!(error.code, "epoch_rotation_pending");
        assert!(hub.removals().is_empty());
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_lost_mint_appends_the_removals_its_winner_left_out() {
        let (hub, paired, a) = shared_hub().await;
        let b = Computer::new(&hub, &paired, B).await;
        pair(&paired, &[A, B]);
        let (reached, held) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        *b.link.hold.lock().unwrap() = Some(("epoch.pending:", reached, released));
        let controller = b.controller.clone();
        let losing = tokio::spawn(async move {
            controller
                .deliver(&removal(C, "100:permanent:7"), within())
                .await
        });
        timeout_at(within(), held).await.unwrap().unwrap();

        // A wins epoch 2, then stops before the log append.
        *a.link.refuse.lock().unwrap() = Some("epoch.removed:");
        a.deliver(C, "100:permanent:7").await.unwrap_err();
        assert!(hub.removals().is_empty());
        release.send(()).unwrap();
        losing.await.unwrap().unwrap();
        assert_eq!(hub.register().1.minter, A);
        assert_eq!(hub.removals(), one(C, "100:permanent:7"));
        b.stop().await;
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_removal_of_a_computer_that_never_joined_changes_nothing() {
        let (hub, _paired, a) = shared_hub().await;
        let before = hub.register();
        let stranger = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        a.deliver(stranger, "100:permanent:7").await.unwrap();
        assert_eq!(hub.register(), before);
        assert!(hub.removals().is_empty());
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_second_removal_id_for_a_removed_computer_changes_nothing() {
        let (hub, paired, a) = shared_hub().await;
        pair(&paired, &[A, B]);
        a.deliver(C, "100:permanent:7").await.unwrap();
        let rotated = hub.register();
        assert_eq!(rotated.1.e, 2);
        assert_eq!(hub.removals(), one(C, "100:permanent:7"));
        a.deliver(C, "200:9:8").await.unwrap();
        assert_eq!(hub.register(), rotated);
        assert_eq!(hub.removals(), one(C, "100:permanent:7"));
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_old_removal_does_not_remove_a_readmitted_computer() {
        let (hub, paired, a) = shared_hub().await;
        pair(&paired, &[A, B]);
        a.deliver(C, "100:permanent:7").await.unwrap();
        pair(&paired, &[A, B, C]);
        let head = hub.log.lock().unwrap().len() as u64;
        let admission =
            json!({"box_id":C,"after_removal_id":"100:permanent:7","request_id":"rejoin"});
        a.write("member.admitted", LOG_KEY, head, admission).await;
        let (revision, mut epoch) = hub.register();
        epoch.recipients.insert(C.into());
        a.write(KEY, KEY, revision, json!(epoch)).await;

        let joined = hub.register();
        a.deliver(C, "100:permanent:7").await.unwrap();
        assert_eq!(hub.register(), joined);
        assert_eq!(hub.removals(), one(C, "100:permanent:7"));
        let applied = a.controller.caught_up(within()).await.unwrap();
        let membership = &a.controller.reader.membership;
        assert_eq!(membership.open_episode(C, applied), Some(1));
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_removal_intake_discards_only_events_that_can_never_apply() {
        let (hub, _paired, a) = shared_hub().await;
        let intake: &dyn RemovalIntake = a.controller.as_ref();
        let code = async |bytes: &[u8]| intake.deliver(bytes, within()).await.unwrap_err().code;
        assert_eq!(code(b"{}").await, "record_invalid");
        assert_eq!(
            code(&removal(A, "100:permanent:7")).await,
            "member_episode_invalid"
        );
        let phone =
            json!({"fingerprint":"72cd6e8422c407fb6d098690f1130b7d","removal_id":"200:9:8"})
                .to_string();
        assert_eq!(code(phone.as_bytes()).await, "removal_box_unknown");
        // Without the roster, the same event could still name a computer.
        a.peers
            .offline
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(code(phone.as_bytes()).await, "callosum_unavailable");
        a.peers
            .offline
            .store(false, std::sync::atomic::Ordering::SeqCst);

        // A corrupt epoch register is the hub's fault, not the event's.
        let revision = hub.register().0;
        hub.kv
            .lock()
            .unwrap()
            .insert(KEY.into(), (revision + 1, None));
        let sound = removal(C, "300:permanent:9");
        let error = a.controller.deliver(&sound, within()).await.unwrap_err();
        assert_eq!(error.code, "record_invalid");
        assert_eq!(code(&sound).await, "hub_unavailable");
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_two_removals_at_once_commit_in_one_epoch() {
        let (hub, paired, a) = shared_hub().await;
        let before = hub.register();
        pair(&paired, &[A]);
        for (id, removal_id) in [(B, "100:permanent:7"), (C, "101:permanent:7")] {
            let error = a.deliver(id, removal_id).await.unwrap_err();
            assert_eq!(error.code, MEMBERS_INCOMPLETE);
        }
        assert_eq!(hub.register(), before);
        assert!(hub.removals().is_empty());

        // A phone and this computer itself need no rotation and don't stop one.
        let (first, second) = (removal(B, "100:permanent:7"), removal(C, "101:permanent:7"));
        let phone =
            json!({"fingerprint":"72cd6e8422c407fb6d098690f1130b7d","removal_id":"200:9:8"})
                .to_string();
        let own = removal(A, "102:permanent:7");
        let batch = [first.as_slice(), phone.as_bytes(), &own, &second];
        for _ in 0..2 {
            a.controller.deliver_batch(&batch, within()).await.unwrap();
            let epoch = hub.register().1;
            assert_eq!((epoch.e, epoch.state), (2, State::Committed));
            assert_eq!(epoch.recipients, BTreeSet::from([A.to_owned()]));
            let both = [(B, "100:permanent:7"), (C, "101:permanent:7")]
                .map(|(id, removal_id)| (id.to_owned(), removal_id.to_owned()));
            assert_eq!(hub.removals(), both);
        }
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_recovery_keeps_its_own_mint_while_the_roster_is_incomplete() {
        let (hub, paired, a) = shared_hub().await;
        pair(&paired, &[A, B]);
        *a.link.refuse.lock().unwrap() = Some("epoch.commit:");
        a.deliver(C, "100:permanent:7").await.unwrap_err();
        *a.link.refuse.lock().unwrap() = None;
        let pending = hub.register();
        assert_eq!(pending.1.state, State::Pending);
        let held = || {
            let keys = a.vault.keys.lock().unwrap();
            keys.1.as_ref().map(|mint| mint.mint_id.clone())
        };
        assert_eq!(held().as_ref(), Some(&pending.1.mint_id));

        pair(&paired, &[]);
        let error = a.controller.recover(pending.0, within()).await.unwrap_err();
        assert_eq!(error.code, MEMBERS_INCOMPLETE);
        assert_eq!(hub.register(), pending);
        assert_eq!(held().as_ref(), Some(&pending.1.mint_id));

        pair(&paired, &[A, B]);
        a.controller.recover(pending.0, within()).await.unwrap();
        let recovered = hub.register().1;
        assert_eq!((recovered.e, recovered.state), (2, State::Committed));
        assert!(recovered.recipients.contains(B));
        assert_eq!(hub.removals(), one(C, "100:permanent:7"));
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_watch_wakes_the_removal_reader_when_the_roster_changes() {
        use futures_util::StreamExt;

        let (_hub, _paired, a) = shared_hub().await;
        let feed = crate::hub_transport::test_kv_feed(a.handler.health.clone(), || {
            futures_util::stream::iter([(0, KvDelivery::CaughtUp)])
                .chain(futures_util::stream::pending())
        });
        let wake = Arc::new(Notify::new());
        let watch = tokio::spawn({
            let (controller, wake) = (a.controller.clone(), wake.clone());
            async move { controller.watch_for(feed, RECOVERY, &wake, None).await }
        });
        a.controller.reader.membership_changed.notify_one();
        timeout_at(within(), wake.notified())
            .await
            .expect("the roster change wakes the removal reader");
        watch.abort();
        assert!(watch.await.unwrap_err().is_cancelled());
        a.stop().await;
    }

    const REJOIN: &str = "6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f6f";

    /// Store a bucket record signed by another computer.
    async fn put_as(hub: &MemoryHub, writer: &str, key: &str, body: Value) {
        let keys = Arc::new(crate::hub_write::tests::TestKeys::new());
        let signer =
            cortexkit_claustrum_client::ClaustrumCredentialResolver::with_target(keys.clone(), 0);
        let record = crate::fleet_record::prepare(
            &signer,
            keys.as_ref(),
            &crate::fleet_record::Header {
                kind: key.split('.').next().unwrap().into(),
                key: key.into(),
                writer: writer.into(),
                writer_ep: 0,
                entry_id: hub_write::new_op_id().unwrap(),
            },
            &body,
        )
        .await
        .unwrap();
        let mut kv = hub.kv.lock().unwrap();
        let newest = kv.values().map(|(revision, _)| *revision).max();
        let value = Some(record.into_bytes());
        kv.insert(key.into(), (newest.unwrap_or(0) + 1, value));
    }

    /// Epoch 2 of the shared hub after C was removed and paired again. C has
    /// asked for its keys, and nobody has answered yet.
    async fn returning_computer() -> (Arc<MemoryHub>, Computer) {
        let (hub, paired, a) = shared_hub().await;
        pair(&paired, &[A, B]);
        a.deliver(C, "100:permanent:7").await.unwrap();
        pair(&paired, &[A, B, C]);
        let request = json!({"v":1,"request_id":REJOIN,"after_removal_id":"100:permanent:7"});
        put_as(&hub, C, &joining::request_key(C), request).await;
        assert!(!hub.register().1.recipients.contains(C));
        (hub, a)
    }

    fn assert_not_joined(hub: &MemoryHub, register: &(u64, Epoch)) {
        assert_eq!(hub.register(), *register);
        assert!(hub.keys("wrapjoin.").is_empty());
        assert!(hub.logged("member.admitted").is_empty());
    }

    fn assert_joined(hub: &MemoryHub) {
        assert!(hub.register().1.recipients.contains(C));
        assert_eq!(
            hub.keys("wrapjoin."),
            [
                format!("wrapjoin.{C}.{REJOIN}"),
                format!("wrapjoin.{C}.{REJOIN}.{A}.0")
            ]
        );
        assert_eq!(
            hub.logged("member.admitted"),
            [json!({"box_id":C,"after_removal_id":"100:permanent:7","request_id":REJOIN})]
        );
    }

    #[tokio::test]
    async fn hub_epoch_refused_join_wrap_leaves_the_joiner_out_of_recipients() {
        let (hub, a) = returning_computer().await;
        let before = hub.register();
        a.vault
            .refuse_wrap
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let error = a.controller.join_work(Some(C), within()).await.unwrap_err();
        assert_eq!(error.code, "fleet_members_mismatch");
        assert_eq!(
            *a.vault.wraps_asked.lock().unwrap(),
            [format!("fed-computer:{C}")]
        );
        assert_not_joined(&hub, &before);
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_watch_retries_a_refused_join_wrap_until_the_joiner_is_admitted() {
        use crate::hub_transport::{test_kv_feed, WatchedEntry};
        use futures_util::StreamExt;

        let (hub, a) = returning_computer().await;
        let before = hub.register();
        a.vault
            .refuse_wrap
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let key = joining::request_key(C);
        let (revision, value) = hub.kv.lock().unwrap()[&key].clone();
        // The request arrives once; every later attempt is the watch's own retry.
        let feed = test_kv_feed(a.handler.health.clone(), move || {
            let request = KvDelivery::Entry(WatchedEntry {
                key: key.clone(),
                revision,
                value: value.clone().unwrap(),
                operation: async_nats::jetstream::kv::Operation::Put,
            });
            futures_util::stream::iter([(revision, request), (0, KvDelivery::CaughtUp)])
                .chain(futures_util::stream::pending())
        });
        let controller = a.controller.clone();
        let watch = tokio::spawn(async move {
            controller
                .watch_for(feed, RECOVERY, &Notify::new(), None)
                .await
        });
        let asked = || a.vault.wraps_asked.lock().unwrap().len();
        timeout_at(within(), async {
            while asked() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the request reaches the vault");
        assert_not_joined(&hub, &before);
        timeout_at(within(), async {
            while hub.logged("member.admitted").is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refused join is retried");
        watch.abort();
        assert!(watch.await.unwrap_err().is_cancelled());
        assert_joined(&hub);
        assert_eq!(asked(), 2);
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_joiner_already_listed_without_a_wrap_is_still_sent_its_keys() {
        let (hub, a) = returning_computer().await;
        // Earlier versions listed the joiner before asking the vault, and could
        // stop there when the vault refused.
        let (revision, mut epoch) = hub.register();
        epoch.recipients.insert(C.into());
        a.write(KEY, KEY, revision, json!(epoch)).await;
        let listed = hub.register();

        a.controller.join_work(Some(C), within()).await.unwrap();
        assert_eq!(
            *a.vault.wraps_asked.lock().unwrap(),
            [format!("fed-computer:{C}")]
        );
        assert_joined(&hub);
        assert_eq!(hub.register(), listed, "the epoch needs no second write");
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_join_wraps_again_when_the_epoch_changes_during_the_wrap() {
        let (hub, a) = returning_computer().await;
        let (reached, held) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        *a.vault.hold_wrap.lock().unwrap() = Some((reached, released));
        let controller = a.controller.clone();
        let joining = tokio::spawn(async move { controller.join_work(Some(C), within()).await });
        timeout_at(within(), held).await.unwrap().unwrap();

        // B commits epoch 3 while A's vault is still wrapping up to epoch 2.
        let (_, old) = hub.register();
        let mint_id = URL_SAFE_NO_PAD.encode([9; 16]);
        let wrap = json!({"v":1,"epoch":3,"mint_id":mint_id,"to":A,"wrap":{"fixture_epoch":3}});
        put_as(&hub, B, &wrap_key(3, &mint_id, A), wrap).await;
        let rotated = Epoch {
            e: 3,
            state: State::Committed,
            minter: B.into(),
            mint_id: mint_id.clone(),
            base_e: Some(old.e),
            base_mint_id: Some(old.mint_id),
            base_recipients: old.recipients.clone(),
            recipients: old.recipients,
            removed: vec![],
        };
        put_as(&hub, B, KEY, json!(rotated)).await;
        release.send(()).unwrap();
        joining.await.unwrap().unwrap();

        assert_joined(&hub);
        assert_eq!(hub.register().1.mint_id, mint_id);
        assert_eq!(a.vault.wraps_asked.lock().unwrap().len(), 2);
        let manifest = format!("wrapjoin.{C}.{REJOIN}");
        let bytes = hub.kv.lock().unwrap()[&manifest].1.clone().unwrap();
        let record = UnverifiedRecord::parse(&manifest, &bytes).unwrap();
        assert_eq!(record.unsealed().unwrap()["through_epoch"], 3);
        a.stop().await;
    }

    #[tokio::test]
    async fn hub_epoch_bootstrap_recovers_from_interrupted_own_pending_mint() {
        // Case 1: bootstrap interrupted after writing `State::Pending` to the hub
        // (for example, `epoch.commit:` failed or the process stopped before commit).
        // Retrying `bootstrap` must supersede this computer's own pending mint
        // instead of wedging on `epoch_key_unavailable`.
        let hub = Arc::new(MemoryHub::default());
        let paired = Paired::default();
        pair(&paired, &[A, B]);
        let a = Computer::new(&hub, &paired, A).await;
        *a.link.refuse.lock().unwrap() = Some("epoch.commit:");
        a.controller.bootstrap(within()).await.unwrap_err();
        let pending = hub.register();
        assert_eq!((pending.1.e, pending.1.state), (1, State::Pending));
        assert_eq!(pending.1.minter, A);
        let abandoned_wrap = wrap_key(1, &pending.1.mint_id, B);
        assert!(hub
            .kv
            .lock()
            .unwrap()
            .get(&abandoned_wrap)
            .is_some_and(|(_, value)| value.is_some()));

        *a.link.refuse.lock().unwrap() = None;
        a.controller.bootstrap(within()).await.unwrap();
        let committed = hub.register();
        assert_eq!((committed.1.e, committed.1.state), (1, State::Committed));
        assert_ne!(committed.1.mint_id, pending.1.mint_id);
        assert!(hub
            .kv
            .lock()
            .unwrap()
            .get(&abandoned_wrap)
            .is_none_or(|(_, value)| value.is_none()));
        assert!(a.vault.keys.lock().unwrap().0.contains(&1));
        assert!(a.vault.keys.lock().unwrap().1.is_none());
        a.stop().await;

        // Case 2: exact unacknowledged `epoch.pending:` attempt after a local SQL
        // timeout on the first call — `KV_residence` is still empty while SQLite
        // has the persisted attempt and the vault holds the pending mint.
        // Retrying `bootstrap` runs `reconcile(None)` (publishing `Pending`),
        // re-reads `observed`, supersedes the own pending mint, and commits.
        let hub = Arc::new(MemoryHub::default());
        let paired = Paired::default();
        pair(&paired, &[A, B]);
        let a = Computer::new(&hub, &paired, A).await;
        *a.link.refuse.lock().unwrap() = Some("epoch.pending:");
        a.controller.bootstrap(within()).await.unwrap_err();
        assert!(!hub.kv.lock().unwrap().contains_key(KEY));
        assert!(a.vault.keys.lock().unwrap().1.is_some());

        *a.link.refuse.lock().unwrap() = None;
        a.controller.bootstrap(within()).await.unwrap();
        let committed = hub.register();
        assert_eq!((committed.1.e, committed.1.state), (1, State::Committed));
        assert!(a.vault.keys.lock().unwrap().0.contains(&1));
        assert!(a.vault.keys.lock().unwrap().1.is_none());
        a.stop().await;

        // Negative guard: another computer's in-flight `Pending` epoch 1 is NOT
        // superseded by `bootstrap` — return `epoch_key_unavailable` instead.
        let hub = Arc::new(MemoryHub::default());
        let paired = Paired::default();
        pair(&paired, &[A, B]);
        let a = Computer::new(&hub, &paired, A).await;
        let other_mint = URL_SAFE_NO_PAD.encode([7; 16]);
        let other = Epoch {
            e: 1,
            state: State::Pending,
            minter: B.into(),
            mint_id: other_mint,
            base_e: None,
            base_mint_id: None,
            base_recipients: BTreeSet::new(),
            recipients: BTreeSet::from([A.to_owned(), B.to_owned()]),
            removed: vec![],
        };
        put_as(&hub, B, KEY, json!(other)).await;
        let before = hub.register();
        let err = a.controller.bootstrap(within()).await.unwrap_err();
        assert_eq!(err.code, "epoch_key_unavailable");
        assert_eq!(hub.register(), before);
        a.stop().await;
    }
}
