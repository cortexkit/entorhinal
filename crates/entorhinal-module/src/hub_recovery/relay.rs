use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use entorhinal_catalog::is_hex;
use entorhinal_core::hub_recovery::{
    OutgoingPage, RecordOutcome, RecoverySettlement, StoredRecoveryRecord, ENVELOPE_LIMIT,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::HandlerError;

use super::{hub_not_ready, invalid_params, not_ready, record, service::*, Service};

const MAX_PAGE_RECORDS: usize = 10;
const MAX_PAGE_BYTES: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Outgoing {
    peer_machine_id: String,
    #[serde(default, deserialize_with = "non_null_cursor")]
    cursor: Option<Cursor>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    fleet: String,
    hub: String,
    last: String,
    revision: u64,
}

fn non_null_cursor<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Cursor>, D::Error> {
    let text = String::deserialize(d)?;
    if text.len() <= 512 {
        if let Ok(bytes) = URL_SAFE_NO_PAD.decode(text) {
            if let Ok(cursor) = serde_json::from_slice::<Cursor>(&bytes) {
                if cursor.last.starts_with("recovery.")
                    && cursor.last.len() <= 160
                    && is_hex(&cursor.fleet, 32)
                    && is_hex(&cursor.hub, 64)
                {
                    return Ok(Some(cursor));
                }
            }
        }
    }
    Err(serde::de::Error::custom("invalid recovery cursor"))
}

impl Outgoing {
    pub(super) fn decode(params: Value) -> Result<Self, HandlerError> {
        let out: Self = serde_json::from_value(params).map_err(|_| invalid_params())?;
        if !is_hex(&out.peer_machine_id, 32) {
            return Err(invalid_params());
        }
        Ok(out)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ingest {
    peer_machine_id: String,
    envelope_b64url: String,
}

impl Ingest {
    pub(super) fn decode(params: Value) -> Result<Self, HandlerError> {
        let ingest: Self = serde_json::from_value(params).map_err(|_| invalid_params())?;
        if !is_hex(&ingest.peer_machine_id, 32) || ingest.envelope_b64url.is_empty() {
            return Err(invalid_params());
        }
        Ok(ingest)
    }
}

pub(crate) fn writer_unknown() -> HandlerError {
    HandlerError::new(
        "writer_unknown",
        "The computer's permission recovery membership cannot be verified",
    )
}

fn cursor_expired() -> HandlerError {
    HandlerError::new(
        "cursor_expired",
        "The permission recovery listing has changed; start a new listing",
    )
}

fn relay_reply(
    fleet: String,
    hub: String,
    revision: u64,
    records: Vec<(String, Vec<u8>)>,
) -> Value {
    let mut envelopes = Vec::new();
    let mut bytes = 0;
    let mut last = String::new();
    let count = records.len();
    for (key, envelope) in records.into_iter().take(MAX_PAGE_RECORDS) {
        let encoded = URL_SAFE_NO_PAD.encode(envelope);
        // Include JSON's quotes and separator; the limit is on what the relay carries.
        bytes += encoded.len() + 3;
        if bytes > MAX_PAGE_BYTES {
            break;
        }
        envelopes.push(encoded);
        last = key;
    }
    let next = (envelopes.len() < count).then(|| {
        URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&Cursor {
                fleet: fleet.clone(),
                hub: hub.clone(),
                last,
                revision,
            })
            .expect("cursor fields are serializable"),
        )
    });
    let mut reply = json!({"fleet_id": fleet, "hub_id": hub, "envelopes_b64url": envelopes});
    if let Some(next) = next {
        reply["next_cursor"] = next.into();
    }
    reply
}

impl Service<'_> {
    fn admit_peer(&self, peer: &str) -> Result<(), HandlerError> {
        if !self.membership.ready(self.applied()) {
            return Err(not_ready());
        }
        self.membership
            .episode_at(peer, self.applied())
            .map(|_| ())
            .ok_or_else(writer_unknown)
    }

    pub(super) async fn outgoing(&self, request: Outgoing) -> Result<Value, HandlerError> {
        self.admit_peer(&request.peer_machine_id)?;
        let (Some(fleet), Some(hub)) =
            (self.snapshot.fleet_id.clone(), self.snapshot.hub_id.clone())
        else {
            return Err(not_ready());
        };
        let revision = request
            .cursor
            .as_ref()
            .map_or(self.snapshot.revision, |c| c.revision);
        if request
            .cursor
            .as_ref()
            .is_some_and(|c| c.hub != hub || c.fleet != fleet)
        {
            return Err(cursor_expired());
        }
        let after = request.cursor.map_or_else(String::new, |c| c.last);
        let expected = self.snapshot.clone();
        let page = self
            .sql
            .run(self.deadline, "hub_recovery_outgoing", move |store| {
                Ok(store.hub_recovery_outgoing(&expected, &after, revision)?)
            })
            .await
            .map_err(|_| not_ready())?;
        match page {
            OutgoingPage::Records(records) => Ok(relay_reply(fleet, hub, revision, records)),
            OutgoingPage::Expired => Err(cursor_expired()),
            OutgoingPage::ChangedScope => Err(not_ready()),
        }
    }

    pub(super) async fn ingest(&self, request: Ingest) -> Result<Value, HandlerError> {
        if !self.membership.ready(self.applied()) {
            return Err(writer_unknown());
        }
        self.admit_peer(&request.peer_machine_id)?;
        if request.envelope_b64url.len() > (ENVELOPE_LIMIT * 4).div_ceil(3) {
            return Err(too_large());
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(request.envelope_b64url)
            .map_err(|_| invalid_params())?;
        #[derive(Deserialize)]
        struct Address {
            key: String,
        }
        let Address { key } = serde_json::from_slice(&bytes).map_err(|_| invalid_params())?;
        let (_, candidate) = record::decode(&key, &bytes)?;
        if self
            .ignores(&candidate, false)
            .await
            .map_err(|_| hub_not_ready())?
        {
            return Ok(json!({}));
        }
        if !self.scope(&candidate) {
            return Err(scope_mismatch());
        }
        // An identical verified envelope remains a duplicate even if the
        // author later leaves. Only fresh evidence needs the current proof.
        if matches!(self.stored(&key).await.map_err(|_| hub_not_ready())?,
            Some(StoredRecoveryRecord::Verified { envelope, .. }) if envelope == bytes)
        {
            return Ok(json!({}));
        }
        let body = self.verify_delivery(&key, &bytes).await?;
        // Commit first: the relay can let go once the store owns the retry.
        let bytes = match self
            .save(&body, bytes, false)
            .await
            .map_err(|_| hub_not_ready())?
        {
            RecordOutcome::Stored(bytes) => bytes,
            RecordOutcome::Ignored => return Ok(json!({})),
            RecordOutcome::Conflict => return Err(conflict()),
            RecordOutcome::Capacity => return Err(capacity()),
            RecordOutcome::ScopeChanged => return Err(hub_not_ready()),
        };
        if let Some(bucket) = self.bucket.as_deref() {
            if self.publish_saved(bucket, &key, &bytes).await.is_ok() {
                let _ = self
                    .settle_work(&key, bytes, RecoverySettlement::Published)
                    .await;
            }
        }
        Ok(json!({}))
    }
}
