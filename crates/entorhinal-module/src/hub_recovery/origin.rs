use entorhinal_catalog::jcs;
use entorhinal_core::{hub_reconcile::IncidentIdentity, hub_recovery::RecoveryIntent};
use serde_json::{json, Value};

use super::{
    hub_not_ready, invalid_params,
    record::{Body, Kind},
    service::too_large,
    Service,
};
use crate::fleet_record;
use crate::HandlerError;
use entorhinal_core::hub_recovery::{RecordOutcome, ENVELOPE_LIMIT};
use tokio::time::timeout_at;

pub(crate) fn origin_intents(
    incident: &IncidentIdentity,
    recovery: &str,
    position: u64,
    witnesses: &[String],
    episodes: &[Option<u64>],
) -> Result<[RecoveryIntent; 2], HandlerError> {
    let mut start = hold_body(incident);
    start["recovery_id"] = recovery.into();
    start["start_log_position"] = position.into();
    start["witnesses"] = json!(witnesses);
    start["episodes"] = json!(episodes);
    Ok([hold_intent(incident)?, intent(Kind::Start, start)?])
}

fn hold_body(incident: &IncidentIdentity) -> Value {
    json!({"v":1,"incident_id":incident.incident_id,"fleet_id":incident.fleet_id,
        "hub_id":incident.hub_id,"origin":incident.origin})
}

pub(crate) fn hold_intent(incident: &IncidentIdentity) -> Result<RecoveryIntent, HandlerError> {
    intent(Kind::Hold, hold_body(incident))
}

fn intent(kind: Kind, body: Value) -> Result<RecoveryIntent, HandlerError> {
    let body = Body::parse(kind, body).ok_or_else(invalid_params)?;
    let serialized = jcs::to_string(&body.value)
        .map_err(|_| invalid_params())?
        .into_bytes();
    Ok(RecoveryIntent {
        row: body.row(Vec::new()),
        body: serialized,
        hub_id: body.str("hub_id").into(),
        fleet_id: body.str("fleet_id").into(),
    })
}

pub(crate) struct OriginIntents(Vec<(String, Vec<u8>)>);

impl OriginIntents {
    pub(crate) fn new(rows: Vec<(String, Vec<u8>)>) -> Self {
        Self(rows)
    }

    pub(crate) fn starts(&self) -> impl Iterator<Item = Body> + '_ {
        self.0.iter().filter_map(|(key, bytes)| {
            key.starts_with("recovery.start.")
                .then(|| decode(key, bytes, Kind::Start))
                .flatten()
        })
    }

    pub(crate) fn holds(&self) -> impl Iterator<Item = Body> + '_ {
        self.0
            .iter()
            .filter_map(|(key, bytes)| decode(key, bytes, Kind::Hold))
    }

    pub(crate) fn hold(&self, start: &Body) -> Option<Body> {
        let key = super::record::key(Kind::Hold, start.str("incident_id"), start.signer(), None);
        let (_, bytes) = self.0.iter().find(|(k, _)| k == &key)?;
        decode(&key, bytes, Kind::Hold).filter(|hold| start.same_incident(hold))
    }
}

fn decode(key: &str, bytes: &[u8], kind: Kind) -> Option<Body> {
    let body = Body::parse(kind, serde_json::from_slice(bytes).ok()?)?;
    (body.key() == key).then_some(body)
}

impl Service<'_> {
    pub(crate) async fn sign_intents(&self, intents: &OriginIntents) -> Result<bool, HandlerError> {
        let mut signed = false;
        for start in intents.starts() {
            if !self.scope(&start) {
                continue;
            }
            let Some(expected) = start.witness(self.machine) else {
                continue;
            };
            let applied = self.applied();
            let position = start.start_position();
            if position > applied || !self.membership.ready(applied) {
                continue;
            }
            let episode = match expected {
                Some(ep) => {
                    (self.membership.episode_at(start.signer(), position) == Some(ep)).then_some(ep)
                }
                None => self
                    .membership
                    .first_admitted(start.signer(), position, applied),
            };
            let Some(episode) =
                episode.filter(|ep| self.membership.own_signing_ep(applied) == Some(*ep))
            else {
                continue;
            };
            if let Some(hold) = intents.hold(&start) {
                self.sign_origin(hold, episode).await?;
            }
            self.sign_origin(start, episode).await?;
            signed = true;
        }
        Ok(signed)
    }

    pub(crate) async fn sign_origin(&self, body: Body, episode: u64) -> Result<(), HandlerError> {
        let header = body.header(episode)?;
        if fleet_record::unsealed_size(&header, &body.value)? > ENVELOPE_LIMIT {
            return Err(too_large());
        }
        let bytes = timeout_at(
            self.deadline,
            fleet_record::prepare(self.signer, self.vault, &header, &body.value),
        )
        .await
        .map_err(|_| {
            HandlerError::new("vault_unavailable", "Permission recovery signing timed out")
        })??
        .into_bytes();
        self.verify(None, &body.key(), &bytes)?;
        match self.save(&body, bytes, false).await? {
            RecordOutcome::Stored(_) | RecordOutcome::Ignored => Ok(()),
            _ => Err(hub_not_ready()),
        }
    }
}
