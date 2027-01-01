//! Internal permission recovery operations for the local Connected Devices module.

use entorhinal_catalog::is_hex;
use serde::Deserialize;
use serde_json::Value;
use tokio::time::{timeout_at, Instant};

use crate::{
    hub_identity_log::SharedLog, hub_write::HubSql, HandlerError, ProjectsHandler, RouteKey,
};

mod cleaning;
mod delivery;
mod health;
mod lifecycle;
mod origin;
mod record;
mod relay;
mod service;
#[cfg(test)]
mod tests;

pub(super) use health::Health;
pub(super) use lifecycle::{finish, finished, status, RecoveryPoll, StatusLookup};
pub(super) use origin::hold_intent;
pub(super) use origin::{origin_intents, OriginIntents};
pub(super) use record::Body;
pub(super) use relay::writer_unknown;
pub(super) use service::{snapshot, Proof, Service};

pub(super) const PUBLISH: &str = "hub.recovery_publish";
pub(super) const READ: &str = "hub.recovery_read";
pub(super) const WITNESS: &str = "hub.recovery_witness";
pub(super) const OUTGOING: &str = "hub.recovery_outgoing";
pub(super) const INGEST: &str = "hub.recovery_ingest_envelope";
pub(super) const WATCH: &str = "hub.recovery_watch";
pub(super) const METHODS: &[&str] = &[PUBLISH, READ, WITNESS, OUTGOING, INGEST, WATCH];
pub(super) const RESERVE: u64 = 4 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) struct Quota {
    pub remaining: u64,
    pub sequence: u64,
}

#[async_trait::async_trait]
pub(super) trait Bucket: Send + Sync {
    #[cfg(test)]
    fn scripted_preflight_size(&self) -> Option<usize> {
        None
    }
    async fn entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<crate::hub_transport::KvEntry>, HandlerError>;
    async fn get(&self, key: &str, deadline: Instant) -> Result<Option<Vec<u8>>, HandlerError> {
        Ok(self
            .entry(key, deadline)
            .await?
            .and_then(|entry| entry.value))
    }
    async fn delete(&self, key: &str, expected: u64, deadline: Instant)
        -> Result<(), HandlerError>;
    async fn keys(
        &self,
        prefix: &str,
        limit: usize,
        deadline: Instant,
    ) -> Result<Vec<String>, HandlerError>;
    async fn quota(&self, deadline: Instant) -> Result<Quota, HandlerError>;
    fn write_bytes(&self, key: &str, envelope: usize, quota: Quota) -> u64;
    /// False means the stream or key compare-and-swap failed; check both again.
    async fn create(
        &self,
        key: &str,
        bytes: Vec<u8>,
        quota: Quota,
        deadline: Instant,
    ) -> Result<bool, HandlerError>;
}

pub(super) fn hub_not_ready() -> HandlerError {
    HandlerError::new(
        "hub_not_ready",
        "Permission recovery could not confirm the installed hub bucket",
    )
}

pub(super) fn not_ready() -> HandlerError {
    HandlerError::new(
        "not_ready",
        "The verified permission recovery record is not ready",
    )
}

pub(super) fn invalid_params() -> HandlerError {
    HandlerError::new("invalid_params", "Invalid permission recovery request")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishParams {
    incident_id: String,
    recovery_id: String,
    kind: record::Kind,
    body: Value,
    #[serde(default)]
    check_only: bool,
    #[serde(default, deserialize_with = "non_null_integer")]
    total_bytes_needed: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadParams {
    incident_id: String,
    recovery_id: String,
    signer: String,
    #[serde(default, deserialize_with = "non_null_integer")]
    index: Option<u64>,
}

fn non_null_integer<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    let value = u64::deserialize(d)?;
    if value > entorhinal_catalog::MAX_SAFE_INTEGER {
        return Err(serde::de::Error::custom(
            "integer exceeds the JSON safe range",
        ));
    }
    Ok(Some(value))
}

pub(super) enum Request {
    Publish {
        incident_id: String,
        recovery_id: String,
        body: Body,
        check_only: bool,
        total_bytes_needed: u64,
    },
    Read(ReadParams),
    Witness(ReadParams),
    Outgoing(relay::Outgoing),
    Ingest(relay::Ingest),
}

impl Request {
    pub(super) fn decode(method: &str, params: Value) -> Result<Self, HandlerError> {
        if method == OUTGOING {
            return relay::Outgoing::decode(params).map(Self::Outgoing);
        }
        if method == INGEST {
            return relay::Ingest::decode(params).map(Self::Ingest);
        }
        if method == PUBLISH {
            let p: PublishParams = serde_json::from_value(params).map_err(|_| invalid_params())?;
            if !is_hex(&p.incident_id, 32)
                || !is_hex(&p.recovery_id, 64)
                || !matches!(
                    p.kind,
                    record::Kind::Page | record::Kind::Receipt | record::Kind::Done
                )
            {
                return Err(invalid_params());
            }
            let body = Body::parse(p.kind, p.body).ok_or_else(invalid_params)?;
            return Ok(Self::Publish {
                incident_id: p.incident_id,
                recovery_id: p.recovery_id,
                body,
                check_only: p.check_only,
                total_bytes_needed: p.total_bytes_needed.unwrap_or(0),
            });
        }
        let p: ReadParams = serde_json::from_value(params).map_err(|_| invalid_params())?;
        if !is_hex(&p.incident_id, 32)
            || !is_hex(&p.recovery_id, 64)
            || !is_hex(&p.signer, 32)
            || p.index.is_some_and(|i| {
                i >= entorhinal_core::hub_recovery::PAGE_LIMIT || method == WITNESS
            })
        {
            return Err(invalid_params());
        }
        Ok(if method == READ {
            Self::Read(p)
        } else {
            Self::Witness(p)
        })
    }
}

impl ProjectsHandler {
    pub(super) async fn serve_recovery(
        &self,
        method: &str,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admit(method, route)?;
        let request = Request::decode(method, params)?;
        let deadline = received + crate::catch_up::READ_DEADLINE;
        let log = self.hub_shared_log.lock().unwrap().clone();
        let sql = self.served_hub_sql();
        let run = async {
            if matches!(method, PUBLISH | INGEST) {
                let writer = sql.recovery_writer().clone();
                let registration = admission.disconnected.clone();
                // Once signing starts, keep the writer until the SQLite save
                // settles, even if the caller loses its route before the reply.
                tokio::spawn(async move {
                    let _guard = timeout_at(deadline, writer.lock())
                        .await
                        .map_err(|_| hub_not_ready())?;
                    if registration.is_cancelled() {
                        return Err(stale_registration());
                    }
                    dispatch(log, request, sql, deadline).await
                })
                .await
                .map_err(|_| hub_not_ready())?
            } else {
                dispatch(log, request, sql, deadline).await
            }
        };
        let result = tokio::select! {
            biased;
            _ = admission.disconnected.cancelled() => Err(stale_registration()),
            result = run => result,
        }?;
        crate::encode_result(result)
    }
}

fn stale_registration() -> HandlerError {
    HandlerError::new(
        "caller_forbidden",
        "Connected Devices registration is no longer live",
    )
}

async fn dispatch(
    log: Option<std::sync::Arc<dyn SharedLog>>,
    request: Request,
    sql: HubSql,
    deadline: Instant,
) -> Result<Value, HandlerError> {
    if let Some(log) = log {
        return log.recovery(request, sql, deadline).await;
    }
    match request {
        Request::Publish {
            incident_id,
            recovery_id,
            ..
        } => {
            let prefix = record::start_prefix(&incident_id, &recovery_id);
            let known = sql
                .run(deadline, "hub_recovery_start_known", move |store| {
                    Ok(!store.hub_recovery_keys(&prefix, 1)?.is_empty())
                })
                .await?;
            Err(if known {
                hub_not_ready()
            } else {
                service::unknown_start()
            })
        }
        Request::Read(_) => Err(not_ready()),
        Request::Witness(_) => service::unknown(&sql, deadline).await,
        Request::Outgoing(_) => Err(not_ready()),
        Request::Ingest(_) => Err(hub_not_ready()),
    }
}
