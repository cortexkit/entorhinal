//! Entorhinal's cut operations on engram's `session-door` internal service.
//!
//! Calls move operations including release of a finished cut's reservation.
//! Replies include progress and failure detail for the move driver.
//!
//! The move driver owns call ordering and retries refusals. This client settles
//! lost transport replies with status before repeating the identical request.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use subc_protocol::RouteTarget;

use crate::log_client::{LogConnector, LogTransport, SubcConnector, TransportError};

pub(crate) const SERVICE_ID: &str = "session-door";
pub(crate) const ARCHIVE_PROTECTION: &str = "archive.protection";
pub(crate) const OPS: [&str; 8] = [
    "cut.seal",
    "cut.status",
    "cut.read",
    "cut.handoff",
    "cut.takeover",
    "cut.abort",
    "cut.accept",
    "cut.release",
];
pub(crate) const ITEM_CAP: usize = 1024;
/// Discards one waiting stream of a retired Fonso for the module that owns
/// it. Admitted only for entorhinal; not tied to a cut.
pub(crate) const DISCARD_WAITING: &str = "cut.discard_waiting";

/// The `cut.discard_waiting` reply: the stream's floor after the discard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DiscardWaitingReply {
    pub(crate) floor: u64,
}

pub(crate) fn route_target() -> RouteTarget {
    RouteTarget::InternalService {
        module_id: "engram".into(),
        service_id: SERVICE_ID.into(),
    }
}

pub(crate) fn valid_cut_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// Engram's replies may gain members, so the reply types (and `CutItem`, which
// `cut.read` returns) ignore members they don't know. A strict reply type turned
// one extra member into a decode failure that the client could only report as
// an unknown outcome, so a published move retried `cut.seal` forever. Request
// types stay strict: entorhinal writes them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CutItem {
    #[serde(rename = "sessionRef")]
    pub(crate) session_ref: String,
    pub(crate) stream: String,
    #[serde(rename = "endOffset")]
    pub(crate) end_offset: u64,
    pub(crate) digest: String,
    /// The stream's trim floor as `cut.read` reports it: the lowest offset
    /// still stored. Absent from older cuts, where it reads as 0, and never
    /// sent in a seal request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) floor: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CutRequest {
    #[serde(rename = "cutId")]
    pub(crate) cut_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReleaseRequest {
    pub(crate) cut_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) keep_copy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SealRequest {
    #[serde(rename = "cutId")]
    pub(crate) cut_id: String,
    #[serde(rename = "agentId", skip_serializing_if = "Option::is_none")]
    pub(crate) agent_id: Option<String>,
    #[serde(rename = "claimEpoch", skip_serializing_if = "Option::is_none")]
    pub(crate) claim_epoch: Option<u64>,
    pub(crate) items: Vec<CutItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) receiver: Option<String>,
    /// Seals the cut into a local `.ckagent` file instead of uploading it for
    /// a receiver. Engram refuses a seal that carries both `receiver` and
    /// `archive`. The archive's id is this seal's `cutId`: engram names the
    /// file after the sealing cut, and no reply carries a separate id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) archive: Option<SealArchive>,
}

/// Engram's one-use archive ticket, a bearer secret that stands in for the
/// person's archive password. `Debug` never prints it, so a request logged
/// with `{:?}` cannot leak it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct ArchiveTicket(pub(crate) String);

impl std::fmt::Debug for ArchiveTicket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ArchiveTicket(<redacted>)")
    }
}

/// The `archive` member of an archive `cut.seal`. A computer with cloud backup
/// omits `ticket` and engram writes the file under the account's keys; a
/// computer without backup must send a password ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SealArchive {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ticket: Option<ArchiveTicket>,
    pub(crate) label: ArchiveLabel,
}

/// The label engram seals into the archive's encrypted manifest and shows the
/// app in `archive.list` and restore tickets. Engram decodes it strictly, with
/// exactly these members, and refuses anything else as `invalid_request`
/// naming `archive.label`. So the label holds display data only: anything
/// entorhinal needs back on restore has to travel in a sealed cut item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ArchiveLabel {
    pub(crate) agent_id: String,
    pub(crate) name: String,
    /// Required by engram, unlike the optional avatar fingerprint.
    pub(crate) computer_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) avatar_fingerprint: Option<String>,
    pub(crate) participants: Vec<ArchiveParticipant>,
}

/// One participant in an archive label: a module and a single format string.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArchiveParticipant {
    pub(crate) module: String,
    pub(crate) format: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SealedCut {
    pub(crate) manifest_sha256: String,
    pub(crate) sealed_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TakeoverRequest {
    pub(crate) cut_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) author: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) manifest_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) sealed_key: Option<String>,
    /// Restores from a local archive file instead of a hub cut. `cutId` is a
    /// fresh restore cut, never the archive id, and the hub members above
    /// stay absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) archive: Option<TakeoverArchive>,
}

/// The `archive` member of a restore `cut.takeover`. Account-key archives take
/// no ticket; password archives need a restore ticket for that file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TakeoverArchive {
    pub(crate) archive_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ticket: Option<ArchiveTicket>,
}

impl From<CutRequest> for TakeoverRequest {
    fn from(cut: CutRequest) -> Self {
        Self {
            cut_id: cut.cut_id,
            author: None,
            manifest_sha256: None,
            sealed_key: None,
            archive: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op")]
pub(crate) enum Request {
    #[serde(rename = "cut.seal")]
    Seal(SealRequest),
    #[serde(rename = "cut.status")]
    Status(CutRequest),
    #[serde(rename = "cut.read")]
    Read(CutRequest),
    #[serde(rename = "cut.handoff")]
    Handoff(CutRequest),
    #[serde(rename = "cut.takeover")]
    Takeover(TakeoverRequest),
    #[serde(rename = "cut.abort")]
    Abort(CutRequest),
    #[serde(rename = "cut.accept")]
    Accept(CutRequest),
    #[serde(rename = "cut.release")]
    Release(ReleaseRequest),
}

impl Request {
    pub(crate) fn op(&self) -> &'static str {
        match self {
            Self::Seal(_) => OPS[0],
            Self::Status(_) => OPS[1],
            Self::Read(_) => OPS[2],
            Self::Handoff(_) => OPS[3],
            Self::Takeover(_) => OPS[4],
            Self::Abort(_) => OPS[5],
            Self::Accept(_) => OPS[6],
            Self::Release(_) => OPS[7],
        }
    }

    pub(crate) fn cut_id(&self) -> &str {
        match self {
            Self::Seal(request) => &request.cut_id,
            Self::Takeover(request) => &request.cut_id,
            Self::Status(request)
            | Self::Read(request)
            | Self::Handoff(request)
            | Self::Abort(request)
            | Self::Accept(request) => &request.cut_id,
            Self::Release(request) => &request.cut_id,
        }
    }

    fn is_archive_protection_call(&self) -> bool {
        match self {
            Self::Seal(request) => request.archive.is_some(),
            Self::Takeover(request) => request.archive.is_some(),
            _ => false,
        }
    }

    fn archive_ticket(&self) -> Option<&ArchiveTicket> {
        match self {
            Self::Seal(request) => request.archive.as_ref()?.ticket.as_ref(),
            Self::Takeover(request) => request.archive.as_ref()?.ticket.as_ref(),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SealState {
    Pending,
    Published,
    Sealed,
    Failed,
    Aborted,
    /// An archive cut after `cut.release`.
    Released,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum HandoffState {
    NotStarted,
    InProgress,
    Released,
    TakenOver,
    Aborted,
    Failed,
    /// Terminal: the recorded local lease is gone and the cloud lease will
    /// expire on its own. A released archive cut reports it.
    Expiring,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TakeoverState {
    NotStarted,
    InProgress,
    Taken,
    Failed,
    /// A receiver cut after `cut.abort`, as engram's status reports it.
    Aborted,
}

/// The nested `archive.state` of an archive cut's seal and status replies.
/// `written` means the file passed read-back and is visible to archive
/// operations; only then does `cut.release` succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ArchiveWriteState {
    Writing,
    Written,
    Failed,
}

/// Engram's archive write progress. On `failed`, `code` is `disk_full`,
/// `verify_failed`, `interrupted` or `cut_history_untrusted`; `detail`, when
/// present, names the failing stage (a string such as `"fsync"` or
/// `"account"`); and `message`, when present, is a sentence for the person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ArchiveProgress {
    pub(crate) state: ArchiveWriteState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) message: Option<String>,
}

// The serving handler returns the full local status from cut.seal.
pub(crate) type SealReply = StatusReply;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StatusReply {
    pub(crate) state: SealState,
    #[serde(rename = "manifestSha256", skip_serializing_if = "Option::is_none")]
    pub(crate) manifest_sha256: Option<String>,
    #[serde(rename = "sealedKey", skip_serializing_if = "Option::is_none")]
    pub(crate) sealed_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) handoff: Option<HandoffReply>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) takeover: Option<TakeoverProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) failure: Option<Value>,
    /// Present only on an archive cut.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) archive: Option<ArchiveProgress>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct HubStatusReply {
    #[serde(flatten)]
    pub(crate) status: StatusReply,
    pub(crate) upload: Option<UploadProgress>,
    pub(crate) takeover: Option<HubTakeover>,
}

impl HubStatusReply {
    /// The failed upload's code, detail and message for the person. Older
    /// Backup and Restore builds put these under top-level `failure` instead of
    /// `upload`, so fall back there when `upload` leaves them out.
    pub(crate) fn upload_failure(&self) -> Option<(&str, Option<&Value>, Option<&str>)> {
        let upload = self
            .upload
            .as_ref()
            .filter(|upload| upload.state == "failed")?;
        let fallback = self.status.failure.as_ref();
        let code = upload
            .code
            .as_deref()
            .or_else(|| fallback.and_then(|f| f.get("code")).and_then(Value::as_str))
            .unwrap_or("failed");
        let detail = upload.detail.as_ref().or_else(|| {
            fallback
                .and_then(|f| f.get("detail"))
                .filter(|v| !v.is_null())
        });
        let message = upload.message.as_deref().or_else(|| {
            fallback
                .and_then(|f| f.get("message"))
                .and_then(Value::as_str)
        });
        Some((code, detail, message))
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct UploadProgress {
    state: String,
    code: Option<String>,
    detail: Option<Value>,
    message: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct HubTakeover {
    // cut.takeover returns the state directly; cut.status nests it under takeover.
    #[serde(alias = "takeover")]
    pub(crate) state: TakeoverState,
    pub(crate) code: Option<String>,
    pub(crate) detail: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReadReply {
    pub(crate) items: Vec<CutItem>,
    pub(crate) author: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct HandoffReply {
    pub(crate) state: HandoffState,
    #[serde(rename = "sessionRef", skip_serializing_if = "Option::is_none")]
    pub(crate) session_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TakeoverProgress {
    pub(crate) state: TakeoverState,
    #[serde(rename = "sessionRef", skip_serializing_if = "Option::is_none")]
    pub(crate) session_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TakeoverReply {
    pub(crate) takeover: TakeoverState,
    #[serde(rename = "sessionRef")]
    pub(crate) session_ref: Option<String>,
    pub(crate) code: Option<String>,
    /// A restore takeover copies the archive label's `agentId` here.
    #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
    pub(crate) agent_id: Option<String>,
    /// A restore takeover copies the archive label's participants here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) participants: Option<Vec<TakeoverParticipant>>,
}

/// A label participant as a restore takeover reply returns it. Unlike
/// `ArchiveParticipant`, which entorhinal writes, this ignores members engram
/// may add later.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TakeoverParticipant {
    pub(crate) module: String,
    pub(crate) format: String,
}

/// The member of a cut-bound `session.read` reply that only a restore cut
/// carries: `sourceCutId`, the archive id from the verified file's header,
/// which is the cut that sealed the archive. Hub cuts omit it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct CutReadSource {
    #[serde(rename = "sourceCutId", default)]
    pub(crate) source_cut_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AbortReply {
    pub(crate) handoff: HandoffState,
    pub(crate) state: SealState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ReleaseOutcome {
    Published,
    Aborted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReleaseReply {
    pub(crate) outcome: ReleaseOutcome,
    pub(crate) reservation_dropped: bool,
}

/// The release-shaped answer to a hub move cut's `cut.abort`. Like
/// `ReleaseReply` it tolerates members a newer door adds; the two abort
/// shapes share no required member, so the untagged decode stays unambiguous.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HubAbortReply {
    pub(crate) outcome: HubAbortOutcome,
    pub(crate) reservation_dropped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub(crate) enum HubAbortOutcome {
    Released(ReleaseOutcome),
    Failed(FailedAbortOutcome),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) enum FailedAbortOutcome {
    #[serde(rename = "failed")]
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub(crate) enum AbortResponse {
    Move(AbortReply),
    Hub(HubAbortReply),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AcceptReply {
    pub(crate) lifted: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum DoorError {
    /// `message` is engram's human-readable reason, kept for operator logs and
    /// the move's stored detail. Decisions read only `code` and `detail`.
    Refused {
        code: String,
        detail: Option<Value>,
        message: Option<String>,
    },
    OutcomeUnknown,
    InvalidReply(String),
}

impl DoorError {
    /// Whether engram refused because the older part of a stream was lost or
    /// can't be verified. Trying the same cut again can't bring it back.
    pub(crate) fn cut_history_refused(&self) -> bool {
        matches!(self, Self::Refused { code, .. }
            if matches!(code.as_str(), "cut_history_lost" | "cut_history_untrusted"))
    }

    fn redact_protection_refusal(self, ticket: Option<&ArchiveTicket>) -> Self {
        let history = self.cut_history_refused();
        match self {
            // Only these fixed reason tokens are diagnostic data, never the
            // peer's text or arbitrary detail, which may echo the ticket. The
            // exception is a cut history refusal: its message is written for
            // the person, so it is kept unless it contains the ticket.
            Self::Refused {
                code,
                detail,
                message,
            } => {
                let detail = detail.as_ref().and_then(|detail| {
                    match (code.as_str(), detail["reason"].as_str()) {
                        (
                            "archive_unreadable",
                            Some(reason @ ("account" | "damaged" | "password")),
                        ) => Some(serde_json::json!({"reason":reason})),
                        _ => None,
                    }
                });
                let message = message.filter(|message| {
                    history && ticket.is_none_or(|ticket| !message.contains(&ticket.0))
                });
                Self::Refused {
                    code,
                    detail,
                    message,
                }
            }
            other => other,
        }
    }

    // A cloud outage or handoff_not_covered refusal leaves the cut active, so
    // the move driver can retry without discarding the move.
    pub(crate) fn retryable(&self) -> bool {
        matches!(self, Self::OutcomeUnknown)
            || matches!(self, Self::Refused { code, .. }
                if matches!(code.as_str(), "unavailable" | "handoff_not_covered" | "cut_store_full" | "hub_unavailable"))
    }

    pub(crate) fn code(&self) -> &str {
        match self {
            Self::Refused { code, .. } => code,
            Self::OutcomeUnknown => "unavailable",
            Self::InvalidReply(_) => "door_protocol",
        }
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ArchiveProtection {
    AccountKeys,
    PasswordRequired,
}

#[derive(Clone)]
pub(crate) struct DoorClient {
    connector: Arc<dyn LogConnector>,
    unresolved: Arc<Mutex<BTreeSet<String>>>,
}

impl DoorClient {
    pub(crate) fn new(connector: Arc<dyn LogConnector>) -> Self {
        Self {
            connector,
            unresolved: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    pub(crate) fn production(connector: SubcConnector) -> Self {
        Self::new(Arc::new(DoorConnector(connector)))
    }

    pub(crate) async fn archive_protection(&self) -> Result<Option<ArchiveProtection>, DoorError> {
        #[derive(Deserialize)]
        struct Reply {
            protection: ArchiveProtection,
        }

        let transport = self.connector.connect().await.map_err(map_transport)?;
        match transport
            .call(ARCHIVE_PROTECTION, serde_json::json!({}))
            .await
        {
            Ok(bytes) => serde_json::from_slice::<Envelope<Reply>>(&bytes)
                .map(|reply| Some(reply.result.protection))
                .map_err(|error| DoorError::InvalidReply(error.to_string())),
            Err(TransportError::Refusal { ref code, .. })
                if matches!(code.as_str(), "unknown_method" | "unknown_operation") =>
            {
                Ok(None)
            }
            // A known operation that refuses the caller is not an older door.
            // Do not bypass its refusal and begin freezing data.
            Err(error) => Err(map_transport(error)),
        }
    }

    async fn once<T: DeserializeOwned>(&self, request: &Request) -> Result<T, DoorError> {
        let protected = request.is_archive_protection_call();
        let refusal = |error| {
            let error = map_transport(error);
            if protected {
                error.redact_protection_refusal(request.archive_ticket())
            } else {
                error
            }
        };
        let transport = self.connector.connect().await.map_err(refusal)?;
        let mut params =
            serde_json::to_value(request).map_err(|e| DoorError::InvalidReply(e.to_string()))?;
        params
            .as_object_mut()
            .ok_or_else(|| DoorError::InvalidReply("door request is not an object".into()))?
            .remove("op");
        let bytes = transport
            .call(request.op(), params)
            .await
            .map_err(refusal)?;
        serde_json::from_slice::<Envelope<T>>(&bytes)
            .map(|reply| reply.result)
            .map_err(|error| {
                DoorError::InvalidReply(if protected {
                    "invalid reply to archive protection call".into()
                } else {
                    error.to_string()
                })
            })
    }

    async fn reconcile(&self, cut_id: &str) -> Result<(), DoorError> {
        let request = Request::Status(CutRequest {
            cut_id: cut_id.into(),
        });
        // A missing cut after a lost seal reply is safe to reseal with the same ID.
        // Other refused or malformed status probes leave the outcome unresolved.
        match self.once::<StatusReply>(&request).await {
            Ok(_) => {}
            Err(DoorError::Refused { code, .. }) if code == "not_found" => {}
            Err(_) => return Err(DoorError::OutcomeUnknown),
        }
        self.unresolved.lock().unwrap().remove(cut_id);
        Ok(())
    }

    async fn call<T: DeserializeOwned>(&self, request: Request) -> Result<T, DoorError> {
        let cut_id = request.cut_id();
        let is_status = matches!(request, Request::Status(_));
        if !is_status {
            let unresolved = self.unresolved.lock().unwrap().contains(cut_id);
            if unresolved {
                self.reconcile(cut_id).await?;
            }
        }
        // Status cannot supply the refs whose write restrictions cut.accept lifted.
        // Try at most twice here; the move driver schedules any further retries.
        for _ in 0..2 {
            match self.once(&request).await {
                Err(DoorError::OutcomeUnknown) => {
                    self.unresolved.lock().unwrap().insert(cut_id.into());
                    if !is_status {
                        self.reconcile(cut_id).await?;
                    }
                }
                result => {
                    if is_status
                        && (result.is_ok()
                            || matches!(&result,
                        Err(DoorError::Refused { code, .. }) if code == "not_found"))
                    {
                        self.unresolved.lock().unwrap().remove(cut_id);
                    }
                    return result;
                }
            }
        }
        Err(DoorError::OutcomeUnknown)
    }

    pub(crate) async fn seal(&self, request: &SealRequest) -> Result<SealReply, DoorError> {
        self.call(Request::Seal(request.clone())).await
    }
    pub(crate) async fn status(&self, cut: &CutRequest) -> Result<StatusReply, DoorError> {
        self.call(Request::Status(cut.clone())).await
    }
    pub(crate) async fn seal_hub(
        &self,
        request: &SealRequest,
    ) -> Result<HubStatusReply, DoorError> {
        self.call(Request::Seal(request.clone())).await
    }
    pub(crate) async fn status_hub(&self, cut: &CutRequest) -> Result<HubStatusReply, DoorError> {
        self.call(Request::Status(cut.clone())).await
    }
    pub(crate) async fn read(&self, cut: &CutRequest) -> Result<ReadReply, DoorError> {
        self.call(Request::Read(cut.clone())).await
    }
    pub(crate) async fn session(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        debug_assert!(matches!(
            method,
            "session.admit" | "session.cover" | "session.read"
        ));
        let transport = self.connector.connect().await.map_err(map_transport)?;
        let bytes = transport
            .call(method, params)
            .await
            .map_err(map_transport)?;
        serde_json::from_slice::<Envelope<Value>>(&bytes)
            .map(|reply| reply.result)
            .map_err(|error| DoorError::InvalidReply(error.to_string()))
    }
    pub(crate) async fn handoff(&self, cut: &CutRequest) -> Result<HandoffReply, DoorError> {
        self.call(Request::Handoff(cut.clone())).await
    }
    pub(crate) async fn takeover(&self, cut: &CutRequest) -> Result<TakeoverReply, DoorError> {
        self.call(Request::Takeover(cut.clone().into())).await
    }
    pub(crate) async fn takeover_hub(
        &self,
        cut_id: &str,
        author: &str,
        cut: &SealedCut,
    ) -> Result<HubTakeover, DoorError> {
        self.call(Request::Takeover(TakeoverRequest {
            cut_id: cut_id.into(),
            author: Some(author.into()),
            manifest_sha256: Some(cut.manifest_sha256.clone()),
            sealed_key: Some(cut.sealed_key.clone()),
            archive: None,
        }))
        .await
    }
    /// Starts or replays a restore from a local archive file under the fresh
    /// restore cut `cut_id`. A replay must resend the same archive id and
    /// ticket: engram refuses a changed one as `id_reused`.
    pub(crate) async fn takeover_archive(
        &self,
        cut_id: &str,
        archive: &TakeoverArchive,
    ) -> Result<TakeoverReply, DoorError> {
        self.call(Request::Takeover(TakeoverRequest {
            cut_id: cut_id.into(),
            author: None,
            manifest_sha256: None,
            sealed_key: None,
            archive: Some(archive.clone()),
        }))
        .await
    }
    pub(crate) async fn abort(&self, cut: &CutRequest) -> Result<AbortResponse, DoorError> {
        self.call(Request::Abort(cut.clone())).await
    }
    /// Aborts an archive or restore cut. Engram answers these with the
    /// release shape `{outcome, reservationDropped}`.
    pub(crate) async fn abort_archive(&self, cut: &CutRequest) -> Result<ReleaseReply, DoorError> {
        self.call(Request::Abort(cut.clone())).await
    }
    pub(crate) async fn accept(&self, cut: &CutRequest) -> Result<AcceptReply, DoorError> {
        self.call(Request::Accept(cut.clone())).await
    }
    pub(crate) async fn release(&self, cut: &CutRequest) -> Result<ReleaseReply, DoorError> {
        self.release_with_copy(cut, false).await
    }

    pub(crate) async fn release_with_copy(
        &self,
        cut: &CutRequest,
        keep_copy: bool,
    ) -> Result<ReleaseReply, DoorError> {
        // Release is idempotent and status cannot recover its stored outcome.
        // Leave retries to the durable releaser instead of probing cut.status.
        self.once(&Request::Release(ReleaseRequest {
            cut_id: cut.cut_id.clone(),
            keep_copy,
        }))
        .await
    }
    /// Discards a waiting stream that a move delivered for `module` and that
    /// module never wrote to here. An exact repeat answers the same reply; a
    /// stream the module owns now, or that no move delivered, refuses
    /// `not_waiting`. The caller schedules retries: nothing here is cut-bound,
    /// so a lost reply is not probed with `cut.status`.
    pub(crate) async fn discard_waiting(
        &self,
        session_ref: &str,
        module: &str,
    ) -> Result<DiscardWaitingReply, DoorError> {
        let transport = self.connector.connect().await.map_err(map_transport)?;
        let bytes = transport
            .call(
                DISCARD_WAITING,
                serde_json::json!({"module":module,"sessionRef":session_ref}),
            )
            .await
            .map_err(map_transport)?;
        serde_json::from_slice::<Envelope<DiscardWaitingReply>>(&bytes)
            .map(|reply| reply.result)
            .map_err(|error| DoorError::InvalidReply(error.to_string()))
    }
}

fn map_transport(error: TransportError) -> DoorError {
    match error {
        TransportError::Refusal {
            code,
            detail,
            message,
        } => DoorError::Refused {
            code,
            detail,
            message,
        },
        TransportError::Unavailable | TransportError::NoReply => DoorError::OutcomeUnknown,
    }
}

struct DoorConnector(SubcConnector);

#[async_trait]
impl LogConnector for DoorConnector {
    async fn connect(&self) -> Result<Arc<dyn LogTransport>, TransportError> {
        self.0
            .open_internal_service(route_target(), "agent-move")
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::VecDeque;

    const ID: &str = "00112233445566778899aabbccddeeff";
    const REF: &str = "11111111111111111111111111111111";
    const DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn cut() -> CutRequest {
        CutRequest { cut_id: ID.into() }
    }
    fn seal() -> SealRequest {
        SealRequest {
            agent_id: None,
            claim_epoch: None,
            receiver: None,
            archive: None,
            cut_id: ID.into(),
            items: vec![CutItem {
                session_ref: REF.into(),
                stream: "reserved:broca".into(),
                end_offset: 42,
                digest: DIGEST.into(),
                floor: None,
            }],
        }
    }

    struct Stub {
        replies: Mutex<VecDeque<Result<Vec<u8>, TransportError>>>,
        calls: Mutex<Vec<(String, Value)>>,
    }
    impl Stub {
        fn new(replies: Vec<Result<Vec<u8>, TransportError>>) -> Arc<Self> {
            Arc::new(Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(vec![]),
            })
        }
        fn client(self: &Arc<Self>) -> DoorClient {
            DoorClient::new(Arc::new(Connector(self.clone())))
        }
    }
    struct Connector(Arc<Stub>);
    #[async_trait]
    impl LogConnector for Connector {
        async fn connect(&self) -> Result<Arc<dyn LogTransport>, TransportError> {
            Ok(self.0.clone())
        }
    }
    #[async_trait]
    impl LogTransport for Stub {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
            self.calls.lock().unwrap().push((method.into(), params));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected door call")
        }
    }
    fn reply(text: &str) -> Result<Vec<u8>, TransportError> {
        Ok(text.as_bytes().to_vec())
    }
    fn refusal(code: &str) -> TransportError {
        TransportError::Refusal {
            code: code.into(),
            detail: None,
            message: None,
        }
    }

    #[test]
    fn cut_ids_are_16_bytes_in_lowercase_hex() {
        assert!(valid_cut_id("00112233445566778899aabbccddeeff"));
        for invalid in [
            "",
            "a",
            "00112233445566778899AABBCCDDEEFF",
            "00112233445566778899aabbccddeefg",
        ] {
            assert!(!valid_cut_id(invalid));
        }
    }

    #[test]
    fn route_is_engrams_session_door_internal_service() {
        assert_eq!(
            route_target(),
            RouteTarget::InternalService {
                module_id: "engram".into(),
                service_id: "session-door".into(),
            }
        );
    }

    #[test]
    fn failed_is_an_abort_outcome_but_not_a_release_outcome() {
        let body = json!({"outcome":"failed","reservationDropped":true});
        assert!(matches!(
            serde_json::from_value::<AbortResponse>(body.clone()),
            Ok(AbortResponse::Hub(_))
        ));
        assert!(serde_json::from_value::<ReleaseReply>(body).is_err());
    }

    #[test]
    fn hub_status_upload_failure_falls_back_to_top_level_failure() {
        let fallback_only: HubStatusReply = serde_json::from_value(json!({
            "state": "failed",
            "upload": { "state": "failed" },
            "failure": {
                "code": "cut_store_full",
                "detail": { "limit": 100 },
                "message": "The hub store is full."
            }
        }))
        .unwrap();
        assert_eq!(
            fallback_only.upload_failure(),
            Some((
                "cut_store_full",
                Some(&json!({ "limit": 100 })),
                Some("The hub store is full."),
            ))
        );

        let upload_wins: HubStatusReply = serde_json::from_value(json!({
            "state": "failed",
            "upload": {
                "state": "failed",
                "code": "not_granted",
                "detail": { "scope": "hub" },
                "message": "Upload permission was removed."
            },
            "failure": {
                "code": "ignored",
                "detail": { "scope": "old" },
                "message": "Ignored fallback."
            }
        }))
        .unwrap();
        assert_eq!(
            upload_wins.upload_failure(),
            Some((
                "not_granted",
                Some(&json!({ "scope": "hub" })),
                Some("Upload permission was removed."),
            ))
        );

        let not_failed: HubStatusReply = serde_json::from_value(json!({
            "state": "sealed",
            "upload": { "state": "in_progress" },
            "failure": { "code": "ignored" }
        }))
        .unwrap();
        assert_eq!(not_failed.upload_failure(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn move_ops_match_literal_handler_wire_fixtures() {
        // Literal handler replies pin the wire independently of the in-tree fake,
        // so a matching serialization mistake in both implementations cannot pass.
        let stub = Stub::new(vec![
            reply(r#"{"result":{"state":"pending","handoff":{"state":"not_started"}}}"#),
            reply(
                r#"{"result":{"state":"failed","handoff":{"state":"not_started"},"failure":{"sessionRef":"11111111111111111111111111111111","code":"cut_end_stale"}}}"#,
            ),
            reply(
                r#"{"result":{"items":[{"sessionRef":"11111111111111111111111111111111","stream":"reserved:broca","endOffset":42,"digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}],"author":"22222222222222222222222222222222"}}"#,
            ),
            reply(
                r#"{"result":{"state":"failed","sessionRef":"11111111111111111111111111111111","code":"handoff_not_covered"}}"#,
            ),
            reply(r#"{"result":{"takeover":"in_progress","sessionRef":null,"code":null}}"#),
            reply(r#"{"result":{"handoff":"aborted","state":"published"}}"#),
            reply(r#"{"result":{"lifted":["11111111111111111111111111111111"]}}"#),
            reply(r#"{"result":{"outcome":"published","reservationDropped":false}}"#),
        ]);
        let client = stub.client();
        let sealed = client.seal(&seal()).await.unwrap();
        assert_eq!(sealed.state, SealState::Pending);
        assert_eq!(sealed.handoff.unwrap().state, HandoffState::NotStarted);
        let status = client.status(&cut()).await.unwrap();
        assert_eq!(status.state, SealState::Failed);
        assert_eq!(status.failure.unwrap()["code"], "cut_end_stale");
        let read = client.read(&cut()).await.unwrap();
        assert_eq!(read.items, seal().items);
        assert_eq!(read.author, "22222222222222222222222222222222");
        let handoff = client.handoff(&cut()).await.unwrap();
        assert_eq!(handoff.state, HandoffState::Failed);
        assert_eq!(handoff.code.as_deref(), Some("handoff_not_covered"));
        assert_eq!(handoff.session_ref.as_deref(), Some(REF));
        assert_eq!(
            client.takeover(&cut()).await.unwrap().takeover,
            TakeoverState::InProgress
        );
        assert_eq!(
            client.abort(&cut()).await.unwrap(),
            AbortResponse::Move(AbortReply {
                handoff: HandoffState::Aborted,
                state: SealState::Published
            })
        );
        assert_eq!(client.accept(&cut()).await.unwrap().lifted, vec![REF]);
        assert_eq!(
            client.release(&cut()).await.unwrap(),
            ReleaseReply {
                outcome: ReleaseOutcome::Published,
                reservation_dropped: false,
            }
        );
        let calls = stub.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            OPS
        );
        assert_eq!(
            calls[0].1,
            json!({"cutId":"00112233445566778899aabbccddeeff","items":[{"sessionRef":"11111111111111111111111111111111","stream":"reserved:broca","endOffset":42,"digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]})
        );
        for (_, params) in calls.iter().skip(1) {
            assert_eq!(*params, json!({"cutId":"00112233445566778899aabbccddeeff"}));
        }
    }

    #[test]
    fn status_states_are_strict_and_extra_members_are_ignored() {
        for state in ["pending", "published", "failed", "aborted"] {
            let _: StatusReply = serde_json::from_value(json!({"state":state})).unwrap();
        }
        for state in [
            "not_started",
            "in_progress",
            "released",
            "taken_over",
            "aborted",
            "failed",
        ] {
            let _: StatusReply =
                serde_json::from_value(json!({"state":"published","handoff":{"state":state}}))
                    .unwrap();
        }
        for state in ["not_started", "in_progress", "taken", "failed"] {
            let _: StatusReply =
                serde_json::from_value(json!({"state":"published","takeover":{"state":state}}))
                    .unwrap();
        }
        for invalid in [
            json!({"state":"other"}),
            json!({"state":"published","handoff":"released"}),
        ] {
            assert!(serde_json::from_value::<StatusReply>(invalid).is_err());
        }
        // Members engram adds later are ignored, at the top level and inside
        // progress objects; only the known members drive decisions.
        let tolerant: StatusReply = serde_json::from_value(json!({
            "state":"published","publish_sent":true,"fenced":true,
            "handoff":{"state":"released","extra":true}
        }))
        .unwrap();
        assert_eq!(tolerant.state, SealState::Published);
        assert_eq!(tolerant.handoff.unwrap().state, HandoffState::Released);
        assert!(
            serde_json::from_value::<SealRequest>(json!({"cutId":ID,"items":[],"extra":true}))
                .is_err()
        );
    }

    #[tokio::test]
    async fn every_unknown_op_probes_status_then_repeats_identical_request() {
        let requests = [
            Request::Seal(seal()),
            Request::Read(cut()),
            Request::Handoff(cut()),
            Request::Takeover(cut().into()),
            Request::Abort(cut()),
            Request::Accept(cut()),
        ];
        for request in requests {
            let stub = Stub::new(vec![
                Err(TransportError::NoReply),
                reply(r#"{"result":{"state":"published"}}"#),
                reply(r#"{"result":{"ok":true}}"#),
            ]);
            let result: Value = stub.client().call(request.clone()).await.unwrap();
            assert_eq!(result, json!({"ok":true}));
            let calls = stub.calls.lock().unwrap();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[0], calls[2]);
            assert_eq!(calls[0].0, request.op());
            assert_eq!(calls[1], ("cut.status".into(), json!({"cutId":ID})));
        }
    }

    #[tokio::test]
    async fn lost_seal_reply_resolves_when_status_carries_extra_members() {
        // The first seal reply is lost, so the client probes cut.status before
        // resealing. A status reply with members this client doesn't know must
        // still resolve the cut, or the move retries cut.seal forever.
        let stub = Stub::new(vec![
            Err(TransportError::NoReply),
            reply(r#"{"result":{"state":"published","publish_sent":true,"items":[]}}"#),
            reply(r#"{"result":{"state":"published","author":"d1d4c9b7"}}"#),
        ]);
        let sealed = stub.client().seal(&seal()).await.unwrap();
        assert_eq!(sealed.state, SealState::Published);
        let calls = stub.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            ["cut.seal", "cut.status", "cut.seal"]
        );
    }

    #[tokio::test]
    async fn failed_status_probe_keeps_cut_unresolved_across_client_clones() {
        let stub = Stub::new(vec![
            Err(TransportError::Unavailable),
            Err(refusal("unavailable")),
            reply(r#"{"result":{"state":"published"}}"#),
            reply(r#"{"result":{"handoff":"aborted","state":"published"}}"#),
        ]);
        let client = stub.client();
        assert_eq!(
            client.seal(&seal()).await.unwrap_err(),
            DoorError::OutcomeUnknown
        );
        client.clone().abort(&cut()).await.unwrap();
        let calls = stub.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            ["cut.seal", "cut.status", "cut.status", "cut.abort"]
        );
    }

    #[tokio::test]
    async fn unknown_seal_without_local_row_resolves_not_found_then_resends() {
        let stub = Stub::new(vec![
            Err(TransportError::NoReply),
            Err(refusal("not_found")),
            reply(r#"{"result":{"state":"pending"}}"#),
        ]);
        assert_eq!(
            stub.client().seal(&seal()).await.unwrap().state,
            SealState::Pending
        );
        let calls = stub.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0], calls[2]);
        assert_eq!(calls[1].0, "cut.status");
    }

    #[tokio::test]
    async fn recovery_is_bounded_and_status_retries_itself() {
        let stub = Stub::new(vec![
            Err(TransportError::NoReply),
            reply(r#"{"result":{"state":"pending"}}"#),
            Err(TransportError::NoReply),
            reply(r#"{"result":{"state":"pending"}}"#),
        ]);
        assert_eq!(
            stub.client().seal(&seal()).await.unwrap_err(),
            DoorError::OutcomeUnknown
        );
        assert_eq!(stub.calls.lock().unwrap().len(), 4);
        let stub = Stub::new(vec![
            Err(TransportError::NoReply),
            reply(r#"{"result":{"state":"published"}}"#),
        ]);
        stub.client().status(&cut()).await.unwrap();
        assert!(stub
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| call.0 == "cut.status"));
    }

    #[tokio::test]
    async fn refusals_keep_code_detail_and_do_not_trigger_transport_recovery() {
        for code in [
            "unavailable",
            "handoff_not_covered",
            "cut_handoff_started",
            "verify_failed",
            "future_code",
        ] {
            let stub = Stub::new(vec![Err(TransportError::Refusal {
                code: code.into(),
                detail: Some(json!({"stream":"reserved:broca"})),
                message: Some("the door said no".into()),
            })]);
            let error = stub.client().handoff(&cut()).await.unwrap_err();
            assert_eq!(
                error,
                DoorError::Refused {
                    code: code.into(),
                    detail: Some(json!({"stream":"reserved:broca"})),
                    message: Some("the door said no".into()),
                }
            );
            assert_eq!(error.code(), code);
            assert_eq!(
                error.retryable(),
                ["unavailable", "handoff_not_covered"].contains(&code)
            );
            assert_eq!(stub.calls.lock().unwrap().len(), 1);
        }
        assert!(DoorError::OutcomeUnknown.retryable());
    }

    #[tokio::test]
    async fn malformed_replies_are_not_successful_operations() {
        for text in [
            r#"{"state":"pending"}"#,
            r#"{"result":{"state":"surprise"}}"#,
            r#"{"result":{"state":"published","handoff":"released"}}"#,
        ] {
            let stub = Stub::new(vec![reply(text)]);
            assert!(matches!(
                stub.client().seal(&seal()).await,
                Err(DoorError::InvalidReply(_))
            ));
        }
    }

    mod engram_discard_waiting_samples {
        //! Engram's `cut.discard_waiting` v1 samples, copied byte for byte into
        //! `tests/fixtures/engram-cut-discard-waiting-v1/` (see SOURCE.txt
        //! there). Each request this client sends must equal the sample's
        //! params, and each reply or refusal must decode as the retire
        //! discard step reads it.

        use super::*;
        use sha2::{Digest, Sha256};
        use std::path::{Path, PathBuf};

        const SUMS_SHA256: &str =
            "c4e7b0032b98fb90ee27503893e621fcf14281f9a062b48f147bc7bb837d795d";

        fn samples_dir() -> PathBuf {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/engram-cut-discard-waiting-v1")
        }

        fn read_bytes(name: &str) -> Vec<u8> {
            std::fs::read(samples_dir().join(name))
                .unwrap_or_else(|error| panic!("{name}: {error}"))
        }

        fn sample(name: &str) -> Value {
            serde_json::from_slice(&read_bytes(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
        }

        /// The frame engram answered the sample's request with.
        fn answer(sample: &Value) -> Result<Vec<u8>, TransportError> {
            match sample.get("error") {
                Some(error) => Err(TransportError::Refusal {
                    code: error["code"].as_str().unwrap().into(),
                    detail: error.get("detail").cloned(),
                    message: error["message"].as_str().map(str::to_owned),
                }),
                None => Ok(serde_json::to_vec(&sample["reply"]).unwrap()),
            }
        }

        #[test]
        fn discard_waiting_samples_match_their_checksums() {
            let sums = read_bytes("SHA256SUMS");
            assert_eq!(format!("{:x}", Sha256::digest(&sums)), SUMS_SHA256);
            let mut listed = BTreeSet::new();
            for line in std::str::from_utf8(&sums).unwrap().lines() {
                let (sum, name) = line.split_once("  ").expect("a SHA256SUMS line");
                assert_eq!(
                    format!("{:x}", Sha256::digest(read_bytes(name))),
                    sum,
                    "{name}"
                );
                listed.insert(name.to_owned());
            }
            let present: BTreeSet<_> = std::fs::read_dir(samples_dir())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name != "SHA256SUMS" && name != "SOURCE.txt")
                .collect();
            assert_eq!(listed, present);
            assert_eq!(listed.len(), 9);
        }

        #[tokio::test]
        async fn discard_waiting_sends_engrams_params_and_decodes_every_answer() {
            for (name, expected) in [
                ("01-waiting.json", Ok(6)),
                ("02-repeated.json", Ok(6)),
                ("03-written-after-import.json", Err(("not_waiting", None))),
                ("04-local-stream.json", Err(("not_waiting", None))),
                ("05-caller-forbidden.json", Err(("caller_forbidden", None))),
                (
                    "06-invalid-module.json",
                    Err(("invalid_request", Some(json!({"field":"module"})))),
                ),
                ("07-unknown-stream.json", Err(("not_waiting", None))),
                ("08-unreleased-cut.json", Err(("trim_cut_reserved", None))),
            ] {
                let sample = sample(name);
                assert_eq!(sample["method"], DISCARD_WAITING, "{name}");
                let stub = Stub::new(vec![answer(&sample)]);
                let result = stub
                    .client()
                    .discard_waiting(
                        sample["params"]["sessionRef"].as_str().unwrap(),
                        sample["params"]["module"].as_str().unwrap(),
                    )
                    .await;
                assert_eq!(
                    stub.calls.lock().unwrap().as_slice(),
                    [(DISCARD_WAITING.to_owned(), sample["params"].clone())],
                    "{name}: request"
                );
                match (result, expected) {
                    (Ok(reply), Ok(floor)) => assert_eq!(reply.floor, floor, "{name}"),
                    (Err(DoorError::Refused { code, detail, .. }), Err((want, want_detail))) => {
                        assert_eq!(code, want, "{name}");
                        assert_eq!(detail, want_detail, "{name}");
                    }
                    (result, _) => panic!("{name}: {result:?}"),
                }
            }
        }
    }

    mod engram_archive_samples {
        //! Engram's archive v1 reply samples, copied byte for byte from engram
        //! 3f82c098 into `tests/fixtures/engram-archive-v1/` (see SOURCE.txt
        //! there). Each sample's `reply.result` goes through the client method
        //! the archive and restore steps call, so a member this client drops,
        //! renames or cannot decode fails here with the sample's name.

        use super::*;
        use sha2::{Digest, Sha256};
        use std::path::{Path, PathBuf};

        const SUMS_SHA256: &str =
            "fc759e4047f53e7225797b16acc06d18046c40391415338483d73ece558abe7d";
        const TICKET: &str = "abababababababababababababababababababababababababababababababab";

        fn samples_dir() -> PathBuf {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/engram-archive-v1")
        }

        fn read_bytes(name: &str) -> Vec<u8> {
            std::fs::read(samples_dir().join(name))
                .unwrap_or_else(|error| panic!("{name}: {error}"))
        }

        fn sample(name: &str) -> Value {
            serde_json::from_slice(&read_bytes(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
        }

        /// The wire bytes engram answered with, for a sample whose reply is a
        /// result envelope, checked against the method the sample names.
        fn result_bytes(name: &str, method: &str) -> Result<Vec<u8>, TransportError> {
            let sample = sample(name);
            assert_eq!(sample["method"], method, "{name}: method");
            assert!(
                sample["reply"].get("result").is_some(),
                "{name}: not a result"
            );
            Ok(serde_json::to_vec(&sample["reply"]).unwrap())
        }

        fn label() -> ArchiveLabel {
            serde_json::from_value(
                sample("ticket-restore.json")["reply"]["result"]["label"].clone(),
            )
            .unwrap()
        }

        #[tokio::test]
        async fn engram_archive_v13_hub_abort_replies_decode() {
            for (name, sample, outcome) in [
                (
                    "abort-hub-failed.json",
                    include_str!("../tests/fixtures/engram-archive-v1.3/abort-hub-failed.json"),
                    HubAbortOutcome::Failed(FailedAbortOutcome::Failed),
                ),
                (
                    "abort-hub-failed-repeat.json",
                    include_str!(
                        "../tests/fixtures/engram-archive-v1.3/abort-hub-failed-repeat.json"
                    ),
                    HubAbortOutcome::Failed(FailedAbortOutcome::Failed),
                ),
                (
                    "abort-hub-aborted.json",
                    include_str!("../tests/fixtures/engram-archive-v1.3/abort-hub-aborted.json"),
                    HubAbortOutcome::Released(ReleaseOutcome::Aborted),
                ),
            ] {
                let record: Value = serde_json::from_str(sample).unwrap();
                assert_eq!(record["method"], "cut.abort", "{name}");
                // Strip the recording wrapper without reserializing the reply.
                let reply = sample.split_once("\"reply\":").unwrap().1.trim();
                let reply = reply.strip_suffix('}').unwrap().trim_end();
                let stub = Stub::new(vec![Ok(reply.as_bytes().to_vec())]);
                assert_eq!(
                    stub.client().abort(&cut()).await.unwrap(),
                    AbortResponse::Hub(HubAbortReply {
                        outcome,
                        reservation_dropped: true,
                    }),
                    "{name}"
                );
                assert_eq!(stub.calls.lock().unwrap()[0].0, "cut.abort", "{name}");
            }
        }

        #[test]
        fn engram_archive_v14_samples_match_their_checksums() {
            for (sample, sum) in [
                (
                    include_bytes!("../tests/fixtures/engram-archive-v1.4/seal-history-lost.json")
                        .as_slice(),
                    "6838d8038b257631e5b248579be77401d90b7ee125a6d73ed850af7334acadf2",
                ),
                (
                    include_bytes!(
                        "../tests/fixtures/engram-archive-v1.4/status-write-history-untrusted.json"
                    )
                    .as_slice(),
                    "a548a14aadf9b4dd0c925f08db85ac56f59c7eb23ad4a62cda23b240f461a628",
                ),
            ] {
                assert_eq!(format!("{:x}", Sha256::digest(sample)), sum);
            }
        }

        #[tokio::test]
        async fn engram_archive_v14_history_failures_keep_their_message() {
            const LOST: &str = "This Fonso can't be moved or archived: the older part of a long conversation was only in the cloud backup, and that has ended. The chat itself goes on working here.";
            const UNTRUSTED: &str = "This Fonso can't be moved or archived: part of the older history of a conversation in the cloud backup couldn't be verified.";

            let recorded: Value = serde_json::from_str(include_str!(
                "../tests/fixtures/engram-archive-v1.4/seal-history-lost.json"
            ))
            .unwrap();
            assert_eq!(recorded["method"], "cut.seal");
            let body = &recorded["reply"];
            let refused = |message: &str| {
                Stub::new(vec![Err(TransportError::Refusal {
                    code: body["code"].as_str().unwrap().into(),
                    detail: Some(body["detail"].clone()),
                    message: Some(message.into()),
                })])
            };
            let message = body["message"].as_str().unwrap();
            let error = refused(message).client().seal(&seal()).await.unwrap_err();
            assert!(!error.retryable());
            assert_eq!(
                error,
                DoorError::Refused {
                    code: "cut_history_lost".into(),
                    detail: Some(json!({"endOffset":22,"sessionRef":"0e".repeat(16),
                        "stream":"reserved:entorhinal"})),
                    message: Some(LOST.into()),
                }
            );

            // A seal that carries an archive ticket drops engram's text, except
            // this sentence, and drops even that if it repeats the ticket.
            let mut archive = seal();
            archive.archive = Some(SealArchive {
                ticket: Some(ArchiveTicket(TICKET.into())),
                label: label(),
            });
            for (sent, kept) in [
                (message.to_owned(), Some(LOST.to_owned())),
                (format!("{message} {TICKET}"), None),
            ] {
                let error = refused(&sent).client().seal(&archive).await.unwrap_err();
                assert_eq!(
                    error,
                    DoorError::Refused {
                        code: "cut_history_lost".into(),
                        detail: None,
                        message: kept,
                    }
                );
            }

            let recorded: Value = serde_json::from_str(include_str!(
                "../tests/fixtures/engram-archive-v1.4/status-write-history-untrusted.json"
            ))
            .unwrap();
            assert_eq!(recorded["method"], "cut.status");
            let stub = Stub::new(vec![Ok(serde_json::to_vec(&recorded["reply"]).unwrap())]);
            assert_eq!(
                stub.client().status(&cut()).await.unwrap().archive,
                Some(ArchiveProgress {
                    state: ArchiveWriteState::Failed,
                    code: Some("cut_history_untrusted".into()),
                    detail: None,
                    message: Some(UNTRUSTED.into()),
                })
            );
            // A hub cut reports the same failure under `upload`.
            let upload = &recorded["reply"]["result"]["archive"];
            let stub = Stub::new(vec![Ok(serde_json::to_vec(
                &json!({"result":{"state":"pending","upload":upload}}),
            )
            .unwrap())]);
            assert_eq!(
                stub.client()
                    .status_hub(&cut())
                    .await
                    .unwrap()
                    .upload_failure(),
                Some(("cut_history_untrusted", None, Some(UNTRUSTED)))
            );
        }

        #[test]
        fn engram_archive_samples_match_their_checksums() {
            let sums = read_bytes("SHA256SUMS");
            assert_eq!(
                format!("{:x}", Sha256::digest(&sums)),
                SUMS_SHA256,
                "SHA256SUMS differs from the pinned copy"
            );
            let mut listed = BTreeSet::new();
            for line in std::str::from_utf8(&sums).unwrap().lines() {
                let (sum, name) = line.split_once("  ").expect("a SHA256SUMS line");
                assert_eq!(
                    format!("{:x}", Sha256::digest(read_bytes(name))),
                    sum,
                    "{name} differs from engram's published bytes"
                );
                listed.insert(name.to_owned());
            }
            let present: BTreeSet<_> = std::fs::read_dir(samples_dir())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name != "SHA256SUMS" && name != "SOURCE.txt")
                .collect();
            assert_eq!(listed, present, "a sample is missing from SHA256SUMS");
            assert_eq!(listed.len(), 97);
        }

        #[test]
        fn engram_archive_protection_samples_match_their_checksums() {
            let dir =
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/engram-archive-v1.1");
            let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
            assert_eq!(sums.lines().count(), 4);
            for line in sums.lines() {
                let (hash, name) = line.split_once("  ").unwrap();
                let bytes = std::fs::read(dir.join(name)).unwrap();
                assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash, "{name}");
            }
        }

        #[tokio::test]
        async fn archive_protection_decodes_engrams_four_replies() {
            use crate::fake_door::{Effect, FakeDoor};

            let door = FakeDoor::new([1; 16]);
            let client = door.client();
            assert_eq!(
                client.archive_protection().await.unwrap(),
                Some(ArchiveProtection::AccountKeys)
            );
            door.script(
                ARCHIVE_PROTECTION,
                Effect::Reply(json!({"protection":"password_required"})),
            );
            assert_eq!(
                client.archive_protection().await.unwrap(),
                Some(ArchiveProtection::PasswordRequired)
            );
            for (code, retryable) in [("unavailable", true), ("caller_forbidden", false)] {
                door.script(ARCHIVE_PROTECTION, Effect::Refuse(code.into()));
                let refusal = client.archive_protection().await.unwrap_err();
                assert_eq!(refusal.retryable(), retryable, "{refusal:?}");
                assert_eq!(
                    refusal,
                    DoorError::Refused {
                        code: code.into(),
                        message: Some(code.into()),
                        detail: None
                    }
                );
            }
            assert_eq!(door.protection_reads(), 4);
            for params in [Value::Null, json!([]), json!({"extra":true})] {
                assert!(
                    matches!(door.handle("reserved:entorhinal", ARCHIVE_PROTECTION, params),
                    Err(TransportError::Refusal { code, .. }) if code == "invalid_request")
                );
            }
        }

        #[test]
        fn label_is_engrams_exact_shape_and_refuses_anything_else() {
            // The label engram hands back holds exactly these members, and
            // entorhinal's type writes them back unchanged.
            for (name, label) in [
                (
                    "ticket-restore.json",
                    sample("ticket-restore.json")["reply"]["result"]["label"].clone(),
                ),
                (
                    "list-account-archives.json",
                    sample("list-account-archives.json")["reply"]["result"]["archives"][0]["label"]
                        .clone(),
                ),
            ] {
                let decoded: ArchiveLabel =
                    serde_json::from_value(label.clone()).unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(serde_json::to_value(&decoded).unwrap(), label, "{name}");
            }
            let label = label();
            assert_eq!(label.computer_name, "Desk");
            assert_eq!(label.avatar_fingerprint.as_deref(), Some("fixture-avatar"));
            let mut without_avatar = label.clone();
            without_avatar.avatar_fingerprint = None;
            assert!(serde_json::to_value(&without_avatar)
                .unwrap()
                .get("avatarFingerprint")
                .is_none());
            // Engram refuses any other member, so these never decode either:
            // the label cannot carry the extra members entorhinal's archive
            // plan has (pin digest, optional flags, refs, per-ref formats).
            let base = serde_json::to_value(&label).unwrap();
            let mut refused = Vec::new();
            for (path, value) in [
                ("/pinDigest", json!("digest")),
                ("/participants/0/optional", json!(false)),
                ("/participants/0/refs", json!([])),
                ("/participants/0/formats", json!({})),
            ] {
                let mut extra = base.clone();
                let (parent, member) = path.rsplit_once('/').unwrap();
                extra.pointer_mut(parent).unwrap()[member] = value;
                refused.push(extra);
            }
            let mut nameless = base.clone();
            nameless.as_object_mut().unwrap().remove("computerName");
            refused.push(nameless);
            for value in refused {
                assert!(
                    serde_json::from_value::<ArchiveLabel>(value.clone()).is_err(),
                    "{value}"
                );
            }
        }

        #[tokio::test]
        async fn archive_seal_and_takeover_send_engrams_archive_member() {
            let stub = Stub::new(vec![
                result_bytes("seal-writing-replay.json", "cut.seal"),
                result_bytes("takeover-restore.json", "cut.takeover"),
            ]);
            let client = stub.client();
            let mut request = seal();
            request.archive = Some(SealArchive {
                ticket: Some(ArchiveTicket(TICKET.into())),
                label: label(),
            });
            client.seal(&request).await.unwrap();
            let archive = TakeoverArchive {
                archive_id: ID.into(),
                ticket: Some(ArchiveTicket(TICKET.into())),
            };
            let restore_cut = "ffeeddccbbaa99887766554433221100";
            client
                .takeover_archive(restore_cut, &archive)
                .await
                .unwrap();
            let calls = stub.calls.lock().unwrap();
            assert_eq!(
                calls[0],
                (
                    "cut.seal".into(),
                    json!({"cutId":ID,"items":[{"sessionRef":REF,"stream":"reserved:broca",
                        "endOffset":42,"digest":DIGEST}],
                        "archive":{"ticket":TICKET,"label":sample("ticket-restore.json")["reply"]["result"]["label"]}})
                )
            );
            assert_eq!(
                calls[1],
                (
                    "cut.takeover".into(),
                    json!({"cutId":restore_cut,"archive":{"archiveId":ID,"ticket":TICKET}})
                )
            );
            // An account-key archive sends no ticket member at all.
            let account = SealArchive {
                ticket: None,
                label: label(),
            };
            assert_eq!(
                serde_json::to_value(&account).unwrap(),
                json!({"label":serde_json::to_value(label()).unwrap()})
            );
            // The ticket is a bearer secret: a logged request never shows it.
            let logged = format!("{:?}", Request::Seal(request));
            assert!(!logged.contains(TICKET), "{logged}");
            assert!(!format!("{archive:?}").contains(TICKET));
            // A move's requests stay byte-identical: no archive member.
            assert!(serde_json::to_value(seal())
                .unwrap()
                .get("archive")
                .is_none());
            let hub: TakeoverRequest = cut().into();
            assert_eq!(serde_json::to_value(hub).unwrap(), json!({"cutId":ID}));
        }

        #[tokio::test]
        async fn seal_and_status_samples_decode_the_archive_write_state() {
            use ArchiveWriteState::*;
            let cases: [(&str, &str, SealState, ArchiveWriteState, HandoffState); 8] = [
                (
                    "seal-writing-replay.json",
                    "cut.seal",
                    SealState::Pending,
                    Writing,
                    HandoffState::NotStarted,
                ),
                (
                    "seal-released-replay.json",
                    "cut.seal",
                    SealState::Released,
                    Written,
                    HandoffState::Expiring,
                ),
                (
                    "status-writing.json",
                    "cut.status",
                    SealState::Pending,
                    Writing,
                    HandoffState::NotStarted,
                ),
                (
                    "status-written.json",
                    "cut.status",
                    SealState::Sealed,
                    Written,
                    HandoffState::NotStarted,
                ),
                (
                    "status-released.json",
                    "cut.status",
                    SealState::Released,
                    Written,
                    HandoffState::Expiring,
                ),
                (
                    "status-aborted-archive.json",
                    "cut.status",
                    SealState::Aborted,
                    Written,
                    HandoffState::NotStarted,
                ),
                (
                    "status-write-disk-full.json",
                    "cut.status",
                    SealState::Pending,
                    Failed,
                    HandoffState::NotStarted,
                ),
                (
                    "status-write-fsync-failed.json",
                    "cut.status",
                    SealState::Pending,
                    Failed,
                    HandoffState::NotStarted,
                ),
            ];
            for (name, method, state, write, handoff) in cases {
                let stub = Stub::new(vec![result_bytes(name, method)]);
                let reply = if method == "cut.seal" {
                    stub.client().seal(&seal()).await
                } else {
                    stub.client().status(&cut()).await
                }
                .unwrap_or_else(|e| panic!("{name}: {e:?}"));
                assert_eq!(reply.state, state, "{name}");
                assert_eq!(reply.handoff.unwrap().state, handoff, "{name}");
                assert_eq!(reply.archive.unwrap().state, write, "{name}");
            }
            for (name, code, detail) in [
                ("status-write-disk-full.json", "disk_full", None),
                (
                    "status-write-fsync-failed.json",
                    "verify_failed",
                    Some(json!("fsync")),
                ),
                ("status-write-interrupted.json", "interrupted", None),
                (
                    "status-write-account-changed.json",
                    "interrupted",
                    Some(json!("account")),
                ),
            ] {
                let stub = Stub::new(vec![result_bytes(name, "cut.status")]);
                let archive = stub.client().status(&cut()).await.unwrap().archive.unwrap();
                assert_eq!(archive.state, Failed, "{name}");
                assert_eq!(archive.code.as_deref(), Some(code), "{name}");
                assert_eq!(archive.detail, detail, "{name}");
            }
        }

        #[tokio::test]
        async fn restore_samples_decode_label_progress_and_source_cut() {
            // cut.takeover copies the label's agentId and participants.
            for (name, state) in [
                ("takeover-restore.json", TakeoverState::InProgress),
                ("takeover-released-replay.json", TakeoverState::Taken),
            ] {
                let stub = Stub::new(vec![result_bytes(name, "cut.takeover")]);
                let archive = TakeoverArchive {
                    archive_id: ID.into(),
                    ticket: None,
                };
                let reply = stub.client().takeover_archive(ID, &archive).await.unwrap();
                assert_eq!(reply.takeover, state, "{name}");
                assert_eq!(reply.agent_id.as_deref(), Some("casey"), "{name}");
                assert_eq!(
                    reply.participants,
                    Some(vec![TakeoverParticipant {
                        module: "entorhinal".into(),
                        format: "agent/1".into(),
                    }]),
                    "{name}"
                );
                assert_eq!(reply.code, None, "{name}");
            }
            // A move's takeover reply still decodes without the label members.
            let hub: TakeoverReply =
                serde_json::from_value(json!({"takeover":"taken","sessionRef":null,"code":null}))
                    .unwrap();
            assert_eq!((hub.agent_id, hub.participants), (None, None));

            for (name, state, takeover) in [
                (
                    "status-restore-taken.json",
                    SealState::Sealed,
                    TakeoverState::Taken,
                ),
                (
                    "status-restore-verify-failed.json",
                    SealState::Sealed,
                    TakeoverState::Failed,
                ),
                (
                    "status-restore-ticket-lost.json",
                    SealState::Pending,
                    TakeoverState::Failed,
                ),
            ] {
                let stub = Stub::new(vec![result_bytes(name, "cut.status")]);
                let reply = stub.client().status(&cut()).await.unwrap();
                assert_eq!(reply.state, state, "{name}");
                assert_eq!(reply.takeover.unwrap().state, takeover, "{name}");
            }
            let stub = Stub::new(vec![result_bytes(
                "status-restore-ticket-lost.json",
                "cut.status",
            )]);
            let lost = stub.client().status_hub(&cut()).await.unwrap();
            assert_eq!(
                lost.takeover.unwrap().code.as_deref(),
                Some("archive_ticket_unknown")
            );

            // A restore's cut.read names no hub author and carries no source cut.
            let stub = Stub::new(vec![result_bytes("cut-read-restore.json", "cut.read")]);
            let read = stub.client().read(&cut()).await.unwrap();
            assert_eq!(read.author, "0".repeat(32));
            assert_eq!(read.items.len(), 1);
            assert!(sample("cut-read-restore.json")["reply"]["result"]
                .get("sourceCutId")
                .is_none());
            // Each item names the floor its stream still starts at here: 0
            // for a whole stream, 15 for one trimmed before it was sealed.
            assert_eq!(read.items[0].floor, Some(0));
            let stub = Stub::new(vec![result_bytes(
                "cut-read-restore-trimmed.json",
                "cut.read",
            )]);
            let trimmed = stub.client().read(&cut()).await.unwrap();
            assert_eq!(
                (trimmed.items[0].floor, trimmed.items[0].end_offset),
                (Some(15), 37)
            );

            // A restore's cut-bound session.read carries the file's sourceCutId,
            // the id of the archive it restores, which is the archiving cut.
            let stub = Stub::new(vec![result_bytes(
                "session-read-restore.json",
                "session.read",
            )]);
            let page = stub
                .client()
                .session("session.read", json!({"cutId":ID}))
                .await
                .unwrap();
            let source: CutReadSource = serde_json::from_value(page).unwrap();
            assert_eq!(source.source_cut_id.as_deref(), Some("<id-10>"));
            let restored = &sample("list-account-archives.json")["reply"]["result"]["archives"][1];
            assert_eq!(restored["archiveId"], "<id-10>");
            assert_eq!(
                restored["spent"], true,
                "the restored archive is the spent one"
            );
            let hub: CutReadSource = serde_json::from_value(json!({"bytes":""})).unwrap();
            assert_eq!(hub.source_cut_id, None);
        }

        #[tokio::test]
        async fn release_and_abort_samples_decode() {
            for name in ["release-archive.json", "release-restore.json"] {
                let stub = Stub::new(vec![result_bytes(name, "cut.release")]);
                assert_eq!(
                    stub.client().release(&cut()).await.unwrap(),
                    ReleaseReply {
                        outcome: ReleaseOutcome::Published,
                        reservation_dropped: true
                    },
                    "{name}"
                );
            }
            for name in ["abort-restore.json", "abort-written-archive.json"] {
                let stub = Stub::new(vec![result_bytes(name, "cut.abort")]);
                assert_eq!(
                    stub.client().abort_archive(&cut()).await.unwrap(),
                    ReleaseReply {
                        outcome: ReleaseOutcome::Aborted,
                        reservation_dropped: true
                    },
                    "{name}"
                );
            }
            let stub = Stub::new(vec![result_bytes("accept-restore.json", "cut.accept")]);
            assert!(stub
                .client()
                .accept(&cut())
                .await
                .unwrap()
                .lifted
                .is_empty());
        }
    }
}
