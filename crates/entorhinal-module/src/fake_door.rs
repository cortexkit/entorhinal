//! In-memory session door with per-device streams/latches and shared cut manifests.
//!
//! Rules follow engram AGENT_SYNC.md at 8a96bc0: "The move: a durable
//! transaction", "Abort", "Recovery", and "Resume on the new machine".

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::door_client::*;
use crate::log_client::{encode_hex, LogConnector, LogTransport, TransportError};

const PROTECTION_ACCOUNT_KEYS: &str =
    include_str!("../tests/fixtures/engram-archive-v1.1/protection-account-keys.json");
const PROTECTION_PASSWORD_REQUIRED: &str =
    include_str!("../tests/fixtures/engram-archive-v1.1/protection-password-required.json");
const PROTECTION_UNAVAILABLE: &str =
    include_str!("../tests/fixtures/engram-archive-v1.1/protection-unavailable.json");
const PROTECTION_CALLER_FORBIDDEN: &str =
    include_str!("../tests/fixtures/engram-archive-v1.1/protection-caller-forbidden.json");

fn recorded_protection(sample: &str) -> Result<Vec<u8>, TransportError> {
    // The pinned records wrap the wire body in a `reply` member. Extract that
    // member's bytes rather than re-encoding a successful reply.
    let (reply, _) = sample
        .split_once("\n  \"reply\": ")
        .and_then(|(_, reply)| reply.rsplit_once("\n}"))
        .expect("a pinned archive protection reply");
    let body: Value = serde_json::from_str(reply).expect("valid ENGRAM reply JSON");
    if let Some(code) = body["code"].as_str() {
        return Err(TransportError::Refusal {
            code: code.into(),
            detail: body.get("detail").cloned(),
            message: body["message"].as_str().map(str::to_owned),
        });
    }
    Ok(reply.as_bytes().to_vec())
}

#[derive(Debug, Clone)]
pub(crate) enum Effect {
    Refuse(String),
    /// A refusal whose wire error body carries a human-readable message
    /// (code, message), as engram's real refusals do.
    RefuseWithMessage(String, String),
    FailBefore(TransportError),
    LoseReply(TransportError),
    Reply(Value),
    Seal(SealState, Option<Value>),
    UploadFailed(String, Option<Value>),
    Handoff(HandoffReply),
    Takeover(TakeoverProgress),
    HubTakeoverFailed(String, Option<Value>),
    Release(bool),
    /// Sets an archive cut's write progress while the file is still being
    /// written. Without it, the first `cut.status` after the seal reports
    /// `written`.
    ArchiveWrite(ArchiveProgress),
    /// A refusal shaped like engram's archive refusals, whose wire body
    /// repeats the code as its message: `(code, detail)`.
    ArchiveRefuse(String, Option<Value>),
}

#[derive(Debug, Clone)]
pub(crate) struct DoorCall {
    pub(crate) author: String,
    pub(crate) request: Request,
}

#[derive(Debug, Clone)]
pub(crate) struct Cut {
    pub(crate) author: String,
    pub(crate) items: Vec<CutItem>,
    pub(crate) state: SealState,
    pub(crate) handoff: HandoffReply,
    pub(crate) failure: Option<Value>,
    pub(crate) aborted: bool,
    takeovers: BTreeMap<String, TakeoverProgress>,
    receiver: Option<String>,
    upload: Option<Value>,
    hub_takeover_detail: Option<Value>,
    hub_import_aborted: bool,
    hub_import_accepted: bool,
    /// Floors `cut.read` reports once the receiver accepted the cut, by
    /// `sessionRef`, where the stream it imported starts higher than the
    /// manifest says (it already held a higher floor here on a move back).
    accepted_floors: BTreeMap<String, u64>,
}

#[derive(Default)]
struct State {
    payloads: BTreeMap<(String, String), Vec<u8>>,
    session_calls: Vec<(String, Value)>,
    protection_reads: usize,
    streams: BTreeMap<(String, String, String), CutItem>,
    cuts: BTreeMap<String, Cut>,
    handed_off: BTreeMap<(String, String), String>,
    scripts: BTreeMap<(String, String), VecDeque<Effect>>,
    calls: Vec<DoorCall>,
    releases: BTreeMap<(String, String), ReleaseReply>,
    /// Archive cuts by cut id, which is also the archive id.
    archives: BTreeMap<String, ArchiveCut>,
    /// Restore cuts by their own fresh cut id.
    restores: BTreeMap<String, RestoreCut>,
    /// Streams a move delivered to a module that never wrote to them here,
    /// keyed by (author, module, sessionRef), with their floor.
    waiting: BTreeMap<(String, String, String), u64>,
    /// Waiting streams already discarded, so a repeat answers the same floor.
    discarded: BTreeMap<(String, String, String), u64>,
    discard_calls: Vec<Value>,
    /// Without cloud backup, `session.admit` and `session.cover` still report
    /// local durability but answer `cloudOffset: 0` and `cloudBackup: false`.
    no_cloud_backup: bool,
}

#[derive(Clone)]
pub(crate) struct FakeDoor {
    author: String,
    state: Arc<Mutex<State>>,
}

impl FakeDoor {
    pub(crate) fn new(author: [u8; 16]) -> Self {
        Self {
            author: encode_hex(&author),
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    pub(crate) fn for_author(&self, author: [u8; 16]) -> Self {
        Self {
            author: encode_hex(&author),
            state: self.state.clone(),
        }
    }

    pub(crate) fn client(&self) -> DoorClient {
        DoorClient::new(Arc::new(self.clone()))
    }

    pub(crate) fn set_stream(&self, item: CutItem) {
        self.state.lock().unwrap().streams.insert(
            (
                self.author.clone(),
                item.session_ref.clone(),
                item.stream.clone(),
            ),
            item,
        );
    }

    /// Turn cloud backup on or off for this door. Streams are kept locally
    /// either way; only the reported cloud coverage changes.
    pub(crate) fn set_cloud_backup(&self, enabled: bool) {
        self.state.lock().unwrap().no_cloud_backup = !enabled;
    }

    pub(crate) fn script(&self, op: &str, effect: Effect) {
        assert!(
            OPS.contains(&op)
                || [
                    "session.admit",
                    "session.read",
                    "session.cover",
                    "archive.protection",
                    DISCARD_WAITING
                ]
                .contains(&op)
        );
        self.state
            .lock()
            .unwrap()
            .scripts
            .entry((self.author.clone(), op.into()))
            .or_default()
            .push_back(effect);
    }

    pub(crate) fn calls(&self) -> Vec<DoorCall> {
        self.state.lock().unwrap().calls.clone()
    }
    pub(crate) fn protection_reads(&self) -> usize {
        self.state.lock().unwrap().protection_reads
    }
    pub(crate) fn release_count(&self) -> usize {
        self.state.lock().unwrap().releases.len()
    }
    pub(crate) fn session_calls(&self) -> Vec<(String, Value)> {
        self.state.lock().unwrap().session_calls.clone()
    }
    /// Record a stream a move delivered for `module`, as Backup and Restore
    /// keeps it after the cut is released.
    pub(crate) fn set_waiting_stream(&self, module: &str, session_ref: &str, floor: u64) {
        self.state.lock().unwrap().waiting.insert(
            (self.author.clone(), module.into(), session_ref.into()),
            floor,
        );
    }
    /// Whether a waiting stream is still stored (not yet discarded).
    pub(crate) fn waiting_stream(&self, module: &str, session_ref: &str) -> bool {
        self.state.lock().unwrap().waiting.contains_key(&(
            self.author.clone(),
            module.into(),
            session_ref.into(),
        ))
    }
    pub(crate) fn discard_calls(&self) -> Vec<Value> {
        self.state.lock().unwrap().discard_calls.clone()
    }

    /// `cut.discard_waiting`, answering as engram's samples do.
    fn discard_waiting(&self, params: &Value) -> Result<Vec<u8>, TransportError> {
        let mut state = self.state.lock().unwrap();
        state.discard_calls.push(params.clone());
        match state
            .scripts
            .get_mut(&(self.author.clone(), DISCARD_WAITING.into()))
            .and_then(VecDeque::pop_front)
        {
            Some(Effect::Refuse(code)) => return Err(refuse(&code, None)),
            Some(Effect::FailBefore(error)) => return Err(error),
            _ => {}
        }
        let field = |name: &str| refuse("invalid_request", Some(json!({"field":name})));
        let object = params.as_object().ok_or_else(|| field("module"))?;
        if object.len() != 2 {
            return Err(field("module"));
        }
        let module = object
            .get("module")
            .and_then(Value::as_str)
            .filter(|module| !module.is_empty() && *module != "entorhinal")
            .ok_or_else(|| field("module"))?;
        let session_ref = object
            .get("sessionRef")
            .and_then(Value::as_str)
            .filter(|reference| valid_hex(reference, 16))
            .ok_or_else(|| field("sessionRef"))?;
        let key = (
            self.author.clone(),
            module.to_owned(),
            session_ref.to_owned(),
        );
        let floor = match state.waiting.remove(&key) {
            Some(floor) => {
                state.discarded.insert(key, floor);
                floor
            }
            None => *state
                .discarded
                .get(&key)
                .ok_or_else(|| refuse("not_waiting", None))?,
        };
        Ok(serde_json::to_vec(&json!({"result":{"floor":floor}})).unwrap())
    }
    pub(crate) fn replace_payload(&self, cut: &str, bytes: Vec<u8>, rehash: bool) {
        let mut state = self.state.lock().unwrap();
        let record = state.cuts.get_mut(cut).unwrap();
        let item = record
            .items
            .iter_mut()
            .find(|i| i.stream == "reserved:entorhinal")
            .unwrap();
        if rehash {
            item.digest = entorhinal_catalog::sha256_hex(&bytes);
            item.end_offset = bytes.len() as u64;
        }
        let key = (record.author.clone(), item.session_ref.clone());
        state.payloads.insert(key, bytes);
    }
    pub(crate) fn cut(&self, cut_id: &str) -> Option<Cut> {
        self.state.lock().unwrap().cuts.get(cut_id).cloned()
    }
    /// Report a floor for one stream of a hub cut that `cut.read` answers
    /// only after the receiver accepted the cut.
    pub(crate) fn set_accepted_floor(&self, cut_id: &str, session_ref: &str, floor: u64) {
        self.state
            .lock()
            .unwrap()
            .cuts
            .get_mut(cut_id)
            .expect("a sealed cut")
            .accepted_floors
            .insert(session_ref.into(), floor);
    }
    /// Report a trim floor for one stream of a sealed cut, as `cut.read`
    /// lists it for a stream trimmed before the move.
    pub(crate) fn set_cut_floor(&self, cut_id: &str, session_ref: &str, floor: u64) {
        let mut state = self.state.lock().unwrap();
        let item = state
            .cuts
            .get_mut(cut_id)
            .and_then(|cut| cut.items.iter_mut().find(|i| i.session_ref == session_ref))
            .expect("a sealed stream");
        item.floor = Some(floor);
    }

    pub(crate) fn admit(&self, session_ref: &str) -> Result<(), TransportError> {
        let state = self.state.lock().unwrap();
        // Handoff permanently stops writes on this device until a move back is
        // accepted (AGENT_SYNC.md, move step 6 and Recovery).
        if let Some(cut_id) = state
            .handed_off
            .get(&(self.author.clone(), session_ref.into()))
        {
            return Err(refuse(
                "container_handed_off",
                Some(json!({"cutId":cut_id})),
            ));
        }
        // Pending and published cuts still block source writes. A failed seal
        // unblocks them (AGENT_SYNC.md, move steps 3-4).
        if let Some((cut_id, _)) = state.cuts.iter().find(|(_, cut)| {
            cut.author == self.author
                && !cut.aborted
                && cut.handoff.state == HandoffState::NotStarted
                && matches!(cut.state, SealState::Pending | SealState::Published)
                && cut.items.iter().any(|item| item.session_ref == session_ref)
        }) {
            return Err(refuse("cut_pending_handoff", Some(json!({"cutId":cut_id}))));
        }
        // An archive seal freezes its streams like a hub seal until it is
        // aborted; release then latches them like a handoff.
        if let Some((cut_id, _)) = state.archives.iter().find(|(_, cut)| {
            cut.author == self.author
                && cut.outcome.is_none()
                && cut.items.iter().any(|item| item.session_ref == session_ref)
        }) {
            return Err(refuse("cut_pending_handoff", Some(json!({"cutId":cut_id}))));
        }
        Ok(())
    }

    pub(crate) fn handle(
        &self,
        caller: &str,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, TransportError> {
        // The move contract admits only the daemon-attested entorhinal principal.
        if caller != "reserved:entorhinal" {
            if method == ARCHIVE_PROTECTION {
                return recorded_protection(PROTECTION_CALLER_FORBIDDEN);
            }
            return Err(refuse("caller_forbidden", None));
        }
        if method == DISCARD_WAITING {
            return self.discard_waiting(&params);
        }
        if method == ARCHIVE_PROTECTION {
            if params != json!({}) {
                return Err(refuse("invalid_request", None));
            }
            let mut state = self.state.lock().unwrap();
            state.protection_reads += 1;
            let result = match state
                .scripts
                .get_mut(&(self.author.clone(), method.into()))
                .and_then(VecDeque::pop_front)
            {
                Some(Effect::Refuse(code)) if code == "unavailable" => {
                    return recorded_protection(PROTECTION_UNAVAILABLE);
                }
                Some(Effect::Refuse(code)) if code == "caller_forbidden" => {
                    return recorded_protection(PROTECTION_CALLER_FORBIDDEN);
                }
                Some(Effect::Refuse(code)) => return Err(refuse(&code, None)),
                Some(Effect::Reply(result))
                    if result == json!({"protection":"password_required"}) =>
                {
                    return recorded_protection(PROTECTION_PASSWORD_REQUIRED);
                }
                Some(Effect::Reply(result)) if result == json!({"protection":"account_keys"}) => {
                    return recorded_protection(PROTECTION_ACCOUNT_KEYS);
                }
                Some(Effect::Reply(result)) => result,
                _ => return recorded_protection(PROTECTION_ACCOUNT_KEYS),
            };
            return Ok(serde_json::to_vec(&json!({"result":result})).unwrap());
        }
        if method.starts_with("session.") {
            if method == "session.admit" {
                self.admit(params["sessionRef"].as_str().unwrap_or_default())?;
            }
            let mut state = self.state.lock().unwrap();
            state.session_calls.push((method.into(), params.clone()));
            let effect = state
                .scripts
                .get_mut(&(self.author.clone(), method.into()))
                .and_then(VecDeque::pop_front);
            match &effect {
                Some(Effect::Refuse(code)) => return Err(refuse(code, None)),
                Some(Effect::FailBefore(e)) => return Err(e.clone()),
                _ => {}
            }
            let reply = session(&mut state, &self.author, method, &params)?;
            if let Some(Effect::LoseReply(e)) = effect {
                return Err(e);
            }
            return Ok(serde_json::to_vec(&json!({"result":reply})).unwrap());
        }
        let invalid_detail = (method == "cut.release").then(|| json!({"field":"cutId"}));
        let mut object = params
            .as_object()
            .cloned()
            .ok_or_else(|| refuse("invalid_request", invalid_detail.clone()))?;
        if object.contains_key("op") {
            return Err(refuse("invalid_request", invalid_detail.clone()));
        }
        object.insert("op".into(), Value::String(method.into()));
        let request: Request = serde_json::from_value(Value::Object(object))
            .map_err(|_| refuse("invalid_request", invalid_detail.clone()))?;
        validate(&request)?;
        let mut state = self.state.lock().unwrap();
        state.calls.push(DoorCall {
            author: self.author.clone(),
            request: request.clone(),
        });
        let effect = state
            .scripts
            .get_mut(&(self.author.clone(), method.into()))
            .and_then(VecDeque::pop_front);
        match &effect {
            Some(Effect::Refuse(code)) => {
                let code = release_code(method, code);
                return Err(refuse(
                    code,
                    (code == "invalid_request")
                        .then_some(invalid_detail)
                        .flatten(),
                ));
            }
            Some(Effect::RefuseWithMessage(code, message)) => {
                return Err(TransportError::Refusal {
                    code: release_code(method, code).into(),
                    detail: (code == "invalid_request")
                        .then_some(invalid_detail)
                        .flatten(),
                    message: Some(message.clone()),
                })
            }
            Some(Effect::ArchiveRefuse(code, detail)) => {
                return Err(archive_refusal(code, detail.clone()))
            }
            Some(Effect::FailBefore(error)) => return Err(error.clone()),
            Some(Effect::Reply(raw)) => {
                return Ok(serde_json::to_vec(&json!({"result":raw})).unwrap());
            }
            _ => {}
        }
        let reply = execute(&mut state, &self.author, &request, effect.as_ref())?;
        if let Some(Effect::LoseReply(error)) = effect {
            return Err(error);
        }
        Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
    }
}

fn session(
    state: &mut State,
    author: &str,
    method: &str,
    params: &Value,
) -> Result<Value, TransportError> {
    let session = params["sessionRef"]
        .as_str()
        .filter(|s| s.len() == 32)
        .ok_or_else(|| refuse("invalid_request", None))?;
    let key = (author.to_string(), session.to_string());
    match method {
        "session.admit" => {
            let bytes = crate::session_move::unhex(
                params["bytes"]
                    .as_str()
                    .ok_or_else(|| refuse("invalid_request", None))?,
            )
            .map_err(|_| refuse("invalid_request", None))?;
            // Engram's own per-call cap, written out here rather than shared
            // with entorhinal's constant, so a wrong client cap fails a test.
            if bytes.len() > 1_048_576 {
                return Err(refuse("record_too_large", Some(json!({"cap":1_048_576}))));
            }
            let payload = state.payloads.entry(key).or_default();
            if params["fromOffset"].as_u64() != Some(payload.len() as u64) {
                return Err(refuse(
                    "offset_mismatch",
                    Some(json!({"expectedOffset":payload.len()})),
                ));
            }
            payload.extend(bytes);
            let end = payload.len();
            let item = CutItem {
                session_ref: session.into(),
                stream: "reserved:entorhinal".into(),
                end_offset: end as u64,
                digest: entorhinal_catalog::sha256_hex(payload),
                floor: None,
            };
            state
                .streams
                .insert((author.into(), session.into(), item.stream.clone()), item);
            if state.no_cloud_backup {
                Ok(json!({"durableOffset":end,"cloudOffset":0,"cloudBackup":false}))
            } else {
                Ok(json!({"durableOffset":end,"cloudOffset":end}))
            }
        }
        "session.cover" => {
            let end = state.payloads.get(&key).map_or(0, Vec::len);
            if state.no_cloud_backup {
                Ok(json!({"durableOffset":end,"cloudOffset":0,"cloudBackup":false}))
            } else {
                Ok(json!({"durableOffset":end,"cloudOffset":end}))
            }
        }
        "session.read" => {
            let mut source_cut = None;
            let (owner, end, digest) = if let Some(cut) = params["cutId"].as_str() {
                if let Some(restore) = state.restores.get(cut) {
                    // A restore cut reads the archived streams once they are
                    // imported, and names the archive it came from.
                    if !matches!(restore.phase, RestorePhase::Taken | RestorePhase::Accepted) {
                        return Err(refuse("cut_not_published", None));
                    }
                    let item = restore
                        .items
                        .iter()
                        .find(|i| i.session_ref == session && i.stream == "reserved:entorhinal")
                        .ok_or_else(|| refuse("cut_item_missing", None))?;
                    source_cut = Some(restore.archive.archive_id.clone());
                    (
                        restore.source_author.clone(),
                        item.end_offset as usize,
                        Some(item.digest.clone()),
                    )
                } else {
                    let record = state
                        .cuts
                        .get(cut)
                        .filter(|r| r.state == SealState::Published && !r.aborted)
                        .ok_or_else(|| refuse("not_found", None))?;
                    let item = record
                        .items
                        .iter()
                        .find(|i| i.session_ref == session && i.stream == "reserved:entorhinal")
                        .ok_or_else(|| refuse("cut_item_missing", None))?;
                    (
                        record.author.clone(),
                        item.end_offset as usize,
                        Some(item.digest.clone()),
                    )
                }
            } else {
                (
                    author.into(),
                    state.payloads.get(&key).map_or(0, Vec::len),
                    None,
                )
            };
            let payload = state
                .payloads
                .get(&(owner, session.into()))
                .ok_or_else(|| refuse("unavailable", None))?;
            let from = params["fromOffset"].as_u64().unwrap() as usize;
            let limit = params["limit"].as_u64().unwrap() as usize;
            if limit > 1_048_576 {
                return Err(refuse("record_too_large", Some(json!({"cap":1_048_576}))));
            }
            if from > end {
                return Err(refuse("offset_out_of_range", None));
            }
            let stop = end.min(from.saturating_add(limit));
            let bytes = payload
                .get(from..stop)
                .ok_or_else(|| refuse("unavailable", None))?;
            let mut reply = json!({"bytes":entorhinal_catalog::hex(bytes),"fromOffset":from,"endOffset":stop,"streamEnd":end});
            if let Some(digest) = digest {
                reply["digest"] = json!(digest);
            }
            if let Some(source_cut) = source_cut {
                reply["sourceCutId"] = json!(source_cut);
            }
            Ok(reply)
        }
        _ => Err(refuse("invalid_request", None)),
    }
}

#[async_trait]
impl LogConnector for FakeDoor {
    async fn connect(&self) -> Result<Arc<dyn LogTransport>, TransportError> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl LogTransport for FakeDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        self.handle("reserved:entorhinal", method, params)
    }
}

fn refuse(code: &str, detail: Option<Value>) -> TransportError {
    TransportError::Refusal {
        code: code.into(),
        detail,
        message: None,
    }
}

fn valid_hex(value: &str, bytes: usize) -> bool {
    value.len() == bytes * 2
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn release_code<'a>(method: &str, code: &'a str) -> &'a str {
    if method == "cut.release"
        && !matches!(
            code,
            "invalid_request"
                | "caller_forbidden"
                | "cut_release_unknown"
                | "cut_handoff_required"
                | "unavailable"
                | "lease_not_active"
                | "plane_version_unsupported"
        )
    {
        "unavailable"
    } else {
        code
    }
}

fn validate(request: &Request) -> Result<(), TransportError> {
    if !valid_cut_id(request.cut_id()) {
        return Err(refuse(
            "invalid_request",
            matches!(request, Request::Release(_)).then(|| json!({"field":"cutId"})),
        ));
    }
    if let Request::Seal(seal) = request {
        // Stream labels identify modules, refs are 16-byte hex and digests are
        // SHA-256 hex (AGENT_SYNC.md, move step 3; cut_ops::parse_items).
        if seal.items.len() > ITEM_CAP {
            return Err(refuse("too_large", None));
        }
        if seal.items.is_empty() {
            return Err(refuse("invalid_request", None));
        }
        let mut keys = BTreeSet::new();
        for item in &seal.items {
            let module = item.stream.strip_prefix("reserved:").unwrap_or("");
            if module.is_empty()
                || !module
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
                || !valid_hex(&item.session_ref, 16)
                || !valid_hex(&item.digest, 32)
            {
                return Err(refuse("invalid_request", None));
            }
            if !keys.insert((&item.session_ref, &item.stream)) {
                return Err(refuse("cut_item_duplicate", None));
            }
        }
        if seal.receiver.is_some() && seal.archive.is_some() {
            return Err(refuse("invalid_request", Some(json!({"field":"archive"}))));
        }
    }
    if let Request::Takeover(takeover) = request {
        if let Some(archive) = &takeover.archive {
            // A restore names an archive and sends no hub takeover credentials.
            if takeover.author.is_some()
                || takeover.manifest_sha256.is_some()
                || takeover.sealed_key.is_some()
                || !valid_cut_id(&archive.archive_id)
            {
                return Err(refuse("invalid_request", Some(json!({"field":"archive"}))));
            }
        }
    }
    Ok(())
}

fn handoff(state: HandoffState) -> HandoffReply {
    HandoffReply {
        state,
        session_ref: None,
        code: None,
    }
}
fn takeover(state: TakeoverState) -> TakeoverProgress {
    TakeoverProgress {
        state,
        session_ref: None,
        code: None,
    }
}

fn local_status(cut: &Cut) -> Value {
    let mut status = json!(StatusReply {
        state: cut.state,
        manifest_sha256: (cut.state == SealState::Sealed).then(|| "opaque-manifest".into()),
        sealed_key: (cut.state == SealState::Sealed).then(|| "opaque-key".into()),
        handoff: Some(cut.handoff.clone()),
        takeover: None,
        failure: cut.failure.clone(),
        archive: None,
    });
    if let Some(upload) = &cut.upload {
        status["upload"] = upload.clone();
    }
    status
}

fn remote_status(cut: &Cut, author: &str) -> Value {
    let mut status = json!(StatusReply {
        state: cut.state,
        manifest_sha256: None,
        sealed_key: None,
        handoff: None,
        takeover: cut.takeovers.get(author).cloned(),
        failure: None,
        archive: None,
    });
    if let Some(detail) = &cut.hub_takeover_detail {
        status["takeover"]["detail"] = detail.clone();
    }
    status
}

fn latch(state: &mut State, cut_id: &str) {
    let cut = &state.cuts[cut_id];
    for item in &cut.items {
        state.handed_off.insert(
            (cut.author.clone(), item.session_ref.clone()),
            cut_id.into(),
        );
    }
}

fn apply_effect(state: &mut State, cut_id: &str, author: &str, effect: Option<&Effect>) {
    let cut = state.cuts.get_mut(cut_id).unwrap();
    match effect {
        Some(Effect::Seal(next, failure)) if cut.state == SealState::Pending => {
            cut.state = *next;
            cut.failure = failure.clone();
            if *next == SealState::Aborted {
                cut.aborted = true;
                cut.handoff = handoff(HandoffState::Aborted);
            }
        }
        Some(Effect::UploadFailed(code, detail)) if cut.receiver.is_some() => {
            cut.upload = Some(json!({"state":"failed","code":code,"detail":detail}));
        }
        Some(Effect::Handoff(next))
            if !matches!(
                cut.handoff.state,
                HandoffState::Released | HandoffState::TakenOver | HandoffState::Aborted
            ) =>
        {
            cut.handoff = next.clone();
        }
        Some(Effect::Takeover(next))
            if cut
                .takeovers
                .get(author)
                .is_none_or(|progress| progress.state != TakeoverState::Taken) =>
        {
            cut.takeovers.insert(author.into(), next.clone());
        }
        Some(Effect::HubTakeoverFailed(code, detail))
            if cut.receiver.as_deref() == Some(author) =>
        {
            cut.takeovers.insert(
                author.into(),
                TakeoverProgress {
                    state: TakeoverState::Failed,
                    session_ref: None,
                    code: Some(code.clone()),
                },
            );
            cut.hub_takeover_detail = detail.clone();
        }
        _ => {}
    }
}

fn execute(
    state: &mut State,
    author: &str,
    request: &Request,
    effect: Option<&Effect>,
) -> Result<Value, TransportError> {
    if let Some(reply) = execute_archive(state, author, request, effect)? {
        return Ok(reply);
    }
    let cut_id = request.cut_id();
    if let Request::Release(_) = request {
        let key = (author.to_owned(), cut_id.to_owned());
        if let Some(reply) = state.releases.get(&key) {
            return Ok(json!(reply));
        }
        let cut = state
            .cuts
            .get(cut_id)
            .ok_or_else(|| refuse("cut_release_unknown", None))?;
        let outcome = if cut.aborted && cut.author == author {
            ReleaseOutcome::Aborted
        } else if matches!(cut.state, SealState::Published | SealState::Sealed) {
            ReleaseOutcome::Published
        } else {
            return Err(refuse("cut_release_unknown", None));
        };
        let reply = ReleaseReply {
            outcome,
            reservation_dropped: !matches!(effect, Some(Effect::Release(false))),
        };
        state.releases.insert(key, reply.clone());
        return Ok(json!(reply));
    }
    if let Request::Seal(seal) = request {
        if let Some(cut) = state.cuts.get(cut_id) {
            // A matching seal replay reports its current state even if a stream
            // has since advanced (AGENT_SYNC.md, move step 3).
            if cut.author != author || cut.items != seal.items || cut.receiver != seal.receiver {
                return Err(refuse("id_reused", None));
            }
        } else {
            check_items(state, author, &seal.items)?;
            state.cuts.insert(
                cut_id.into(),
                Cut {
                    author: author.into(),
                    items: seal.items.clone(),
                    state: if seal.receiver.is_some() && effect.is_none() {
                        SealState::Sealed
                    } else {
                        SealState::Pending
                    },
                    handoff: handoff(HandoffState::NotStarted),
                    failure: None,
                    aborted: false,
                    takeovers: BTreeMap::new(),
                    receiver: seal.receiver.clone(),
                    upload: None,
                    hub_takeover_detail: None,
                    hub_import_aborted: false,
                    hub_import_accepted: false,
                    accepted_floors: BTreeMap::new(),
                },
            );
        }
        apply_effect(state, cut_id, author, effect);
        return Ok(local_status(&state.cuts[cut_id]));
    }
    let cut = state
        .cuts
        .get(cut_id)
        .ok_or_else(|| refuse("not_found", None))?;
    match request {
        Request::Status(_) => {
            if cut.author != author
                && cut.state != SealState::Published
                && !cut.takeovers.contains_key(author)
            {
                return Err(refuse("not_found", None));
            }
            apply_effect(state, cut_id, author, effect);
            let cut = &state.cuts[cut_id];
            Ok(if cut.author == author {
                local_status(cut)
            } else {
                remote_status(cut, author)
            })
        }
        Request::Read(_) => {
            // Other devices see only published cuts (AGENT_SYNC.md, Resume step 1).
            // cut_ops::read also lets the sealer read its own local items early.
            if cut.author != author
                && cut.state != SealState::Published
                && !cut
                    .takeovers
                    .get(author)
                    .is_some_and(|p| p.state == TakeoverState::Taken)
            {
                return Err(refuse("not_found", None));
            }
            let mut items = cut.items.clone();
            if cut.hub_import_accepted {
                for item in &mut items {
                    if let Some(floor) = cut.accepted_floors.get(&item.session_ref) {
                        item.floor = Some(*floor);
                    }
                }
            }
            Ok(json!(ReadReply {
                items,
                author: cut.author.clone()
            }))
        }
        Request::Handoff(_) => {
            // Only the sealer can release its containers, and only after publication
            // proves their bytes reached the cloud (AGENT_SYNC.md, move step 6).
            if cut.author != author {
                return Err(refuse("not_found", None));
            }
            if !matches!(cut.state, SealState::Published | SealState::Sealed) {
                return Err(refuse("cut_not_published", None));
            }
            if cut.aborted {
                return Err(refuse("cut_handoff_started", None));
            }
            let taken = cut
                .takeovers
                .values()
                .any(|progress| progress.state == TakeoverState::Taken);
            let cut = state.cuts.get_mut(cut_id).unwrap();
            if !matches!(
                cut.handoff.state,
                HandoffState::Released | HandoffState::TakenOver
            ) {
                cut.handoff = handoff(if taken {
                    HandoffState::TakenOver
                } else {
                    HandoffState::InProgress
                });
            }
            latch(state, cut_id);
            apply_effect(state, cut_id, author, effect);
            Ok(json!(state.cuts[cut_id].handoff))
        }
        Request::Takeover(request) => {
            // Takeover requires another device's published cut; it cannot acquire
            // this device's own cut (AGENT_SYNC.md, Resume step 5).
            if cut.author == author {
                return Err(refuse(
                    if cut.state == SealState::Published {
                        "invalid_request"
                    } else {
                        "cut_not_published"
                    },
                    None,
                ));
            }
            if cut.state == SealState::Sealed {
                if cut.receiver.as_deref() != Some(author) {
                    return Err(refuse("hub_not_granted", None));
                }
                if cut.aborted || cut.hub_import_aborted {
                    return Err(refuse("cut_object_missing", None));
                }
                if request.author.as_ref() != Some(&cut.author)
                    || request.manifest_sha256.as_deref() != Some("opaque-manifest")
                    || request.sealed_key.as_deref() != Some("opaque-key")
                {
                    return Err(refuse("verify_failed", None));
                }
            } else if cut.state != SealState::Published {
                return Err(refuse("not_found", None));
            }
            let default = if cut.state == SealState::Sealed && effect.is_none() {
                TakeoverState::Taken
            } else {
                TakeoverState::InProgress
            };
            let cut = state.cuts.get_mut(cut_id).unwrap();
            let progress = cut
                .takeovers
                .entry(author.into())
                .or_insert_with(|| takeover(default));
            if progress.state == TakeoverState::Failed {
                *progress = takeover(TakeoverState::InProgress);
            }
            apply_effect(state, cut_id, author, effect);
            let cut = &state.cuts[cut_id];
            let progress = &cut.takeovers[author];
            let mut reply = json!(TakeoverReply {
                takeover: progress.state,
                session_ref: progress.session_ref.clone(),
                code: progress.code.clone(),
                agent_id: None,
                participants: None,
            });
            if let Some(detail) = &cut.hub_takeover_detail {
                reply["detail"] = detail.clone();
            }
            Ok(reply)
        }
        Request::Abort(_) => {
            if cut.receiver.as_deref() == Some(author) {
                if cut.hub_import_accepted {
                    return Err(refuse("cut_accepted", None));
                }
                let cut = state.cuts.get_mut(cut_id).unwrap();
                cut.hub_import_aborted = true;
                cut.takeovers.remove(author);
                return Ok(json!(AbortReply {
                    handoff: HandoffState::Aborted,
                    state: SealState::Aborted,
                }));
            }
            // Once either handoff or takeover starts, abort cannot restore ownership.
            // Earlier aborts keep published cuts readable but cancel pending ones
            // permanently (AGENT_SYNC.md, Abort).
            if cut.author != author {
                return Err(refuse("not_found", None));
            }
            if !matches!(
                cut.handoff.state,
                HandoffState::NotStarted | HandoffState::Aborted
            ) || (cut.receiver.is_none() && !cut.takeovers.is_empty())
            {
                return Err(refuse("cut_handoff_started", None));
            }
            let cut = state.cuts.get_mut(cut_id).unwrap();
            if cut.state == SealState::Pending {
                cut.state = SealState::Aborted;
            }
            cut.aborted = true;
            cut.handoff = handoff(HandoffState::Aborted);
            Ok(json!(AbortReply {
                handoff: HandoffState::Aborted,
                state: cut.state
            }))
        }
        Request::Accept(_) => {
            // A move back re-enables writes only for its incoming containers on this
            // device. A repeat may return empty after those restrictions are gone
            // (AGENT_SYNC.md, Moving back; cut_ops::execute).
            if cut.author == author {
                return Err(refuse(
                    if cut.state == SealState::Published {
                        "invalid_request"
                    } else {
                        "cut_not_published"
                    },
                    None,
                ));
            }
            if cut.state == SealState::Sealed {
                if !cut
                    .takeovers
                    .get(author)
                    .is_some_and(|p| p.state == TakeoverState::Taken)
                {
                    return Err(refuse("cut_object_missing", None));
                }
            } else if cut.state != SealState::Published {
                return Err(refuse("cut_not_published", None));
            }
            let refs: BTreeSet<_> = cut
                .items
                .iter()
                .map(|item| item.session_ref.clone())
                .collect();
            if cut.receiver.as_deref() == Some(author) {
                state.cuts.get_mut(cut_id).unwrap().hub_import_accepted = true;
            }
            let lifted: Vec<_> = refs
                .into_iter()
                .filter(|reference| {
                    state
                        .handed_off
                        .remove(&(author.into(), reference.clone()))
                        .is_some()
                })
                .collect();
            Ok(json!(AcceptReply { lifted }))
        }
        Request::Seal(_) | Request::Release(_) => unreachable!(),
    }
}

/// Checks a seal's items against this device's streams, as engram does for
/// hub and archive seals alike.
fn check_items(state: &State, author: &str, items: &[CutItem]) -> Result<(), TransportError> {
    for item in items {
        let local = state
            .streams
            .get(&(author.into(), item.session_ref.clone(), item.stream.clone()))
            .ok_or_else(|| refuse("cut_item_unknown", None))?;
        if local.end_offset != item.end_offset {
            return Err(refuse(
                "cut_end_mismatch",
                Some(json!({"stream":item.stream,"endOffset":local.end_offset})),
            ));
        }
        if local.digest != item.digest {
            return Err(refuse(
                "cut_digest_mismatch",
                Some(json!({"stream":item.stream})),
            ));
        }
    }
    Ok(())
}

// Archive cuts and restores below answer as engram 3f82c098 does in its
// recorded samples (tests/fixtures/engram-archive-v1/). The stand-in shares one
// store across devices, so a released archive is visible to every device's
// restore, where the real file would have been copied over first.

/// A cut sealed into an archive file. Its id is the archive id.
#[derive(Debug, Clone)]
pub(crate) struct ArchiveCut {
    pub(crate) author: String,
    pub(crate) items: Vec<CutItem>,
    pub(crate) archive: SealArchive,
    pub(crate) write: ArchiveProgress,
    /// `Published` after `cut.release`, `Aborted` after `cut.abort`.
    pub(crate) outcome: Option<ReleaseOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RestorePhase {
    Importing,
    Taken,
    Accepted,
    Released,
    Aborted,
}

/// A restore cut: a takeover from an archive file.
#[derive(Debug, Clone)]
pub(crate) struct RestoreCut {
    pub(crate) author: String,
    pub(crate) archive: TakeoverArchive,
    pub(crate) phase: RestorePhase,
    /// The failure code while importing; a failed restore never resumes here.
    pub(crate) failure: Option<String>,
    label: ArchiveLabel,
    items: Vec<CutItem>,
    /// The device whose streams the archive froze; restored reads come from
    /// its payloads.
    source_author: String,
    lifted: Option<Vec<String>>,
}

impl FakeDoor {
    pub(crate) fn archive(&self, cut_id: &str) -> Option<ArchiveCut> {
        self.state.lock().unwrap().archives.get(cut_id).cloned()
    }

    pub(crate) fn replace_archive_item(&self, cut_id: &str, session_ref: &str, bytes: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        let archive = state.archives.get_mut(cut_id).unwrap();
        let item = archive
            .items
            .iter_mut()
            .find(|item| item.session_ref == session_ref)
            .unwrap();
        item.end_offset = bytes.len() as u64;
        item.digest = entorhinal_catalog::sha256_hex(&bytes);
        let key = (archive.author.clone(), item.session_ref.clone());
        state.payloads.insert(key, bytes);
    }

    pub(crate) fn restore(&self, cut_id: &str) -> Option<RestoreCut> {
        self.state.lock().unwrap().restores.get(cut_id).cloned()
    }
}

/// Engram's archive and receiver refusals repeat the code as the message.
fn archive_refusal(code: &str, detail: Option<Value>) -> TransportError {
    TransportError::Refusal {
        code: code.into(),
        detail,
        message: Some(code.into()),
    }
}

fn released_reply(outcome: ReleaseOutcome) -> Value {
    json!(ReleaseReply {
        outcome,
        reservation_dropped: true,
    })
}

fn step_unavailable(method: &str) -> TransportError {
    archive_refusal(
        "hub_cut_step_unavailable",
        Some(json!({"detail":{"method":method}})),
    )
}

/// Answers requests that seal or restore an archive, or that name an archive
/// or restore cut. Returns `None` for hub and move cuts.
fn execute_archive(
    state: &mut State,
    author: &str,
    request: &Request,
    effect: Option<&Effect>,
) -> Result<Option<Value>, TransportError> {
    let cut_id = request.cut_id();
    match request {
        Request::Seal(seal) if seal.archive.is_some() => {
            seal_archive(state, author, seal, effect).map(Some)
        }
        Request::Takeover(takeover) if takeover.archive.is_some() => {
            takeover_archive(state, author, takeover, effect).map(Some)
        }
        Request::Seal(_) | Request::Takeover(_)
            if state.archives.contains_key(cut_id) || state.restores.contains_key(cut_id) =>
        {
            Err(archive_refusal("id_reused", None))
        }
        _ if state.archives.contains_key(cut_id) => {
            archive_op(state, author, request, effect).map(Some)
        }
        _ if state.restores.contains_key(cut_id) => {
            restore_op(state, author, request, effect).map(Some)
        }
        _ => Ok(None),
    }
}

fn seal_archive(
    state: &mut State,
    author: &str,
    seal: &SealRequest,
    effect: Option<&Effect>,
) -> Result<Value, TransportError> {
    let cut_id = seal.cut_id.as_str();
    let archive = seal.archive.clone().expect("an archive seal");
    if state.cuts.contains_key(cut_id) || state.restores.contains_key(cut_id) {
        return Err(archive_refusal("id_reused", None));
    }
    if let Some(cut) = state.archives.get(cut_id) {
        // An identical seal replays the current answer; a different label,
        // items or ticket under the same id refuses (seal-id-reused.json).
        if cut.author != author || cut.items != seal.items || cut.archive != archive {
            return Err(archive_refusal(
                "id_reused",
                Some(json!({"endOffset":null,"sessionRef":null,"stream":null})),
            ));
        }
    } else {
        check_items(state, author, &seal.items)?;
        state.archives.insert(
            cut_id.into(),
            ArchiveCut {
                author: author.into(),
                items: seal.items.clone(),
                archive,
                write: ArchiveProgress {
                    state: ArchiveWriteState::Writing,
                    code: None,
                    detail: None,
                    message: None,
                },
                outcome: None,
            },
        );
    }
    let cut = state.archives.get_mut(cut_id).unwrap();
    if let Some(Effect::ArchiveWrite(next)) = effect {
        apply_write(cut, next);
    }
    let mut reply = archive_status(cut);
    reply["cancelledFloors"] = json!([]);
    Ok(reply)
}

fn apply_write(cut: &mut ArchiveCut, next: &ArchiveProgress) {
    if cut.write.state == ArchiveWriteState::Writing && cut.outcome.is_none() {
        cut.write = next.clone();
    }
}

/// `{state, archive, handoff}`: top-level `pending` while writing or after a
/// write failure, `sealed` once written, then `released` or `aborted`.
fn archive_status(cut: &ArchiveCut) -> Value {
    let (state, handoff_state) = match cut.outcome {
        Some(ReleaseOutcome::Published) => (SealState::Released, HandoffState::Expiring),
        Some(ReleaseOutcome::Aborted) => (SealState::Aborted, HandoffState::NotStarted),
        None if cut.write.state == ArchiveWriteState::Written => {
            (SealState::Sealed, HandoffState::NotStarted)
        }
        None => (SealState::Pending, HandoffState::NotStarted),
    };
    json!(StatusReply {
        state,
        manifest_sha256: None,
        sealed_key: None,
        handoff: Some(handoff(handoff_state)),
        takeover: None,
        failure: None,
        archive: Some(cut.write.clone()),
    })
}

fn archive_op(
    state: &mut State,
    author: &str,
    request: &Request,
    effect: Option<&Effect>,
) -> Result<Value, TransportError> {
    let cut_id = request.cut_id();
    let cut = state.archives.get_mut(cut_id).unwrap();
    if cut.author != author {
        return Err(archive_refusal(
            if matches!(request, Request::Release(_)) {
                "cut_release_unknown"
            } else {
                "not_found"
            },
            None,
        ));
    }
    match request {
        Request::Status(_) => {
            match effect {
                Some(Effect::ArchiveWrite(next)) => apply_write(cut, next),
                None if cut.write.state == ArchiveWriteState::Writing => {
                    apply_write(
                        cut,
                        &ArchiveProgress {
                            state: ArchiveWriteState::Written,
                            code: None,
                            detail: None,
                            message: None,
                        },
                    );
                }
                _ => {}
            }
            Ok(archive_status(cut))
        }
        Request::Read(_) => Ok(json!(ReadReply {
            items: cut.items.clone(),
            author: cut.author.clone(),
        })),
        Request::Handoff(_) => Err(step_unavailable("cut.handoff")),
        Request::Accept(_) => Err(refuse("invalid_request", None)),
        Request::Abort(_) => {
            // Abort before release unfreezes the streams and deletes the
            // file; after release the source stays handed off.
            if cut.outcome == Some(ReleaseOutcome::Published) {
                return Err(archive_refusal("cut_handoff_started", None));
            }
            cut.outcome = Some(ReleaseOutcome::Aborted);
            Ok(released_reply(ReleaseOutcome::Aborted))
        }
        Request::Release(_) => {
            if let Some(outcome) = cut.outcome {
                return Ok(released_reply(outcome));
            }
            if cut.write.state != ArchiveWriteState::Written {
                return Err(archive_refusal("archive_not_written", None));
            }
            cut.outcome = Some(ReleaseOutcome::Published);
            let refs: Vec<_> = cut.items.iter().map(|i| i.session_ref.clone()).collect();
            for session_ref in refs {
                state
                    .handed_off
                    .insert((author.into(), session_ref), cut_id.into());
            }
            Ok(released_reply(ReleaseOutcome::Published))
        }
        Request::Seal(_) | Request::Takeover(_) => unreachable!(),
    }
}

fn takeover_archive(
    state: &mut State,
    author: &str,
    request: &TakeoverRequest,
    effect: Option<&Effect>,
) -> Result<Value, TransportError> {
    let cut_id = request.cut_id.as_str();
    let wanted = request.archive.clone().expect("a restore takeover");
    if state.cuts.contains_key(cut_id) || state.archives.contains_key(cut_id) {
        return Err(archive_refusal("id_reused", None));
    }
    if let Some(restore) = state.restores.get(cut_id) {
        // A replay must name the same archive and ticket.
        if restore.author != author || restore.archive != wanted {
            return Err(archive_refusal("id_reused", None));
        }
    } else {
        // The file must exist and its writing cut must have released.
        let archive = state
            .archives
            .get(&wanted.archive_id)
            .filter(|a| {
                a.write.state == ArchiveWriteState::Written
                    && a.outcome == Some(ReleaseOutcome::Published)
            })
            .ok_or_else(|| archive_refusal("archive_not_found", None))?;
        // An account-key archive (sealed without a ticket) takes no ticket; a
        // password archive needs one.
        match (&archive.archive.ticket, &wanted.ticket) {
            (None, Some(_)) => {
                return Err(TransportError::Refusal {
                    code: "invalid_request".into(),
                    detail: Some(json!({"field":"archive.ticket"})),
                    message: Some("parameter archive.ticket is missing or malformed".into()),
                })
            }
            (Some(_), None) => return Err(archive_refusal("archive_ticket_unknown", None)),
            _ => {}
        }
        let restore = RestoreCut {
            author: author.into(),
            archive: wanted,
            phase: RestorePhase::Importing,
            failure: None,
            label: archive.archive.label.clone(),
            items: archive.items.clone(),
            source_author: archive.author.clone(),
            lifted: None,
        };
        state.restores.insert(cut_id.into(), restore);
    }
    let restore = state.restores.get_mut(cut_id).unwrap();
    apply_restore(restore, effect);
    let (phase, index) = restore_phase(restore);
    Ok(json!({
        "agentId": restore.label.agent_id,
        "participants": restore.label.participants,
        "takeover": phase,
        "index": index,
        "code": restore.failure,
        "detail": null,
    }))
}

/// A scripted `Effect::Takeover` moves an importing restore on: `taken`, a
/// `failed` with its code, or `in_progress` to hold it there.
fn apply_restore(restore: &mut RestoreCut, effect: Option<&Effect>) {
    if restore.phase != RestorePhase::Importing || restore.failure.is_some() {
        return;
    }
    if let Some(Effect::Takeover(next)) = effect {
        match next.state {
            TakeoverState::Taken => restore.phase = RestorePhase::Taken,
            TakeoverState::Failed => {
                restore.failure = Some(next.code.clone().unwrap_or_else(|| "failed".into()));
            }
            TakeoverState::Aborted => restore.phase = RestorePhase::Aborted,
            TakeoverState::NotStarted | TakeoverState::InProgress => {}
        }
    }
}

/// The takeover phase string and failure `index`. A lost password ticket
/// fails before the manifest is opened, so it names no stream; the stand-in
/// attributes any other failure to the first stream.
fn restore_phase(restore: &RestoreCut) -> (&'static str, Value) {
    match (restore.phase, &restore.failure) {
        (RestorePhase::Aborted, _) => ("aborted", Value::Null),
        (RestorePhase::Importing, Some(code)) if code == "archive_ticket_unknown" => {
            ("failed", Value::Null)
        }
        (RestorePhase::Importing, Some(_)) => ("failed", json!(0)),
        (RestorePhase::Importing, None) => ("in_progress", Value::Null),
        _ => ("taken", Value::Null),
    }
}

fn restore_status(restore: &RestoreCut) -> Value {
    let verified = restore.failure.as_deref() != Some("archive_ticket_unknown");
    let (phase, index) = restore_phase(restore);
    let takeover = match phase {
        "aborted" => json!({"state":phase,"manifestVerified":verified}),
        "failed" => json!({
            "state":phase,"manifestVerified":verified,"index":index,
            "code":restore.failure,"detail":null
        }),
        _ => {
            let imported = phase == "taken";
            let streams: Vec<_> = (0..restore.items.len())
                .map(|index| {
                    json!({"index":index,"state":if imported {"imported"} else {"pending"}})
                })
                .collect();
            json!({"state":phase,"manifestVerified":verified,"streams":streams})
        }
    };
    json!({"state":if verified {"sealed"} else {"pending"},"takeover":takeover})
}

/// Accept and release on a restore that is still importing: a failed one
/// cannot resume, a running one has not finished.
fn incomplete_refusal(restore: &RestoreCut) -> TransportError {
    archive_refusal(
        if restore.failure.is_some() {
            "cut_takeover_closed"
        } else {
            "cut_takeover_incomplete"
        },
        None,
    )
}

fn restore_op(
    state: &mut State,
    author: &str,
    request: &Request,
    effect: Option<&Effect>,
) -> Result<Value, TransportError> {
    let cut_id = request.cut_id();
    let restore = state.restores.get_mut(cut_id).unwrap();
    if restore.author != author {
        return Err(archive_refusal("not_found", None));
    }
    let ticket_lost = restore.failure.as_deref() == Some("archive_ticket_unknown");
    match request {
        Request::Status(_) => {
            if effect.is_none()
                && restore.phase == RestorePhase::Importing
                && restore.failure.is_none()
            {
                restore.phase = RestorePhase::Taken;
            }
            apply_restore(restore, effect);
            Ok(restore_status(restore))
        }
        Request::Read(_) => {
            if ticket_lost {
                return Err(archive_refusal("archive_ticket_unknown", None));
            }
            if matches!(
                restore.phase,
                RestorePhase::Released | RestorePhase::Aborted
            ) {
                return Err(archive_refusal("cut_not_published", None));
            }
            // A restore has no hub author, so engram reports an all-zero one
            // (cut-read-restore.json).
            Ok(json!(ReadReply {
                items: restore.items.clone(),
                author: "0".repeat(32),
            }))
        }
        Request::Handoff(_) => Err(step_unavailable("cut.handoff")),
        Request::Accept(_) => match restore.phase {
            RestorePhase::Accepted | RestorePhase::Released => {
                Ok(json!({"lifted": restore.lifted.clone().unwrap_or_default()}))
            }
            RestorePhase::Aborted => Err(archive_refusal("cut_takeover_closed", None)),
            RestorePhase::Importing if ticket_lost => {
                Err(archive_refusal("archive_ticket_unknown", None))
            }
            RestorePhase::Importing => Err(incomplete_refusal(restore)),
            RestorePhase::Taken => {
                // Accept lifts any handoff latch this device still holds on
                // the restored streams, as when restoring on the computer that
                // wrote the archive.
                let refs: BTreeSet<_> = restore
                    .items
                    .iter()
                    .map(|item| item.session_ref.clone())
                    .collect();
                let lifted: Vec<_> = refs
                    .into_iter()
                    .filter(|reference| {
                        state
                            .handed_off
                            .remove(&(author.into(), reference.clone()))
                            .is_some()
                    })
                    .collect();
                let restore = state.restores.get_mut(cut_id).unwrap();
                restore.phase = RestorePhase::Accepted;
                restore.lifted = Some(lifted.clone());
                Ok(json!(AcceptReply { lifted }))
            }
        },
        Request::Abort(_) => match restore.phase {
            RestorePhase::Accepted | RestorePhase::Released => {
                Err(archive_refusal("cut_takeover_closed", None))
            }
            _ => {
                restore.phase = RestorePhase::Aborted;
                Ok(released_reply(ReleaseOutcome::Aborted))
            }
        },
        Request::Release(_) => match restore.phase {
            RestorePhase::Aborted => Ok(released_reply(ReleaseOutcome::Aborted)),
            RestorePhase::Released => Ok(released_reply(ReleaseOutcome::Published)),
            RestorePhase::Importing | RestorePhase::Taken => Err(incomplete_refusal(restore)),
            RestorePhase::Accepted => {
                restore.phase = RestorePhase::Released;
                Ok(released_reply(ReleaseOutcome::Published))
            }
        },
        Request::Seal(_) | Request::Takeover(_) => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "00112233445566778899aabbccddeeff";
    const BACK: &str = "ffeeddccbbaa99887766554433221100";
    const REF: &str = "11111111111111111111111111111111";
    const OTHER: &str = "22222222222222222222222222222222";

    fn item(reference: &str) -> CutItem {
        CutItem {
            session_ref: reference.into(),
            stream: "reserved:broca".into(),
            end_offset: 42,
            digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            floor: None,
        }
    }
    fn cut(id: &str) -> CutRequest {
        CutRequest { cut_id: id.into() }
    }
    fn seal(id: &str, items: Vec<CutItem>) -> SealRequest {
        SealRequest {
            receiver: None,
            archive: None,
            cut_id: id.into(),
            items,
        }
    }
    fn fixture() -> (FakeDoor, FakeDoor, SealRequest) {
        let source = FakeDoor::new([1; 16]);
        let receiver = source.for_author([2; 16]);
        source.set_stream(item(REF));
        (source, receiver, seal(ID, vec![item(REF)]))
    }
    async fn publish(source: &FakeDoor, request: &SealRequest) {
        source.client().seal(request).await.unwrap();
        source.script("cut.status", Effect::Seal(SealState::Published, None));
        assert_eq!(
            source
                .client()
                .status(&cut(&request.cut_id))
                .await
                .unwrap()
                .state,
            SealState::Published
        );
    }
    fn error_code(error: TransportError) -> String {
        match error {
            TransportError::Refusal { code, .. } => code,
            other => panic!("unexpected {other:?}"),
        }
    }
    fn seal_code(door: &FakeDoor, request: &SealRequest) -> String {
        error_code(
            door.handle("reserved:entorhinal", "cut.seal", json!(request))
                .unwrap_err(),
        )
    }

    #[test]
    fn only_reserved_entorhinal_is_admitted_for_every_op() {
        let door = FakeDoor::new([1; 16]);
        for caller in [
            "direct",
            "reserved:engram",
            "reserved:broca",
            "entorhinal",
            "session:entorhinal",
            "flow:entorhinal",
        ] {
            for op in OPS {
                assert_eq!(
                    error_code(door.handle(caller, op, json!({"cutId":ID})).unwrap_err()),
                    "caller_forbidden"
                );
            }
        }
        assert!(door.calls().is_empty());
    }

    #[test]
    fn item_syntax_is_strict_and_empty_cuts_are_refused() {
        let (door, _, request) = fixture();
        let mut invalid = vec![seal(ID, vec![])];
        for stream in [
            "broca",
            "reserved:",
            "reserved:a:b",
            "reserved:a b",
            "reserved:a/b",
        ] {
            let mut item = item(REF);
            item.stream = stream.into();
            invalid.push(seal(ID, vec![item]));
        }
        for field in ["cutId", "sessionRef", "digest", "stream", "endOffset"] {
            let mut value = json!(&request);
            if field == "cutId" {
                value[field] = json!("ABCDEF");
            } else {
                value["items"][0][field] = json!(false);
            }
            assert_eq!(
                error_code(
                    door.handle("reserved:entorhinal", "cut.seal", value)
                        .unwrap_err()
                ),
                "invalid_request"
            );
        }
        for mut item in [item("not-hex"), item(REF), item(REF)] {
            if item.session_ref == REF {
                item.digest = "A".repeat(64);
            }
            invalid.push(seal(ID, vec![item]));
        }
        for request in invalid {
            assert_eq!(seal_code(&door, &request), "invalid_request");
        }
        for params in [
            json!({"cutId":ID,"extra":true}),
            json!({"cutId":ID,"op":"cut.status"}),
        ] {
            assert_eq!(
                error_code(
                    door.handle("reserved:entorhinal", "cut.status", params)
                        .unwrap_err()
                ),
                "invalid_request"
            );
        }
        assert!(door.cut(ID).is_none());
    }

    #[tokio::test]
    async fn seal_enforces_1024_item_cap_at_exact_boundary() {
        let door = FakeDoor::new([1; 16]);
        let items: Vec<_> = (0..ITEM_CAP).map(|i| item(&format!("{i:032x}"))).collect();
        for item in &items {
            door.set_stream(item.clone());
        }
        let mut too_many = items.clone();
        too_many.push(item(OTHER));
        assert_eq!(seal_code(&door, &seal(ID, too_many)), "too_large");
        assert!(door.cut(ID).is_none());
        assert_eq!(
            door.client().seal(&seal(ID, items)).await.unwrap().state,
            SealState::Pending
        );
    }

    #[test]
    fn duplicate_items_are_refused_without_a_seal_or_fence() {
        let (door, _, _) = fixture();
        assert_eq!(
            seal_code(&door, &seal(ID, vec![item(REF), item(REF)])),
            "cut_item_duplicate"
        );
        assert!(door.cut(ID).is_none());
        assert!(door.admit(REF).is_ok());
    }
    #[test]
    fn unknown_items_are_refused_without_a_seal_or_fence() {
        let (door, _, _) = fixture();
        assert_eq!(
            seal_code(&door, &seal(ID, vec![item(OTHER)])),
            "cut_item_unknown"
        );
        assert!(door.cut(ID).is_none());
        assert!(door.admit(REF).is_ok());
    }
    #[test]
    fn mismatched_end_is_refused_without_a_seal_or_fence() {
        let (door, _, _) = fixture();
        let mut item = item(REF);
        item.end_offset = 41;
        assert_eq!(seal_code(&door, &seal(ID, vec![item])), "cut_end_mismatch");
        assert!(door.cut(ID).is_none());
        assert!(door.admit(REF).is_ok());
    }
    #[test]
    fn mismatched_digest_is_refused_without_a_seal_or_fence() {
        let (door, _, _) = fixture();
        let mut item = item(REF);
        item.digest = "b".repeat(64);
        assert_eq!(
            seal_code(&door, &seal(ID, vec![item])),
            "cut_digest_mismatch"
        );
        assert!(door.cut(ID).is_none());
        assert!(door.admit(REF).is_ok());
    }

    #[tokio::test]
    async fn seal_replay_returns_current_state_and_different_items_refuse_id_reused() {
        let (source, _, request) = fixture();
        publish(&source, &request).await;
        let mut changed = request.clone();
        changed.items[0].end_offset = 43;
        assert_eq!(seal_code(&source, &changed), "id_reused");
        source.set_stream(changed.items[0].clone());
        assert_eq!(
            source.client().seal(&request).await.unwrap().state,
            SealState::Published
        );
        assert_eq!(source.cut(ID).unwrap().items, request.items);
    }

    #[tokio::test]
    async fn admits_are_fenced_from_seal_through_publication_until_handoff_or_abort() {
        let (source, receiver, request) = fixture();
        source.client().seal(&request).await.unwrap();
        assert_eq!(
            error_code(source.admit(REF).unwrap_err()),
            "cut_pending_handoff"
        );
        assert!(source.admit(OTHER).is_ok());
        assert!(receiver.admit(REF).is_ok());
        publish(&source, &request).await;
        assert_eq!(
            error_code(source.admit(REF).unwrap_err()),
            "cut_pending_handoff"
        );
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap().state,
            HandoffState::InProgress
        );
        assert_eq!(
            error_code(source.admit(REF).unwrap_err()),
            "container_handed_off"
        );
        let (source, _, request) = fixture();
        publish(&source, &request).await;
        assert!(matches!(
            source.client().abort(&cut(ID)).await.unwrap(),
            AbortResponse::Move(AbortReply {
                state: SealState::Published,
                ..
            })
        ));
        assert!(source.admit(REF).is_ok());
        assert!(matches!(
            source.client().abort(&cut(ID)).await.unwrap(),
            AbortResponse::Move(AbortReply {
                handoff: HandoffState::Aborted,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn read_returns_sealer_and_remote_reads_require_a_published_manifest() {
        let (source, receiver, request) = fixture();
        source.client().seal(&request).await.unwrap();
        let local = source.client().read(&cut(ID)).await.unwrap();
        assert_eq!(local.author, "01010101010101010101010101010101");
        assert_eq!(local.items, request.items);
        let local_status = source.client().status(&cut(ID)).await.unwrap();
        assert_eq!(local_status.state, SealState::Pending);
        assert_eq!(
            local_status.handoff.unwrap().state,
            HandoffState::NotStarted
        );
        assert!(local_status.takeover.is_none());
        assert_eq!(
            receiver.client().read(&cut(ID)).await.unwrap_err().code(),
            "not_found"
        );
        assert_eq!(
            receiver.client().status(&cut(ID)).await.unwrap_err().code(),
            "not_found"
        );
        publish(&source, &request).await;
        assert_eq!(receiver.client().read(&cut(ID)).await.unwrap(), local);
        let status = receiver.client().status(&cut(ID)).await.unwrap();
        assert_eq!(status.state, SealState::Published);
        assert!(status.handoff.is_none());
        receiver.script("cut.read", Effect::Refuse("verify_failed".into()));
        assert_eq!(
            receiver.client().read(&cut(ID)).await.unwrap_err().code(),
            "verify_failed"
        );
    }

    #[tokio::test]
    async fn failed_and_aborted_seals_are_terminal_and_release_pending_fences() {
        for terminal in [SealState::Failed, SealState::Aborted] {
            let (source, receiver, request) = fixture();
            source.client().seal(&request).await.unwrap();
            source.script(
                "cut.status",
                Effect::Seal(
                    terminal,
                    Some(json!({"sessionRef":REF,"code":"lease_held_elsewhere"})),
                ),
            );
            assert_eq!(
                source.client().status(&cut(ID)).await.unwrap().state,
                terminal
            );
            assert!(source.admit(REF).is_ok());
            assert_eq!(
                receiver.client().read(&cut(ID)).await.unwrap_err().code(),
                "not_found"
            );
            source.script("cut.seal", Effect::Seal(SealState::Published, None));
            assert_eq!(
                source.client().seal(&request).await.unwrap().state,
                terminal
            );
        }
        let (source, receiver, request) = fixture();
        source.client().seal(&request).await.unwrap();
        assert!(matches!(
            source.client().abort(&cut(ID)).await.unwrap(),
            AbortResponse::Move(AbortReply {
                state: SealState::Aborted,
                ..
            })
        ));
        source.script("cut.status", Effect::Seal(SealState::Published, None));
        assert_eq!(
            source.client().status(&cut(ID)).await.unwrap().state,
            SealState::Aborted
        );
        assert_eq!(
            receiver.client().read(&cut(ID)).await.unwrap_err().code(),
            "not_found"
        );
    }

    #[tokio::test]
    async fn handoff_requires_local_publication_and_retries_failed_progress() {
        let (source, receiver, request) = fixture();
        source.client().seal(&request).await.unwrap();
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap_err().code(),
            "cut_not_published"
        );
        publish(&source, &request).await;
        assert_eq!(
            receiver
                .client()
                .handoff(&cut(ID))
                .await
                .unwrap_err()
                .code(),
            "not_found"
        );
        for code in ["unavailable", "handoff_not_covered"] {
            source.script("cut.handoff", Effect::Refuse(code.into()));
            assert!(source
                .client()
                .handoff(&cut(ID))
                .await
                .unwrap_err()
                .retryable());
        }
        source.script(
            "cut.handoff",
            Effect::Handoff(HandoffReply {
                state: HandoffState::Failed,
                session_ref: Some(REF.into()),
                code: Some("unavailable".into()),
            }),
        );
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap().state,
            HandoffState::Failed
        );
        source.script(
            "cut.handoff",
            Effect::Handoff(handoff(HandoffState::Released)),
        );
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap().state,
            HandoffState::Released
        );
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap().state,
            HandoffState::Released
        );
    }

    #[tokio::test]
    async fn takeover_refuses_self_and_waking_source_reports_taken_over() {
        let (source, receiver, request) = fixture();
        publish(&source, &request).await;
        assert_eq!(
            source.client().takeover(&cut(ID)).await.unwrap_err().code(),
            "invalid_request"
        );
        receiver.script(
            "cut.takeover",
            Effect::Takeover(takeover(TakeoverState::Failed)),
        );
        assert_eq!(
            receiver.client().takeover(&cut(ID)).await.unwrap().takeover,
            TakeoverState::Failed
        );
        receiver.script(
            "cut.takeover",
            Effect::Takeover(takeover(TakeoverState::Taken)),
        );
        assert_eq!(
            receiver.client().takeover(&cut(ID)).await.unwrap().takeover,
            TakeoverState::Taken
        );
        assert_eq!(
            receiver.client().takeover(&cut(ID)).await.unwrap().takeover,
            TakeoverState::Taken
        );
        assert_eq!(
            receiver
                .client()
                .status(&cut(ID))
                .await
                .unwrap()
                .takeover
                .unwrap()
                .state,
            TakeoverState::Taken
        );
        assert_eq!(
            error_code(source.admit(REF).unwrap_err()),
            "cut_pending_handoff"
        );
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap().state,
            HandoffState::TakenOver
        );
        assert_eq!(
            source.client().handoff(&cut(ID)).await.unwrap().state,
            HandoffState::TakenOver
        );
        assert_eq!(
            error_code(source.admit(REF).unwrap_err()),
            "container_handed_off"
        );
    }

    #[tokio::test]
    async fn abort_refuses_after_handoff_or_takeover_has_started() {
        for take_over in [false, true] {
            let (source, receiver, request) = fixture();
            publish(&source, &request).await;
            if take_over {
                receiver.client().takeover(&cut(ID)).await.unwrap();
            } else {
                source.client().handoff(&cut(ID)).await.unwrap();
            }
            assert_eq!(
                source.client().abort(&cut(ID)).await.unwrap_err().code(),
                "cut_handoff_started"
            );
            assert!(!source.cut(ID).unwrap().aborted);
        }
    }

    #[tokio::test]
    async fn accept_refuses_self_sealed_and_unpublished_cuts() {
        let (source, receiver, request) = fixture();
        source.client().seal(&request).await.unwrap();
        assert_eq!(
            receiver.client().accept(&cut(ID)).await.unwrap_err().code(),
            "cut_not_published"
        );
        publish(&source, &request).await;
        assert_eq!(
            source.client().accept(&cut(ID)).await.unwrap_err().code(),
            "invalid_request"
        );
        assert!(receiver
            .client()
            .accept(&cut(ID))
            .await
            .unwrap()
            .lifted
            .is_empty());
    }

    #[tokio::test]
    async fn accept_on_move_back_lifts_only_incoming_local_latches_and_replay_may_be_empty() {
        let (source, receiver, mut request) = fixture();
        source.set_stream(item(OTHER));
        request.items.push(item(OTHER));
        publish(&source, &request).await;
        source.client().handoff(&cut(ID)).await.unwrap();
        receiver.set_stream(item(REF));
        publish(&receiver, &seal(BACK, vec![item(REF)])).await;
        source.client().read(&cut(BACK)).await.unwrap();
        assert_eq!(
            error_code(source.admit(REF).unwrap_err()),
            "container_handed_off"
        );
        assert_eq!(
            source.client().accept(&cut(BACK)).await.unwrap().lifted,
            vec![REF]
        );
        assert!(source.admit(REF).is_ok());
        assert_eq!(
            error_code(source.admit(OTHER).unwrap_err()),
            "container_handed_off"
        );
        assert!(source
            .client()
            .accept(&cut(BACK))
            .await
            .unwrap()
            .lifted
            .is_empty());
        assert_eq!(
            error_code(source.admit(OTHER).unwrap_err()),
            "container_handed_off"
        );
    }

    #[tokio::test]
    async fn lost_seal_and_abort_replies_reconcile_and_repeat_without_reapplying() {
        let (source, _, request) = fixture();
        source.script("cut.seal", Effect::LoseReply(TransportError::NoReply));
        source.client().seal(&request).await.unwrap();
        source.script("cut.abort", Effect::LoseReply(TransportError::NoReply));
        source.client().abort(&cut(ID)).await.unwrap();
        assert!(source.admit(REF).is_ok());
        let calls = source.calls();
        assert_eq!(
            calls
                .iter()
                .map(|call| call.request.op())
                .collect::<Vec<_>>(),
            [
                "cut.seal",
                "cut.status",
                "cut.seal",
                "cut.abort",
                "cut.status",
                "cut.abort"
            ]
        );
        assert_eq!(calls[0].request, calls[2].request);
        assert!(calls
            .iter()
            .all(|call| call.author == "01010101010101010101010101010101"));
        assert_eq!(source.cut(ID).unwrap().state, SealState::Aborted);
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cut_release_admits_only_entorhinal_and_enforces_closed_refusals() {
        let door = FakeDoor::new([1; 16]);
        let request = CutRequest {
            cut_id: "11".repeat(16),
        };
        assert!(
            matches!(door.handle("direct", "cut.release", json!(request)),
            Err(TransportError::Refusal { code, .. }) if code == "caller_forbidden")
        );
        for params in [
            json!({}),
            json!({"cutId":"bad"}),
            json!({"cutId":request.cut_id,"extra":true}),
        ] {
            assert!(
                matches!(door.handle("reserved:entorhinal", "cut.release", params),
                Err(TransportError::Refusal { code, detail:Some(detail), .. })
                if code == "invalid_request" && detail["field"] == "cutId")
            );
        }
        assert!(matches!(door.client().release(&request).await,
            Err(DoorError::Refused { code, .. }) if code == "cut_release_unknown"));
        for code in [
            "unavailable",
            "lease_not_active",
            "plane_version_unsupported",
            "future_code",
        ] {
            door.script("cut.release", Effect::Refuse(code.into()));
            let expected = if code == "future_code" {
                "unavailable"
            } else {
                code
            };
            assert!(matches!(door.client().release(&request).await,
                Err(DoorError::Refused { code, .. }) if code == expected));
        }
        let item = CutItem {
            session_ref: "22".repeat(16),
            stream: "reserved:pi".into(),
            end_offset: 42,
            digest: "33".repeat(32),
            floor: None,
        };
        door.set_stream(item.clone());
        door.script("cut.seal", Effect::Seal(SealState::Published, None));
        door.client()
            .seal(&SealRequest {
                receiver: None,
                archive: None,
                cut_id: request.cut_id.clone(),
                items: vec![item],
            })
            .await
            .unwrap();
        let receiver = door.for_author([2; 16]);
        let first = receiver.client().release(&request).await.unwrap();
        assert_eq!(first.outcome, ReleaseOutcome::Published);
        assert_eq!(receiver.client().release(&request).await.unwrap(), first);
        assert_eq!(door.release_count(), 1);
    }

    #[tokio::test]
    async fn session_admit_and_cover_report_zero_cloud_offset_without_cloud_backup() {
        const SESSION: &str = "11111111111111111111111111111111";
        let door = FakeDoor::new([1; 16]);
        door.set_cloud_backup(false);
        let admitted = door
            .client()
            .session(
                "session.admit",
                json!({"sessionRef":SESSION,"fromOffset":0,"bytes":encode_hex(b"hello")}),
            )
            .await
            .unwrap();
        assert_eq!(
            admitted,
            json!({"durableOffset":5,"cloudOffset":0,"cloudBackup":false})
        );
        let cover = door
            .client()
            .session("session.cover", json!({"sessionRef":SESSION}))
            .await
            .unwrap();
        assert_eq!(
            cover,
            json!({"durableOffset":5,"cloudOffset":0,"cloudBackup":false})
        );

        // Turning cloud backup back on restores cloud coverage reporting.
        door.set_cloud_backup(true);
        let cover = door
            .client()
            .session("session.cover", json!({"sessionRef":SESSION}))
            .await
            .unwrap();
        assert_eq!(cover, json!({"durableOffset":5,"cloudOffset":5}));
    }
}

#[cfg(test)]
mod archive_tests {
    //! The stand-in's archive and restore answers, compared with engram's
    //! recorded replies in `tests/fixtures/engram-archive-v1/` (copied from
    //! engram 3f82c098). Each step names the sample it must match exactly.

    use super::*;
    use std::path::Path;

    const ARCHIVE: &str = "10101010101010101010101010101010";
    const RESTORE: &str = "20202020202020202020202020202020";
    const REF: &str = "0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c";
    const TICKET: &str = "abababababababababababababababababababababababababababababababab";

    fn sample(name: &str) -> Value {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/engram-archive-v1")
            .join(name);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    /// The reply body as engram's wire carries it: the result envelope, or
    /// the refusal's code, message and detail.
    fn wire(door: &FakeDoor, method: &str, params: Value) -> Value {
        match door.handle("reserved:entorhinal", method, params) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
            Err(TransportError::Refusal {
                code,
                detail,
                message,
            }) => {
                let mut body = json!({"code":code});
                if let Some(message) = message {
                    body["message"] = json!(message);
                }
                if let Some(detail) = detail {
                    body["detail"] = detail;
                }
                body
            }
            Err(error) => panic!("{method}: {error:?}"),
        }
    }

    fn answers(door: &FakeDoor, method: &str, params: Value, name: &str) {
        let sample = sample(name);
        assert_eq!(sample["method"], method, "{name}: method");
        assert_eq!(wire(door, method, params), sample["reply"], "{name}");
    }

    fn label() -> Value {
        sample("ticket-restore.json")["reply"]["result"]["label"].clone()
    }

    /// Admits engram's sample payload into this device's stream, so the
    /// stream's end and digest are the ones the restore samples show.
    fn sample_item(door: &FakeDoor) -> CutItem {
        let page = &sample("session-read-restore.json")["reply"]["result"];
        door.handle(
            "reserved:entorhinal",
            "session.admit",
            json!({"sessionRef":REF,"fromOffset":0,"bytes":page["bytes"]}),
        )
        .unwrap();
        let item = CutItem {
            session_ref: REF.into(),
            stream: "reserved:entorhinal".into(),
            end_offset: page["endOffset"].as_u64().unwrap(),
            digest: page["digest"].as_str().unwrap().into(),
            floor: None,
        };
        assert_eq!(
            door.state.lock().unwrap().streams
                [&(door.author.clone(), REF.into(), item.stream.clone())],
            item
        );
        item
    }

    fn seal(cut: &str, item: &CutItem, ticket: Option<&str>) -> Value {
        let mut params = json!({"cutId":cut,"items":[item],"archive":{"label":label()}});
        if let Some(ticket) = ticket {
            params["archive"]["ticket"] = json!(ticket);
        }
        params
    }

    fn takeover(cut: &str, archive: &str, ticket: Option<&str>) -> Value {
        let mut params = json!({"cutId":cut,"archive":{"archiveId":archive}});
        if let Some(ticket) = ticket {
            params["archive"]["ticket"] = json!(ticket);
        }
        params
    }

    fn id(cut: &str) -> Value {
        json!({"cutId":cut})
    }

    #[test]
    fn archive_seal_status_release_and_abort_answer_as_engram_samples() {
        let door = FakeDoor::new([1; 16]);
        let item = sample_item(&door);
        answers(
            &door,
            "cut.seal",
            seal(ARCHIVE, &item, None),
            "seal-writing-replay.json",
        );
        answers(
            &door,
            "cut.seal",
            seal(ARCHIVE, &item, None),
            "seal-writing-replay.json",
        );
        // The sealed streams stay frozen while the archive is live.
        assert!(matches!(
            door.admit(REF).unwrap_err(),
            TransportError::Refusal { code, .. } if code == "cut_pending_handoff"
        ));
        answers(
            &door,
            "cut.seal",
            seal(ARCHIVE, &item, Some(TICKET)),
            "seal-id-reused.json",
        );
        answers(
            &door,
            "cut.release",
            id(ARCHIVE),
            "release-not-written.json",
        );
        answers(&door, "cut.status", id(ARCHIVE), "status-written.json");
        answers(
            &door,
            "cut.handoff",
            id(ARCHIVE),
            "handoff-unavailable.json",
        );
        // The file is not restorable until its writing cut releases.
        let other = door.for_author([2; 16]);
        answers(
            &other,
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, None),
            "takeover-source-not-released.json",
        );
        answers(&door, "cut.release", id(ARCHIVE), "release-archive.json");
        answers(&door, "cut.release", id(ARCHIVE), "release-archive.json");
        answers(&door, "cut.status", id(ARCHIVE), "status-released.json");
        answers(
            &door,
            "cut.seal",
            seal(ARCHIVE, &item, None),
            "seal-released-replay.json",
        );
        answers(&door, "cut.abort", id(ARCHIVE), "abort-after-release.json");
        assert!(matches!(
            door.admit(REF).unwrap_err(),
            TransportError::Refusal { code, .. } if code == "container_handed_off"
        ));

        // Abort before release deletes an archive that was already written.
        let door = FakeDoor::new([1; 16]);
        let item = sample_item(&door);
        wire(&door, "cut.seal", seal(ARCHIVE, &item, None));
        answers(&door, "cut.status", id(ARCHIVE), "status-written.json");
        answers(
            &door,
            "cut.abort",
            id(ARCHIVE),
            "abort-written-archive.json",
        );
        answers(
            &door,
            "cut.status",
            id(ARCHIVE),
            "status-aborted-archive.json",
        );
        door.admit(REF).unwrap();
        answers(
            &door.for_author([2; 16]),
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, None),
            "takeover-missing-file.json",
        );

        // Scripted write failures report engram's code and detail.
        for (cut, code, detail, name) in [
            (
                "30303030303030303030303030303030",
                "disk_full",
                None,
                "status-write-disk-full.json",
            ),
            (
                "31313131313131313131313131313131",
                "verify_failed",
                Some(json!("fsync")),
                "status-write-fsync-failed.json",
            ),
            (
                "32323232323232323232323232323232",
                "interrupted",
                None,
                "status-write-interrupted.json",
            ),
        ] {
            let door = FakeDoor::new([1; 16]);
            let item = sample_item(&door);
            wire(&door, "cut.seal", seal(cut, &item, None));
            door.script(
                "cut.status",
                Effect::ArchiveWrite(ArchiveProgress {
                    state: ArchiveWriteState::Failed,
                    code: Some(code.into()),
                    detail,
                    message: None,
                }),
            );
            answers(&door, "cut.status", id(cut), name);
            answers(&door, "cut.status", id(cut), name);
        }

        // Protection refusals are scripted, with engram's wire body.
        for (code, name) in [
            (
                "archive_protection_unavailable",
                "seal-protection-unavailable.json",
            ),
            ("archive_ticket_unknown", "seal-ticket-unknown.json"),
        ] {
            let door = FakeDoor::new([1; 16]);
            let item = sample_item(&door);
            door.script("cut.seal", Effect::ArchiveRefuse(code.into(), None));
            answers(&door, "cut.seal", seal(ARCHIVE, &item, Some(TICKET)), name);
        }
    }

    /// Writes and releases an archive on device 1, sealed under a ticket when
    /// `password` is set, and returns device 2's door.
    fn released_archive(password: bool) -> FakeDoor {
        let door = FakeDoor::new([1; 16]);
        let item = sample_item(&door);
        let ticket = password.then_some(TICKET);
        wire(&door, "cut.seal", seal(ARCHIVE, &item, ticket));
        wire(&door, "cut.status", id(ARCHIVE));
        wire(&door, "cut.release", id(ARCHIVE));
        door.for_author([2; 16])
    }

    #[tokio::test]
    async fn restore_takeover_status_accept_and_release_answer_as_engram_samples() {
        let door = released_archive(false);
        answers(
            &door,
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, Some(TICKET)),
            "takeover-account-with-ticket.json",
        );
        answers(
            &door,
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, None),
            "takeover-restore.json",
        );
        answers(
            &door,
            "cut.takeover",
            takeover(RESTORE, "40404040404040404040404040404040", None),
            "takeover-id-reused.json",
        );
        answers(
            &door,
            "cut.takeover",
            takeover(ARCHIVE, ARCHIVE, None),
            "takeover-id-reused.json",
        );
        answers(
            &door,
            "cut.takeover",
            takeover(
                "50505050505050505050505050505050",
                "40404040404040404040404040404040",
                None,
            ),
            "takeover-missing-file.json",
        );
        answers(
            &door,
            "cut.status",
            id(RESTORE),
            "status-restore-taken.json",
        );
        // cut.read names no hub author; the items are this archive's own.
        let read = wire(&door, "cut.read", id(RESTORE));
        assert_eq!(
            read["result"]["author"],
            sample("cut-read-restore.json")["reply"]["result"]["author"]
        );
        assert_eq!(
            read["result"]["items"],
            json!([door.archive(ARCHIVE).unwrap().items[0]])
        );
        // The restored stream's pages carry the sample's bytes and digest and
        // name the archive, which is the cut that sealed it.
        let page = door
            .client()
            .session(
                "session.read",
                json!({"cutId":RESTORE,"sessionRef":REF,"fromOffset":0,"limit":1024}),
            )
            .await
            .unwrap();
        let recorded = &sample("session-read-restore.json")["reply"]["result"];
        for member in ["bytes", "digest", "fromOffset", "endOffset", "streamEnd"] {
            assert_eq!(page[member], recorded[member], "{member}");
        }
        let source: CutReadSource = serde_json::from_value(page).unwrap();
        assert_eq!(source.source_cut_id.as_deref(), Some(ARCHIVE));

        answers(
            &door,
            "cut.handoff",
            id(RESTORE),
            "handoff-unavailable.json",
        );
        answers(&door, "cut.accept", id(RESTORE), "accept-restore.json");
        answers(&door, "cut.accept", id(RESTORE), "accept-restore.json");
        answers(&door, "cut.release", id(RESTORE), "release-restore.json");
        answers(&door, "cut.release", id(RESTORE), "release-restore.json");
        answers(
            &door,
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, None),
            "takeover-released-replay.json",
        );
        assert_eq!(door.restore(RESTORE).unwrap().phase, RestorePhase::Released);
    }

    #[test]
    fn restore_on_the_writing_device_lifts_its_handoff_latch() {
        let source = released_archive(false).for_author([1; 16]);
        assert!(source.admit(REF).is_err());
        wire(&source, "cut.takeover", takeover(RESTORE, ARCHIVE, None));
        wire(&source, "cut.status", id(RESTORE));
        assert_eq!(
            wire(&source, "cut.accept", id(RESTORE)),
            json!({"result":{"lifted":[REF]}})
        );
        source.admit(REF).unwrap();
    }

    #[test]
    fn restore_failures_answer_as_engram_samples() {
        // A password archive needs a restore ticket.
        let door = released_archive(true);
        answers(
            &door,
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, None),
            "takeover-ticket-unknown.json",
        );
        // A restart drops the ticket mid-restore.
        wire(
            &door,
            "cut.takeover",
            takeover(RESTORE, ARCHIVE, Some(TICKET)),
        );
        door.script(
            "cut.status",
            Effect::Takeover(TakeoverProgress {
                state: TakeoverState::Failed,
                session_ref: None,
                code: Some("archive_ticket_unknown".into()),
            }),
        );
        answers(
            &door,
            "cut.status",
            id(RESTORE),
            "status-restore-ticket-lost.json",
        );
        answers(&door, "cut.read", id(RESTORE), "cut-read-ticket-lost.json");
        answers(
            &door,
            "cut.accept",
            id(RESTORE),
            "accept-restore-ticket-lost.json",
        );
        answers(&door, "cut.abort", id(RESTORE), "abort-restore.json");
        answers(&door, "cut.abort", id(RESTORE), "abort-restore.json");
        answers(
            &door,
            "cut.accept",
            id(RESTORE),
            "accept-restore-closed.json",
        );

        // A stream that fails verification fails the restore at that stream.
        let door = released_archive(false);
        wire(&door, "cut.takeover", takeover(RESTORE, ARCHIVE, None));
        door.script(
            "cut.status",
            Effect::Takeover(TakeoverProgress {
                state: TakeoverState::Failed,
                session_ref: None,
                code: Some("verify_failed".into()),
            }),
        );
        answers(
            &door,
            "cut.status",
            id(RESTORE),
            "status-restore-verify-failed.json",
        );

        // Refusals engram raises before admission are scripted.
        for (code, reason, name) in [
            (
                "archive_unreadable",
                Some("password"),
                "takeover-wrong-password.json",
            ),
            (
                "archive_unreadable",
                Some("damaged"),
                "takeover-damaged.json",
            ),
            (
                "archive_unreadable",
                Some("account"),
                "takeover-foreign-account.json",
            ),
            (
                "archive_protection_unavailable",
                None,
                "takeover-protection-unavailable.json",
            ),
            ("receiver_disk_full", None, "takeover-disk-full.json"),
        ] {
            let door = released_archive(false);
            door.script(
                "cut.takeover",
                Effect::ArchiveRefuse(code.into(), reason.map(|r| json!({"reason":r}))),
            );
            answers(
                &door,
                "cut.takeover",
                takeover(RESTORE, ARCHIVE, None),
                name,
            );
        }
    }
}

#[cfg(test)]
mod discard_waiting_tests {
    //! The fake answers `cut.discard_waiting` as engram's v1 samples do.

    use super::*;

    fn sample(name: &str) -> Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/engram-cut-discard-waiting-v1")
            .join(name);
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap()
    }

    #[test]
    fn discard_waiting_answers_as_engram_samples() {
        let door = FakeDoor::new([1; 16]);
        door.set_waiting_stream("cerebellum", "01010101010101010101010101010101", 6);
        for (name, caller) in [
            ("01-waiting.json", "reserved:entorhinal"),
            ("02-repeated.json", "reserved:entorhinal"),
            ("03-written-after-import.json", "reserved:entorhinal"),
            ("04-local-stream.json", "reserved:entorhinal"),
            ("05-caller-forbidden.json", "reserved:cerebellum"),
            ("06-invalid-module.json", "reserved:entorhinal"),
            ("07-unknown-stream.json", "reserved:entorhinal"),
            ("08-unreleased-cut.json", "reserved:entorhinal"),
        ] {
            let sample = sample(name);
            if name.starts_with("08") {
                // A stream still held by an accepted, unreleased cut.
                door.script(DISCARD_WAITING, Effect::Refuse("trim_cut_reserved".into()));
            }
            let answer = door.handle(caller, DISCARD_WAITING, sample["params"].clone());
            match (answer, sample.get("error")) {
                (Ok(bytes), None) => assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap(),
                    sample["reply"],
                    "{name}"
                ),
                (Err(TransportError::Refusal { code, detail, .. }), Some(error)) => {
                    assert_eq!(code, error["code"], "{name}");
                    assert_eq!(detail.as_ref(), error.get("detail"), "{name}");
                }
                (answer, _) => panic!("{name}: {answer:?}"),
            }
        }
        assert!(!door.waiting_stream("cerebellum", "01010101010101010101010101010101"));
    }
}
