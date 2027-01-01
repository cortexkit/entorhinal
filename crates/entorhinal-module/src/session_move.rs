//! Entorhinal's session-bindings participant: the agent-move participant that
//! carries every session binding of the moving agent, ended ones included,
//! with its whole network history, to the receiving machine.
//!
//! The shared move record names each binding only by `(ref_kind, ref)`. On
//! its own that lets the receiver insert placeholders with no host session,
//! runner or history: the apps cannot list the agent's sessions there until
//! a host registers them again, and content an agent made offline reads as
//! `unknown` network, which allows its links. So entorhinal sends the rows
//! itself, in its own engram stream beside the catalog package closure, under
//! ref kind `session-bindings` with the agent id as the ref. The move record's
//! format does not change: this is one more ref of an existing participant.
//! The same stream carries the agent's data references (see
//! `entorhinal_core::agent_data_refs`), which the record alone could not tell
//! from sessions.
//!
//! * Source `prepare` reads the rows and history in one snapshot while the
//!   open source move refuses new registrations, writes the stream (see
//!   `stream.rs`) and admits it through the session door in chunks.
//! * Receiver `import` reads the stream back, checks its digest, format and
//!   rows, and keeps the verified bytes. The move driver then checks that
//!   every carried ref belongs to the move, before the claim is taken.
//! * Receiver `activate` rechecks the kept bytes. The driver installs the rows
//!   in the same transaction that records activation (see
//!   `entorhinal_core::session_carry`).
//!
//! In an archive cut the participant also seals the restore plan (see
//! `restore_plan.rs`). During a restore, `import`, `activate` and `abort`
//! carry `sourceCutId`, the cut the archive was sealed under: the sealed
//! item is found by that cut's session ref, while this participant's own
//! checkpoint stays keyed by the restore's cut.
#[cfg(test)]
pub(crate) mod archive_tests;
pub(crate) mod restore_plan;
mod stream;

use crate::{
    door_client::{CutItem, CutRequest as DoorCut, DoorClient, DoorError},
    HandlerError, HealthGauges, ProjectsHandler,
};
use cortexkit_role_agent_data::{
    describe::{DescribeReply, Formats, Store},
    refs::Ref,
    release::ReleaseRequest,
    request::CutRequest,
    Op,
};
use entorhinal_catalog::{hex, sha256_hex};
use entorhinal_core::{
    move_record::MoveRef,
    move_store::{AgentMove, MoveKind, MoveSide},
    session_carry::{check_carried_data_refs, CarriedAgentState, SESSION_BINDINGS_KIND},
    RegistryStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc, Mutex, Weak},
};
use tokio::time::Duration;

const KIND: &str = SESSION_BINDINGS_KIND;
/// The legacy format keeps its exact bytes when no remote metadata is carried.
pub(crate) const FORMAT: &str = "session-bindings/v1";
const FINISHED_FORMAT: &str = "session-bindings/v2";
/// Written only for an agent with data references. `describe` lists it under
/// `reads` but keeps v2 under `writes`: an older receiver, which can't read
/// this one, still takes every agent without data references. Admission checks
/// the receiver for this format when it is needed.
pub(crate) const DATA_REFS_FORMAT: &str = "session-bindings/v3";
fn legacy_format() -> String {
    FORMAT.into()
}
/// Entorhinal's reserved engram stream, shared with the package closure;
/// each cut item still has its own session ref.
const STREAM: &str = "reserved:entorhinal";
/// The session door's per-call cap on raw bytes, the same as the package
/// closure's: both `session.admit` bytes and `session.read` limits.
const CALL_CAP: usize = 1_048_576;

fn invalid(message: impl Into<String>) -> HandlerError {
    HandlerError::new("digest_mismatch", message)
}
fn unavailable(error: impl std::fmt::Debug) -> HandlerError {
    HandlerError::new("unavailable", format!("{error:?}"))
}
/// Why the cut's stream could not be read. History the door has lost or can't
/// verify never becomes readable, so it must not answer `unavailable`, which
/// the driver retries. `import` may answer `digest_mismatch` for data that
/// fails verification, and the driver then aborts the move.
fn cut_read_failure(error: DoorError) -> HandlerError {
    if !error.cut_history_refused() {
        return unavailable(error);
    }
    match error {
        DoorError::Refused {
            message: Some(message),
            ..
        } => invalid(message),
        error => invalid(error.code()),
    }
}
/// The door session that holds one cut's bindings. Derived from the ref
/// kind, not the format version, so a receiver finds the item of a newer
/// format and can refuse it as `incompatible_version` from its first line.
fn session_ref(agent: &str, cut: &str) -> String {
    sha256_hex(format!("{KIND}:{agent}:{cut}").as_bytes())[..32].into()
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    agent: String,
    step: String,
    item: CutItem,
    #[serde(default = "legacy_format")]
    format: String,
}

/// Test-only changes to what a source writes, standing in for a source machine
/// that runs another version or misbehaves.
#[cfg(test)]
#[derive(Clone, Copy, Default)]
pub(crate) struct SourceFault {
    pub(crate) magic: Option<&'static [u8]>,
    pub(crate) extra: Option<fn() -> entorhinal_core::session_carry::CarriedBinding>,
}

pub(crate) struct SessionMove {
    store: Weak<Mutex<Option<RegistryStore>>>,
    door: DoorClient,
    health: Arc<HealthGauges>,
    lock: Arc<tokio::sync::Mutex<()>>,
    request_timeout: Duration,
    #[cfg(test)]
    fault: SourceFault,
}

impl ProjectsHandler {
    pub(crate) fn session_move_context(&self) -> SessionMove {
        SessionMove {
            store: Arc::downgrade(&self.store),
            door: self.door_client.clone(),
            health: self.health.clone(),
            lock: self.session_move_lock.clone(),
            request_timeout: Duration::from_secs(30),
            #[cfg(test)]
            fault: SourceFault::default(),
        }
    }
}

/// Answer one agent-data request for Entorhinal's session-bindings participant.
pub(crate) async fn execute_participant(
    bindings: &SessionMove,
    method: &str,
    params: Value,
) -> Result<Value, HandlerError> {
    if method == "agent_data.describe" {
        let _: cortexkit_role_agent_data::describe::DescribeRequest =
            serde_json::from_value(params)
                .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
        return Ok(serde_json::to_value(
            DescribeReply::new(vec![KIND.into()], vec![Store::new(FORMAT, "agent")], false)
                .with_formats(Formats::new(
                    [(KIND.into(), FINISHED_FORMAT.into())].into(),
                    vec![
                        FORMAT.into(),
                        FINISHED_FORMAT.into(),
                        DATA_REFS_FORMAT.into(),
                    ],
                ))
                .with_archive(true),
        )
        .expect("a describe reply always serializes"));
    }
    // Only a restore's import, activate and abort name the archive's cut, as
    // the agent-data contract refuses it on every other op.
    if params.get("sourceCutId").is_some()
        && !matches!(
            method,
            "agent_data.import" | "agent_data.activate" | "agent_data.abort"
        )
    {
        return Err(HandlerError::new(
            "invalid_request",
            format!("sourceCutId is not allowed on {method}"),
        ));
    }
    let refs: Vec<Ref> = params
        .get("refs")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?
        .unwrap_or_default();
    let cut = params["cutId"].as_str().map(str::to_owned);
    let mut reply = bindings.execute(method, params).await?;
    // An archive cut also carries the restore plan, after the per-ref items;
    // a move's reply is unchanged.
    if method == "agent_data.prepare" {
        if let (Some(cut), Some(agent)) = (cut, refs.first()) {
            if let Some(item) = bindings.restore_plan_item(&cut, &agent.r#ref).await? {
                if let Some(items) = reply["items"].as_array_mut() {
                    items.push(item);
                }
            }
        }
    }
    Ok(reply)
}

impl SessionMove {
    fn store(&self) -> Result<RegistryStore, HandlerError> {
        self.store
            .upgrade()
            .and_then(|s| s.lock().unwrap().clone())
            .ok_or_else(|| unavailable("session move store is gone"))
    }

    pub(crate) async fn execute(&self, method: &str, params: Value) -> Result<Value, HandlerError> {
        let op = Op::ALL
            .into_iter()
            .find(|op| op.method() == method)
            .ok_or_else(|| HandlerError::new("invalid_request", "unknown agent-data operation"))?;
        self.answer(op, self.execute_inner(method, params)).await
    }

    /// The restore plan item an archive cut's `prepare` reply adds, answered
    /// under the same deadline and refusal rules as the `prepare` itself.
    async fn restore_plan_item(
        &self,
        cut: &str,
        agent: &str,
    ) -> Result<Option<Value>, HandlerError> {
        self.answer(Op::Prepare, self.plan_item(cut, agent)).await
    }

    async fn answer<T>(
        &self,
        op: Op,
        request: impl std::future::Future<Output = Result<T, HandlerError>>,
    ) -> Result<T, HandlerError> {
        tokio::time::timeout(self.request_timeout, request)
            .await
            .unwrap_or_else(|_| Err(unavailable("session bindings request deadline exceeded")))
            .map_err(|mut error| {
                // A code this op may not answer with would make the driver
                // treat this machine's own participant as broken; answer
                // `unavailable` instead, which the driver retries.
                if !cortexkit_role_agent_data::errors::allowed_refusals(op).contains(
                    &cortexkit_role_agent_data::errors::RefusalCode::from_code(&error.code),
                ) {
                    error.code = "unavailable".into();
                }
                error
            })
    }

    async fn execute_inner(&self, method: &str, params: Value) -> Result<Value, HandlerError> {
        if method == "agent_data.busy" {
            let request: cortexkit_role_agent_data::busy::BusyRequest =
                serde_json::from_value(params)
                    .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
            for r in request.refs.as_slice() {
                check_ref(r)?;
            }
            // The bindings are records, not running sessions. Whether each
            // session is running is checked by the move itself, through
            // session liveness and the session's own participant.
            return Ok(json!({"refs":request.refs.as_slice().iter()
                .map(|_| json!({"state":"idle"})).collect::<Vec<_>>()}));
        }
        let cut: CutRequest = if method == "agent_data.release" {
            // A release to a computer and one to an archive file end the
            // source's copy the same way: the kept stream is never written
            // again under this cut.
            let release: ReleaseRequest = serde_json::from_value(params)
                .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
            CutRequest::new(release.refs, release.cut_id)
        } else {
            serde_json::from_value(params)
                .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?
        };
        let refs = cut.refs.as_slice();
        if refs.len() != 1 {
            return Err(HandlerError::new(
                "invalid_request",
                "one session-bindings ref required",
            ));
        }
        let agent = check_ref(&refs[0])?.to_owned();
        let id = cut.cut_id.as_str().to_owned();
        // The cut whose sealed item holds the bindings: the archive's own cut
        // during a restore, otherwise this request's cut.
        let sealed = cut
            .source_cut_id
            .as_ref()
            .map_or_else(|| id.clone(), |source| source.as_str().to_owned());
        let saved = self.load(&id)?;
        if saved.as_ref().is_some_and(|s| s.agent != agent) {
            return Err(HandlerError::new("id_reused", "cut belongs to another ref"));
        }
        if method == "agent_data.status" {
            return Ok(json!({"step":saved.map_or("none".into(), |s| s.step)}));
        }
        // One state-changing request per machine at a time. A second one, such
        // as a retry racing a request its caller gave up on, is refused
        // `unavailable`, which the driver retries.
        let _guard = self
            .lock
            .clone()
            .try_lock_owned()
            .map_err(|_| unavailable("a session bindings request is already running"))?;
        let saved = self.load(&id)?;
        let row = self.agent_move(&id).await?;
        if row.agent_id != agent {
            return Err(HandlerError::new(
                "id_reused",
                "cut belongs to another Fonso",
            ));
        }
        self.advance(method, &id, &sealed, &agent, &row, saved)
            .await
    }

    async fn agent_move(&self, cut: &str) -> Result<AgentMove, HandlerError> {
        let store = self.store()?;
        let cut = cut.to_owned();
        crate::catalog_sql::run(move || {
            store
                .agent_move(&cut)
                .map_err(HandlerError::from)?
                .ok_or_else(|| HandlerError::new("cut_unknown", "no move has this cut"))
        })
        .await
    }

    fn side(row: &AgentMove, side: MoveSide) -> Result<(), HandlerError> {
        if row.side != side {
            return Err(HandlerError::new(
                "invalid_state",
                "this op belongs to the other side of the move",
            ));
        }
        Ok(())
    }

    async fn advance(
        &self,
        method: &str,
        id: &str,
        sealed: &str,
        agent: &str,
        row: &AgentMove,
        mut saved: Option<Checkpoint>,
    ) -> Result<Value, HandlerError> {
        let step = saved
            .as_ref()
            .map_or_else(|| "none".to_owned(), |s| s.step.clone());
        let step = step.as_str();
        match method {
            "agent_data.prepare" => {
                Self::side(row, MoveSide::Source)?;
                if saved.is_none() {
                    let state = self
                        .write_stream(id, agent, row.kind == Some(MoveKind::Archive))
                        .await?;
                    saved = Some(state);
                }
                let state = saved.as_mut().expect("prepared above");
                if !matches!(state.step.as_str(), "prepared" | "exported") {
                    return Err(HandlerError::new(
                        "invalid_state",
                        "cut is not a source cut",
                    ));
                }
                if state.step == "prepared" {
                    self.upload(&self.directory(id)?.join("payload"), &state.item)
                        .await?;
                }
                Ok(json!({"items":[{"ref_kind":KIND,"ref":agent,
                    "sessionRef":state.item.session_ref,"stream":STREAM,
                    "endOffset":state.item.end_offset,"digest":state.item.digest,
                    "format":state.format,"frozen":true}],"external":[]}))
            }
            "agent_data.export" => {
                Self::side(row, MoveSide::Source)?;
                let mut state = saved
                    .ok_or_else(|| HandlerError::new("cut_unknown", "prepare the cut first"))?;
                if !matches!(state.step.as_str(), "prepared" | "exported") {
                    return Err(HandlerError::new("invalid_state", "cut is not prepared"));
                }
                if state.step == "prepared" {
                    // The checkpoint reaches `prepared` before `prepare` uploads,
                    // so a crash or failed `prepare` can leave bytes unadmitted.
                    // Uploading again finishes an incomplete upload, or verifies
                    // the prefix the door already holds. Once the step is
                    // `exported`, `prepare` never uploads again.
                    self.upload(&self.directory(id)?.join("payload"), &state.item)
                        .await?;
                    state.step = "exported".into();
                    self.save(id, &state)?;
                }
                Ok(json!({"items":[{"sessionRef":state.item.session_ref,
                    "endOffset":state.item.end_offset}]}))
            }
            "agent_data.release" => {
                Self::side(row, MoveSide::Source)?;
                let mut state =
                    saved.ok_or_else(|| HandlerError::new("cut_unknown", "cut is unknown"))?;
                if !matches!(state.step.as_str(), "exported" | "released") {
                    return Err(HandlerError::new("invalid_state", "cut cannot release"));
                }
                state.step = "released".into();
                self.save(id, &state)?;
                Ok(json!({"enforced":true}))
            }
            "agent_data.diverged" => {
                Self::side(row, MoveSide::Receiver)?;
                // Always `at_cut`: activation never replaces a binding this
                // machine already has, so there is no local copy it could
                // overwrite.
                Ok(json!({"refs":[{"state":"at_cut"}]}))
            }
            "agent_data.import" => {
                Self::side(row, MoveSide::Receiver)?;
                if let Some(state) = saved.filter(|_| matches!(step, "imported" | "activated")) {
                    return Ok(json!({"items":[{"sessionRef":state.item.session_ref,
                        "endOffset":state.item.end_offset,"digest":state.item.digest}]}));
                }
                if step != "none" {
                    return Err(HandlerError::new("invalid_state", "cut cannot import"));
                }
                let read = self
                    .door
                    .read(&DoorCut { cut_id: id.into() })
                    .await
                    .map_err(|_| HandlerError::new("cut_not_ready", "cut is not readable"))?;
                let item = read
                    .items
                    .into_iter()
                    .find(|i| i.session_ref == session_ref(agent, sealed) && i.stream == STREAM)
                    .ok_or_else(|| invalid("cut has no session bindings"))?;
                let dir = self.directory(id)?;
                crate::catalog_sql::run({
                    let dir = dir.clone();
                    move || private_dir(&dir)
                })
                .await?;
                self.download(id, &item, &dir.join("payload")).await?;
                let payload = dir.join("payload");
                let owner = agent.to_owned();
                crate::catalog_sql::run(move || stream::decode(&payload, &owner).map(|_| ()))
                    .await?;
                let state = Checkpoint {
                    agent: agent.into(),
                    step: "imported".into(),
                    item,
                    format: FORMAT.into(),
                };
                self.save(id, &state)?;
                Ok(json!({"items":[{"sessionRef":state.item.session_ref,
                    "endOffset":state.item.end_offset,"digest":state.item.digest}]}))
            }
            "agent_data.activate" => {
                Self::side(row, MoveSide::Receiver)?;
                let mut state =
                    saved.ok_or_else(|| HandlerError::new("cut_unknown", "cut is not imported"))?;
                if !matches!(state.step.as_str(), "imported" | "activated") {
                    return Err(HandlerError::new("invalid_state", "cut is not imported"));
                }
                // The kept bytes must still be the ones import verified.
                let payload = self.directory(id)?.join("payload");
                let digest = state.item.digest.clone();
                crate::catalog_sql::run(move || check_digest(&payload, &digest)).await?;
                if state.step != "activated" {
                    state.step = "activated".into();
                    self.save(id, &state)?;
                }
                Ok(json!({}))
            }
            "agent_data.abort" => {
                if matches!(step, "activated" | "released") {
                    return Err(HandlerError::new("invalid_state", "cut cannot abort"));
                }
                let state = Checkpoint {
                    agent: agent.into(),
                    step: "aborted".into(),
                    format: FORMAT.into(),
                    item: saved.map(|s| s.item).unwrap_or_else(|| CutItem {
                        session_ref: session_ref(agent, sealed),
                        stream: STREAM.into(),
                        end_offset: 0,
                        digest: sha256_hex([]),
                        floor: None,
                    }),
                };
                self.save(id, &state)?;
                Ok(json!({}))
            }
            _ => Err(HandlerError::new(
                "invalid_request",
                "unknown agent-data operation",
            )),
        }
    }

    /// Read the agent's bindings and write this cut's stream once. Later
    /// prepares for the same cut reuse it, so the item never changes.
    async fn write_stream(
        &self,
        id: &str,
        agent: &str,
        archive: bool,
    ) -> Result<Checkpoint, HandlerError> {
        let store = self.store()?;
        let dir = self.directory(id)?;
        let (cut, owner) = (id.to_owned(), agent.to_owned());
        #[cfg(test)]
        let fault = self.fault;
        let (end_offset, digest, count, format) = crate::catalog_sql::run(move || {
            #[allow(unused_mut)]
            let mut state = store
                .export_agent_state(&cut, &owner)
                .map_err(HandlerError::from)?;
            // An archive's sealed plan promises one write format per kind.
            // Ordinary moves retain the legacy bytes when they can.
            #[allow(unused_mut)]
            let (mut magic, format) = if !state.data_refs.is_empty() {
                (stream::DATA_REFS_MAGIC, DATA_REFS_FORMAT)
            } else if archive || state.bindings.iter().any(|b| b.held_on.is_some()) {
                (stream::FINISHED_MAGIC, FINISHED_FORMAT)
            } else {
                (stream::MAGIC, FORMAT)
            };
            #[cfg(test)]
            {
                if let Some(extra) = fault.extra {
                    state.bindings.push(extra());
                }
                if let Some(other) = fault.magic {
                    magic = other;
                }
            }
            private_dir(&dir)?;
            let (length, digest) = stream::encode(&dir.join("payload"), magic, &owner, &state)?;
            Ok::<_, HandlerError>((length, digest, state.bindings.len() as u64, format))
        })
        .await?;
        let state = Checkpoint {
            agent: agent.into(),
            step: "prepared".into(),
            format: format.into(),
            item: CutItem {
                session_ref: session_ref(agent, id),
                stream: STREAM.into(),
                end_offset,
                digest,
                floor: None,
            },
        };
        self.save(id, &state)?;
        self.health
            .session_bindings_carried
            .fetch_add(count, Ordering::Relaxed);
        Ok(state)
    }

    fn directory(&self, cut: &str) -> Result<PathBuf, HandlerError> {
        if !crate::door_client::valid_cut_id(cut) {
            return Err(HandlerError::new("invalid_request", "invalid cut id"));
        }
        Ok(cut_directory(&self.store()?, cut))
    }

    fn load(&self, cut: &str) -> Result<Option<Checkpoint>, HandlerError> {
        match fs::read(self.directory(cut)?.join("checkpoint.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(unavailable),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(unavailable(e)),
        }
    }

    fn save(&self, cut: &str, state: &Checkpoint) -> Result<(), HandlerError> {
        let bytes = serde_json::to_vec(state).map_err(unavailable)?;
        self.write_durably(cut, "checkpoint.json", &bytes)
    }

    /// Replace one file of this cut's directory so that a crash leaves
    /// either the old or the new bytes, never a mix.
    fn write_durably(&self, cut: &str, name: &str, bytes: &[u8]) -> Result<(), HandlerError> {
        let dir = self.directory(cut)?;
        private_dir(&dir)?;
        let path = dir.join(name);
        let temporary = path.with_extension("tmp");
        let mut file = File::create(&temporary).map_err(unavailable)?;
        file.write_all(bytes).map_err(unavailable)?;
        file.sync_all().map_err(unavailable)?;
        fs::rename(temporary, &path).map_err(unavailable)?;
        #[cfg(unix)]
        File::open(&dir)
            .and_then(|f| f.sync_all())
            .map_err(unavailable)?;
        Ok(())
    }

    /// Admit the stream kept at `path` through the session door in calls of
    /// at most [`CALL_CAP`] bytes. A resend after a lost reply finds the door
    /// ahead of it, confirms the admitted prefix is the same bytes, and goes on.
    /// Only local durability is required: a hub move needs no cloud backup, and
    /// `cut.seal` checks local durability again before publishing the cut.
    async fn upload(&self, path: &Path, item: &CutItem) -> Result<(), HandlerError> {
        let mut file = File::open(path).map_err(unavailable)?;
        let mut offset = 0;
        let mut buffer = vec![0; CALL_CAP];
        loop {
            let n = file.read(&mut buffer).map_err(unavailable)?;
            if n == 0 {
                break;
            }
            let bytes = &buffer[..n];
            match self
                .door
                .session(
                    "session.admit",
                    json!({"sessionRef":item.session_ref,"fromOffset":offset,"bytes":hex(bytes)}),
                )
                .await
            {
                Ok(reply)
                    if reply["durableOffset"]
                        .as_u64()
                        .is_some_and(|d| d >= offset + n as u64) => {}
                Err(DoorError::Refused { code, detail, .. })
                    if code == "offset_mismatch"
                        && detail
                            .as_ref()
                            .and_then(|d| d["expectedOffset"].as_u64())
                            .is_some_and(|end| {
                                end >= offset + n as u64 && end <= item.end_offset
                            }) =>
                {
                    let reply = self
                        .door
                        .session(
                            "session.read",
                            json!({"sessionRef":item.session_ref,"fromOffset":offset,"limit":n}),
                        )
                        .await
                        .map_err(unavailable)?;
                    if reply["bytes"].as_str() != Some(hex(bytes).as_str()) {
                        return Err(HandlerError::new(
                            "invalid_state",
                            "admitted session bindings prefix differs",
                        ));
                    }
                }
                other => {
                    return Err(unavailable(format!(
                        "session bindings admission: {other:?}"
                    )))
                }
            }
            offset += n as u64;
        }
        if offset != item.end_offset {
            return Err(unavailable(format!(
                "session bindings payload is {offset} bytes, expected {}",
                item.end_offset
            )));
        }
        Ok(())
    }

    /// Read the cut's stream back in calls of at most [`CALL_CAP`] bytes,
    /// hashing as it goes, and refuse it unless the whole matches the
    /// item's digest.
    async fn download(&self, id: &str, item: &CutItem, path: &Path) -> Result<(), HandlerError> {
        if item.end_offset > stream::STREAM_CAP {
            return Err(invalid("session bindings stream exceeds its cap"));
        }
        let mut file = File::create(path).map_err(unavailable)?;
        let mut hash = Sha256::new();
        let mut offset = 0;
        while offset < item.end_offset {
            let limit = (item.end_offset - offset).min(CALL_CAP as u64);
            let reply = self
                .door
                .session(
                    "session.read",
                    json!({"sessionRef":item.session_ref,"fromOffset":offset,"limit":limit,"cutId":id}),
                )
                .await
                .map_err(cut_read_failure)?;
            if reply["fromOffset"].as_u64() != Some(offset)
                || reply["endOffset"].as_u64() != Some(offset + limit)
                || reply["streamEnd"].as_u64() != Some(item.end_offset)
                || reply["digest"].as_str() != Some(item.digest.as_str())
            {
                return Err(invalid("cut read metadata differs"));
            }
            let bytes = unhex(
                reply["bytes"]
                    .as_str()
                    .ok_or_else(|| invalid("cut read has no bytes"))?,
            )?;
            if bytes.len() as u64 != limit {
                return Err(invalid("short session bindings read"));
            }
            hash.update(&bytes);
            file.write_all(&bytes).map_err(unavailable)?;
            offset += limit;
        }
        if hex(&hash.finalize()) != item.digest {
            let mut error = invalid("session bindings cut hash differs");
            error.detail = Some(json!({"reason":"staging_digest_mismatch"}));
            return Err(error);
        }
        file.sync_all().map_err(unavailable)?;
        Ok(())
    }
}

pub(super) fn unhex(text: &str) -> Result<Vec<u8>, HandlerError> {
    crate::log_client::decode_hex(text).map_err(|_| invalid("invalid hexadecimal bytes"))
}

fn cut_directory(store: &RegistryStore, cut: &str) -> PathBuf {
    store.store_folder().join("session-moves").join(cut)
}

fn check_digest(path: &Path, digest: &str) -> Result<(), HandlerError> {
    let bytes = fs::read(path).map_err(unavailable)?;
    if sha256_hex(&bytes) != digest {
        let mut error = invalid("kept session bindings differ from the imported cut");
        error.detail = Some(json!({"reason":"staging_digest_mismatch"}));
        return Err(error);
    }
    Ok(())
}

fn check_ref(r: &Ref) -> Result<&str, HandlerError> {
    if r.ref_kind != KIND || r.r#ref.is_empty() {
        return Err(HandlerError::new(
            "invalid_request",
            "invalid session-bindings ref",
        ));
    }
    Ok(&r.r#ref)
}

fn private_dir(path: &Path) -> Result<(), HandlerError> {
    fs::create_dir_all(path).map_err(unavailable)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(unavailable)?;
    }
    Ok(())
}

/// Why the bindings a receiver kept for a cut cannot be installed.
pub(crate) enum StagedError {
    /// A carried row names a ref the move does not: the source broke the
    /// agent-data contract by sending data outside the move.
    OutsideMove(MoveRef),
    /// The data references don't fit the move: one is not named by it or is
    /// also a session, or a ref of the move was carried as neither.
    DataRefs(String),
    /// The kept bytes are missing, unreadable or no longer verify.
    Unreadable(HandlerError),
}

/// The bindings and data references this machine imported for receiver move `cut` of `agent`,
/// rechecked against the import's digest. `planned` are the session and data
/// references the move names: each binding must name one of them or be
/// finished metadata with a data holder. Runs on a blocking thread.
pub(crate) fn staged_state(
    store: &RegistryStore,
    cut: &str,
    agent: &str,
    planned: &BTreeSet<MoveRef>,
) -> Result<CarriedAgentState, StagedError> {
    let dir = cut_directory(store, cut);
    let state: Checkpoint = fs::read(dir.join("checkpoint.json"))
        .map_err(unavailable)
        .and_then(|bytes| serde_json::from_slice(&bytes).map_err(unavailable))
        .map_err(StagedError::Unreadable)?;
    if state.agent != agent || !matches!(state.step.as_str(), "imported" | "activated") {
        return Err(StagedError::Unreadable(HandlerError::new(
            "invalid_state",
            "session bindings were not imported for this cut",
        )));
    }
    let payload = dir.join("payload");
    check_digest(&payload, &state.item.digest).map_err(StagedError::Unreadable)?;
    let carried = stream::decode(&payload, agent).map_err(StagedError::Unreadable)?;
    if let Some(row) = carried.bindings.iter().find(|row| {
        !planned.contains(&MoveRef {
            ref_kind: row.ref_kind.clone(),
            reference: row.session_ref.clone(),
        }) && !(row.ended_at_ms.is_some() && row.held_on.is_some())
    }) {
        return Err(StagedError::OutsideMove(MoveRef {
            ref_kind: row.ref_kind.clone(),
            reference: row.session_ref.clone(),
        }));
    }
    check_carried_data_refs(planned, &carried.bindings, &carried.data_refs)
        .map_err(StagedError::DataRefs)?;
    Ok(carried)
}

#[cfg(test)]
mod tests {
    use super::{archive_tests, execute_participant, session_ref, CutItem, KIND, STREAM};
    use crate::{
        door_client::{SealRequest, SealState},
        fake_door::{Effect, FakeDoor},
        log_client::TransportError,
    };
    use entorhinal_core::move_store::MoveSide;
    use serde_json::{json, Value};

    const CUT: &str = "30303030303030303030303030303030";

    fn request() -> Value {
        json!({"refs":[{"ref_kind":KIND,"ref":archive_tests::AGENT}],"cutId":CUT})
    }

    async fn call(
        handler: &crate::ProjectsHandler,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::HandlerError> {
        execute_participant(&handler.session_move_context(), method, params).await
    }

    fn assert_no_session_cover(door: &FakeDoor) {
        assert!(
            door.session_calls()
                .iter()
                .all(|(op, _)| op != "session.cover"),
            "session.cover must never be called: {:?}",
            door.session_calls()
        );
    }

    #[tokio::test]
    async fn hub_move_without_cloud_backup_never_calls_session_cover() {
        let door = FakeDoor::new([1; 16]);
        door.set_cloud_backup(false);
        // Without cloud backup, the session door answers `session.admit` with
        // the local durable end and `cloudOffset: 0, cloudBackup: false`.
        let probe = door
            .client()
            .session(
                "session.admit",
                json!({"sessionRef":"ff".repeat(16),"fromOffset":0,"bytes":"00"}),
            )
            .await
            .unwrap();
        assert_eq!(
            probe,
            json!({"durableOffset":1,"cloudOffset":0,"cloudBackup":false})
        );
        // Fail any `session.cover` call outright so relying on it cannot pass.
        door.script("session.cover", Effect::Refuse("unavailable".into()));

        let source = archive_tests::handler("session-move-hub-no-cloud-source", &door);
        let store = source.store.lock().unwrap().clone().unwrap();
        store
            .insert_agent_move(&archive_tests::row(
                CUT,
                MoveSide::Source,
                None,
                json!({"agent_id":archive_tests::AGENT}),
            ))
            .unwrap();

        let prepared = call(&source, "agent_data.prepare", request())
            .await
            .expect("prepare without cloud backup");
        let item = &prepared["items"][0];
        assert!(item["endOffset"].as_u64().unwrap() > 0);
        let exported = call(&source, "agent_data.export", request())
            .await
            .expect("export without cloud backup");
        assert_eq!(exported["items"][0]["sessionRef"], item["sessionRef"]);
        assert_eq!(exported["items"][0]["endOffset"], item["endOffset"]);
        assert_eq!(
            call(&source, "agent_data.status", request()).await.unwrap(),
            json!({"step":"exported"})
        );
        assert_no_session_cover(&door);

        // Hub seal checks local stream durability and digest, then seals the
        // cut for the receiver without any cloud upload.
        let sealed = door
            .client()
            .seal(&SealRequest {
                agent_id: None,
                claim_epoch: None,
                cut_id: CUT.into(),
                items: vec![CutItem {
                    session_ref: item["sessionRef"].as_str().unwrap().into(),
                    stream: STREAM.into(),
                    end_offset: item["endOffset"].as_u64().unwrap(),
                    digest: item["digest"].as_str().unwrap().into(),
                    floor: None,
                }],
                receiver: Some("02".repeat(16)),
                archive: None,
            })
            .await
            .expect("hub seal with locally durable streams");
        assert_eq!(sealed.state, SealState::Sealed);
        assert!(sealed.manifest_sha256.is_some() && sealed.sealed_key.is_some());
        assert_no_session_cover(&door);
    }

    #[tokio::test]
    async fn export_finishes_upload_after_failed_prepare_without_cloud_backup() {
        let door = FakeDoor::new([1; 16]);
        door.set_cloud_backup(false);
        let source = archive_tests::handler("session-move-export-uploads", &door);
        let store = source.store.lock().unwrap().clone().unwrap();
        store
            .insert_agent_move(&archive_tests::row(
                CUT,
                MoveSide::Source,
                None,
                json!({"agent_id":archive_tests::AGENT}),
            ))
            .unwrap();

        // The checkpoint is saved as `prepared` before uploading, so a failure
        // before the door admits anything leaves `prepared` with an empty stream.
        door.script("session.admit", Effect::FailBefore(TransportError::NoReply));
        let error = call(&source, "agent_data.prepare", request())
            .await
            .unwrap_err();
        assert_eq!(error.code, "unavailable");
        let session_move = source.session_move_context();
        assert_eq!(session_move.load(CUT).unwrap().unwrap().step, "prepared");

        let exported = call(&source, "agent_data.export", request())
            .await
            .expect("export finishes the interrupted upload itself");
        let end_offset = exported["items"][0]["endOffset"].as_u64().unwrap();
        assert!(end_offset > 0);
        assert_eq!(session_move.load(CUT).unwrap().unwrap().step, "exported");
        let read = door
            .client()
            .session(
                "session.read",
                json!({"sessionRef":session_ref(archive_tests::AGENT, CUT),
                    "fromOffset":0,"limit":1048576}),
            )
            .await
            .unwrap();
        assert_eq!(read["streamEnd"].as_u64(), Some(end_offset));
        assert_no_session_cover(&door);
    }

    #[tokio::test]
    async fn import_of_unreadable_cut_history_answers_digest_mismatch() {
        use cortexkit_role_agent_data::errors::DriverAction;

        let door = FakeDoor::new([1; 16]);
        let receiver = archive_tests::handler("session-move-history-untrusted", &door);
        let store = receiver.store.lock().unwrap().clone().unwrap();
        store
            .insert_agent_move(&archive_tests::row(
                CUT,
                MoveSide::Receiver,
                None,
                json!({"agent_id":archive_tests::AGENT}),
            ))
            .unwrap();
        for (refused, answered) in [
            ("cut_history_untrusted", "digest_mismatch"),
            ("cut_history_lost", "digest_mismatch"),
            ("cut_import_pending", "unavailable"),
        ] {
            door.script(
                "cut.read",
                Effect::Reply(json!({
                    "items":[{"sessionRef":session_ref(archive_tests::AGENT, CUT),
                        "stream":STREAM,"endOffset":4,"digest":"a".repeat(64)}],
                    "author":"02".repeat(16)
                })),
            );
            door.script(
                "session.read",
                Effect::FailBefore(TransportError::Refusal {
                    code: refused.into(),
                    detail: None,
                    message: Some("the older history couldn't be verified".into()),
                }),
            );
            let error = call(&receiver, "agent_data.import", request())
                .await
                .unwrap_err();
            assert_eq!(error.code, answered, "{refused}");
            let action = crate::move_driver::participant_action("agent_data.import", &error.code);
            if answered == "digest_mismatch" {
                assert_eq!(error.message, "the older history couldn't be verified");
                assert_eq!(action, Some(DriverAction::Abort), "{refused}");
            } else {
                assert_ne!(action, Some(DriverAction::Abort), "{refused}");
            }
        }
    }

    #[tokio::test]
    async fn upload_refuses_a_payload_shorter_than_end_offset() {
        let door = FakeDoor::new([1; 16]);
        door.set_cloud_backup(false);
        let source = archive_tests::handler("session-move-short-payload", &door);
        let store = source.store.lock().unwrap().clone().unwrap();
        store
            .insert_agent_move(&archive_tests::row(
                CUT,
                MoveSide::Source,
                None,
                json!({"agent_id":archive_tests::AGENT}),
            ))
            .unwrap();
        call(&source, "agent_data.prepare", request())
            .await
            .unwrap();

        let session_move = source.session_move_context();
        let path = session_move.directory(CUT).unwrap().join("payload");
        let mut state = session_move.load(CUT).unwrap().unwrap();
        state.item.end_offset += 1;
        let error = session_move.upload(&path, &state.item).await.unwrap_err();
        assert_eq!(error.code, "unavailable");

        // A payload file truncated on disk fails the length check the same way,
        // and the cut is not marked exported.
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        let error = call(&source, "agent_data.export", request())
            .await
            .unwrap_err();
        assert_eq!(error.code, "unavailable");
        assert_eq!(session_move.load(CUT).unwrap().unwrap().step, "prepared");
        assert_no_session_cover(&door);
    }
}
