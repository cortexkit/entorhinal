//! The restore plan an archive file carries for entorhinal itself.
//!
//! Engram's archive label is display data for the app's archive list, and
//! entorhinal decides nothing from it. What a restore needs to rebuild its
//! plan (each participant with `optional`, its frozen refs and the formats it
//! wrote them in, plus the agent's pin digest) travels instead as one more
//! item of entorhinal's own engram stream, beside the session bindings and
//! the package closure. Only an archive cut carries it: entorhinal's
//! participant adds the item to its `prepare` reply when the cut's
//! checkpoint row is an archive, so a plain move's cut keeps its exact items.
//!
//! The item is written and admitted once, at the first `prepare`; a later
//! `prepare` of the same cut answers the same item, so the driver's
//! prepare-retry comparison holds. A restore reads it back with `cut.read`
//! on its own cut and finds it by the session ref derived from the agent and
//! the cut the archive was sealed under (see [`read_restore_plan`]).
use super::{private_dir, unavailable, unhex, SessionMove, CALL_CAP, STREAM};
use crate::{
    door_client::{CutItem, CutRequest as DoorCut, DoorClient, DoorError},
    HandlerError,
};
use entorhinal_catalog::sha256_hex;
use entorhinal_core::{
    move_record::MoveParticipant,
    move_store::{AgentMove, MoveKind, MoveSide},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Write,
};

/// The ref kind the plan item names in a `prepare` reply. It is not one of
/// the participant's declared ref kinds: no driver ever sends it a ref of
/// this kind, it only rides along in an archive cut.
pub(crate) const PLAN_KIND: &str = "restore-plan";
pub(crate) const PLAN_FORMAT: &str = "restore-plan/v1";
const VERSION: u32 = 1;
/// The refusal a restore reports when its file has no readable plan.
pub(crate) const UNREADABLE: &str = "archive_plan_unreadable";

/// The door session that holds the plan of the archive sealed under `cut`.
pub(crate) fn plan_session_ref(agent: &str, cut: &str) -> String {
    sha256_hex(format!("{PLAN_KIND}:{agent}:{cut}").as_bytes())[..32].into()
}

/// What a restore rebuilds its plan from. Decoded strictly: a plan this
/// version does not fully understand is unreadable, never half-applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct RestorePlan {
    pub(crate) v: u32,
    pub(crate) agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pin_digest: Option<String>,
    pub(crate) participants: Vec<PlanParticipant>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlanParticipant {
    pub(crate) module: String,
    pub(crate) optional: bool,
    pub(crate) refs: Vec<PlanRef>,
    /// The format the source wrote each of this participant's ref kinds in,
    /// for the kinds present in `refs`; absent when it declares none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) formats: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) carried: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlanRef {
    #[serde(rename = "refKind")]
    pub(crate) ref_kind: String,
    #[serde(rename = "ref")]
    pub(crate) reference: String,
}

/// The members of an archive checkpoint's plan the restore plan is built
/// from. `formats` is keyed by module id, then ref kind, and is written by
/// archive admission from the participants' live descriptions. The source
/// checks the prepared items against those declarations before sealing.
#[derive(Deserialize)]
struct ArchivePlan {
    participants: Vec<MoveParticipant>,
    #[serde(default)]
    pin_digest: Option<String>,
    #[serde(default)]
    formats: BTreeMap<String, BTreeMap<String, String>>,
}

impl RestorePlan {
    /// The plan an archive checkpoint seals: also what `agent.archive_targets`
    /// judges an archived agent's targets from, so both read it one way.
    pub(crate) fn from_archive(row: &AgentMove) -> Result<Self, HandlerError> {
        let plan: ArchivePlan = serde_json::from_value(row.plan.clone())
            .map_err(|e| HandlerError::new("invalid_state", format!("archive plan: {e}")))?;
        let participants = plan
            .participants
            .into_iter()
            .map(|p| {
                let kinds: BTreeSet<&str> = p.refs.iter().map(|r| r.ref_kind.as_str()).collect();
                let formats: BTreeMap<String, String> = plan
                    .formats
                    .get(&p.module_id)
                    .into_iter()
                    .flatten()
                    .filter(|(kind, _)| kinds.contains(kind.as_str()))
                    .map(|(kind, format)| (kind.clone(), format.clone()))
                    .collect();
                PlanParticipant {
                    refs: p
                        .refs
                        .iter()
                        .map(|r| PlanRef {
                            ref_kind: r.ref_kind.clone(),
                            reference: r.reference.clone(),
                        })
                        .collect(),
                    module: p.module_id,
                    optional: p.optional,
                    formats: (!formats.is_empty()).then_some(formats),
                    carried: p.carried,
                }
            })
            .collect();
        Ok(Self {
            v: VERSION,
            agent_id: row.agent_id.clone(),
            pin_digest: plan.pin_digest,
            participants,
        })
    }
}

/// Where the source keeps the plan item of one archive cut, beside that
/// cut's session bindings.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanCheckpoint {
    agent: String,
    /// `prepared` once the bytes are written, `admitted` once engram holds
    /// all of them.
    step: String,
    item: CutItem,
}

const PLAN_FILE: &str = "restore-plan";
const PLAN_CHECKPOINT: &str = "restore-plan.json";

impl SessionMove {
    /// The plan item to add to this cut's `prepare` reply: `None` unless the
    /// cut is an archive, so a plain move's reply keeps its bytes.
    pub(super) async fn plan_item(
        &self,
        cut: &str,
        agent: &str,
    ) -> Result<Option<Value>, HandlerError> {
        let row = self.agent_move(cut).await?;
        if row.kind != Some(MoveKind::Archive) {
            return Ok(None);
        }
        if row.agent_id != agent {
            return Err(HandlerError::new(
                "id_reused",
                "cut belongs to another Fonso",
            ));
        }
        Self::side(&row, MoveSide::Source)?;
        let _guard = self
            .lock
            .clone()
            .try_lock_owned()
            .map_err(|_| unavailable("a session bindings request is already running"))?;
        let dir = self.directory(cut)?;
        let mut state = match self.load_plan(cut)? {
            Some(state) if state.agent != agent => {
                return Err(HandlerError::new("id_reused", "cut belongs to another ref"))
            }
            Some(state) => state,
            None => {
                let plan = RestorePlan::from_archive(&row)?;
                let bytes = serde_json::to_vec(&plan).map_err(unavailable)?;
                // One read call must return the whole plan to a restore.
                if bytes.len() > CALL_CAP {
                    return Err(HandlerError::new(
                        "not_exportable",
                        "the restore plan exceeds one door read",
                    ));
                }
                let path = dir.join(PLAN_FILE);
                let item = CutItem {
                    session_ref: plan_session_ref(agent, cut),
                    stream: STREAM.into(),
                    end_offset: bytes.len() as u64,
                    digest: sha256_hex(&bytes),
                    floor: None,
                };
                crate::catalog_sql::run({
                    let dir = dir.clone();
                    move || {
                        private_dir(&dir)?;
                        let mut file = File::create(&path).map_err(unavailable)?;
                        file.write_all(&bytes).map_err(unavailable)?;
                        file.sync_all().map_err(unavailable)
                    }
                })
                .await?;
                let state = PlanCheckpoint {
                    agent: agent.into(),
                    step: "prepared".into(),
                    item,
                };
                self.save_plan(cut, &state)?;
                state
            }
        };
        if state.step == "prepared" {
            self.upload(&dir.join(PLAN_FILE), &state.item).await?;
            state.step = "admitted".into();
            self.save_plan(cut, &state)?;
        }
        Ok(Some(json!({"ref_kind":PLAN_KIND,"ref":agent,
            "sessionRef":state.item.session_ref,"stream":STREAM,
            "endOffset":state.item.end_offset,"digest":state.item.digest,
            "format":PLAN_FORMAT,"frozen":true})))
    }

    fn load_plan(&self, cut: &str) -> Result<Option<PlanCheckpoint>, HandlerError> {
        match fs::read(self.directory(cut)?.join(PLAN_CHECKPOINT)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(unavailable),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(unavailable(e)),
        }
    }

    fn save_plan(&self, cut: &str, state: &PlanCheckpoint) -> Result<(), HandlerError> {
        let bytes = serde_json::to_vec(state).map_err(unavailable)?;
        self.write_durably(cut, PLAN_CHECKPOINT, &bytes)
    }
}

fn unreadable(reason: &str, message: impl Into<String>) -> HandlerError {
    let mut error = HandlerError::new(UNREADABLE, message);
    error.detail = Some(json!({"reason":reason}));
    error
}

fn read_failure(error: DoorError) -> HandlerError {
    if error.retryable()
        || matches!(
            error.code(),
            "cut_not_ready"
                | "cut_import_pending"
                | "cut_takeover_incomplete"
                | "cut_not_published"
        )
    {
        unavailable(error)
    } else {
        unreadable(
            "read_differs",
            "engram could not read the sealed restore plan",
        )
    }
}

/// Read the restore plan and its cut's manifest from the archive behind `restore_cut`.
///
/// `source_cut` is the cut the archive was sealed under: the plan item's
/// session ref derives from it, while every read names the restore's own
/// cut, as engram serves a restored file. A door that can't answer yet is
/// `unavailable`, which a caller retries; a file whose plan is missing,
/// differs from its sealed digest or doesn't decode is
/// `archive_plan_unreadable`, with `detail.reason` saying which.
pub(crate) async fn read_restore_plan(
    door: &DoorClient,
    restore_cut: &str,
    agent: &str,
    source_cut: &str,
) -> Result<(RestorePlan, Vec<CutItem>), HandlerError> {
    let read = door
        .read(&DoorCut {
            cut_id: restore_cut.into(),
        })
        .await
        .map_err(read_failure)?;
    // Archive restore cuts have no hub author. Engram reports the archive ID
    // on the cut-bound session read, not in the cut manifest reply.
    const RESTORE_AUTHOR: &str = "00000000000000000000000000000000";
    if read.author != RESTORE_AUTHOR {
        return Err(HandlerError {
            code: "cut_author_mismatch".into(),
            message: "the restore cut has a hub author".into(),
            detail: Some(json!({"author":read.author,"expected_author":RESTORE_AUTHOR})),
        });
    }
    let wanted = plan_session_ref(agent, source_cut);
    let item = read
        .items
        .iter()
        .find(|i| i.session_ref == wanted && i.stream == STREAM)
        .ok_or_else(|| unreadable("missing", "the archive carries no restore plan"))?;
    if item.end_offset > CALL_CAP as u64 {
        return Err(unreadable(
            "too_large",
            "the restore plan exceeds one door read",
        ));
    }
    let reply = door
        .session(
            "session.read",
            json!({"sessionRef":item.session_ref,"fromOffset":0,
                "limit":item.end_offset,"cutId":restore_cut}),
        )
        .await
        .map_err(read_failure)?;
    if reply["sourceCutId"].as_str() != Some(source_cut) {
        return Err(HandlerError {
            code: "archive_superseded".into(),
            message: "the restored stream is not from the admitted archive".into(),
            detail: Some(json!({"archive_id":source_cut,"source_cut_id":reply["sourceCutId"]})),
        });
    }
    if reply["fromOffset"].as_u64() != Some(0)
        || reply["endOffset"].as_u64() != Some(item.end_offset)
        || reply["streamEnd"].as_u64() != Some(item.end_offset)
        || reply["digest"].as_str() != Some(item.digest.as_str())
    {
        return Err(unreadable(
            "read_differs",
            "the restore plan read differs from its sealed item",
        ));
    }
    let bytes = reply["bytes"]
        .as_str()
        .ok_or_else(|| unreadable("read_differs", "the restore plan read has no bytes"))
        .and_then(|text| {
            unhex(text).map_err(|_| unreadable("read_differs", "invalid hexadecimal bytes"))
        })?;
    if bytes.len() as u64 != item.end_offset || sha256_hex(&bytes) != item.digest {
        return Err(unreadable(
            "digest_mismatch",
            "the restore plan differs from its sealed digest",
        ));
    }
    let plan: RestorePlan = serde_json::from_slice(&bytes)
        .map_err(|e| unreadable("invalid", format!("restore plan: {e}")))?;
    if plan.v != VERSION || plan.agent_id != agent {
        return Err(unreadable(
            "invalid",
            "the restore plan names another version or Fonso",
        ));
    }
    Ok((plan, read.items))
}
