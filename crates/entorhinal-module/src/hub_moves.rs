//! The fleet KV move and participant records. Local checkpoints still own the
//! participant work; a move record grants permission to advance that work.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use entorhinal_core::move_record::{
    self as wire, MoveParticipant, MoveReason, MoveRecord, MoveRecordState,
};

use crate::{door_client::SealedCut, HandlerError};

pub(super) const HOUR: i64 = 60 * 60 * 1000;
pub(super) const WEEK: i64 = 7 * 24 * HOUR;

/// The `shared_ops` token a computer lists once its build reads `waiting` on
/// hub move records and `carried` on their participants. Every computer reads
/// every move record and older builds refuse unknown members, so a source
/// writes either only while every fleet computer lists this token.
pub(crate) const MOVE_WAITING_OP: &str = "agent.move.waiting";

/// Modules a Fonso's chats need to run: a destination without one of them
/// cannot take the Fonso, so their data never waits for a later install.
pub(crate) const NEVER_WAITS: [&str; 5] = [
    "broca",
    "entorhinal",
    "magic-context",
    "prefrontal",
    "thalamus-harness",
];

pub(crate) fn can_wait(module: &str) -> bool {
    !NEVER_WAITS.contains(&module)
}

pub(super) fn move_key(cut: &str) -> String {
    format!("move.{cut}")
}
pub(super) fn node_key(box_id: &str) -> String {
    format!("node.{box_id}")
}

pub(super) fn node_hold_key(box_id: &str) -> String {
    format!("nodehold.{box_id}")
}

pub(super) const NODE_HOLD_TTL_MS: i64 = 10 * 60 * 1000;
pub(super) const NODE_HOLD_REFRESH_MS: i64 = 2 * 60 * 1000;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NodeHold {
    pub v: u32,
    #[serde(rename = "box")]
    pub box_id: String,
    pub holds: BTreeMap<String, NodeHoldEntry>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NodeHoldEntry {
    pub op: String,
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub updated_at: i64,
}

impl NodeHold {
    pub(super) fn valid_for(&self, box_id: &str) -> bool {
        self.v == 1
            && self.box_id == box_id
            && crate::hub_membership::box_id(box_id)
            && self.holds.len() <= 16
            && self
                .holds
                .iter()
                .all(|(cut, entry)| crate::door_client::valid_cut_id(cut) && entry.valid())
    }
}

impl NodeHoldEntry {
    fn valid(&self) -> bool {
        !self.op.is_empty()
            && self.op.len() <= 64
            && !self.code.is_empty()
            && self.code.len() <= 64
            && self
                .message
                .as_ref()
                .is_none_or(|message| message.len() <= 256)
            && self.updated_at >= 0
    }

    pub(super) fn from_checkpoint(hold: &Value, now_ms: i64) -> Option<Self> {
        let entry = Self {
            op: hold["op"].as_str()?.into(),
            code: hold["code"].as_str()?.into(),
            message: hold["message"]
                .as_str()
                .map(|message| message[..message.floor_char_boundary(256)].to_owned()),
            updated_at: now_ms,
        };
        entry.valid().then_some(entry)
    }

    pub(super) fn same_hold(&self, other: &Self) -> bool {
        self.op == other.op && self.code == other.code && self.message == other.message
    }

    pub(super) fn fresh(&self, now_ms: i64) -> bool {
        now_ms.saturating_sub(self.updated_at) <= NODE_HOLD_TTL_MS
            && self.updated_at <= now_ms.saturating_add(NODE_HOLD_TTL_MS)
    }
}

pub(super) fn conflict() -> HandlerError {
    HandlerError::new("move_state_conflict", "the move and residence do not agree")
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum State {
    Published,
    Staged,
    Handing,
    Handed,
    Activated,
    Released,
    Aborted,
}

impl State {
    pub(super) fn terminal(self) -> bool {
        matches!(self, Self::Released | Self::Aborted)
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Published => "published",
            Self::Staged => "staged",
            Self::Handing => "handing",
            Self::Handed => "handed",
            Self::Activated => "activated",
            Self::Released => "released",
            Self::Aborted => "aborted",
        }
    }

    fn successors(self) -> &'static [Self] {
        match self {
            Self::Published => &[Self::Staged, Self::Aborted],
            Self::Staged => &[Self::Handing, Self::Aborted],
            Self::Handing => &[Self::Handed, Self::Activated, Self::Aborted],
            Self::Handed => &[Self::Activated, Self::Aborted],
            Self::Activated => &[Self::Released],
            Self::Released | Self::Aborted => &[],
        }
    }

    fn writer(self, source: bool, source_can_abort: bool) -> bool {
        match self {
            Self::Published | Self::Handing | Self::Handed | Self::Released => source,
            Self::Staged | Self::Activated => !source,
            Self::Aborted => !source || source_can_abort,
        }
    }

    fn reachable(self, to: Self, source: bool, source_can_abort: bool) -> bool {
        self.successors().iter().any(|next| {
            if *next == to {
                to.writer(
                    source,
                    source_can_abort && matches!(self, Self::Published | Self::Staged),
                )
            } else {
                next.reachable(to, source, source_can_abort)
            }
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Move {
    pub v: u64,
    pub cut_id: String,
    pub agent_id: String,
    pub source: String,
    pub receiver: String,
    pub gen_n: i64,
    pub state: State,
    pub participants: Vec<MoveParticipant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting: Vec<String>,
    pub reason: Option<MoveReason>,
    pub detail: Option<Value>,
    pub cut: SealedCut,
}

impl Move {
    pub(super) fn published(plan: &MoveRecord, gen_n: i64, cut: SealedCut) -> Self {
        Self {
            v: 1,
            cut_id: plan.cut_id.clone(),
            agent_id: plan.agent_id.clone(),
            source: plan.from.clone(),
            receiver: plan.to.clone(),
            gen_n,
            state: State::Published,
            participants: plan.participants.clone(),
            pin_digest: plan.pin_digest.clone(),
            skipped: Vec::new(),
            waiting: plan.waiting.clone(),
            reason: None,
            detail: None,
            cut,
        }
    }

    // The participant drivers share the legacy plan representation; only this
    // module translates it. Decisions always read the actual fleet KV state.
    pub(super) fn participant_plan(&self) -> MoveRecord {
        MoveRecord {
            v: self.v,
            cut_id: self.cut_id.clone(),
            agent_id: self.agent_id.clone(),
            from: self.source.clone(),
            to: self.receiver.clone(),
            claim_version: self.gen_n as u64,
            participants: self.participants.clone(),
            pin_digest: self.pin_digest.clone(),
            state: match self.state {
                State::Published => MoveRecordState::Published,
                State::Staged => MoveRecordState::Staged,
                State::Handing | State::Handed => MoveRecordState::Claimed,
                State::Activated => MoveRecordState::Activated,
                State::Released => MoveRecordState::Released,
                State::Aborted => MoveRecordState::Aborted,
            },
            skipped: self.skipped.clone(),
            waiting: self.waiting.clone(),
            reason: self.reason.clone(),
            detail: self.detail.clone(),
        }
    }

    pub(super) fn pin(&self, other: &Self) -> Result<(), HandlerError> {
        let mut expected = self.clone();
        expected.state = other.state;
        expected.skipped.clone_from(&other.skipped);
        expected.reason.clone_from(&other.reason);
        expected.detail.clone_from(&other.detail);
        if expected != *other {
            return Err(conflict());
        }
        Ok(())
    }

    pub(super) fn judge(
        &self,
        cut: &str,
        writer: &str,
        old: Option<&Self>,
        source_can_abort: bool,
    ) -> Result<(), HandlerError> {
        if self.v != 1
            || self.cut_id != cut
            || !crate::door_client::valid_cut_id(cut)
            || !entorhinal_core::agent::valid_agent_id(&self.agent_id)
            || !crate::hub_membership::box_id(&self.source)
            || !crate::hub_membership::box_id(&self.receiver)
            || self.source == self.receiver
            || self.gen_n < 1
            || self.gen_n.checked_add(2).is_none()
            || self.cut.manifest_sha256.is_empty()
            || self.cut.sealed_key.is_empty()
            || (writer != self.source && writer != self.receiver)
        {
            return Err(conflict());
        }
        let source = writer == self.source;
        if let Some(old) = old {
            old.pin(self)?;
            if !matches!(old.state, State::Published) && self.skipped != old.skipped {
                return Err(conflict());
            }
        }
        if !(old.is_none() && self.state == State::Published && source)
            && !old.map_or(State::Published, |old| old.state).reachable(
                self.state,
                source,
                source_can_abort,
            )
        {
            return Err(conflict());
        }
        wire::encode_move_record(&format!("move:{cut}"), &self.participant_plan())
            .map_err(|err| HandlerError::new(err.code(), err.to_string()))?;
        Ok(())
    }

    pub(super) fn check_send(&self, old: Option<State>, source: bool) -> Result<(), HandlerError> {
        let valid = match old {
            None => self.state == State::Published && source,
            Some(old) => {
                old.successors().contains(&self.state)
                    && self
                        .state
                        .writer(source, matches!(old, State::Published | State::Staged))
            }
        };
        if valid {
            Ok(())
        } else {
            Err(conflict())
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct SeenMove {
    pub body: Move,
    pub revision: u64,
    pub writer: String,
    pub writer_ep: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Participant {
    pub module: String,
    pub ref_kinds: Vec<String>,
    pub optional: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub formats: Option<Formats>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Formats {
    pub writes: BTreeMap<String, String>,
    pub reads: Vec<String>,
}

impl From<cortexkit_role_agent_data::describe::Formats> for Formats {
    fn from(formats: cortexkit_role_agent_data::describe::Formats) -> Self {
        Self {
            writes: formats.writes,
            reads: formats.reads,
        }
    }
}

impl Formats {
    pub(super) fn can_read(declaration: Option<&Self>, written: Option<&str>) -> bool {
        match (declaration, written) {
            (Some(declaration), Some(written)) => declaration.reads.iter().any(|r| r == written),
            _ => false,
        }
    }

    pub(super) fn valid(&self) -> bool {
        fn valid_token(token: &str) -> bool {
            (1..=128).contains(&token.len()) && token.bytes().all(|byte| byte.is_ascii_graphic())
        }

        self.writes.len() <= 32
            && self.reads.len() <= 64
            && self
                .writes
                .iter()
                .all(|(kind, format)| valid_token(kind) && valid_token(format))
            && self.reads.iter().all(|format| valid_token(format))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Node {
    pub v: u64,
    #[serde(rename = "box")]
    pub box_id: String,
    pub participants: Vec<Participant>,
    #[serde(default)]
    pub engram_hub_cuts: bool,
    /// Shared identity-log ops and hub move-record members this computer's
    /// build can apply. A writer emits a newer op or member only when every
    /// member computer lists it, because an older computer stops syncing at an
    /// entry it can't apply and refuses a move record with a member it doesn't
    /// know. Absent means the computer has not advertised support for any newer
    /// op or member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_ops: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_pin_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_incarnation_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_trust_waiting: Option<Vec<String>>,
    pub written_at: i64,
}

impl Node {
    pub(super) fn valid_advertisement(&self, box_id: &str) -> bool {
        self.v == 1
            && self.box_id == box_id
            && crate::hub_membership::box_id(box_id)
            && self.valid_shared_ops()
            && self
                .participants
                .windows(2)
                .all(|pair| pair[0].module < pair[1].module)
            && self.participants.iter().all(|p| {
                !p.module.is_empty()
                    && p.ref_kinds.windows(2).all(|pair| pair[0] < pair[1])
                    && p.formats.as_ref().is_none_or(Formats::valid)
            })
    }

    fn valid_shared_ops(&self) -> bool {
        self.shared_ops.as_ref().is_none_or(|ops| {
            ops.len() <= 64
                && ops.windows(2).all(|pair| pair[0] < pair[1])
                && ops.iter().all(|op| {
                    (1..=128).contains(&op.len()) && op.bytes().all(|b| b.is_ascii_graphic())
                })
        })
    }

    /// Whether this computer's build lists a shared operation or move-record
    /// member in `shared_ops`.
    pub(crate) fn advertises(&self, op: &str) -> bool {
        self.shared_ops
            .as_ref()
            .is_some_and(|ops| ops.iter().any(|name| name == op))
    }

    pub(super) fn supports(&self, participant: &MoveParticipant) -> bool {
        self.participants.iter().any(|p| {
            p.module == participant.module_id
                && participant
                    .refs
                    .iter()
                    .all(|r| p.ref_kinds.contains(&r.ref_kind))
        })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Decision {
    Abort,
    Activate,
}

#[cfg(test)]
mod node_tests {
    use super::Node;

    // A newer build can publish `shared_ops`; a reader must still read that
    // record, and its own records stay byte-identical to older ones.
    #[test]
    fn node_reads_shared_ops_and_omits_it_when_unset() {
        let read: Node = serde_json::from_value(serde_json::json!({
            "v": 1, "box": "b", "participants": [], "engram_hub_cuts": true,
            "shared_ops": ["catalog.install_pin"], "written_at": 5
        }))
        .unwrap();
        assert_eq!(
            read.shared_ops,
            Some(vec!["catalog.install_pin".to_owned()])
        );
        let older: Node = serde_json::from_value(serde_json::json!({
            "v": 1, "box": "b", "participants": [], "engram_hub_cuts": true, "written_at": 5
        }))
        .unwrap();
        assert_eq!(older.shared_ops, None);
        assert!(serde_json::to_value(&older)
            .unwrap()
            .get("shared_ops")
            .is_none());
    }
}
