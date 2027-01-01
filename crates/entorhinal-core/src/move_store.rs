//! Machine-local move progress, independent of the identity journal.

/// Migration 9 keeps move progress outside the journal-replayed tables. A
/// received session reference can bind to an agent before a local host opens it,
/// so its session_binding row permits NULL harness and session_id.
pub const V9_AGENT_MOVES: &str = r#"
CREATE TABLE agent_move (
    cut_id TEXT PRIMARY KEY NOT NULL,
    agent_id TEXT NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('source','receiver')),
    peer TEXT NOT NULL,
    step TEXT NOT NULL CHECK(step IN (
        'preparing','exported','sealed','published','releasing','released','aborted',
        'picked_up','imported','staged','claimed','activating','activated','done','taken_over'
    )),
    plan TEXT NOT NULL,
    request_body TEXT NULL,
    record_version INTEGER NOT NULL,
    claim_version INTEGER NULL,
    claim_take_body TEXT NULL,
    claim_take_version INTEGER NULL,
    claim_landed_version INTEGER NULL,
    seal_sent INTEGER NOT NULL CHECK(seal_sent IN (0,1)),
    abort_requested TEXT NULL,
    hold TEXT NULL,
    cut_accept TEXT NULL,
    reason TEXT NULL,
    detail TEXT NULL,
    request_key TEXT UNIQUE NULL,
    attempts INTEGER NOT NULL,
    activated_at_ms INTEGER NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX agent_move_open_agent ON agent_move(agent_id)
    WHERE step NOT IN ('released','aborted','done','taken_over');

CREATE TABLE move_setting (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    lid_close_moves INTEGER NOT NULL DEFAULT 0 CHECK(lid_close_moves IN (0,1))
);
INSERT INTO move_setting(id, lid_close_moves) VALUES (1, 0);

CREATE TABLE session_binding_v9 (
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    harness TEXT NULL,
    session_id TEXT NULL,
    project_root TEXT NOT NULL,
    registered_by TEXT NOT NULL CHECK(registered_by IN ('orchestrator','host','move')),
    registered_at_ms INTEGER NOT NULL,
    PRIMARY KEY (ref_kind, ref)
);
INSERT INTO session_binding_v9
    (ref_kind, ref, agent_id, harness, session_id, project_root, registered_by, registered_at_ms)
    SELECT ref_kind, ref, agent_id, harness, session_id, '', registered_by, registered_at_ms
    FROM session_binding;
DROP TABLE session_binding;
ALTER TABLE session_binding_v9 RENAME TO session_binding;
CREATE UNIQUE INDEX session_binding_session ON session_binding(harness, session_id);
"#;

/// Migration 36 lets agent_move hold archive and restore checkpoints beside
/// moves. SQLite cannot change a CHECK list in place, so the table is rebuilt
/// with the extended step list and the new nullable columns; every row,
/// both indexes and the request_key uniqueness carry over. A NULL `kind` is a
/// move, so every existing row stays a move. `archive_id` belongs only to
/// archive and restore rows, and each kind keeps to its own side.
pub const V36_AGENT_MOVE_KIND: &str = r#"
CREATE TABLE agent_move_v36 (
    cut_id TEXT PRIMARY KEY NOT NULL,
    agent_id TEXT NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('source','receiver')),
    peer TEXT NOT NULL,
    step TEXT NOT NULL CHECK(step IN (
        'preparing','exported','sealed','published','releasing','released','aborted',
        'picked_up','imported','staged','claimed','activating','activated','done','taken_over',
        'waiting_for_turn','written','location_moved'
    )),
    plan TEXT NOT NULL,
    request_body TEXT NULL,
    record_version INTEGER NOT NULL,
    claim_version INTEGER NULL,
    claim_take_body TEXT NULL,
    claim_take_version INTEGER NULL,
    claim_landed_version INTEGER NULL,
    seal_sent INTEGER NOT NULL CHECK(seal_sent IN (0,1)),
    abort_requested TEXT NULL,
    hold TEXT NULL,
    cut_accept TEXT NULL,
    reason TEXT NULL,
    detail TEXT NULL,
    request_key TEXT UNIQUE NULL,
    attempts INTEGER NOT NULL,
    activated_at_ms INTEGER NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    receiver_decision TEXT NULL
        CHECK(receiver_decision IS NULL OR (side = 'receiver' AND receiver_decision IN ('abort','activate'))),
    kind TEXT NULL CHECK(kind IS NULL
        OR (kind = 'archive' AND side = 'source')
        OR (kind = 'restore' AND side = 'receiver')),
    archive_id TEXT NULL CHECK(archive_id IS NULL OR kind IS NOT NULL),
    protection_ticket TEXT NULL CHECK(protection_ticket IS NULL OR kind IS NOT NULL)
);
INSERT INTO agent_move_v36 (
    cut_id, agent_id, side, peer, step, plan, request_body, record_version, claim_version,
    claim_take_body, claim_take_version, claim_landed_version, seal_sent, abort_requested,
    hold, cut_accept, reason, detail, request_key, attempts, activated_at_ms, created_at_ms,
    updated_at_ms, receiver_decision)
    SELECT cut_id, agent_id, side, peer, step, plan, request_body, record_version, claim_version,
    claim_take_body, claim_take_version, claim_landed_version, seal_sent, abort_requested,
    hold, cut_accept, reason, detail, request_key, attempts, activated_at_ms, created_at_ms,
    updated_at_ms, receiver_decision
    FROM agent_move;
DROP TABLE agent_move;
ALTER TABLE agent_move_v36 RENAME TO agent_move;
CREATE UNIQUE INDEX agent_move_open_agent ON agent_move(agent_id)
    WHERE step NOT IN ('released','aborted','done','taken_over');
CREATE INDEX agent_move_agent_history
    ON agent_move(agent_id, created_at_ms, cut_id);
"#;

use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{agent::AgentMutationError, move_record::MoveRef, RegistryError, RegistryStore};

macro_rules! text_enum {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name {
            $(#[serde(rename = $text)] $variant),+
        }

        impl rusqlite::types::ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                let text = match self { $(Self::$variant => $text),+ };
                Ok(text.into())
            }
        }

        impl rusqlite::types::FromSql for $name {
            fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
                match value.as_str()? {
                    $($text => Ok(Self::$variant),)+
                    _ => Err(rusqlite::types::FromSqlError::InvalidType),
                }
            }
        }
    };
}

text_enum!(MoveSide { Source => "source", Receiver => "receiver" });
// Which driver owns a checkpoint row. Moves keep a NULL kind, so readers that
// serve only moves filter `kind IS NULL`.
text_enum!(MoveKind { Archive => "archive", Restore => "restore" });
text_enum!(MoveStep {
    Preparing => "preparing",
    Exported => "exported",
    Sealed => "sealed",
    Published => "published",
    Releasing => "releasing",
    Released => "released",
    Aborted => "aborted",
    PickedUp => "picked_up",
    Imported => "imported",
    Staged => "staged",
    Claimed => "claimed",
    Activating => "activating",
    Activated => "activated",
    Done => "done",
    TakenOver => "taken_over",
    WaitingForTurn => "waiting_for_turn",
    Written => "written",
    LocationMoved => "location_moved",
});

impl MoveStep {
    /// Whether a move row at this step can still be aborted. Archive and
    /// restore rows use [`MoveStep::before_boundary_for`] with their kind.
    pub fn before_boundary(self, side: MoveSide) -> bool {
        self.before_boundary_for(side, None)
    }

    /// The boundary is the step after which the agent no longer stays where it
    /// was. A move's receiver crosses it at the hub record's activation, so
    /// `Claimed` is still before it. A restore has no hub record: its boundary
    /// is the landed residence swap, recorded as `Claimed`, so `Claimed` and
    /// every later step are past it. An archive's source steps up to `Written`
    /// are before its swap; `LocationMoved` is after it.
    pub fn before_boundary_for(self, side: MoveSide, kind: Option<MoveKind>) -> bool {
        match side {
            MoveSide::Source => matches!(
                self,
                Self::WaitingForTurn
                    | Self::Preparing
                    | Self::Exported
                    | Self::Sealed
                    | Self::Published
                    | Self::Written
            ),
            MoveSide::Receiver if kind == Some(MoveKind::Restore) => {
                matches!(self, Self::PickedUp | Self::Imported | Self::Staged)
            }
            MoveSide::Receiver => matches!(
                self,
                Self::PickedUp | Self::Imported | Self::Staged | Self::Claimed
            ),
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Released | Self::Aborted | Self::Done | Self::TakenOver
        )
    }
}

/// A one-use engram bearer secret, kept out of views and diagnostics.
#[derive(Clone, PartialEq, Eq)]
pub struct ProtectionTicket(pub String);

impl std::fmt::Debug for ProtectionTicket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProtectionTicket(<redacted>)")
    }
}

/// A durable move checkpoint. Storage preserves the JSON values without
/// interpreting them: the participant/ref plan and the claim body prepared for
/// a compare-and-swap must be available unchanged when the driver restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMove {
    pub cut_id: String,
    pub agent_id: String,
    pub side: MoveSide,
    pub peer: String,
    pub step: MoveStep,
    pub plan: Value,
    pub request_body: Option<Value>,
    pub record_version: i64,
    pub claim_version: Option<i64>,
    pub claim_take_body: Option<Value>,
    pub claim_take_version: Option<i64>,
    pub claim_landed_version: Option<i64>,
    pub seal_sent: bool,
    pub abort_requested: Option<Value>,
    pub hold: Option<Value>,
    pub cut_accept: Option<Value>,
    pub reason: Option<String>,
    pub detail: Option<Value>,
    pub request_key: Option<String>,
    pub attempts: i64,
    pub activated_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// NULL for a move. Left out of serialized rows when absent, so move views
    /// and samples keep their bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<MoveKind>,
    /// The archive an archive row wrote (set with `Written`) or a restore row
    /// reads (set at admission); always NULL for a move.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_id: Option<String>,
    #[serde(skip)]
    pub protection_ticket: Option<ProtectionTicket>,
}

impl AgentMove {
    /// Validate cancellation without writing. An already cancelled cut needs
    /// no new cancellation, and a swap that has started cannot be interrupted.
    pub fn needs_archive_cancel(&self) -> Result<bool, AgentMutationError> {
        if self.step == MoveStep::Aborted || self.abort_requested.is_some() {
            return Ok(false);
        }
        if self.claim_take_body.is_some() || !self.before_boundary() {
            return Err(crate::session_refusal(
                "cancel_too_late",
                "the residence swap has already started",
                None,
            ));
        }
        Ok(true)
    }

    /// [`MoveStep::before_boundary_for`] for this row's side and kind.
    pub fn before_boundary(&self) -> bool {
        self.step.before_boundary_for(self.side, self.kind)
    }

    /// A request_key replay returns the stored row only for the same kind of
    /// request with the same body; anything else reuses the key.
    pub fn replays(&self, kind: Option<MoveKind>, request_body: Option<&Value>) -> bool {
        self.kind == kind && self.request_body.as_ref() == request_body
    }

    pub fn abort_stuck(&self) -> bool {
        self.abort_requested.is_some()
            && self
                .hold
                .as_ref()
                .is_some_and(|h| h["state"] == "stuck" && h["op"] == "agent_data.abort")
    }

    /// Operator-facing diagnostics are derived from the durable participant
    /// checkpoints, without exposing the private recovery plan or claim bodies.
    pub fn notices(&self) -> Value {
        let mut notices = serde_json::Map::new();
        if self.side == MoveSide::Source && self.step == MoveStep::Published {
            notices.insert("status".into(), "waiting_for_target".into());
            notices.insert(
                "message".into(),
                "waiting for the target machine to pick up the move".into(),
            );
            notices.insert(
                "waiting_since_ms".into(),
                self.plan["_source"]["published_at_ms"]
                    .as_i64()
                    .unwrap_or(self.updated_at_ms)
                    .into(),
            );
        }
        let diagnostics: Vec<_> = ["_source", "_receiver"]
            .into_iter()
            .flat_map(|key| {
                self.plan[key]["errors"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .cloned()
            })
            .collect();
        if !diagnostics.is_empty() {
            notices.insert("diagnostics".into(), Value::Array(diagnostics));
        }
        let warnings: Vec<_> = self.plan["_source"]["enforced"].as_object().into_iter().flatten()
            .filter(|(_, enforced)| **enforced == false)
            .map(|(module, _)| serde_json::json!({"module_id":module,"code":"release_not_enforced","message":format!("The old machine cannot block writes for {module}; anything typed there becomes a fork")}))
            .collect();
        if !warnings.is_empty() {
            notices.insert("warnings".into(), Value::Array(warnings));
        }
        let progress = if self.side == MoveSide::Source {
            &self.plan["_source"]
        } else {
            &self.plan["_receiver"]
        };
        let violation = &progress["contract_violation"];
        let fork = &progress["activation_fork"];
        let (status, detail, message) =
            if let Some(detail) = self.hold.as_ref().filter(|_| self.abort_stuck()) {
                let module = detail["module_id"].as_str().unwrap_or("the participant");
                let message = if self.side == MoveSide::Source {
                    format!("abort stuck, Fonso frozen on this machine until {module} is repaired")
                } else {
                    format!("abort stuck, cleanup cannot finish until {module} is repaired")
                };
                ("abort_stuck", detail, message)
            } else if self.side == MoveSide::Receiver
                && self.step == MoveStep::Activating
                && (!fork.is_null() || !violation.is_null())
            {
                let detail = if !fork.is_null() { fork } else { violation };
                (
                    "held_as_fork",
                    detail,
                    "held as a fork, awaiting the operator".into(),
                )
            } else if !violation.is_null() {
                (
                    "contract_violation",
                    violation,
                    "participant contract violation; operator repair is required".into(),
                )
            } else {
                return Value::Object(notices);
            };
        notices.insert("status".into(), status.into());
        notices.insert("message".into(), message.into());
        notices.insert("diagnostic".into(), detail.clone());
        Value::Object(notices)
    }

    pub fn error_codes(&self) -> Vec<String> {
        let mut codes = Vec::new();
        for key in ["_source", "_receiver"] {
            if let Some(errors) = self.plan[key]["errors"].as_array() {
                codes.extend(
                    errors
                        .iter()
                        .filter_map(|e| e["code"].as_str().map(str::to_owned)),
                );
            }
        }
        if let Some(accept) = self
            .cut_accept
            .as_ref()
            .filter(|v| v["state"] != "accepted")
        {
            codes.push(
                accept["code"]
                    .as_str()
                    .unwrap_or("cut_accept_pending")
                    .into(),
            );
        }
        if let Some(hold) = self.hold.as_ref().filter(|v| v["move_error"] == true) {
            if let Some(code) = hold["code"].as_str() {
                codes.push(code.into());
            }
        }
        codes.sort();
        codes.dedup();
        codes
    }
}

fn public_move(conn: &rusqlite::Connection, row: &AgentMove) -> rusqlite::Result<Value> {
    let mut value = serde_json::to_value(row)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let object = value.as_object_mut().ok_or(rusqlite::Error::InvalidQuery)?;
    for key in [
        "plan",
        "request_body",
        "claim_version",
        "claim_take_body",
        "claim_take_version",
        "claim_landed_version",
    ] {
        object.remove(key);
    }
    object.insert(
        "peer_name".into(),
        serde_json::json!(crate::claim_cache::holder_name(conn, Some(&row.peer))?),
    );
    if let Value::Object(notices) = row.notices() {
        object.extend(notices);
    }
    if let Some(release) = row.plan.get("_cut_release") {
        let mut release = release.clone();
        if let Some(object) = release.as_object_mut() {
            object.remove("attempts");
            object.remove("retry_at_ms");
        }
        object.insert("cut_release".into(), release);
    }
    let losses = optional_skip_losses(conn, row)?;
    if !losses.is_empty() {
        object.insert("losses".into(), Value::Array(losses));
    }
    let waiting = crate::agent_waiting::waiting_modules(conn, &row.agent_id)?;
    if !waiting.is_empty() {
        object.insert("waiting_modules".into(), serde_json::json!(waiting));
    }
    Ok(value)
}

fn optional_skip_losses(
    conn: &rusqlite::Connection,
    row: &AgentMove,
) -> rusqlite::Result<Vec<Value>> {
    if row.step == MoveStep::Aborted {
        return Ok(Vec::new());
    }
    let progress = match row.side {
        MoveSide::Source => "_source",
        MoveSide::Receiver => "_receiver",
    };
    let Some(streams) = row.plan[progress]["skipped_streams"].as_object() else {
        return Ok(Vec::new());
    };
    let Some(source) = row.plan["from"].as_str() else {
        return Ok(Vec::new());
    };
    let source_name = crate::claim_cache::holder_name(conn, Some(source))?;
    let mut losses = Vec::new();
    for (participant, refs) in streams {
        for session_ref in refs
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            let mut loss = serde_json::json!({
                "participant": participant,
                "session_ref": session_ref,
                "reason": "optional_participant_absent",
                "count": 1,
                "source": source,
            });
            if let Some(name) = &source_name {
                loss["source_name"] = serde_json::json!(name);
            }
            losses.push(loss);
        }
    }
    Ok(losses)
}

pub(crate) type WhereMoveView = (Option<Value>, Vec<Value>, Vec<Value>, Vec<Value>);

fn where_moves_sql() -> String {
    format!(
        "SELECT {MOVE_COLUMNS} FROM agent_move WHERE agent_id=?1 AND {MOVES_ONLY} ORDER BY created_at_ms, cut_id"
    )
}

pub(crate) fn where_moves(
    conn: &rusqlite::Connection,
    agent: &str,
) -> rusqlite::Result<WhereMoveView> {
    let mut stmt = conn.prepare(&where_moves_sql())?;
    let rows = stmt
        .query_map([agent], AgentMove::from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    let mut moving = None;
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    let mut diagnostics = Vec::new();
    // Rows come oldest first, so the last one is the Fonso's most recent move.
    let latest = rows.len().saturating_sub(1);
    for (index, row) in rows.into_iter().enumerate() {
        let notices = row.notices();
        let open = !row.step.is_terminal();
        // Errors, holds and participant diagnostics describe a move in
        // progress; a refusal recorded while a finished move was retrying is
        // no longer a problem. A finished move's outcome (why it diverged, a
        // release that could not block writes) stays true, but only the most
        // recent move describes where the Fonso is now.
        let current_outcome = index == latest;
        if open {
            let mut value = serde_json::json!({"cut_id":row.cut_id,"side":row.side,"step":row.step,"peer":row.peer,"peer_name":crate::claim_cache::holder_name(conn, Some(&row.peer))?});
            if row.reason.as_deref() == Some("diverged") {
                if let Some(detail) = &row.detail {
                    value["detail"] = detail.clone();
                    value["reason"] = serde_json::json!(row.reason);
                }
            }
            if let Some(hold) = &row.hold {
                value["hold"] = hold.clone();
            }
            value
                .as_object_mut()
                .expect("this function just constructed an object with json!")
                .extend(
                    notices
                        .as_object()
                        .into_iter()
                        .flatten()
                        .filter(|(key, _)| key.as_str() != "warnings")
                        .map(|(key, value)| (key.clone(), value.clone())),
                );
            moving = Some(value);
        }
        if open {
            for code in row.error_codes() {
                errors.push(serde_json::json!({"cut_id":row.cut_id,"code":code}));
            }
        }
        if (open || current_outcome) && row.reason.as_deref() == Some("diverged") {
            if let Some(detail) = &row.detail {
                let mut item = detail.clone();
                item["cut_id"] = serde_json::json!(row.cut_id);
                diagnostics.push(item);
            }
        }
        if let Some(items) = notices["warnings"]
            .as_array()
            .filter(|_| open || current_outcome)
        {
            for item in items {
                let mut item = item.clone();
                item["cut_id"] = serde_json::json!(row.cut_id);
                warnings.push(item);
            }
        }
        if let Some(items) = notices["diagnostics"].as_array().filter(|_| open) {
            for item in items {
                let mut item = item.clone();
                item["cut_id"] = serde_json::json!(row.cut_id);
                diagnostics.push(item);
            }
        }
    }
    Ok((moving, errors, warnings, diagnostics))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveSetting {
    pub lid_close_moves: bool,
}

const MOVE_COLUMNS: &str = "cut_id, agent_id, side, peer, step, plan, request_body,
    record_version, claim_version, claim_take_body, claim_take_version, claim_landed_version,
    seal_sent, abort_requested, hold, cut_accept, reason, detail, request_key, attempts,
    activated_at_ms, created_at_ms, updated_at_ms, kind, archive_id, protection_ticket";

// Readers that serve only moves add this to their WHERE clause, so archive and
// restore checkpoints never show up as moves.
const MOVES_ONLY: &str = "kind IS NULL";

fn json_column(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Option<Value>> {
    let text: Option<String> = row.get(index)?;
    text.map(|text| {
        serde_json::from_str(&text).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    })
    .transpose()
}

impl AgentMove {
    fn needs_protection_ticket(&self) -> bool {
        matches!(
            (self.kind, self.step),
            (
                Some(MoveKind::Archive),
                MoveStep::WaitingForTurn | MoveStep::Preparing | MoveStep::Exported
            ) | (Some(MoveKind::Restore), MoveStep::PickedUp)
        )
    }

    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            cut_id: row.get(0)?,
            agent_id: row.get(1)?,
            side: row.get(2)?,
            peer: row.get(3)?,
            step: row.get(4)?,
            plan: json_column(row, 5)?.ok_or(rusqlite::Error::InvalidColumnType(
                5,
                "plan".into(),
                rusqlite::types::Type::Null,
            ))?,
            request_body: json_column(row, 6)?,
            record_version: row.get(7)?,
            claim_version: row.get(8)?,
            claim_take_body: json_column(row, 9)?,
            claim_take_version: row.get(10)?,
            claim_landed_version: row.get(11)?,
            seal_sent: row.get(12)?,
            abort_requested: json_column(row, 13)?,
            hold: json_column(row, 14)?,
            cut_accept: json_column(row, 15)?,
            reason: row.get(16)?,
            detail: json_column(row, 17)?,
            request_key: row.get(18)?,
            attempts: row.get(19)?,
            activated_at_ms: row.get(20)?,
            created_at_ms: row.get(21)?,
            updated_at_ms: row.get(22)?,
            kind: row.get(23)?,
            archive_id: row.get(24)?,
            protection_ticket: row.get::<_, Option<String>>(25)?.map(ProtectionTicket),
        })
    }

    fn write(&self, conn: &rusqlite::Connection, insert: bool) -> rusqlite::Result<usize> {
        let sql = if insert {
            format!(
                "INSERT INTO agent_move ({MOVE_COLUMNS}) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26)"
            )
        } else {
            "UPDATE agent_move SET agent_id=?2, side=?3, peer=?4, step=?5, plan=?6,
                request_body=?7, record_version=?8, claim_version=?9, claim_take_body=?10,
                claim_take_version=?11, claim_landed_version=?12, seal_sent=?13,
                abort_requested=?14, hold=?15, cut_accept=?16, reason=?17, detail=?18,
                request_key=?19, attempts=?20, activated_at_ms=?21, created_at_ms=?22,
                 updated_at_ms=?23, kind=?24, archive_id=?25, protection_ticket=?26 WHERE cut_id=?1"
                .into()
        };
        // A checkpoint after the ticket-bearing reply never stores the ticket,
        // even if the driver advanced by cloning its previous row.
        let ticket = self
            .protection_ticket
            .as_ref()
            .filter(|_| self.needs_protection_ticket());
        conn.execute(
            &sql,
            params![
                self.cut_id,
                self.agent_id,
                self.side,
                self.peer,
                self.step,
                self.plan.to_string(),
                self.request_body.as_ref().map(Value::to_string),
                self.record_version,
                self.claim_version,
                self.claim_take_body.as_ref().map(Value::to_string),
                self.claim_take_version,
                self.claim_landed_version,
                self.seal_sent,
                self.abort_requested.as_ref().map(Value::to_string),
                self.hold.as_ref().map(Value::to_string),
                self.cut_accept.as_ref().map(Value::to_string),
                self.reason,
                self.detail.as_ref().map(Value::to_string),
                self.request_key,
                self.attempts,
                self.activated_at_ms,
                self.created_at_ms,
                self.updated_at_ms,
                self.kind,
                self.archive_id,
                ticket.map(|ticket| ticket.0.as_str()),
            ],
        )
    }
}

impl RegistryStore {
    pub fn move_authority_cut_over(&self) -> Result<bool, RegistryError> {
        self.read(|conn| {
            Ok(conn
                .query_row(Self::AGENT_CUTOVER_SQL, [], |_| Ok(()))
                .optional()?
                .is_some())
        })
    }

    /// Targets are resolved only against persisted member names, not against
    /// enrollment guesses or a display name saved in an earlier request.
    pub fn resolve_move_member(&self, to: &str) -> Result<(String, String), AgentMutationError> {
        let rows = self.read(|conn| {
            let mut stmt = conn.prepare("SELECT author,display_name FROM member_name WHERE author=?1 OR display_name=?1 ORDER BY author")?;
            let rows = stmt.query_map([to], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?.collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }).map_err(|e| crate::session_refusal("storage_error", e.to_string(), None))?;
        match rows.as_slice() {
            [member] => Ok(member.clone()),
            [] => Err(crate::session_refusal(
                "unknown_member",
                "target has no member_name row",
                None,
            )),
            _ => Err(crate::session_refusal(
                "invalid_request",
                "target name is ambiguous",
                None,
            )),
        }
    }

    /// Every persisted member display name, sorted, excluding this computer's
    /// own row. `own_box` is the hub box id; the exclusion matches the box id
    /// itself (fixtures key names by box) or the author mapped from that box
    /// through `member_box`, so this computer's own name never lists even when
    /// its author and box differ.
    pub fn known_move_member_names(&self, own_box: &str) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            let own_author: Option<String> = conn
                .query_row(
                    "SELECT author FROM member_box WHERE box_id=?1",
                    [own_box],
                    |row| row.get(0),
                )
                .optional()?;
            let mut stmt =
                conn.prepare("SELECT author, display_name FROM member_name ORDER BY display_name")?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows
                .into_iter()
                .filter(|(author, _)| author != own_box && Some(author) != own_author.as_ref())
                .map(|(_, name)| name)
                .collect())
        })
    }

    /// Read the agent's open head (ref_kind, ref) pairs in stable order. Participants
    /// move data by these pairs, not by the source machine's host-session identifiers.
    pub fn agent_bound_refs(&self, agent_id: &str) -> Result<Vec<MoveRef>, RegistryError> {
        self.read(|conn| bound_refs(conn, agent_id))
    }

    pub fn agent_has_bindings(&self, agent_id: &str) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_binding WHERE agent_id=?1 AND role='head')",
                [agent_id],
                |r| r.get(0),
            )
        })
    }

    /// Commit a fully checked source move. The key lookup and the registration
    /// fence share the insert's transaction, so retries and new sessions cannot
    /// slip between the final checks and the durable checkpoint.
    pub fn admit_agent_move(
        &self,
        row: &AgentMove,
        checked_refs: &[MoveRef],
    ) -> Result<AgentMove, AgentMutationError> {
        self.admit_agent_move_at(row, checked_refs, row.created_at_ms)
    }

    pub fn admit_agent_move_at(
        &self,
        row: &AgentMove,
        checked_refs: &[MoveRef],
        hold_clock_ms: i64,
    ) -> Result<AgentMove, AgentMutationError> {
        self.admit_agent_move_with_data_refs(row, checked_refs, &[], hold_clock_ms)
    }

    /// [`Self::admit_agent_move_at`] for a Fonso that also has data references.
    /// `data_refs` are the ones admission planned; the commit refuses if the
    /// stored set is a different one by now.
    pub fn admit_agent_move_with_data_refs(
        &self,
        row: &AgentMove,
        checked_refs: &[MoveRef],
        data_refs: &[MoveRef],
        hold_clock_ms: i64,
    ) -> Result<AgentMove, AgentMutationError> {
        let outcome = self.with_where_move_changes(|tx| {
            let check = || -> Result<AgentMove, AgentMutationError> {
                if row.kind != Some(MoveKind::Restore) {
                    if let Some(replacement) = crate::computer_replacement::read_replacement(tx)?
                        .filter(|row| row.is_fence_active())
                    {
                        return Err(replacement.refusal().into());
                    }
                }
                if row.side != MoveSide::Source
                    || !(row.step == MoveStep::Preparing
                        || row.kind == Some(MoveKind::Archive)
                            && row.step == MoveStep::WaitingForTurn)
                    || row.request_key.is_none()
                    || row.request_body.is_none()
                {
                    return Err(crate::session_refusal(
                        "invalid_request",
                        "invalid admission checkpoint",
                        None,
                    ));
                }
                let existing = tx
                    .query_row(
                        &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE request_key=?1"),
                        [&row.request_key],
                        AgentMove::from_row,
                    )
                    .optional()?;
                if let Some(existing) = existing {
                    return if existing.replays(row.kind, row.request_body.as_ref()) {
                        Ok(existing)
                    } else {
                        Err(crate::session_refusal(
                            "request_key_reused",
                            "request key belongs to a different move request",
                            None,
                        ))
                    };
                }
                if crate::hub_move::hold_active(tx, hold_clock_ms)? {
                    return Err(crate::session_refusal("hub_moving", "hub is moving", None));
                }
                if bound_refs(tx, &row.agent_id)? != checked_refs {
                    return Err(crate::session_refusal(
                        "agent_busy",
                        "a session started during the check",
                        None,
                    ));
                }
                if crate::agent_data_refs::data_refs(tx, &row.agent_id)? != data_refs {
                    return Err(crate::session_refusal(
                        "agent_busy",
                        "the Fonso's data references changed during the check",
                        None,
                    ));
                }
                if let Some(both) = data_refs.iter().find(|r| checked_refs.contains(r)) {
                    // The receiver could not tell whether to bind it as a session.
                    return Err(crate::session_refusal(
                        "invalid_state",
                        "a data reference also names a live session",
                        Some(serde_json::json!({"ref_kind":both.ref_kind,"ref":both.reference})),
                    ));
                }
                let planned_refs = checked_refs.len() + data_refs.len();
                if planned_refs > 256 {
                    return Err(crate::session_refusal(
                        "live_ref_cap",
                        "too many live session references",
                        Some(serde_json::json!({"live_refs":planned_refs,"cap":256})),
                    ));
                }
                if let Some(module) = crate::agent_waiting::importing_module(tx, &row.agent_id)? {
                    // The late import holds the Fonso's move slot; the caller
                    // retries once it settles, which takes seconds.
                    return Err(crate::session_refusal(
                        "move_in_progress",
                        "waiting data for the Fonso is being imported",
                        Some(serde_json::json!({"late_import":module})),
                    ));
                }
                // A late import may have activated a module and deleted its
                // row since admission built the plan. A move or archive with
                // that stale plan would carry old bytes and leave data active here.
                let planned = row
                    .plan
                    .get("carried")
                    .and_then(serde_json::Value::as_object)
                    .map(|carried| {
                        carried
                            .iter()
                            .map(|(module, data)| {
                                (
                                    module.clone(),
                                    data["cut_id"].as_str().unwrap_or_default().to_owned(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let modules =
                    crate::agent_waiting::changed_since_plan(tx, &row.agent_id, &planned)?;
                if !modules.is_empty() {
                    return Err(crate::session_refusal(
                        "waiting_changed",
                        "data waiting for a module changed while the move was being admitted",
                        Some(serde_json::json!({"modules":modules})),
                    ));
                }
                let open = open_moves(tx)?;
                if let Some(existing) = open.iter().find(|m| m.agent_id == row.agent_id) {
                    return Err(crate::session_refusal(
                        "move_in_progress",
                        open_cut_message(existing),
                        Some(move_detail(existing)),
                    ));
                }
                if open.len() >= 4 {
                    return Err(crate::session_refusal(
                        "move_cap",
                        "four moves are already open",
                        None,
                    ));
                }
                row.write(tx, true)?;
                Ok(row.clone())
            };
            Ok(check())
        });
        outcome.map_err(|e| crate::session_refusal("storage_error", e.to_string(), None))?
    }

    /// Acquire a receiver move slot atomically with source admission. If this
    /// cut_id already has a checkpoint, return it unchanged so an inbox poll
    /// after a crash cannot insert a second receiver row for the same move.
    pub fn admit_received_move(&self, row: &AgentMove) -> Result<AgentMove, AgentMutationError> {
        self.admit_received_move_at(row, row.created_at_ms)
    }

    pub fn admit_received_move_at(
        &self,
        row: &AgentMove,
        hold_clock_ms: i64,
    ) -> Result<AgentMove, AgentMutationError> {
        let outcome = self.with_where_move_changes(|tx| {
            let check = || -> Result<AgentMove, AgentMutationError> {
                if row.side != MoveSide::Receiver
                    || !matches!(row.step, MoveStep::PickedUp | MoveStep::Aborted)
                {
                    return Err(crate::session_refusal(
                        "invalid_request",
                        "invalid receiver checkpoint",
                        None,
                    ));
                }
                if let Some(existing) = tx
                    .query_row(
                        &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE cut_id=?1"),
                        [&row.cut_id],
                        AgentMove::from_row,
                    )
                    .optional()?
                {
                    if row.kind == Some(MoveKind::Restore)
                        && (row.request_key.is_none()
                            || row.request_key != existing.request_key
                            || !existing.replays(row.kind, row.request_body.as_ref()))
                    {
                        return Err(crate::session_refusal(
                            "request_key_reused",
                            "restore cut belongs to a different move request",
                            None,
                        ));
                    }
                    return Ok(existing);
                }
                if row.kind == Some(MoveKind::Restore) {
                    if row.step != MoveStep::PickedUp
                        || row.request_key.is_none()
                        || row.request_body.is_none()
                    {
                        return Err(crate::session_refusal(
                            "invalid_request",
                            "invalid restore checkpoint",
                            None,
                        ));
                    }
                    let existing = tx
                        .query_row(
                            &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE request_key=?1"),
                            [&row.request_key],
                            AgentMove::from_row,
                        )
                        .optional()?;
                    if let Some(existing) = existing {
                        return if existing.replays(row.kind, row.request_body.as_ref()) {
                            Ok(existing)
                        } else {
                            Err(crate::session_refusal(
                                "request_key_reused",
                                "request key belongs to a different move request",
                                None,
                            ))
                        };
                    }
                    if crate::hub_move::hold_active(tx, hold_clock_ms)? {
                        return Err(crate::session_refusal("hub_moving", "hub is moving", None));
                    }
                }
                {
                    let open = open_moves(tx)?;
                    if let Some(existing) = open.iter().find(|m| m.agent_id == row.agent_id) {
                        return Err(crate::session_refusal(
                            "move_in_progress",
                            open_cut_message(existing),
                            Some(move_detail(existing)),
                        ));
                    }
                    if open.len() >= 4 {
                        return Err(crate::session_refusal(
                            "move_cap",
                            "four moves are already open",
                            None,
                        ));
                    }
                }
                row.write(tx, true)?;
                Ok(row.clone())
            };
            Ok(check())
        });
        outcome.map_err(|e| crate::session_refusal("storage_error", e.to_string(), None))?
    }

    /// Insert a checkpoint, refusing duplicate cuts or request keys and a second
    /// non-terminal move for the same agent, on either side.
    pub fn insert_agent_move(&self, row: &AgentMove) -> Result<(), RegistryError> {
        self.with_where_move_changes(|conn| {
            row.write(conn, true)?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    /// Replace an existing checkpoint; a missing cut returns false, never inserts.
    pub fn update_agent_move(&self, row: &AgentMove) -> Result<bool, RegistryError> {
        self.with_where_move_changes(|conn| Ok(row.write(conn, false)? != 0))
            .map_err(RegistryError::Store)
    }

    /// Checkpoint against operator edits in the same fenced transaction. An
    /// accepted abort wins the race with entry into the irreversible boundary.
    /// Background accept diagnostics belong to their own task and are preserved.
    pub fn checkpoint_agent_move(
        &self,
        row: &AgentMove,
        clear_abort: bool,
    ) -> Result<AgentMove, RegistryError> {
        let mut keys = Vec::new();
        let mut resync = false;
        let saved = self.with_where_move_changes(|tx| {
            let current = load_move(tx, &row.cut_id)?;
            let starts_activation =
                row.step == MoveStep::Activating && current.step == MoveStep::Claimed;
            let starts_residence_swap = current.kind.is_some()
                && current.claim_take_body.is_none()
                && row.claim_take_body.is_some();
            if current.abort_requested.is_some() && (starts_activation || starts_residence_swap) {
                return Ok(Ok(current));
            }
            if starts_residence_swap && current.kind == Some(MoveKind::Restore) {
                // Read in the checkpoint transaction so a retirement applied
                // from another computer cannot land between the check and intent.
                let gone = crate::agent::load_row(tx, &current.agent_id)?.and_then(|a| a.gone());
                if let Some(detail) = gone {
                    return Ok(Err(RegistryError::Domain {
                        code: "gone".into(),
                        message: "Fonso is gone".into(),
                        detail: Some(detail),
                    }));
                }
            }
            let mut next = row.clone();
            if clear_abort {
                next.abort_requested = None;
            } else if current.abort_requested.is_some() {
                next.abort_requested = current.abort_requested;
            }
            next.cut_accept = current.cut_accept;
            // Release runs independently after the move boundary. A stale move
            // checkpoint must not erase its retry deadline or completed outcome.
            if let Some(release) = current.plan.get("_cut_release") {
                next.plan["_cut_release"] = release.clone();
            } else if next.kind.is_none()
                && next.side == MoveSide::Source
                && next.step == MoveStep::Aborted
                && next.seal_sent
                && next.plan["_source"]["seal_refused"].is_null()
            {
                next.plan["_cut_release"] =
                    serde_json::json!({"state":"pending","attempts":0,"retry_at_ms":0});
            }
            if !next.needs_protection_ticket() {
                next.protection_ticket = None;
            }
            next.write(tx, false)?;
            // The Fonso has left this computer with its live head sessions once
            // a move's source releases, or records that the receiver took the
            // Fonso over, or an archive's source finishes. End them here, with
            // the checkpoint, so a restart cannot leave them listed as open on
            // a computer that no longer serves them.
            let left = next.side == MoveSide::Source
                && !current.step.is_terminal()
                && match next.kind {
                    None => matches!(next.step, MoveStep::Released | MoveStep::TakenOver),
                    Some(MoveKind::Archive) => next.step == MoveStep::Done,
                    Some(MoveKind::Restore) => false,
                };
            if left {
                resync = crate::session_carry::end_moved_away_bindings(
                    tx,
                    &next.agent_id,
                    &next.plan,
                    next.updated_at_ms,
                    &mut keys,
                )?;
                // The Fonso's data references left with it. Kept here, they
                // would join a later move of the Fonso away from this computer
                // after it comes back with another set.
                crate::agent_data_refs::replace_data_refs(tx, &next.agent_id, &[])?;
            }
            Ok(Ok(next))
        });
        let saved = saved.map_err(RegistryError::Store)??;
        self.notify_session_batch(keys, resync.then(|| saved.agent_id.clone()));
        Ok(saved)
    }

    /// Decide an operator abort without a read/write gap. Refusal leaves every
    /// column untouched, including timestamps, so recovery cannot turn it into cleanup.
    pub fn request_agent_move_abort(
        &self,
        cut_id: &str,
        now_ms: i64,
    ) -> Result<AgentMove, AgentMutationError> {
        self.with_where_move_changes(|tx| {
            let mut row = load_move(tx, cut_id)?;
            if row.step == MoveStep::Aborted {
                return Ok(Ok(row));
            }
            if !row.before_boundary() {
                return Ok(Err(crate::session_refusal(
                    "invalid_state",
                    "move has crossed the abort boundary",
                    Some(move_detail(&row)),
                )));
            }
            if row.abort_stuck() {
                let request = row
                    .abort_requested
                    .as_mut()
                    .and_then(Value::as_object_mut)
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                request.insert("retry_pending".into(), Value::Bool(true));
            } else if row.abort_requested.is_some() {
                return Ok(Ok(row));
            } else {
                row.abort_requested = Some(serde_json::json!({"reason":"operator","detail":null}));
            }
            row.updated_at_ms = now_ms;
            row.write(tx, false)?;
            Ok(Ok(row))
        })
        .map_err(|e| crate::session_refusal("storage_error", e.to_string(), None))?
    }

    /// Record cancellation in a write transaction so it cannot race with
    /// recording the start of the swap. If a competing residence write won,
    /// the driver can be cleaning up the cut's staged data while its swap
    /// intent remains.
    pub fn request_archive_cancel(
        &self,
        cut_id: &str,
        kind: MoveKind,
        now_ms: i64,
    ) -> Result<AgentMove, AgentMutationError> {
        self.with_where_move_changes(|tx| {
            let Some(mut row) = load_move(tx, cut_id)
                .optional()?
                .filter(|row| row.kind == Some(kind))
            else {
                return Ok(Err(crate::session_refusal(
                    "unknown_cut",
                    "no local cut of this kind has that cut_id",
                    None,
                )));
            };
            match row.needs_archive_cancel() {
                Ok(true) => {}
                Ok(false) => return Ok(Ok(row)),
                Err(error) => return Ok(Err(error)),
            }
            row.abort_requested = Some(serde_json::json!({"reason":"operator","detail":null}));
            row.updated_at_ms = now_ms;
            row.write(tx, false)?;
            Ok(Ok(row))
        })
        .map_err(|e| crate::session_refusal("storage_error", e.to_string(), None))?
    }

    /// Record activation and ref ownership together. Existing bindings for this
    /// agent retain their host metadata; new ones have no local host session yet.
    pub fn activate_agent_move(
        &self,
        row: &AgentMove,
        refs: &[MoveRef],
    ) -> Result<AgentMove, AgentMutationError> {
        self.activate_agent_move_carrying(row, refs, &[])
            .map(|(row, _)| row)
    }

    /// [`Self::activate_agent_move`], installing the bindings the source
    /// carried in place of the placeholders it would otherwise write, in the
    /// same transaction as the activation checkpoint.
    pub fn activate_agent_move_carrying(
        &self,
        row: &AgentMove,
        refs: &[MoveRef],
        carried: &[crate::session_carry::CarriedBinding],
    ) -> Result<(AgentMove, crate::session_carry::CarriedInstall), AgentMutationError> {
        self.activate_agent_move_with_waiting(row, refs, carried, &[])
    }

    /// Record any unavailable modules' carried streams in the same commit as
    /// the received move, so a failed activation leaves no waiting rows behind.
    pub fn activate_agent_move_with_waiting(
        &self,
        row: &AgentMove,
        refs: &[MoveRef],
        carried: &[crate::session_carry::CarriedBinding],
        waiting: &[crate::agent_waiting::WaitingModule],
    ) -> Result<(AgentMove, crate::session_carry::CarriedInstall), AgentMutationError> {
        self.activate_agent_move_with_data_refs(row, refs, carried, &[], waiting)
    }

    /// [`Self::activate_agent_move_with_waiting`], also replacing the Fonso's
    /// data references here with `data_refs`. `refs` is everything the move
    /// planned, data references included: those are never bound as sessions,
    /// not even as placeholders.
    pub fn activate_agent_move_with_data_refs(
        &self,
        row: &AgentMove,
        refs: &[MoveRef],
        carried: &[crate::session_carry::CarriedBinding],
        data_refs: &[MoveRef],
        waiting: &[crate::agent_waiting::WaitingModule],
    ) -> Result<(AgentMove, crate::session_carry::CarriedInstall), AgentMutationError> {
        crate::session_carry::check_carried_data_refs(refs, carried, data_refs)
            .map_err(|error| crate::session_refusal("invalid_state", error, None))?;
        let session_refs: Vec<MoveRef> = refs
            .iter()
            .filter(|r| !data_refs.contains(r))
            .cloned()
            .collect();
        let mut keys = Vec::new();
        let result = self
            .with_where_move_changes(|tx| {
                let current = load_move(tx, &row.cut_id)?;
                let Some(activated_at_ms) = row.activated_at_ms.filter(|_| {
                    current.side == MoveSide::Receiver
                        && current.step == MoveStep::Activating
                        && row.step == MoveStep::Activated
                }) else {
                    return Ok(Err(crate::session_refusal(
                        "invalid_state",
                        "invalid activation checkpoint",
                        Some(move_detail(&current)),
                    )));
                };
                // Check all owners before inserting anything: a refusal must not
                // leave a partial set of moved-in bindings.
                for r in &session_refs {
                    let owner: Option<String> = tx
                        .query_row(
                            "SELECT agent_id FROM session_binding WHERE ref_kind=?1 AND ref=?2",
                            params![r.ref_kind, r.reference],
                            |r| r.get(0),
                        )
                        .optional()?;
                    if owner.is_some_and(|id| id != row.agent_id) {
                        return Ok(Err(crate::session_refusal(
                            "ref_bound_elsewhere",
                            "incoming reference has another owner",
                            Some(serde_json::json!({"ref_kind":r.ref_kind,"ref":r.reference})),
                        )));
                    }
                }
                let (installed, resync) = crate::session_carry::install_moved_bindings(
                    tx,
                    &row.agent_id,
                    row.activated_at_ms,
                    &session_refs,
                    carried,
                    &mut keys,
                )?;
                crate::agent_data_refs::replace_data_refs(tx, &row.agent_id, data_refs)?;
                let mut next = row.clone();
                next.abort_requested = current.abort_requested;
                next.cut_accept =
                    Some(serde_json::json!({"state":"pending","attempts":0,"retry_at_ms":0}));
                next.plan["_cut_release"] =
                    serde_json::json!({"state":"pending","attempts":0,"retry_at_ms":0});
                next.write(tx, false)?;
                crate::agent_waiting::insert_waiting_modules(
                    tx,
                    &row.agent_id,
                    &row.cut_id,
                    activated_at_ms,
                    waiting,
                )?;
                Ok(Ok((next, installed, resync)))
            })
            .map_err(|e| crate::session_refusal("storage_error", e.to_string(), None))?;
        result.map(|(next, installed, resync)| {
            self.notify_session_batch(keys, resync.then(|| next.agent_id.clone()));
            if !waiting.is_empty() {
                self.notify_waiting_change();
            }
            (next, installed)
        })
    }

    pub fn set_move_cut_accept(
        &self,
        cut_id: &str,
        accept: &Value,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        self.with_where_move_changes(|tx| {
            tx.execute(
                "UPDATE agent_move SET cut_accept=?2, updated_at_ms=?3 WHERE cut_id=?1",
                params![cut_id, accept.to_string(), now_ms],
            )?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    /// Update only the machine-local release checkpoint, leaving the move and
    /// its identity journal untouched even while another task advances the move.
    pub fn set_move_cut_release(&self, cut_id: &str, release: &Value) -> Result<(), RegistryError> {
        self.with_where_move_changes(|tx| {
            let mut row = load_move(tx, cut_id)?;
            row.plan["_cut_release"] = release.clone();
            row.write(tx, false)?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    /// Pending accepts survive terminal move steps and are not limited to the
    /// recent-history window used by operator-facing move lists.
    pub fn list_pending_cut_accepts(&self) -> Result<Vec<AgentMove>, RegistryError> {
        Ok(self
            .list_agent_moves()?
            .into_iter()
            .filter(|r| {
                r.side == MoveSide::Receiver
                    && r.cut_accept
                        .as_ref()
                        .is_some_and(|a| a["state"] == "pending")
            })
            .collect())
    }

    /// Read the committed move checkpoint without waiting for the writer
    /// connection. Archive and restore rows are not moves and read as absent.
    pub fn agent_move_snapshot(&self, cut_id: &str) -> Result<Option<AgentMove>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE cut_id=?1 AND {MOVES_ONLY}"),
                [cut_id],
                AgentMove::from_row,
            )
            .optional()
        })
    }

    /// Read the committed checkpoint of any kind without waiting for the writer
    /// connection. Callers that serve only moves use [`Self::agent_move_snapshot`].
    pub fn agent_move(&self, cut_id: &str) -> Result<Option<AgentMove>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE cut_id=?1"),
                [cut_id],
                AgentMove::from_row,
            )
            .optional()
        })
    }

    /// The archive checkpoint that wrote `archive_id`, from the read
    /// connection. Only `kind = 'archive'` rows count: a restore row names
    /// the archive it read, not one this computer wrote, so it holds no
    /// record of what went into the file.
    pub fn archive_checkpoint(&self, archive_id: &str) -> Result<Option<AgentMove>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {MOVE_COLUMNS} FROM agent_move WHERE kind='archive' AND archive_id=?1"
                ),
                [archive_id],
                AgentMove::from_row,
            )
            .optional()
        })
    }

    /// The display name of each fleet computer named by box id, in order,
    /// with the same lookup `agent.where` uses for its holder name; `None`
    /// for a computer with no recorded name.
    pub fn member_names(&self, boxes: &[String]) -> Result<Vec<Option<String>>, RegistryError> {
        self.read(|conn| {
            boxes
                .iter()
                .map(|box_id| crate::claim_cache::holder_name(conn, Some(box_id)))
                .collect()
        })
    }

    /// Consume only this move's explicit operator request to retry a stuck abort.
    /// Persisting the flag lets a stopped move driver honor it when it starts again.
    pub fn consume_move_abort_retry(&self, cut_id: &str) -> Result<bool, RegistryError> {
        self.with_where_move_changes(|tx| {
            let mut row = load_move(tx, cut_id)?;
            if let Some(request) = row
                .abort_requested
                .as_mut()
                .and_then(Value::as_object_mut)
                .filter(|v| v.get("retry_pending") == Some(&Value::Bool(true)))
            {
                request.remove("retry_pending");
                row.write(tx, false)?;
                Ok(true)
            } else {
                Ok(false)
            }
        })
        .map_err(RegistryError::Store)
    }

    pub fn move_status_view(&self, cut_id: &str) -> Result<Option<Value>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE cut_id=?1 AND {MOVES_ONLY}"),
                [cut_id],
                AgentMove::from_row,
            )
            .optional()?
            .map(|row| public_move(conn, &row))
            .transpose()
        })
    }

    pub fn moves_view(&self) -> Result<Vec<Value>, RegistryError> {
        self.read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {MOVE_COLUMNS} FROM agent_move
                WHERE step NOT IN ('released','aborted','done','taken_over') AND {MOVES_ONLY}
                ORDER BY created_at_ms, cut_id"
            ))?;
            let mut rows = stmt
                .query_map([], AgentMove::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            let mut stmt = conn.prepare(&format!(
                "SELECT {MOVE_COLUMNS} FROM agent_move
                WHERE step IN ('released','aborted','done','taken_over') AND {MOVES_ONLY}
                ORDER BY updated_at_ms DESC, cut_id DESC LIMIT 32"
            ))?;
            rows.extend(
                stmt.query_map([], AgentMove::from_row)?
                    .collect::<Result<Vec<_>, _>>()?,
            );
            rows.iter().map(|row| public_move(conn, row)).collect()
        })
    }

    /// Look up agent_move.request_key independently of registry_journal.request_key;
    /// the same key may identify one move and one unrelated journal operation.
    /// The key is unique across every kind, so this finds archive and restore
    /// rows too; a replay checks [`AgentMove::replays`] before reusing a row.
    pub fn agent_move_by_request_key(
        &self,
        request_key: &str,
    ) -> Result<Option<AgentMove>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE request_key=?1"),
                [request_key],
                AgentMove::from_row,
            )
            .optional()
        })
    }

    /// Every move checkpoint, without archive and restore rows.
    pub fn list_agent_moves(&self) -> Result<Vec<AgentMove>, RegistryError> {
        self.read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {MOVE_COLUMNS} FROM agent_move WHERE {MOVES_ONLY} ORDER BY created_at_ms, cut_id"
            ))?;
            let rows = stmt
                .query_map([], AgentMove::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    /// Open archive and restore cuts, followed by the last 32 finished cuts.
    pub fn list_archive_cuts(&self) -> Result<Vec<AgentMove>, RegistryError> {
        self.read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {MOVE_COLUMNS} FROM agent_move
                 WHERE kind IS NOT NULL AND step NOT IN ('released','aborted','done','taken_over')
                 ORDER BY created_at_ms, cut_id"
            ))?;
            let mut rows = stmt
                .query_map([], AgentMove::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            let mut stmt = conn.prepare(&format!(
                "SELECT {MOVE_COLUMNS} FROM agent_move
                 WHERE kind IS NOT NULL AND step IN ('released','aborted','done','taken_over')
                 ORDER BY updated_at_ms DESC, cut_id DESC LIMIT 32"
            ))?;
            rows.extend(
                stmt.query_map([], AgentMove::from_row)?
                    .collect::<Result<Vec<_>, _>>()?,
            );
            Ok(rows)
        })
    }

    /// Every open checkpoint of any kind: a move, archive or restore each takes
    /// the agent's one open slot and counts toward the cap.
    pub fn list_open_agent_moves(&self) -> Result<Vec<AgentMove>, RegistryError> {
        self.read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {MOVE_COLUMNS} FROM agent_move
                 WHERE step NOT IN ('released','aborted','done','taken_over')
                 ORDER BY created_at_ms, cut_id"
            ))?;
            let rows = stmt
                .query_map([], AgentMove::from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn move_setting(&self) -> Result<MoveSetting, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT lid_close_moves FROM move_setting WHERE id=1",
                [],
                |row| {
                    Ok(MoveSetting {
                        lid_close_moves: row.get(0)?,
                    })
                },
            )
        })
    }

    pub fn set_move_setting(&self, setting: MoveSetting) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|conn| {
                conn.execute(
                    "UPDATE move_setting SET lid_close_moves=?1 WHERE id=1",
                    [setting.lid_close_moves],
                )?;
                Ok(())
            })
            .map_err(RegistryError::Store)
    }
}

fn bound_refs(conn: &rusqlite::Connection, agent_id: &str) -> rusqlite::Result<Vec<MoveRef>> {
    let mut stmt = conn.prepare(
        "SELECT ref_kind,ref FROM session_binding WHERE agent_id=?1 AND ended_at_ms IS NULL AND role='head' ORDER BY ref_kind,ref",
    )?;
    let rows = stmt
        .query_map([agent_id], |r| {
            Ok(MoveRef {
                ref_kind: r.get(0)?,
                reference: r.get(1)?,
            })
        })?
        .collect();
    rows
}

// A write that changes a checkpoint loads it from that same transaction,
// not from a reader snapshot that could race the update.
pub(crate) fn load_move(conn: &rusqlite::Connection, cut_id: &str) -> rusqlite::Result<AgentMove> {
    conn.query_row(
        &format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE cut_id=?1"),
        [cut_id],
        AgentMove::from_row,
    )
}

// Move admission and session registration check the open slots in the same
// write transaction as their insert, so neither can race the other.
pub(crate) fn open_moves(conn: &rusqlite::Connection) -> rusqlite::Result<Vec<AgentMove>> {
    let mut stmt = conn.prepare(&format!("SELECT {MOVE_COLUMNS} FROM agent_move WHERE step NOT IN ('released','aborted','done','taken_over') ORDER BY cut_id"))?;
    let rows = stmt.query_map([], AgentMove::from_row)?.collect();
    rows
}

pub(crate) fn open_cut_message(row: &AgentMove) -> &'static str {
    match row.kind {
        Some(MoveKind::Archive) => "Fonso has an open archive",
        Some(MoveKind::Restore) => "Fonso has an open restore",
        None => "Fonso has an open move",
    }
}

pub(crate) fn move_detail(row: &AgentMove) -> Value {
    let mut detail = serde_json::json!({"cut_id": row.cut_id, "side": row.side, "step": row.step});
    if let Some(kind) = row.kind {
        detail["kind"] = serde_json::json!(kind);
    }
    detail
}

/// Refuse session registration that could write past an open move's cut. Check
/// in the registration transaction, including incoming receiver-plan references
/// that have not yet been bound to their destination agent.
pub(crate) fn check_moving_registration(
    conn: &rusqlite::Connection,
    request: &crate::SessionRegistration<'_>,
) -> Result<(), AgentMutationError> {
    for row in open_moves(conn)? {
        let blocks_agent = row.agent_id == request.agent_id
            && (row.side == MoveSide::Source
                || matches!(
                    row.step,
                    MoveStep::PickedUp
                        | MoveStep::Imported
                        | MoveStep::Staged
                        | MoveStep::Claimed
                        | MoveStep::Activating
                ));
        // A receiver installs its incoming bindings only at the end of
        // Activating, so its refs stay fenced through Claimed and Activating.
        // Both are named here because a restore row at Claimed is already past
        // its boundary yet has not installed its bindings.
        let reserves_ref = row.side == MoveSide::Receiver
            && (row.before_boundary()
                || matches!(row.step, MoveStep::Claimed | MoveStep::Activating))
            && row.agent_id != request.agent_id
            && row
                .plan
                .get("participants")
                .and_then(Value::as_array)
                .is_some_and(|participants| {
                    participants.iter().any(|p| {
                        p.get("refs").and_then(Value::as_array).is_some_and(|refs| {
                            refs.iter().any(|r| {
                                r.get("ref_kind").and_then(Value::as_str) == Some(request.ref_kind)
                                    && r.get("ref").and_then(Value::as_str)
                                        == Some(request.session_ref)
                            })
                        })
                    })
                });
        if blocks_agent || reserves_ref {
            return Err(crate::session_refusal(
                "agent_moving",
                "a move fences this session registration",
                Some(move_detail(&row)),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    mod carried_waiting;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct Fixture {
        store: RegistryStore,
        descriptor: StorageDescriptor,
        _cleanup: crate::scratch_cleanup::ScratchCleanup,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_migrations(&crate::MIGRATIONS)
        }

        fn with_migrations(migrations: &[cortexkit_store::Migration]) -> Self {
            let root = std::env::temp_dir().join(format!(
                "agent-move-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let descriptor = StorageDescriptor {
                module_id: "entorhinal-test".into(),
                storage_namespace: "moves".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: root.join("store.db").to_string_lossy().into_owned(),
                },
            };
            let store = RegistryStore::open_with_migrations(&descriptor, migrations).unwrap();
            Self {
                store,
                descriptor,
                _cleanup: crate::scratch_cleanup::ScratchCleanup(root),
            }
        }
    }

    fn checkpoint(cut_id: &str, side: MoveSide) -> AgentMove {
        AgentMove {
            cut_id: cut_id.into(),
            agent_id: "agent-1".into(),
            side,
            peer: "peer-author".into(),
            step: match side {
                MoveSide::Source => MoveStep::Preparing,
                MoveSide::Receiver => MoveStep::PickedUp,
            },
            plan: json!({"participants": [{"module_id": "a", "refs": [{"ref_kind": "session", "ref": "r"}]}]}),
            request_body: Some(json!({"agent_id": "agent-1", "to": "Display name as submitted"})),
            record_version: 3,
            claim_version: Some(4),
            claim_take_body: Some(
                json!({"holder": "self", "epoch": 2, "cut_id": cut_id, "reason": null}),
            ),
            claim_take_version: Some(4),
            claim_landed_version: Some(5),
            seal_sent: true,
            abort_requested: Some(json!({"reason": "operator", "detail": {"note": "full detail"}})),
            hold: Some(json!({"code": "external_not_present", "ref": "r", "note": "外部"})),
            cut_accept: Some(json!({"state": "refused", "code": "unavailable"})),
            reason: Some("operator".into()),
            detail: Some(json!({"nested": [null, true, 17, "verbatim"]})),
            request_key: Some(format!("key-{cut_id}")),
            attempts: 7,
            activated_at_ms: Some(99),
            created_at_ms: 1,
            updated_at_ms: 2,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        }
    }

    #[test]
    fn abort_boundary_refuses_without_writes_for_both_sides() {
        for (side, steps) in [
            (
                MoveSide::Source,
                vec![MoveStep::Releasing, MoveStep::Released],
            ),
            (
                MoveSide::Receiver,
                vec![
                    MoveStep::Activating,
                    MoveStep::Activated,
                    MoveStep::Done,
                    MoveStep::TakenOver,
                ],
            ),
        ] {
            for step in steps {
                let f = Fixture::new();
                let mut row = checkpoint("cut", side);
                row.step = step;
                row.abort_requested = None;
                f.store.insert_agent_move(&row).unwrap();
                let error = f.store.request_agent_move_abort("cut", 300).unwrap_err();
                assert_eq!(error.code, "invalid_state");
                assert_eq!(error.detail.unwrap()["step"], json!(step));
                assert_eq!(f.store.agent_move("cut").unwrap().unwrap(), row);
            }
        }
    }

    fn view_row() -> AgentMove {
        let mut row = checkpoint("cut", MoveSide::Receiver);
        row.agent_id = "agent_00000001".into();
        row.abort_requested = None;
        row.cut_accept = None;
        row.reason = None;
        row.detail = None;
        row
    }

    fn view_agent(f: &Fixture) {
        f.store.db.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_00000001','Ada','test','assistant',1,1)", [])?;
            tx.execute("INSERT INTO member_name(author,display_name) VALUES('peer-author','Studio')", [])?;
            // Moves happen only with sharing on, where an unread claim is unknown.
            tx.execute("UPDATE identity_log_state SET state='enabled' WHERE id=1", [])?;
            Ok(())
        }).unwrap();
    }

    /// This computer's box id in claim views read with `here()`.
    const HERE: &str = "01010101010101010101010101010101";

    /// A claim context for this computer that reads every cached claim fresh.
    fn here() -> crate::claim_cache::HubClaimContext<'static> {
        crate::claim_cache::HubClaimContext {
            local_box: HERE,
            fresh: &|_, _| true,
            holder_current: &|_, _, _| true,
            seed_expected: &|_| false,
        }
    }

    /// Cache the Fonso's residence claim as held by `holder`.
    fn hold(f: &Fixture, agent: &str, holder: &str, revision: u64) {
        let body = json!({"holder":holder,"holder_ep":1,"gen":revision,"cut_id":"cut"});
        f.store
            .record_hub_kv(
                &format!("residence.{agent}"),
                revision,
                Some((b"value", Some(&body))),
                9,
            )
            .unwrap();
    }

    #[test]
    fn move_session_regression_where_searches_only_this_agents_moves_in_order() {
        let f = Fixture::with_migrations(&crate::MIGRATIONS[..26]);
        // Raw SQL: the typed writer names columns a later migration adds.
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms) VALUES('cut','agent_00000001','receiver','peer-author','picked_up','{}',3,1,7,1,2)", [])?;
                Ok(())
            })
            .unwrap();
        drop(f.store);
        let store = RegistryStore::open(&f.descriptor).unwrap();
        let plan = store
            .read(|conn| {
                let mut stmt =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {}", where_moves_sql()))?;
                let rows = stmt.query_map(["agent_00000001"], |row| row.get::<_, String>(3))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?.join("\n"))
            })
            .unwrap();
        assert!(
            plan.contains("SEARCH agent_move USING INDEX agent_move_agent_history"),
            "agent.where reads one agent's moves: {plan}"
        );
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }

    #[test]
    fn move_session_regression_move_reads_do_not_wait_for_the_writer() {
        let f = Fixture::new();
        view_agent(&f);
        let row = view_row();
        f.store.insert_agent_move(&row).unwrap();
        let StorageBackend::Sqlite { path } = &f.descriptor.backend else {
            unreachable!()
        };
        let writer = rusqlite::Connection::open(path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE; UPDATE agent_move SET updated_at_ms=77; UPDATE move_setting SET lid_close_moves=1;").unwrap();

        let read = f
            .store
            .agent_move("cut")
            .expect("reading an existing move must not need the writer");
        assert_eq!(read.as_ref(), Some(&row));
        assert_eq!(
            f.store.move_status_view("cut").unwrap().unwrap()["cut_id"],
            "cut"
        );
        assert_eq!(f.store.moves_view().unwrap().len(), 1);
        assert_eq!(
            f.store.agent_move_by_request_key("key-cut").unwrap(),
            Some(row.clone())
        );
        assert_eq!(
            f.store.list_agent_moves().unwrap(),
            std::slice::from_ref(&row)
        );
        assert_eq!(f.store.list_open_agent_moves().unwrap(), [row]);
        assert!(!f.store.move_setting().unwrap().lid_close_moves);
        writer.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn agent_waiting_rows_commit_with_activation_and_read_under_a_writer() {
        use crate::agent_waiting::{CarriedStream, WaitingModule, WaitingSince};

        let f = Fixture::new();
        view_agent(&f);
        let mut row = view_row();
        row.step = MoveStep::Activating;
        f.store.insert_agent_move(&row).unwrap();
        let before = f.store.generation().unwrap();
        row.step = MoveStep::Activated;
        let module = |name: &str| WaitingModule {
            module: name.into(),
            streams: vec![CarriedStream {
                session_ref: "verbatim-stream-name".into(),
                floor: 12,
                end: 42,
                digest: "b".repeat(64),
            }],
            refs: vec![],
        };

        // A duplicate or a row for Entorhinal must roll back the whole activation.
        for invalid in ["browser", "entorhinal"] {
            assert!(f
                .store
                .activate_agent_move_with_waiting(
                    &row,
                    &[],
                    &[],
                    &[module("browser"), module(invalid)]
                )
                .is_err());
            assert_eq!(f.store.agent_waiting_revision().unwrap(), 0);
            assert_eq!(
                f.store.agent_waiting_for(&row.agent_id, "browser").unwrap(),
                None
            );
            assert_eq!(
                f.store.agent_move("cut").unwrap().unwrap().step,
                MoveStep::Activating
            );
        }

        f.store
            .activate_agent_move_with_waiting(&row, &[], &[], &[module("browser")])
            .unwrap();
        assert_eq!(
            f.store.agent_move("cut").unwrap().unwrap().step,
            MoveStep::Activated
        );
        assert_eq!(f.store.agent_waiting_revision().unwrap(), 1);
        assert_eq!(f.store.generation().unwrap(), before);
        let descriptors: String = f
            .store
            .read(|conn| conn.query_row("SELECT streams_json FROM agent_waiting", [], |r| r.get(0)))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&descriptors).unwrap(),
            json!([{
                "sessionRef":"verbatim-stream-name","floor":12,"end":42,"digest":"b".repeat(64)
            }])
        );

        let StorageBackend::Sqlite { path } = &f.descriptor.backend else {
            unreachable!()
        };
        let writer = rusqlite::Connection::open(path).unwrap();
        writer
            .execute_batch("BEGIN IMMEDIATE; DELETE FROM agent_waiting;")
            .unwrap();
        assert_eq!(
            f.store.agent_waiting_for(&row.agent_id, "browser").unwrap(),
            Some(WaitingSince {
                since_ms: 99,
                cut_id: "cut".into()
            })
        );
        assert_eq!(f.store.agent_waiting_revision().unwrap(), 1);
        writer.execute_batch("ROLLBACK").unwrap();

        assert!(!f
            .store
            .remove_agent_waiting(&row.agent_id, "browser", "other-cut")
            .unwrap());
        assert_eq!(f.store.agent_waiting_revision().unwrap(), 1);
        assert!(f
            .store
            .remove_agent_waiting(&row.agent_id, "browser", "cut")
            .unwrap());
        assert_eq!(
            f.store.agent_waiting_for(&row.agent_id, "browser").unwrap(),
            None
        );
        assert_eq!(f.store.agent_waiting_revision().unwrap(), 2);
        assert_eq!(f.store.generation().unwrap(), before);
    }

    #[test]
    fn late_import_holds_the_move_slot_and_settles_waiting_data() {
        use crate::agent_waiting::{CarriedStream, WaitingModule, WaitingReason, WaitingRefusal};

        let f = Fixture::new();
        view_agent(&f);
        let mut received = view_row();
        received.step = MoveStep::Activating;
        f.store.insert_agent_move(&received).unwrap();
        received.step = MoveStep::Activated;
        let stream = |name: &str| CarriedStream {
            session_ref: name.into(),
            floor: 0,
            end: 4,
            digest: "c".repeat(64),
        };
        f.store
            .activate_agent_move_with_waiting(
                &received,
                &[],
                &[],
                &[WaitingModule {
                    module: "browser".into(),
                    streams: vec![stream("s1"), stream("s2")],
                    refs: vec![MoveRef {
                        ref_kind: "agent".into(),
                        reference: "agent_00000001".into(),
                    }],
                }],
            )
            .unwrap();
        let rows = f.store.list_agent_waiting().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].refs[0].reference, "agent_00000001");
        assert!(!rows[0].importing && !rows[0].retired);

        // The receiving move still holds the slot until it is done.
        use crate::agent_waiting::LateClaim;
        hold(&f, "agent_00000001", HERE, 1);
        let claim = || {
            f.store
                .claim_late_import("agent_00000001", "browser", "cut", &here())
                .unwrap()
        };
        assert_eq!(claim(), LateClaim::Busy);
        received.step = MoveStep::Done;
        assert!(f.store.update_agent_move(&received).unwrap());
        assert_eq!(
            f.store
                .claim_late_import("agent_00000001", "browser", "older-cut", &here())
                .unwrap(),
            LateClaim::Stale
        );
        // Data here must not become active while another computer holds the
        // Fonso.
        hold(&f, "agent_00000001", "02020202020202020202020202020202", 2);
        assert_eq!(claim(), LateClaim::HeldElsewhere);
        hold(&f, "agent_00000001", HERE, 3);
        assert_eq!(claim(), LateClaim::Claimed);
        assert!(f.store.agent_waiting_rows("agent_00000001").unwrap()[0].importing);

        let mut next = checkpoint("next", MoveSide::Source);
        next.agent_id = "agent_00000001".into();
        next.abort_requested = None;
        next.plan["carried"] = json!({"browser":{"cut_id":"cut"}});
        let refused = f.store.admit_agent_move(&next, &[]).unwrap_err();
        assert_eq!(refused.code, "move_in_progress");
        assert_eq!(refused.detail.unwrap()["late_import"], "browser");

        // A refusal frees the slot and records why, once.
        let revision = f.store.agent_waiting_revision().unwrap();
        let failed = WaitingReason::ImportFailed {
            detail: WaitingRefusal {
                code: "carried_stream_invalid".into(),
                message: None,
            },
        };
        let finish = |outcome| {
            f.store
                .finish_late_import("agent_00000001", "browser", "cut", outcome)
                .unwrap()
        };
        assert!(finish(Some(failed.clone())));
        assert!(!finish(Some(failed.clone())));
        assert_eq!(f.store.agent_waiting_revision().unwrap(), revision + 1);
        assert_eq!(
            f.store.agent_waiting_rows("agent_00000001").unwrap()[0].reason,
            failed
        );

        // The move carries the row, and the open move keeps the late import out.
        let mut stale = next.clone();
        stale.plan.as_object_mut().unwrap().remove("carried");
        let refused = f.store.admit_agent_move(&stale, &[]).unwrap_err();
        assert_eq!(refused.code, "waiting_changed");
        assert_eq!(refused.detail.unwrap(), json!({"modules":["browser"]}));
        f.store.admit_agent_move(&next, &[]).unwrap();
        assert_eq!(claim(), LateClaim::Busy);

        // Retire discard forgets one stream at a time and then the row.
        assert!(!f
            .store
            .discarded_waiting_stream("agent_00000001", "browser", "cut", "s1")
            .unwrap());
        assert!(f
            .store
            .discarded_waiting_stream("agent_00000001", "browser", "cut", "s2")
            .unwrap());
        assert!(f.store.list_agent_waiting().unwrap().is_empty());
        assert_eq!(f.store.agent_waiting_revision().unwrap(), revision + 2);
    }

    #[test]
    fn every_waiting_row_change_wakes_the_where_watch() {
        use crate::agent_waiting::{CarriedStream, WaitingModule, WaitingReason};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let f = Fixture::new();
        view_agent(&f);
        let mut received = view_row();
        received.step = MoveStep::Activating;
        f.store.insert_agent_move(&received).unwrap();
        let wakes = Arc::new(AtomicUsize::new(0));
        let counter = wakes.clone();
        f.store.set_where_change_listener(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        let woke = || wakes.swap(0, Ordering::SeqCst) > 0;
        received.step = MoveStep::Activated;
        f.store
            .activate_agent_move_with_waiting(
                &received,
                &[],
                &[],
                &[WaitingModule {
                    module: "browser".into(),
                    streams: vec![CarriedStream {
                        session_ref: "s".into(),
                        floor: 0,
                        end: 1,
                        digest: "d".repeat(64),
                    }],
                    refs: vec![],
                }],
            )
            .unwrap();
        assert!(woke(), "row added");
        received.step = MoveStep::Done;
        f.store.update_agent_move(&received).unwrap();
        woke();
        let (agent, module) = ("agent_00000001", "browser");
        f.store
            .set_agent_waiting_reason(agent, module, "cut", WaitingReason::FormatUnreadable)
            .unwrap();
        assert!(woke(), "reason changed");
        f.store
            .finish_late_import(agent, module, "cut", Some(WaitingReason::NotInstalled))
            .unwrap();
        assert!(woke(), "reason changed by a late import");
        f.store
            .discarded_waiting_stream(agent, module, "cut", "s")
            .unwrap();
        assert!(woke(), "row removed");
    }

    #[test]
    fn agent_waiting_reason_migration_preserves_rows_and_marks_only_updates() {
        use crate::agent_waiting::{waiting_modules, WaitingReason, WaitingRefusal, WaitingSince};

        let f = Fixture::with_migrations(&crate::MIGRATIONS[..64]);
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO agent_waiting VALUES('agent','browser','cut',42,'[]')",
                    [],
                )
            })
            .unwrap();
        drop(f.store);
        let store = RegistryStore::open(&f.descriptor).unwrap();
        let before = store.generation().unwrap();
        let waiting = || {
            let rows = store.read(|conn| waiting_modules(conn, "agent")).unwrap();
            assert_eq!(rows.len(), 1);
            serde_json::to_value(&rows[0]).unwrap()
        };
        assert_eq!(store.agent_waiting_revision().unwrap(), 1);
        assert_eq!(
            waiting(),
            json!({"module":"browser","since_ms":42,"reason":"not_installed"})
        );

        let refusal = WaitingReason::ImportFailed {
            detail: WaitingRefusal {
                code: "digest_unindexed".into(),
                message: None,
            },
        };
        let update = |cut, reason| store.set_agent_waiting_reason("agent", "browser", cut, reason);
        assert!(!update("stale-cut", refusal.clone()).unwrap());
        assert_eq!(store.agent_waiting_revision().unwrap(), 1);
        assert!(update("cut", refusal.clone()).unwrap());
        assert_eq!(store.agent_waiting_revision().unwrap(), 2);
        assert!(!update("cut", refusal).unwrap());
        assert_eq!(store.agent_waiting_revision().unwrap(), 2);
        assert_eq!(
            waiting(),
            json!({"module":"browser","since_ms":42,"reason":"import_failed",
                   "detail":{"code":"digest_unindexed"}})
        );

        assert!(update("cut", WaitingReason::FormatUnreadable).unwrap());
        assert_eq!(store.agent_waiting_revision().unwrap(), 3);
        assert_eq!(
            waiting(),
            json!({"module":"browser","since_ms":42,"reason":"format_unreadable"})
        );
        assert_eq!(
            store.agent_waiting_for("agent", "browser").unwrap(),
            Some(WaitingSince {
                since_ms: 42,
                cut_id: "cut".into()
            })
        );
        assert_eq!(store.generation().unwrap(), before);
    }

    #[test]
    fn move_views_pin_where_hold_moves_and_cut_accept_failure_literals() {
        let f = Fixture::new();
        view_agent(&f);
        let row = view_row();
        f.store.insert_agent_move(&row).unwrap();
        assert_eq!(
            serde_json::to_string(&f.store.agent_where("agent_00000001").unwrap()).unwrap(),
            r#"{"known":false,"status":"unclaimed","holder":null,"holder_name":null,"epoch":0,"cut_id":null,"read_at_ms":null,"stale":true,"moving":{"cut_id":"cut","hold":{"code":"external_not_present","note":"外部","ref":"r"},"peer":"peer-author","peer_name":"Studio","side":"receiver","step":"picked_up"}}"#
        );
        assert_eq!(
            serde_json::to_string(&json!({"moves":f.store.moves_view().unwrap()})).unwrap(),
            r#"{"moves":[{"abort_requested":null,"activated_at_ms":99,"agent_id":"agent_00000001","attempts":7,"created_at_ms":1,"cut_accept":null,"cut_id":"cut","detail":null,"hold":{"code":"external_not_present","note":"外部","ref":"r"},"peer":"peer-author","peer_name":"Studio","reason":null,"record_version":3,"request_key":"key-cut","seal_sent":true,"side":"receiver","step":"picked_up","updated_at_ms":2}]}"#
        );
        let mut row = row;
        row.step = MoveStep::Done;
        row.hold = None;
        row.cut_accept = Some(json!({"state":"refused","code":"cut_not_published"}));
        f.store.update_agent_move(&row).unwrap();
        assert_eq!(
            serde_json::to_string(&f.store.move_status_view("cut").unwrap().unwrap()).unwrap(),
            r#"{"abort_requested":null,"activated_at_ms":99,"agent_id":"agent_00000001","attempts":7,"created_at_ms":1,"cut_accept":{"code":"cut_not_published","state":"refused"},"cut_id":"cut","detail":null,"hold":null,"peer":"peer-author","peer_name":"Studio","reason":null,"record_version":3,"request_key":"key-cut","seal_sent":true,"side":"receiver","step":"done","updated_at_ms":2}"#
        );
        // The refused accept stays in the finished move's status, but `where`
        // serves move errors only while a move is open.
        assert_eq!(
            serde_json::to_string(&f.store.agent_where("agent_00000001").unwrap()).unwrap(),
            r#"{"known":false,"status":"unclaimed","holder":null,"holder_name":null,"epoch":0,"cut_id":null,"read_at_ms":null,"stale":true}"#
        );
        assert_eq!(
            f.store.moves_view().unwrap()[0],
            f.store.move_status_view("cut").unwrap().unwrap()
        );
        assert!(f.store.move_status_view("missing").unwrap().is_none());
    }

    #[test]
    fn moves_view_orders_open_first_and_limits_finished_to_latest_32() {
        let f = Fixture::new();
        for n in 0..36 {
            let mut row = view_row();
            row.cut_id = format!("cut-{n:02}");
            row.request_key = Some(format!("key-{n}"));
            row.step = MoveStep::Done;
            row.updated_at_ms = n;
            f.store.insert_agent_move(&row).unwrap();
        }
        let mut row = view_row();
        row.cut_id = "open".into();
        row.request_key = None;
        f.store.insert_agent_move(&row).unwrap();
        let rows = f.store.moves_view().unwrap();
        assert_eq!(rows.len(), 33);
        assert_eq!(rows[0]["cut_id"], "open");
        assert_eq!(rows[1]["cut_id"], "cut-35");
        assert_eq!(rows[32]["cut_id"], "cut-04");
        for key in [
            "plan",
            "request_body",
            "claim_version",
            "claim_take_body",
            "claim_take_version",
            "claim_landed_version",
        ] {
            assert!(rows.iter().all(|row| row.get(key).is_none()), "{key}");
        }
    }

    #[test]
    fn move_views_explain_forks_stuck_aborts_contract_violations_and_release_warnings() {
        let f = Fixture::new();
        view_agent(&f);
        let mut row = view_row();
        row.side = MoveSide::Source;
        row.step = MoveStep::Released;
        row.hold = None;
        row.plan["_source"] = json!({"enforced":{"data":false,"other":true}});
        f.store.insert_agent_move(&row).unwrap();
        let status = f.store.move_status_view("cut").unwrap().unwrap();
        assert_eq!(status["warnings"][0]["module_id"], "data");
        assert_eq!(
            status["warnings"][0]["message"],
            "The old machine cannot block writes for data; anything typed there becomes a fork"
        );
        let where_ = serde_json::to_value(f.store.agent_where("agent_00000001").unwrap()).unwrap();
        assert!(where_.get("moveErrors").is_none());
        assert_eq!(where_["moveWarnings"][0]["code"], "release_not_enforced");
        assert_eq!(where_["moveWarnings"][0]["cut_id"], "cut");
        for marker in ["activation_fork", "contract_violation"] {
            row.side = MoveSide::Receiver;
            row.step = MoveStep::Activating;
            row.plan = json!({"_receiver":{marker:{"module_id":"data","code":"digest_mismatch","reason":"staging_digest_mismatch"}}});
            f.store.update_agent_move(&row).unwrap();
            let status = f.store.move_status_view("cut").unwrap().unwrap();
            assert_eq!(status["status"], "held_as_fork");
            assert_eq!(status["message"], "held as a fork, awaiting the operator");
            assert_eq!(status["diagnostic"]["module_id"], "data");
            assert_eq!(status["diagnostic"]["reason"], "staging_digest_mismatch");
            assert_eq!(
                serde_json::to_value(f.store.agent_where("agent_00000001").unwrap()).unwrap()
                    ["moving"]["status"],
                "held_as_fork"
            );
        }
        row.side = MoveSide::Source;
        row.step = MoveStep::Preparing;
        row.abort_requested = Some(json!({"reason":"operator","detail":null}));
        row.hold = Some(
            json!({"state":"stuck","op":"agent_data.abort","module_id":"data","code":"digest_mismatch","reason":"undo_digest_mismatch","move_error":true}),
        );
        f.store.update_agent_move(&row).unwrap();
        let status = f.store.move_status_view("cut").unwrap().unwrap();
        assert_eq!(status["status"], "abort_stuck");
        assert_eq!(
            status["message"],
            "abort stuck, Fonso frozen on this machine until data is repaired"
        );
        assert_eq!(
            serde_json::to_value(f.store.agent_where("agent_00000001").unwrap()).unwrap()["moving"]
                ["message"],
            status["message"]
        );
        row.hold = None;
        row.plan = json!({"_source":{"contract_violation":{"module_id":"data","code":"unexpected_refusal"},"errors":[{"module_id":"data","code":"unexpected_refusal"}]}});
        f.store.update_agent_move(&row).unwrap();
        let status = f.store.move_status_view("cut").unwrap().unwrap();
        assert_eq!(
            status["diagnostic"],
            json!({"module_id":"data","code":"unexpected_refusal"})
        );
        assert_eq!(
            status["diagnostics"][0],
            json!({"module_id":"data","code":"unexpected_refusal"})
        );
        assert_eq!(
            serde_json::to_value(f.store.agent_where("agent_00000001").unwrap()).unwrap()
                ["moveDiagnostics"][0],
            json!({"cut_id":"cut","module_id":"data","code":"unexpected_refusal"})
        );
        assert_eq!(row.error_codes(), vec!["unexpected_refusal"]);
    }

    #[test]
    fn where_serves_errors_only_for_open_moves_and_outcomes_only_for_the_latest_move() {
        let f = Fixture::new();
        view_agent(&f);
        let row = |cut: &str, side, step, created_at_ms| {
            let mut row = view_row();
            row.cut_id = cut.into();
            row.request_key = Some(format!("key-{cut}"));
            row.side = side;
            row.step = step;
            row.hold = None;
            row.created_at_ms = created_at_ms;
            row
        };
        let unenforced = |cut: &str| {
            json!([{"cut_id":cut,"module_id":"data","code":"release_not_enforced",
                    "message":"The old machine cannot block writes for data; anything typed there becomes a fork"}])
        };
        // An old move that diverged and aborted, and could not enforce release.
        let mut diverged = row("diverged", MoveSide::Source, MoveStep::Aborted, 1);
        diverged.reason = Some("diverged".into());
        diverged.detail = Some(json!({"module_id":"data","code":"local_advanced"}));
        diverged.plan = json!({"_source":{"enforced":{"data":false}}});
        f.store.insert_agent_move(&diverged).unwrap();
        // A move here that finished after retrying an activation refusal: the
        // refusal, its hold and the pending cut accept are left on the row.
        let mut busy = row("busy", MoveSide::Receiver, MoveStep::Done, 2);
        busy.plan = json!({"_receiver":{"errors":[{"module_id":"data","op":"agent_data.activate","code":"busy"}]}});
        busy.hold = Some(json!({"code":"busy","module_id":"data","move_error":true}));
        busy.cut_accept = Some(json!({"state":"pending","attempts":0,"retry_at_ms":0}));
        f.store.insert_agent_move(&busy).unwrap();
        // The latest move took the Fonso away again without enforced release.
        let mut away = row("away", MoveSide::Source, MoveStep::Released, 3);
        away.plan = json!({"_source":{"enforced":{"data":false}}});
        f.store.insert_agent_move(&away).unwrap();
        let where_ =
            || serde_json::to_value(f.store.agent_where("agent_00000001").unwrap()).unwrap();
        let now = where_();
        for key in ["moving", "moveErrors", "moveDiagnostics"] {
            assert!(now.get(key).is_none(), "{key}: {now}");
        }
        assert_eq!(now["moveWarnings"], unenforced("away"));

        // While a newer move is open its holds are errors, and it is the
        // latest move, so the earlier move's warning is no longer served.
        let mut back = row("back", MoveSide::Receiver, MoveStep::PickedUp, 4);
        back.hold = Some(json!({"code":"busy","module_id":"data","move_error":true}));
        f.store.insert_agent_move(&back).unwrap();
        let now = where_();
        assert_eq!(now["moving"]["cut_id"], "back");
        assert_eq!(now["moveErrors"], json!([{"cut_id":"back","code":"busy"}]));
        assert!(now.get("moveWarnings").is_none(), "{now}");

        // Once that move aborts as diverged, its errors go and its reason stays.
        back.step = MoveStep::Aborted;
        back.reason = Some("diverged".into());
        back.detail = Some(json!({"module_id":"data","code":"local_advanced"}));
        f.store.update_agent_move(&back).unwrap();
        let now = where_();
        for key in ["moving", "moveErrors", "moveWarnings"] {
            assert!(now.get(key).is_none(), "{key}: {now}");
        }
        assert_eq!(
            now["moveDiagnostics"],
            json!([{"cut_id":"back","module_id":"data","code":"local_advanced"}])
        );
    }

    #[test]
    fn abort_retry_is_durable_cut_scoped_and_consumed_once() {
        let f = Fixture::new();
        for cut in ["a", "b"] {
            let mut row = view_row();
            row.cut_id = cut.into();
            row.agent_id = cut.into();
            row.request_key = None;
            row.abort_requested = Some(json!({"reason":"operator","detail":null}));
            row.hold =
                Some(json!({"state":"stuck","op":"agent_data.abort","code":"digest_mismatch"}));
            f.store.insert_agent_move(&row).unwrap();
        }
        let before_b = f.store.agent_move("b").unwrap().unwrap();
        f.store.request_agent_move_abort("a", 99).unwrap();
        drop(f.store);
        let reopened = RegistryStore::open(&f.descriptor).unwrap();
        assert!(!reopened.consume_move_abort_retry("b").unwrap());
        assert!(reopened.consume_move_abort_retry("a").unwrap());
        assert!(!reopened.consume_move_abort_retry("a").unwrap());
        assert_eq!(reopened.agent_move("b").unwrap().unwrap(), before_b);
    }

    #[test]
    fn abort_and_activation_boundary_race_has_one_fenced_winner() {
        for abort_first in [true, false] {
            let f = Fixture::new();
            let mut row = checkpoint("cut", MoveSide::Receiver);
            row.step = MoveStep::Claimed;
            row.abort_requested = None;
            f.store.insert_agent_move(&row).unwrap();
            let mut next = row.clone();
            next.step = MoveStep::Activating;
            if abort_first {
                let accepted = f.store.request_agent_move_abort("cut", 99).unwrap();
                assert!(accepted.abort_requested.is_some());
                assert_eq!(
                    f.store.checkpoint_agent_move(&next, false).unwrap(),
                    accepted
                );
            } else {
                assert_eq!(
                    f.store.checkpoint_agent_move(&next, false).unwrap().step,
                    MoveStep::Activating
                );
                assert_eq!(
                    f.store
                        .request_agent_move_abort("cut", 99)
                        .unwrap_err()
                        .code,
                    "invalid_state"
                );
            }
        }
        for _ in 0..8 {
            let f = Fixture::new();
            let mut row = checkpoint("cut", MoveSide::Receiver);
            row.step = MoveStep::Claimed;
            row.abort_requested = None;
            f.store.insert_agent_move(&row).unwrap();
            row.step = MoveStep::Activating;
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let store = f.store.clone();
            let start = barrier.clone();
            let thread = std::thread::spawn(move || {
                start.wait();
                store.request_agent_move_abort("cut", 99)
            });
            barrier.wait();
            let saved = f.store.checkpoint_agent_move(&row, false).unwrap();
            let abort = thread.join().unwrap();
            match abort {
                Ok(_) => {
                    assert_eq!(saved.step, MoveStep::Claimed);
                    assert!(saved.abort_requested.is_some());
                }
                Err(error) => {
                    assert_eq!(error.code, "invalid_state");
                    assert_eq!(saved.step, MoveStep::Activating);
                    assert!(saved.abort_requested.is_none());
                }
            }
        }
    }

    #[test]
    fn archive_swap_start_cannot_overwrite_an_accepted_abort() {
        let f = Fixture::new();
        let mut row = checkpoint("cut", MoveSide::Source);
        row.kind = Some(MoveKind::Archive);
        row.step = MoveStep::Written;
        row.archive_id = Some("aa".repeat(16));
        row.abort_requested = None;
        row.claim_take_body = None;
        row.claim_take_version = None;
        f.store.insert_agent_move(&row).unwrap();

        let accepted = f.store.request_agent_move_abort("cut", 99).unwrap();
        row.claim_take_body =
            Some(json!({"holder":{"kind":"archive","archive_id":row.archive_id}}));
        row.claim_take_version = Some(3);
        let saved = f.store.checkpoint_agent_move(&row, false).unwrap();
        assert_eq!(saved, accepted);
        assert!(saved.claim_take_body.is_none());
        assert_eq!(f.store.agent_move("cut").unwrap(), Some(accepted));
    }

    #[test]
    fn restore_swap_start_cannot_overwrite_an_accepted_abort() {
        let f = Fixture::new();
        let mut row = checkpoint("cut", MoveSide::Receiver);
        row.kind = Some(MoveKind::Restore);
        row.step = MoveStep::Imported;
        row.archive_id = Some("aa".repeat(16));
        row.abort_requested = None;
        row.claim_take_body = None;
        row.claim_take_version = None;
        f.store.insert_agent_move(&row).unwrap();
        let cancelled = f.store.request_agent_move_abort("cut", 99).unwrap();
        row.claim_take_body = Some(json!({"holder":"self","cut_id":"cut"}));
        row.claim_take_version = Some(3);
        assert_eq!(
            f.store.checkpoint_agent_move(&row, false).unwrap(),
            cancelled
        );
        assert_eq!(f.store.agent_move("cut").unwrap(), Some(cancelled));
    }

    #[test]
    fn hub_move_fences_an_archive_at_the_admission_transaction() {
        let f = Fixture::new();
        let store = &f.store;
        let mut archive = checkpoint("archive-cut", MoveSide::Source);
        archive.step = MoveStep::Preparing;
        archive.kind = Some(MoveKind::Archive);
        assert!(!store.hub_move_held(0).unwrap());
        // The hub switch wins after the archive's initial precheck.
        store
            .admit_hub_move(
                crate::hub_move::MoveRequest {
                    key: "switch",
                    target: Some(None),
                    own: Some(HERE),
                    target_must_be_member: false,
                    hub_offline: false,
                },
                0,
                None,
            )
            .unwrap();
        assert_eq!(
            store
                .admit_agent_move_at(&archive, &[], i64::MAX)
                .unwrap_err()
                .code,
            "hub_moving"
        );
        assert!(store.agent_move(&archive.cut_id).unwrap().is_none());
    }

    #[test]
    fn restore_receiver_admission_replays_only_same_kind_and_body_before_open_check() {
        let f = Fixture::new();
        let mut row = checkpoint("restore", MoveSide::Receiver);
        row.kind = Some(MoveKind::Restore);
        row.request_body = Some(json!({"agent_id":"agent-1","archive_id":"aa".repeat(16)}));
        row.archive_id = Some("aa".repeat(16));
        f.store.admit_received_move_at(&row, 0).unwrap();
        let mut replay = row.clone();
        replay.cut_id = "new-cut".into();
        assert_eq!(f.store.admit_received_move_at(&replay, 0).unwrap(), row);
        replay.request_body = Some(json!({"agent_id":"agent-1","archive_id":"bb".repeat(16)}));
        assert_eq!(
            f.store.admit_received_move_at(&replay, 0).unwrap_err().code,
            "request_key_reused"
        );
        assert_eq!(
            f.store
                .admit_agent_move_at(&replay, &[], 0)
                .unwrap_err()
                .code,
            "invalid_request"
        );
        replay.request_key = Some("new-key".into());
        assert_eq!(
            f.store.admit_received_move_at(&replay, 0).unwrap_err().code,
            "move_in_progress"
        );
        assert!(f.store.agent_move("new-cut").unwrap().is_none());
    }

    #[test]
    fn activation_binding_transaction_refuses_all_writes_on_owner_conflict_and_preserves_accept_diagnostics(
    ) {
        let f = Fixture::new();
        let mut row = checkpoint("cut", MoveSide::Receiver);
        row.step = MoveStep::Activating;
        row.abort_requested = None;
        row.cut_accept = None;
        f.store.insert_agent_move(&row).unwrap();
        f.store.db.with_conn_fenced(|tx| tx.execute_batch("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms) VALUES('session','z','other',NULL,NULL,'','move',1)")).unwrap();
        let mut next = row.clone();
        next.step = MoveStep::Activated;
        next.activated_at_ms = Some(123);
        let refs = vec![
            MoveRef {
                ref_kind: "session".into(),
                reference: "r".into(),
            },
            MoveRef {
                ref_kind: "session".into(),
                reference: "z".into(),
            },
        ];
        assert_eq!(
            f.store.activate_agent_move(&next, &refs).unwrap_err().code,
            "ref_bound_elsewhere"
        );
        assert_eq!(f.store.agent_move("cut").unwrap().unwrap(), row);
        assert!(f
            .store
            .session_bindings_for_refs(&[("session", "r")])
            .unwrap()[0]
            .is_none());
        let activated = f.store.activate_agent_move(&next, &refs[..1]).unwrap();
        assert_eq!(activated.step, MoveStep::Activated);
        assert_eq!(activated.activated_at_ms, Some(123));
        let accepted = json!({"state":"refused","code":"cut_not_published"});
        f.store.set_move_cut_accept("cut", &accepted, 200).unwrap();
        let mut stale = activated;
        stale.step = MoveStep::Done;
        assert_eq!(
            f.store
                .checkpoint_agent_move(&stale, false)
                .unwrap()
                .cut_accept,
            Some(accepted)
        );
    }

    #[test]
    fn received_move_acquires_slot_and_refuses_open_agent_and_cap() {
        let f = Fixture::new();
        let receiver = checkpoint("receiver", MoveSide::Receiver);
        assert_eq!(f.store.admit_received_move(&receiver).unwrap(), receiver);
        let mut resend = receiver.clone();
        resend.plan = json!({"changed":true});
        assert_eq!(f.store.admit_received_move(&resend).unwrap(), receiver);
        let other_cut = checkpoint("duplicate-agent", MoveSide::Receiver);
        assert_eq!(
            f.store.admit_received_move(&other_cut).unwrap_err().code,
            "move_in_progress"
        );
        for i in 2..=4 {
            let mut row = checkpoint(&format!("r{i}"), MoveSide::Receiver);
            row.agent_id = format!("agent-{i}");
            f.store.admit_received_move(&row).unwrap();
        }
        let mut fifth = checkpoint("fifth", MoveSide::Receiver);
        fifth.agent_id = "agent-5".into();
        assert_eq!(
            f.store.admit_received_move(&fifth).unwrap_err().code,
            "move_cap"
        );
        assert!(f.store.agent_move("fifth").unwrap().is_none());
        fifth.step = MoveStep::Aborted;
        assert_eq!(
            f.store.admit_received_move(&fifth).unwrap_err().code,
            "move_cap"
        );
        let mut invalid = checkpoint("invalid", MoveSide::Source);
        invalid.agent_id = "agent-6".into();
        assert_eq!(
            f.store.admit_received_move(&invalid).unwrap_err().code,
            "invalid_request"
        );
    }

    #[test]
    fn received_move_races_source_admission_in_one_fenced_transaction() {
        for same_agent in [true, false] {
            let f = Fixture::new();
            if !same_agent {
                for i in 1..=3 {
                    let mut row = checkpoint(&format!("existing-{i}"), MoveSide::Receiver);
                    row.agent_id = format!("existing-{i}");
                    f.store.admit_received_move(&row).unwrap();
                }
            }
            let mut source = checkpoint("source", MoveSide::Source);
            let receiver = checkpoint("receiver", MoveSide::Receiver);
            if !same_agent {
                source.agent_id = "other-agent".into();
            }
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let store = f.store.clone();
            let start = barrier.clone();
            let thread = std::thread::spawn(move || {
                start.wait();
                store.admit_agent_move(&source, &[])
            });
            barrier.wait();
            let received = f.store.admit_received_move(&receiver);
            let admitted = thread.join().unwrap();
            assert_ne!(received.is_ok(), admitted.is_ok());
            let refusal = received.err().or_else(|| admitted.err()).unwrap();
            assert_eq!(
                refusal.code,
                if same_agent {
                    "move_in_progress"
                } else {
                    "move_cap"
                }
            );
            assert_eq!(
                f.store.list_open_agent_moves().unwrap().len(),
                if same_agent { 1 } else { 4 }
            );
        }
    }

    fn registration(agent: &str) -> crate::SessionRegistration<'_> {
        crate::SessionRegistration {
            role: None,
            agent_id: agent,
            ref_kind: "session",
            session_ref: "r",
            harness: "host",
            session_id: "s",
            project_root: Some("/project"),
            registered_by: "host",
            runner: Some("host"),
            network: None,
            now_ms: 1,
        }
    }

    #[test]
    fn admission_commit_registration_orders_and_restart_checkpoint() {
        let f = Fixture::new();
        let row = checkpoint("cut", MoveSide::Source);
        assert!(
            f.store.list_open_agent_moves().unwrap().is_empty(),
            "a crash before commit leaves nothing"
        );
        // Check directly that registering a session for an agent with an open
        // move is refused. Module tests exercise registration of a cut-over agent too.
        f.store.db.with_conn_fenced(|tx| {
            tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms) VALUES('session','r','agent-1','host','s','','host',1)", [])?;
            Ok(())
        }).unwrap();
        assert_eq!(
            f.store.admit_agent_move(&row, &[]).unwrap_err().code,
            "agent_busy"
        );
        assert!(f.store.list_open_agent_moves().unwrap().is_empty());
        let refs = f.store.agent_bound_refs("agent-1").unwrap();
        let admitted = f.store.admit_agent_move(&row, &refs).unwrap();
        f.store
            .db
            .with_conn_fenced(|tx| {
                assert_eq!(
                    check_moving_registration(tx, &registration("agent-1"))
                        .unwrap_err()
                        .code,
                    "agent_moving"
                );
                Ok(())
            })
            .unwrap();
        let Fixture {
            store,
            descriptor,
            _cleanup,
        } = f;
        drop(store);
        let store = RegistryStore::open(&descriptor).unwrap();
        assert_eq!(
            store.list_open_agent_moves().unwrap(),
            vec![admitted.clone()]
        );
        assert_eq!(
            store.admit_agent_move(&row, &[]).unwrap(),
            admitted,
            "resend returns persisted plan before stale checks"
        );
        let mut reused = row;
        reused.request_body = Some(json!({"agent_id":"agent-1", "to":"renamed target"}));
        assert_eq!(
            store.admit_agent_move(&reused, &[]).unwrap_err().code,
            "request_key_reused"
        );
    }

    #[test]
    fn registration_fences_source_receiver_steps_and_other_agents_plan_refs() {
        let f = Fixture::new();
        for side in [MoveSide::Source, MoveSide::Receiver] {
            let steps = if side == MoveSide::Source {
                vec![
                    MoveStep::Preparing,
                    MoveStep::Exported,
                    MoveStep::Sealed,
                    MoveStep::Published,
                    MoveStep::Releasing,
                    MoveStep::Released,
                ]
            } else {
                vec![
                    MoveStep::PickedUp,
                    MoveStep::Imported,
                    MoveStep::Staged,
                    MoveStep::Claimed,
                    MoveStep::Activating,
                    MoveStep::Activated,
                    MoveStep::Done,
                ]
            };
            let mut row = checkpoint(
                if side == MoveSide::Source {
                    "source"
                } else {
                    "receiver"
                },
                side,
            );
            row.step = steps[0];
            f.store.insert_agent_move(&row).unwrap();
            for step in steps {
                row.step = step;
                f.store.update_agent_move(&row).unwrap();
                f.store
                    .db
                    .with_conn_fenced(|tx| {
                        let answer = check_moving_registration(tx, &registration("agent-1"));
                        let blocks = !step.is_terminal() && step != MoveStep::Activated;
                        assert_eq!(answer.is_err(), blocks, "{side:?} {step:?}");
                        if blocks {
                            assert_eq!(answer.unwrap_err().detail, Some(move_detail(&row)));
                        }
                        let other = check_moving_registration(tx, &registration("other"));
                        assert_eq!(other.is_err(), side == MoveSide::Receiver && blocks);
                        Ok(())
                    })
                    .unwrap();
            }
        }
    }

    #[test]
    fn admission_commit_rechecks_open_agent_and_cap_before_insert() {
        let f = Fixture::new();
        for n in 0..4 {
            let mut row = checkpoint(&format!("cut-{n}"), MoveSide::Receiver);
            row.agent_id = format!("other-{n}");
            f.store.insert_agent_move(&row).unwrap();
        }
        let row = checkpoint("new", MoveSide::Source);
        assert_eq!(
            f.store.admit_agent_move(&row, &[]).unwrap_err().code,
            "move_cap"
        );
        let mut same_agent = row.clone();
        same_agent.agent_id = "other-0".into();
        assert_eq!(
            f.store.admit_agent_move(&same_agent, &[]).unwrap_err().code,
            "move_in_progress"
        );
        assert_eq!(f.store.list_open_agent_moves().unwrap().len(), 4);
    }

    #[test]
    fn migration_9_preserves_part1_bindings_and_session_index() {
        type SchemaObject = (String, String, String, Option<String>);
        fn binding_objects(conn: &rusqlite::Connection) -> rusqlite::Result<Vec<SchemaObject>> {
            conn.prepare("SELECT type,name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger','view') AND (tbl_name='session_binding' OR (type='view' AND instr(sql,'session_binding')>0)) ORDER BY type,name")?
                .query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?
                .collect()
        }
        let Fixture {
            store,
            descriptor,
            _cleanup,
        } = Fixture::with_migrations(&crate::MIGRATIONS[..8]);
        store
            .db
            .with_conn_fenced(|conn| {
                conn.execute_batch(
                    "INSERT INTO session_binding VALUES
                ('session','r1','a1','host-a','s1','host',11),
                ('session','r2','a2','host-b','s2','orchestrator',22);",
                )?;
                Ok(())
            })
            .unwrap();
        let before = store
            .db
            .with_conn_fenced(|conn| binding_objects(conn))
            .unwrap();
        assert!(
            !before.is_empty(),
            "schema 8 must define objects to preserve"
        );
        drop(store);
        // Stop at migration 9: later migrations add their own columns and
        // indexes to session_binding, which this test does not describe.
        let store =
            RegistryStore::open_with_migrations(&descriptor, &crate::MIGRATIONS[..9]).unwrap();
        store.db.with_conn_fenced(|conn| {
            assert_eq!(binding_objects(conn)?, before, "migration 9 lost or changed a schema-8 session_binding object");
            let rows = conn.prepare("SELECT ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms FROM session_binding ORDER BY ref")?
                .query_map([], |row| Ok((
                    row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?, row.get::<_, i64>(7)?,
                )))?.collect::<Result<Vec<_>, _>>()?;
            assert_eq!(rows, vec![
                ("session".into(), "r1".into(), "a1".into(), "host-a".into(), "s1".into(), "".into(), "host".into(), 11),
                ("session".into(), "r2".into(), "a2".into(), "host-b".into(), "s2".into(), "".into(), "orchestrator".into(), 22),
            ]);
            let index_sql: String = conn.query_row("SELECT sql FROM sqlite_master WHERE name='session_binding_session'", [], |row| row.get(0))?;
            assert!(index_sql.contains("UNIQUE INDEX"));
            assert!(index_sql.contains("session_binding(harness, session_id)"));
            assert!(conn.execute("INSERT INTO session_binding VALUES ('session','collision','a3','host-a','s1','','host',33)", []).is_err());
            conn.execute_batch("INSERT INTO session_binding VALUES
                ('session','m1','a1',NULL,NULL,'','move',44),
                ('session','m2','a1',NULL,NULL,'','move',55);")?;
            let moved: i64 = conn.query_row("SELECT COUNT(*) FROM session_binding WHERE registered_by='move' AND harness IS NULL AND session_id IS NULL", [], |row| row.get(0))?;
            assert_eq!(moved, 2);
            assert!(conn.execute("INSERT INTO session_binding VALUES ('session','bad','a1',NULL,NULL,'','other',66)", []).is_err());
            Ok(())
        }).unwrap();
        drop(store);
        // Current readers need the additive columns from later migrations.
        let store = RegistryStore::open(&descriptor).unwrap();
        let legacy = store.session_binding_for("host-a", "s1").unwrap().unwrap();
        assert_eq!(
            legacy.project_root, None,
            "an old binding has no known project root"
        );
        assert!(serde_json::to_value(&legacy).unwrap()["project_root"].is_null());
        assert_eq!(
            store.move_setting().unwrap(),
            MoveSetting {
                lid_close_moves: false
            }
        );
    }

    #[test]
    fn move_checkpoint_insert_update_and_restart_round_trip() {
        let Fixture {
            store,
            descriptor,
            _cleanup,
        } = Fixture::new();
        let mut row = checkpoint("cut-1", MoveSide::Receiver);
        store.insert_agent_move(&row).unwrap();
        assert_eq!(store.agent_move(&row.cut_id).unwrap(), Some(row.clone()));
        assert_eq!(
            store
                .agent_move_by_request_key(row.request_key.as_ref().unwrap())
                .unwrap(),
            Some(row.clone())
        );
        assert_eq!(store.list_agent_moves().unwrap(), vec![row.clone()]);
        assert_eq!(store.list_open_agent_moves().unwrap(), vec![row.clone()]);
        row.step = MoveStep::Activated;
        row.plan = json!({"pinned": [1, 2, 3]});
        row.request_body = Some(Value::Null);
        row.record_version = 10;
        row.claim_version = None;
        row.claim_take_body = Some(json!({"epoch": 100, "reason": null}));
        row.claim_take_version = Some(80);
        row.claim_landed_version = Some(81);
        row.abort_requested = None;
        row.hold = Some(json!({"code": "busy", "module_id": "b"}));
        row.cut_accept = Some(json!({"state": "accepted"}));
        row.seal_sent = false;
        row.reason = None;
        row.detail = None;
        row.attempts = 0;
        row.activated_at_ms = Some(101);
        row.updated_at_ms = 102;
        assert!(store.update_agent_move(&row).unwrap());
        store
            .set_move_setting(MoveSetting {
                lid_close_moves: true,
            })
            .unwrap();
        drop(store);
        let store = RegistryStore::open(&descriptor).unwrap();
        assert_eq!(store.agent_move(&row.cut_id).unwrap(), Some(row.clone()));
        assert_eq!(
            store.move_setting().unwrap(),
            MoveSetting {
                lid_close_moves: true
            }
        );
        row.step = MoveStep::Done;
        row.request_body = None;
        row.claim_take_body = None;
        row.claim_take_version = None;
        row.claim_landed_version = None;
        row.hold = None;
        row.cut_accept = None;
        row.request_key = None;
        row.activated_at_ms = None;
        assert!(store.update_agent_move(&row).unwrap());
        assert_eq!(store.agent_move(&row.cut_id).unwrap(), Some(row.clone()));
        assert!(store.list_open_agent_moves().unwrap().is_empty());
        row.cut_id = "missing".into();
        assert!(!store.update_agent_move(&row).unwrap());
        assert_eq!(store.agent_move("missing").unwrap(), None);
        assert_eq!(store.agent_move_by_request_key("missing").unwrap(), None);
    }

    #[test]
    fn one_open_move_per_agent_on_either_side() {
        for first_side in [MoveSide::Source, MoveSide::Receiver] {
            for second_side in [MoveSide::Source, MoveSide::Receiver] {
                let fixture = Fixture::new();
                let store = &fixture.store;
                let mut first = checkpoint("first", first_side);
                let mut second = checkpoint("second", second_side);
                store.insert_agent_move(&first).unwrap();
                for step in [
                    MoveStep::Preparing,
                    MoveStep::Exported,
                    MoveStep::Sealed,
                    MoveStep::Published,
                    MoveStep::Releasing,
                    MoveStep::PickedUp,
                    MoveStep::Imported,
                    MoveStep::Staged,
                    MoveStep::Claimed,
                    MoveStep::Activating,
                    MoveStep::Activated,
                ] {
                    assert!(!step.is_terminal());
                    first.step = step;
                    store.update_agent_move(&first).unwrap();
                    let error = store.insert_agent_move(&second).unwrap_err();
                    assert!(
                        error.to_string().contains("agent_move.agent_id"),
                        "{first_side:?}/{second_side:?}/{step:?}: {error}"
                    );
                }
                assert_eq!(store.list_agent_moves().unwrap(), vec![first.clone()]);
                for terminal in [
                    MoveStep::Released,
                    MoveStep::Aborted,
                    MoveStep::Done,
                    MoveStep::TakenOver,
                ] {
                    assert!(terminal.is_terminal());
                    first.step = terminal;
                    store.update_agent_move(&first).unwrap();
                    second.cut_id = format!("second-{terminal:?}");
                    second.request_key = Some(format!("key-{terminal:?}"));
                    store.insert_agent_move(&second).unwrap();
                    first.step = match first_side {
                        MoveSide::Source => MoveStep::Preparing,
                        MoveSide::Receiver => MoveStep::PickedUp,
                    };
                    assert!(store.update_agent_move(&first).is_err());
                    second.step = MoveStep::Aborted;
                    store.update_agent_move(&second).unwrap();
                    first.step = terminal;
                    second.step = match second_side {
                        MoveSide::Source => MoveStep::Preparing,
                        MoveSide::Receiver => MoveStep::PickedUp,
                    };
                }
                second.agent_id = "other-agent".into();
                second.cut_id = "other-cut".into();
                second.request_key = None;
                store.insert_agent_move(&second).unwrap();
            }
        }
    }

    #[test]
    fn move_request_keys_are_unique_and_separate_from_journal_keys() {
        let fixture = Fixture::new();
        let store = &fixture.store;
        let mut first = checkpoint("first", MoveSide::Source);
        first.request_key = Some("same-key".into());
        store
            .apply_entry("test", "{}", "test", Some("same-key"), |_| Ok(()))
            .unwrap();
        let generation = store.generation().unwrap();
        store.insert_agent_move(&first).unwrap();
        let mut second = checkpoint("second", MoveSide::Receiver);
        second.agent_id = "other-agent".into();
        second.request_key = first.request_key.clone();
        let error = store.insert_agent_move(&second).unwrap_err();
        assert!(
            error.to_string().contains("agent_move.request_key"),
            "{error}"
        );
        assert_eq!(
            store.agent_move_by_request_key("same-key").unwrap(),
            Some(first.clone())
        );
        second.request_key = None;
        store.insert_agent_move(&second).unwrap();
        second.request_key = first.request_key.clone();
        assert!(store.update_agent_move(&second).is_err());
        assert_eq!(store.generation().unwrap(), generation);
    }

    #[test]
    fn move_apis_do_not_append_journal_rows() {
        let fixture = Fixture::new();
        let store = &fixture.store;
        let generation = store.generation().unwrap();
        assert_eq!(
            store.move_setting().unwrap(),
            MoveSetting {
                lid_close_moves: false
            }
        );
        store
            .set_move_setting(MoveSetting {
                lid_close_moves: true,
            })
            .unwrap();
        let mut row = checkpoint("first", MoveSide::Source);
        store.insert_agent_move(&row).unwrap();
        store.agent_move("first").unwrap();
        store
            .agent_move_by_request_key(row.request_key.as_ref().unwrap())
            .unwrap();
        store.list_agent_moves().unwrap();
        store.list_open_agent_moves().unwrap();
        row.step = MoveStep::Published;
        store.update_agent_move(&row).unwrap();
        assert_eq!(store.generation().unwrap(), generation);
    }

    #[test]
    fn verify_and_rebuild_leave_move_tables_intact() {
        let fixture = Fixture::new();
        let store = &fixture.store;
        let row = checkpoint("first", MoveSide::Receiver);
        let setting = MoveSetting {
            lid_close_moves: true,
        };
        store.insert_agent_move(&row).unwrap();
        store.set_move_setting(setting).unwrap();
        let verify = store.verify().unwrap();
        assert!(verify.ok, "{verify:?}");
        assert_eq!(store.list_agent_moves().unwrap(), vec![row.clone()]);
        assert_eq!(store.move_setting().unwrap(), setting);
        let rebuilt = store.rebuild().unwrap();
        assert!(rebuilt.replay.ok, "{rebuilt:?}");
        assert_eq!(store.list_agent_moves().unwrap(), vec![row]);
        assert_eq!(store.move_setting().unwrap(), setting);
        assert!(store.verify().unwrap().ok);
    }

    const ARCHIVE_ID: &str = "0123456789abcdef0123456789abcdef";

    fn archive_row(cut_id: &str) -> AgentMove {
        let mut row = checkpoint(cut_id, MoveSide::Source);
        row.step = MoveStep::WaitingForTurn;
        row.kind = Some(MoveKind::Archive);
        row.archive_id = Some(ARCHIVE_ID.into());
        row.abort_requested = None;
        row.hold = None;
        row
    }

    fn restore_row(cut_id: &str) -> AgentMove {
        let mut row = checkpoint(cut_id, MoveSide::Receiver);
        row.kind = Some(MoveKind::Restore);
        row.archive_id = Some(ARCHIVE_ID.into());
        row.abort_requested = None;
        row.hold = None;
        row
    }

    #[test]
    fn archive_cuts_order_open_first_and_limit_finished_without_mixing_moves() {
        use MoveStep::*;

        let f = Fixture::new();
        for n in 0..36 {
            let cut = format!("finished-{n:02}");
            let mut row = if n % 2 == 0 {
                archive_row(&cut)
            } else {
                restore_row(&cut)
            };
            row.step = [Released, Aborted, TakenOver, Done][n % 4];
            row.created_at_ms = 36 - n as i64;
            row.updated_at_ms = 100 + (n / 2) as i64;
            f.store.insert_agent_move(&row).unwrap();
        }
        for (mut row, created) in [
            (archive_row("open-c"), 3),
            (restore_row("open-b"), 2),
            (archive_row("open-a"), 2),
        ] {
            row.agent_id = format!("agent-{}", row.cut_id);
            row.created_at_ms = created;
            row.updated_at_ms = 42 - created;
            f.store.insert_agent_move(&row).unwrap();
        }
        let open = checkpoint("move-open", MoveSide::Source);
        let mut done = checkpoint("move-done", MoveSide::Receiver);
        done.step = Done;
        done.updated_at_ms = 1000;
        f.store.insert_agent_move(&open).unwrap();
        f.store.insert_agent_move(&done).unwrap();

        let cuts = f.store.list_archive_cuts().unwrap();
        let expected = ["open-a", "open-b", "open-c"]
            .map(str::to_owned)
            .into_iter()
            .chain((4..36).rev().map(|n| format!("finished-{n:02}")))
            .collect::<Vec<_>>();
        assert_eq!(
            cuts.into_iter().map(|row| row.cut_id).collect::<Vec<_>>(),
            expected
        );
        let moves = f.store.moves_view().unwrap();
        assert_eq!(moves.len(), 2);
        assert_eq!(moves[0]["cut_id"], "move-open");
        assert_eq!(moves[1]["cut_id"], "move-done");
    }

    #[test]
    fn both_admissions_report_the_blocking_cut_kind_only_for_archives_and_restores() {
        let cut = "blocking";
        for (row, reason, detail) in [
            (
                archive_row(cut),
                "archive",
                json!({"cut_id":cut,"kind":"archive","side":"source","step":"waiting_for_turn"}),
            ),
            (
                restore_row(cut),
                "restore",
                json!({"cut_id":cut,"kind":"restore","side":"receiver","step":"picked_up"}),
            ),
            (
                checkpoint(cut, MoveSide::Source),
                "move",
                json!({"cut_id":cut,"side":"source","step":"preparing"}),
            ),
        ] {
            let f = Fixture::new();
            f.store.insert_agent_move(&row).unwrap();
            for busy in [
                f.store
                    .admit_agent_move(&checkpoint("new-source", MoveSide::Source), &[])
                    .unwrap_err(),
                f.store
                    .admit_received_move(&checkpoint("new-receiver", MoveSide::Receiver))
                    .unwrap_err(),
            ] {
                assert_eq!(busy.code, "move_in_progress");
                assert_eq!(busy.message, format!("Fonso has an open {reason}"));
                assert_eq!(busy.detail.as_ref(), Some(&detail));
            }
        }
    }

    /// Every column migration 36 found, in a fixed order, as raw SQL values.
    const PRE_KIND_COLUMNS: &str = "cut_id, agent_id, side, peer, step, plan, request_body,
        record_version, claim_version, claim_take_body, claim_take_version, claim_landed_version,
        seal_sent, abort_requested, hold, cut_accept, reason, detail, request_key, attempts,
        activated_at_ms, created_at_ms, updated_at_ms, receiver_decision";

    fn raw_move_rows(
        conn: &rusqlite::Connection,
    ) -> rusqlite::Result<Vec<Vec<rusqlite::types::Value>>> {
        let mut stmt = conn.prepare(&format!(
            "SELECT {PRE_KIND_COLUMNS} FROM agent_move ORDER BY cut_id"
        ))?;
        let columns = stmt.column_count();
        let rows = stmt
            .query_map([], |row| (0..columns).map(|i| row.get(i)).collect())?
            .collect();
        rows
    }

    fn move_indexes(
        conn: &rusqlite::Connection,
    ) -> rusqlite::Result<Vec<(String, Option<String>)>> {
        let mut stmt = conn.prepare(
            "SELECT name, sql FROM sqlite_schema WHERE type='index' AND tbl_name='agent_move' ORDER BY name",
        )?;
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect();
        rows
    }

    #[test]
    fn kind_migration_keeps_rows_indexes_and_request_key_uniqueness() {
        // Find the migration in the chain rather than naming its number, so
        // the test keeps working when later migrations are appended.
        let position = crate::MIGRATIONS
            .iter()
            .position(|m| m.statements == V36_AGENT_MOVE_KIND)
            .expect("the kind migration is in the chain");
        let version = crate::MIGRATIONS[position].version;
        let Fixture {
            store,
            descriptor,
            _cleanup,
        } = Fixture::with_migrations(&crate::MIGRATIONS[..position]);
        store
            .db
            .with_conn_fenced(|tx| {
                tx.execute_batch(&format!(
                    "INSERT INTO agent_move ({PRE_KIND_COLUMNS}) VALUES
                    ('open','agent-1','source','peer','published','{{\"p\":1}}','{{\"b\":2}}',3,4,
                     '{{\"take\":1}}',5,6,1,'{{\"reason\":\"operator\"}}','{{\"hold\":1}}',NULL,'why',
                     '{{\"d\":[1,null]}}','key-open',7,NULL,10,11,NULL),
                    ('done','agent-1','receiver','peer','done','{{}}',NULL,1,NULL,NULL,NULL,NULL,0,
                     NULL,NULL,'{{\"state\":\"accepted\"}}',NULL,NULL,'key-done',0,9,1,2,'activate')"
                ))?;
                Ok(())
            })
            .unwrap();
        let (rows, indexes) = store
            .read(|conn| Ok((raw_move_rows(conn)?, move_indexes(conn)?)))
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(indexes
            .iter()
            .any(|(name, _)| name == "agent_move_open_agent"));
        assert!(indexes
            .iter()
            .any(|(name, _)| name == "agent_move_agent_history"));
        drop(store);

        let store =
            RegistryStore::open_with_migrations(&descriptor, &crate::MIGRATIONS[..=position])
                .unwrap();
        store
            .db
            .with_conn_fenced(|tx| {
                let applied: i64 = tx.query_row(
                    "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace=?1",
                    [crate::MIGRATION_NAMESPACE],
                    |r| r.get(0),
                )?;
                assert_eq!(applied, i64::from(version));
                assert_eq!(raw_move_rows(tx)?, rows, "a row changed in the rebuild");
                assert_eq!(move_indexes(tx)?, indexes, "an agent_move index changed");
                let kinds: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM agent_move WHERE kind IS NULL AND archive_id IS NULL AND protection_ticket IS NULL",
                    [],
                    |r| r.get(0),
                )?;
                assert_eq!(kinds, 2, "existing rows stay moves");
                // request_key stays unique and one agent keeps one open row.
                let duplicate_key = tx.execute(
                    "INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms,request_key) VALUES('k','agent-2','source','peer','preparing','{}',1,0,0,1,1,'key-open')",
                    [],
                );
                assert!(duplicate_key
                    .unwrap_err()
                    .to_string()
                    .contains("agent_move.request_key"));
                let second_open = tx.execute(
                    "INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms) VALUES('o','agent-1','receiver','peer','picked_up','{}',1,0,0,1,1)",
                    [],
                );
                assert!(second_open
                    .unwrap_err()
                    .to_string()
                    .contains("agent_move.agent_id"));
                // Each kind keeps to its side, and only archive and restore
                // rows carry an archive id.
                for (side, kind, archive_id) in [
                    ("receiver", "'archive'", "NULL"),
                    ("source", "'restore'", "NULL"),
                    ("source", "'other'", "NULL"),
                    ("source", "NULL", "'a'"),
                ] {
                    let refused = tx.execute(
                        &format!("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms,kind,archive_id) VALUES('c','agent-3','{side}','peer','written','{{}}',1,0,0,1,1,{kind},{archive_id})"),
                        [],
                    );
                    assert!(refused.is_err(), "{side} {kind} {archive_id}");
                }
                Ok(())
            })
            .unwrap();
        drop(store);
        let store = RegistryStore::open(&descriptor).unwrap();
        assert!(store.verify().unwrap().ok);
    }

    #[test]
    fn new_steps_and_kind_columns_round_trip_and_stay_out_of_move_rows() {
        let f = Fixture::new();
        let mut archive = archive_row("archive");
        f.store.insert_agent_move(&archive).unwrap();
        for step in [
            MoveStep::WaitingForTurn,
            MoveStep::Written,
            MoveStep::LocationMoved,
        ] {
            archive.step = step;
            assert!(f.store.update_agent_move(&archive).unwrap());
            assert_eq!(
                f.store.agent_move("archive").unwrap(),
                Some(archive.clone())
            );
        }
        let mut restore = restore_row("restore");
        restore.agent_id = "agent-2".into();
        f.store.insert_agent_move(&restore).unwrap();
        assert_eq!(
            f.store.agent_move("restore").unwrap(),
            Some(restore.clone())
        );

        let archive = serde_json::to_value(&archive).unwrap();
        assert_eq!(archive["kind"], "archive");
        assert_eq!(archive["archive_id"], ARCHIVE_ID);
        assert_eq!(archive["step"], "location_moved");
        let mv = serde_json::to_value(checkpoint("move", MoveSide::Source)).unwrap();
        let object = mv.as_object().unwrap();
        assert!(!object.contains_key("kind") && !object.contains_key("archive_id"));
        assert_eq!(
            serde_json::from_value::<AgentMove>(mv).unwrap(),
            checkpoint("move", MoveSide::Source)
        );
    }

    #[test]
    fn boundary_is_kind_aware_and_a_restore_claim_is_past_it() {
        use MoveStep::*;
        let all = [
            Preparing,
            Exported,
            Sealed,
            Published,
            Releasing,
            Released,
            Aborted,
            PickedUp,
            Imported,
            Staged,
            Claimed,
            Activating,
            Activated,
            Done,
            TakenOver,
            WaitingForTurn,
            Written,
            LocationMoved,
        ];
        let before = |side, kind| {
            all.into_iter()
                .filter(|step| step.before_boundary_for(side, kind))
                .collect::<Vec<_>>()
        };
        let source = vec![
            Preparing,
            Exported,
            Sealed,
            Published,
            WaitingForTurn,
            Written,
        ];
        assert_eq!(before(MoveSide::Source, None), source);
        assert_eq!(before(MoveSide::Source, Some(MoveKind::Archive)), source);
        assert_eq!(
            before(MoveSide::Receiver, None),
            vec![PickedUp, Imported, Staged, Claimed]
        );
        assert_eq!(
            before(MoveSide::Receiver, Some(MoveKind::Restore)),
            vec![PickedUp, Imported, Staged]
        );
        for step in all {
            for side in [MoveSide::Source, MoveSide::Receiver] {
                assert_eq!(
                    step.before_boundary(side),
                    step.before_boundary_for(side, None)
                );
            }
        }
        for step in [WaitingForTurn, Written, LocationMoved] {
            assert!(!step.is_terminal(), "{step:?}");
        }

        // An abort reaches a move receiver at Claimed but not a restore there.
        let f = Fixture::new();
        let mut restore = restore_row("restore");
        restore.step = Claimed;
        f.store.insert_agent_move(&restore).unwrap();
        assert!(!restore.before_boundary());
        assert_eq!(
            f.store
                .request_agent_move_abort("restore", 50)
                .unwrap_err()
                .code,
            "invalid_state"
        );
        assert_eq!(f.store.agent_move("restore").unwrap(), Some(restore));
        let mut mv = checkpoint("move", MoveSide::Receiver);
        mv.agent_id = "agent-2".into();
        mv.step = Claimed;
        mv.abort_requested = None;
        mv.hold = None;
        f.store.insert_agent_move(&mv).unwrap();
        assert!(mv.before_boundary());
        assert!(f
            .store
            .request_agent_move_abort("move", 50)
            .unwrap()
            .abort_requested
            .is_some());
    }

    #[test]
    fn a_restore_at_claimed_keeps_fencing_its_refs_until_activation() {
        let f = Fixture::new();
        let mut restore = restore_row("restore");
        f.store.insert_agent_move(&restore).unwrap();
        for step in [
            MoveStep::PickedUp,
            MoveStep::Imported,
            MoveStep::Staged,
            MoveStep::Claimed,
            MoveStep::Activating,
            MoveStep::Activated,
            MoveStep::Done,
        ] {
            restore.step = step;
            f.store.update_agent_move(&restore).unwrap();
            f.store
                .db
                .with_conn_fenced(|tx| {
                    let fenced = !step.is_terminal() && step != MoveStep::Activated;
                    let own = check_moving_registration(tx, &registration("agent-1"));
                    assert_eq!(own.is_err(), fenced, "{step:?}");
                    let other = check_moving_registration(tx, &registration("other"));
                    assert_eq!(other.is_err(), fenced, "{step:?}");
                    if fenced {
                        assert_eq!(other.unwrap_err().detail, Some(move_detail(&restore)));
                    }
                    Ok(())
                })
                .unwrap();
        }
        // An archive fences its own agent, like any source row, and no one
        // else's refs.
        let mut archive = archive_row("archive");
        archive.agent_id = "agent-2".into();
        f.store.insert_agent_move(&archive).unwrap();
        for step in [
            MoveStep::WaitingForTurn,
            MoveStep::Written,
            MoveStep::LocationMoved,
        ] {
            archive.step = step;
            f.store.update_agent_move(&archive).unwrap();
            f.store
                .db
                .with_conn_fenced(|tx| {
                    assert!(check_moving_registration(tx, &registration("agent-2")).is_err());
                    assert!(check_moving_registration(tx, &registration("other")).is_ok());
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    fn open_slot_cap_and_request_keys_count_every_kind() {
        let f = Fixture::new();
        let archive = archive_row("archive");
        f.store.insert_agent_move(&archive).unwrap();
        assert!(f
            .store
            .insert_agent_move(&checkpoint("second", MoveSide::Receiver))
            .unwrap_err()
            .to_string()
            .contains("agent_move.agent_id"));
        let mut mv = checkpoint("move", MoveSide::Source);
        mv.step = MoveStep::Preparing;
        let refused = f.store.admit_agent_move(&mv, &[]).unwrap_err();
        assert_eq!(refused.code, "move_in_progress");
        assert_eq!(refused.detail, Some(move_detail(&archive)));
        let refused = f
            .store
            .admit_received_move(&checkpoint("received", MoveSide::Receiver))
            .unwrap_err();
        assert_eq!(refused.code, "move_in_progress");
        assert_eq!(
            f.store.list_open_agent_moves().unwrap(),
            vec![archive.clone()]
        );

        for n in 1..4 {
            let mut row = if n % 2 == 0 {
                archive_row(&format!("archive-{n}"))
            } else {
                restore_row(&format!("restore-{n}"))
            };
            row.agent_id = format!("other-{n}");
            f.store.insert_agent_move(&row).unwrap();
        }
        let mut fresh = mv.clone();
        fresh.agent_id = "fresh".into();
        assert_eq!(
            f.store.admit_agent_move(&fresh, &[]).unwrap_err().code,
            "move_cap"
        );
        let mut received = checkpoint("received", MoveSide::Receiver);
        received.agent_id = "fresh".into();
        assert_eq!(
            f.store.admit_received_move(&received).unwrap_err().code,
            "move_cap"
        );

        // The key is unique across kinds, and a replay must match kind and body.
        assert_eq!(
            f.store
                .agent_move_by_request_key(archive.request_key.as_deref().unwrap())
                .unwrap(),
            Some(archive.clone())
        );
        assert!(archive.replays(Some(MoveKind::Archive), archive.request_body.as_ref()));
        assert!(!archive.replays(None, archive.request_body.as_ref()));
        assert!(!archive.replays(Some(MoveKind::Restore), archive.request_body.as_ref()));
        assert!(!archive.replays(Some(MoveKind::Archive), Some(&json!({}))));
        let mut same_key = fresh;
        same_key.request_key = archive.request_key.clone();
        same_key.request_body = archive.request_body.clone();
        assert_eq!(
            f.store.admit_agent_move(&same_key, &[]).unwrap_err().code,
            "request_key_reused"
        );
        assert_eq!(f.store.list_open_agent_moves().unwrap().len(), 4);
    }

    #[test]
    fn move_only_reads_leave_out_archive_and_restore_rows() {
        let f = Fixture::new();
        view_agent(&f);
        let mv = view_row();
        f.store.insert_agent_move(&mv).unwrap();
        let views = |store: &RegistryStore| {
            (
                store
                    .read(|conn| where_moves(conn, "agent_00000001"))
                    .unwrap(),
                store.moves_view().unwrap(),
                store.move_status_view("cut").unwrap(),
                store.list_agent_moves().unwrap(),
                store.agent_move_snapshot("cut").unwrap(),
            )
        };
        let before = views(&f.store);
        assert!(before.0 .0.is_some() && before.2.is_some() && before.4.is_some());

        let mut archive = archive_row("archive");
        archive.agent_id = "agent_00000001".into();
        archive.step = MoveStep::Released;
        let mut restore = restore_row("restore");
        restore.agent_id = "agent_00000002".into();
        restore.step = MoveStep::Claimed;
        f.store.insert_agent_move(&archive).unwrap();
        f.store.insert_agent_move(&restore).unwrap();

        assert_eq!(views(&f.store), before);
        assert_eq!(
            f.store
                .read(|conn| where_moves(conn, "agent_00000002"))
                .unwrap(),
            (None, vec![], vec![], vec![])
        );
        for cut in ["archive", "restore"] {
            assert_eq!(f.store.agent_move_snapshot(cut).unwrap(), None);
            assert_eq!(f.store.move_status_view(cut).unwrap(), None);
        }
        assert_eq!(f.store.agent_move("archive").unwrap(), Some(archive));
        assert_eq!(
            f.store.agent_move("restore").unwrap(),
            Some(restore.clone())
        );
        assert_eq!(f.store.list_open_agent_moves().unwrap(), vec![mv, restore]);
    }
}
