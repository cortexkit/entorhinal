//! Machine-local state for the hub log and KV bucket.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use crate::{
    shared_entry::decode_error,
    sql_integer::{optional_unsigned, to_i64, unsigned},
    RegistryError, RegistryStore,
};

fn check_hub_catalog_install(conn: &Connection, key: &str) -> Result<(), RegistryError> {
    let (pins, old_selection): (Option<String>, Option<String>) = conn.query_row(
        "SELECT json_extract(continuation,'$.catalog_install_pins'),
                json_extract(continuation,'$.install_replan.selection')
         FROM hub_attempt WHERE request_key=?1 AND step='local:catalog.install_target_set'",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let pins = if let Some(pins) = pins {
        serde_json::from_str(&pins).map_err(decode_error)?
    } else if let Some(selection) = old_selection {
        let selection: crate::catalog_install_target::InstallSelection =
            serde_json::from_str(&selection).map_err(decode_error)?;
        selection.closure
    } else {
        return Ok(());
    };
    crate::catalog_install_target::require_unblocked_pins(conn, &pins)
}

// NULL hub_log_base leaves a legacy store on its current backend. Zero is a
// real base: a hub log started without engram history.
pub(crate) const V26_HUB_STORE: &str = r#"
ALTER TABLE identity_log_state ADD COLUMN hub_log_base INTEGER NULL CHECK(hub_log_base >= 0);
ALTER TABLE identity_log_state ADD COLUMN hub_ready INTEGER NOT NULL DEFAULT 0
    CHECK(hub_ready IN (0,1) AND (hub_ready = 0 OR hub_log_base IS NOT NULL));
-- The freeze records both the migration id and whether the marker is pending or applied.
ALTER TABLE identity_log_state ADD COLUMN engram_frozen TEXT NULL;
ALTER TABLE identity_log_state ADD COLUMN hub_quieting INTEGER NOT NULL DEFAULT 0 CHECK(hub_quieting IN (0,1));
ALTER TABLE identity_log_state ADD COLUMN enable_id TEXT NULL;
ALTER TABLE identity_log_state ADD COLUMN enable_snapshot_digest TEXT NULL;

ALTER TABLE agent_move ADD COLUMN receiver_decision TEXT NULL
    CHECK(receiver_decision IS NULL OR (side = 'receiver' AND receiver_decision IN ('abort','activate')));

CREATE TABLE role_gen_high_water (
    role TEXT PRIMARY KEY NOT NULL,
    gen INTEGER NOT NULL CHECK(gen > 0)
);

-- Refusing a revision marks the key without throwing away its last accepted
-- value. Watch liveness and lease timing are never restored from these rows.
CREATE TABLE hub_kv_cache (
    key TEXT PRIMARY KEY NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0),
    accepted_revision INTEGER NULL CHECK(accepted_revision > 0 AND accepted_revision <= revision),
    value BLOB NULL CHECK(value IS NULL OR accepted_revision IS NOT NULL),
    body TEXT NULL CHECK(body IS NULL OR value IS NOT NULL),
    read_at_ms INTEGER NULL,
    integrity_failed INTEGER NOT NULL CHECK(integrity_failed IN (0,1))
);

CREATE TABLE hub_log_writer (
    position INTEGER PRIMARY KEY CHECK(position > 0),
    entry_id TEXT NOT NULL UNIQUE,
    box TEXT NOT NULL,
    episode INTEGER NOT NULL CHECK(episode >= 0)
);

CREATE TABLE hub_attempt (
    request_key TEXT PRIMARY KEY NOT NULL,
    params_digest TEXT NOT NULL,
    key TEXT NOT NULL,
    expected INTEGER NOT NULL CHECK(expected >= 0),
    value BLOB NOT NULL,
    step TEXT NOT NULL,
    continuation TEXT NULL,
    outcome TEXT NULL,
    outcome_op_id TEXT NULL CHECK((outcome IS NULL) = (outcome_op_id IS NULL)),
    outcome_at_ms INTEGER NULL CHECK((outcome IS NULL) = (outcome_at_ms IS NULL))
);
CREATE INDEX hub_attempt_retention ON hub_attempt(outcome_at_ms) WHERE outcome_at_ms IS NOT NULL;

CREATE TABLE hub_attempt_send (
    request_key TEXT NOT NULL REFERENCES hub_attempt(request_key) ON DELETE CASCADE,
    op_id TEXT NOT NULL,
    sent_at_ms INTEGER NOT NULL CHECK(sent_at_ms >= 0),
    process TEXT NOT NULL,
    PRIMARY KEY(request_key, op_id)
);
CREATE INDEX hub_attempt_send_by_op ON hub_attempt_send(op_id);

CREATE TABLE hub_local_reply (
    request_key TEXT PRIMARY KEY NOT NULL,
    params_digest TEXT NOT NULL,
    reply TEXT NOT NULL
);

CREATE TABLE hub_anchor (
    box TEXT NOT NULL,
    key_version TEXT NOT NULL,
    pub BLOB NOT NULL,
    episode INTEGER NOT NULL CHECK(episode >= 0),
    PRIMARY KEY(box, episode, key_version)
);

-- Membership is replayed from the hub journal, not included in snapshots.
CREATE TABLE hub_membership (
    position INTEGER PRIMARY KEY CHECK(position > 0),
    kind TEXT NOT NULL,
    body TEXT NOT NULL
);

-- For a join wrap, the rows sharing its request id give exactly the epochs
-- carried by that wrap, even after a later import supplies another source.
CREATE TABLE hub_held_epoch (
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    source_kind TEXT NOT NULL CHECK(source_kind IN ('mint','join')),
    source_id TEXT NOT NULL,
    PRIMARY KEY(epoch, source_kind, source_id)
);
CREATE INDEX hub_held_epoch_by_source ON hub_held_epoch(source_kind, source_id, epoch);

CREATE TABLE hub_epoch_status (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    state TEXT NOT NULL CHECK(state IN ('pending','committed')),
    mint_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0)
);
"#;

/// Stores already on a hub log before `hub_ready` was ever set started at 0.
/// Only mark a store settled when no join is in flight, so upgrades from 0.1.184
/// can read their install set offline while joining stores keep refusing.
/// Also creates `removed_project`: a machine-local, journal-derived projection
/// of removed project names and removal times. It is not a shared wire table
/// (older peers reject unknown shared tables), and open backfills it from the
/// journal when this migration first runs.
pub(crate) const V74_HUB_READY: &str = "UPDATE identity_log_state
     SET hub_ready = 1
   WHERE id = 1
     AND state = 'enabled'
     AND hub_log_base IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM pending_join);
CREATE TABLE removed_project (
    project_id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    removed_at_ms INTEGER NOT NULL
);";

const ATTEMPT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
/// A held role is renewed every 20 seconds, and no caller asks for an old
/// renewal's result again. Kept for a week, they were most of this table.
const RENEWAL_RETENTION_MS: i64 = 60 * 60 * 1_000;
/// Bounds the write transaction of one pass over a table that has collected
/// a week of renewals.
const RENEWALS_PER_PRUNE: i64 = 2_000;

pub(crate) const V30_HUB_MOVE: &str = r#"
CREATE TABLE hub_log_entry (
    position INTEGER PRIMARY KEY,
    bytes BLOB NOT NULL
);
ALTER TABLE identity_log_state ADD COLUMN installed_hub_id TEXT NULL;
ALTER TABLE identity_log_state ADD COLUMN hub_move_hold_until_ms INTEGER NULL;
CREATE TABLE hub_move_admission (
    request_key TEXT PRIMARY KEY NOT NULL,
    hold_until_ms INTEGER NOT NULL
);
CREATE TABLE hub_committed_epoch (
    id INTEGER PRIMARY KEY CHECK(id=1),
    value BLOB NOT NULL,
    body TEXT NOT NULL
);
INSERT INTO hub_committed_epoch SELECT 1,value,body FROM hub_kv_cache
 WHERE key='epoch' AND value IS NOT NULL AND json_extract(body,'$.state')='committed';
CREATE TABLE hub_seed_epoch_marker (
    id INTEGER PRIMARY KEY CHECK(id=1),
    hub_id TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    own_mint TEXT NULL
);
CREATE TABLE hub_epoch_requeue (removal TEXT PRIMARY KEY NOT NULL);
"#;

pub(crate) const V78_HUB_MOVE_HOLD_KEY: &str =
    "ALTER TABLE identity_log_state ADD COLUMN hub_move_hold_key TEXT NULL;";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAnchor {
    pub box_id: String,
    pub episode: u64,
    pub version: String,
    pub public_key: Vec<u8>,
}

pub struct HubMembershipScan {
    pub through: u64,
    pub candidates: Vec<(u64, Vec<u8>)>,
}

pub struct HubMembershipRead {
    pub hub_id: String,
    pub base: Option<i64>,
    pub applied: i64,
    pub anchors: Vec<HubAnchor>,
    pub scan: HubMembershipScan,
    /// The id of the first hub log entry, once this store has applied it.
    pub fleet: Option<String>,
}

fn membership_scan(conn: &Connection) -> rusqlite::Result<HubMembershipScan> {
    let mut rows =
        conn.prepare("SELECT sequence,candidate FROM hub_membership_scan ORDER BY sequence")?;
    let mut scan = HubMembershipScan {
        through: 0,
        candidates: Vec::new(),
    };
    for row in rows.query_map([], |row| {
        Ok((unsigned(row, 0)?, row.get::<_, Option<Vec<u8>>>(1)?))
    })? {
        let (sequence, candidate) = row?;
        scan.through = sequence;
        if let Some(candidate) = candidate {
            scan.candidates.push((sequence, candidate));
        }
    }
    Ok(scan)
}

/// A scan row for the first sequence marks a scan that records `member.vouch`.
/// Older builds delete that row when they move the cursor. The first log entry
/// starts the fleet's snapshot, so an older build has no membership entry to
/// keep there either.
const VOUCH_SCAN_MARK: i64 = 1;

fn save_scan_cursor(tx: &Transaction<'_>, through: i64) -> rusqlite::Result<()> {
    for sequence in [VOUCH_SCAN_MARK, through] {
        tx.execute(
            "INSERT INTO hub_membership_scan(sequence,candidate) VALUES(?1,NULL)
             ON CONFLICT(sequence) DO NOTHING",
            [sequence],
        )?;
    }
    Ok(())
}

pub(crate) fn membership_anchors(conn: &Connection) -> rusqlite::Result<Vec<HubAnchor>> {
    conn.prepare("SELECT box,episode,key_version,pub FROM hub_anchor")?
        .query_map([], |r| {
            Ok(HubAnchor {
                box_id: r.get(0)?,
                episode: unsigned(r, 1)?,
                version: r.get(2)?,
                public_key: r.get(3)?,
            })
        })?
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubOwnMint {
    pub epoch: u64,
    pub mint_id: String,
    pub committed: bool,
    pub revision: u64,
}

pub enum HubEpochSource<'a> {
    Mint(&'a str),
    Join(&'a str),
}

impl HubEpochSource<'_> {
    fn parts(&self) -> (&'static str, &str) {
        match self {
            Self::Mint(id) => ("mint", id),
            Self::Join(id) => ("join", id),
        }
    }
}

/// One computer's signed statement of another computer's fleet-record keys. It
/// is also the `shared_ops` token a build lists once it can read the entry.
pub const MEMBER_VOUCH: &str = "member.vouch";

pub const MEMBERSHIP_OPS: &[&str] = &[
    "member.key",
    "member.removed",
    "member.admitted",
    MEMBER_VOUCH,
];

pub(crate) fn record_log_writer(
    tx: &Transaction<'_>,
    entry: &crate::remote_apply::RemoteEntry,
    episode: u64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO hub_log_writer(position,entry_id,box,episode) VALUES(?1,?2,?3,?4)",
        params![
            entry.position,
            entry.entry_id,
            entry.author,
            to_i64(episode)?
        ],
    )?;
    Ok(())
}

pub(crate) fn retain_hub_log_entry(
    tx: &Transaction<'_>,
    position: i64,
    bytes: &[u8],
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO hub_log_entry(position,bytes) VALUES(?1,?2)",
        params![position, bytes],
    )?;
    Ok(())
}

/// Served by the `registry_journal_log_position` index; a plan test keeps it so.
pub(crate) const FLEET_IDENTITY_SQL: &str =
    "SELECT entry_id FROM registry_journal WHERE origin='log' AND log_position=?1+1 ORDER BY seq DESC LIMIT 1";

/// Served by the `registry_journal_entry_id` index; a plan test keeps it so.
pub(crate) const JOURNAL_LOG_POSITION_SQL: &str =
    "SELECT log_position FROM registry_journal WHERE entry_id=?1 AND log_position IS NOT NULL";

/// Read the same first entry ID used to name the fleet on the wire, from the
/// verified journal. The hub's first position is after any migrated prefix.
pub(crate) fn fleet_identity(conn: &Connection) -> rusqlite::Result<Option<String>> {
    let base: Option<i64> = conn.query_row(
        "SELECT hub_log_base FROM identity_log_state WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    base.map(|base| conn.query_row(FLEET_IDENTITY_SQL, [base], |r| r.get(0)))
        .transpose()
}

impl RegistryStore {
    /// Record that initial hub catch-up has reached the hub head once. Returns
    /// true only when this call flipped `hub_ready` from 0 to 1. A hub log
    /// reinstall, hub join reset or store adoption resets it to 0.
    pub fn mark_hub_ready(&self) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE identity_log_state SET hub_ready = 1
                     WHERE id = 1 AND state = 'enabled' AND hub_log_base IS NOT NULL AND hub_ready = 0",
                    [],
                )
                .map(|rows| rows > 0)
            })
            .map_err(RegistryError::Store)
    }

    pub fn hub_log_wire_complete(&self) -> Result<bool, RegistryError> {
        self.read(log_wire_complete)
    }

    pub fn hub_log_wire(&self, position: i64) -> Result<Option<Vec<u8>>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT bytes FROM hub_log_entry WHERE position=?1",
                [position],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn backfill_hub_log_wire(
        &self,
        position: i64,
        entry_id: &str,
        writer: &str,
        episode: u64,
        bytes: &[u8],
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let matches: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM hub_log_writer
                 WHERE position=?1 AND entry_id=?2 AND box=?3 AND episode=?4)",
                    params![position, entry_id, writer, to_i64(episode)?],
                    |row| row.get(0),
                )?;
                if !matches {
                    return Ok(false);
                }
                let stored: Option<Vec<u8>> = tx
                    .query_row(
                        "SELECT bytes FROM hub_log_entry WHERE position=?1",
                        [position],
                        |row| row.get(0),
                    )
                    .optional()?;
                if let Some(stored) = stored {
                    return Ok(stored == bytes);
                }
                retain_hub_log_entry(tx, position, bytes)?;
                Ok(true)
            })
            .map_err(RegistryError::Store)
    }
}

pub(crate) fn log_wire_complete(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT COALESCE(last_applied_position - hub_log_base = (
             SELECT COUNT(*) FROM hub_log_entry
              WHERE position > hub_log_base AND position <= last_applied_position
         ), state = 'disabled') FROM identity_log_state WHERE id=1",
        [],
        |row| row.get(0),
    )
}

pub(crate) fn agent_creator(
    conn: &Connection,
    id: &str,
    through: i64,
) -> rusqlite::Result<Option<(String, u64)>> {
    conn.query_row(
        "SELECT w.box,w.episode FROM registry_journal j JOIN hub_log_writer w
           ON w.position=j.log_position AND w.entry_id=j.entry_id
          WHERE j.op='agent.create' AND json_extract(j.payload_json,'$.entry.agent_id')=?1 AND w.position<=?2
          ORDER BY w.position LIMIT 1",
        params![id, through],
        |row| Ok((row.get(0)?, unsigned(row, 1)?)),
    )
    .optional()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubKvCached {
    pub revision: u64,
    pub accepted_revision: Option<u64>,
    pub value: Option<Vec<u8>>,
    pub body: Option<Value>,
    pub read_at_ms: Option<i64>,
    pub integrity_failed: bool,
}

pub(crate) fn kv_cached(conn: &Connection, key: &str) -> rusqlite::Result<Option<HubKvCached>> {
    conn.query_row(
        "SELECT revision,accepted_revision,value,body,read_at_ms,integrity_failed
           FROM hub_kv_cache WHERE key=?1",
        [key],
        decode_kv_cached,
    )
    .optional()
}

fn decode_kv_cached(row: &rusqlite::Row<'_>) -> rusqlite::Result<HubKvCached> {
    let body = row.get::<_, Option<String>>(3)?;
    Ok(HubKvCached {
        revision: unsigned(row, 0)?,
        accepted_revision: optional_unsigned(row, 1)?,
        value: row.get(2)?,
        body: body
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(decode_error)?,
        read_at_ms: row.get(4)?,
        integrity_failed: row.get(5)?,
    })
}

pub(crate) fn replay_membership(
    tx: &Transaction<'_>,
    kind: &str,
    body: &Value,
    position: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO hub_membership(position,kind,body) VALUES(?1,?2,?3)",
        params![position, kind, body.to_string()],
    )?;
    Ok(())
}

/// Only applied membership records prove membership here. Peer pairing and
/// the discovery scan can include computers outside the installed fleet.
pub(crate) fn active_hub_members(conn: &Connection) -> rusqlite::Result<BTreeSet<String>> {
    let mut statement = conn.prepare(
        "SELECT kind,json_extract(body,'$.box_id') FROM hub_membership,identity_log_state s
         WHERE s.id=1 AND s.state!='disabled' AND s.installed_hub_id IS NOT NULL
           AND position > s.hub_log_base AND position <= s.last_applied_position
           AND kind IN ('member.key','member.admitted','member.removed') ORDER BY position",
    )?;
    let mut rows = statement.query([])?;
    let mut members = BTreeSet::new();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let machine: String = row.get(1)?;
        if kind == "member.removed" {
            members.remove(&machine);
        } else {
            members.insert(machine);
        }
    }
    Ok(members)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAttemptWrite {
    pub request_key: String,
    pub params_digest: String,
    pub key: String,
    pub expected: u64,
    pub value: Vec<u8>,
    pub step: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAttemptSend {
    pub op_id: String,
    /// Monotonic milliseconds, usable only for a send from the current process.
    pub sent_at_ms: u64,
    /// An identifier unique to this process lifetime, not a reusable OS PID.
    pub process: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAttemptOutcome {
    pub op_id: String,
    pub value: Value,
    /// Wall-clock milliseconds so retention is measured across restarts.
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAttempt {
    pub write: HubAttemptWrite,
    pub op_ids: Vec<HubAttemptSend>,
    pub outcome: Option<HubAttemptOutcome>,
}

pub struct CatalogUseAttempt {
    pub attempt: HubAttempt,
    pub incarnation: String,
    pub now: i64,
}

fn load_attempt(conn: &Connection, request_key: &str) -> rusqlite::Result<Option<HubAttempt>> {
    let mut attempt = conn
        .query_row(
            "SELECT params_digest,key,expected,value,step,outcome,outcome_op_id,outcome_at_ms
             FROM hub_attempt WHERE request_key=?1",
            [request_key],
            |row| {
                let outcome = row
                    .get::<_, Option<String>>(5)?
                    .map(|value| {
                        Ok::<_, rusqlite::Error>(HubAttemptOutcome {
                            op_id: row.get(6)?,
                            value: serde_json::from_str(&value).map_err(decode_error)?,
                            recorded_at_ms: row.get(7)?,
                        })
                    })
                    .transpose()?;
                Ok(HubAttempt {
                    write: HubAttemptWrite {
                        request_key: request_key.into(),
                        params_digest: row.get(0)?,
                        key: row.get(1)?,
                        expected: unsigned(row, 2)?,
                        value: row.get(3)?,
                        step: row.get(4)?,
                    },
                    op_ids: Vec::new(),
                    outcome,
                })
            },
        )
        .optional()?;
    if let Some(attempt) = &mut attempt {
        let mut stmt = conn.prepare(
            "SELECT op_id,sent_at_ms,process FROM hub_attempt_send WHERE request_key=?1 ORDER BY op_id",
        )?;
        attempt.op_ids = stmt
            .query_map([request_key], |row| {
                Ok(HubAttemptSend {
                    op_id: row.get(0)?,
                    sent_at_ms: unsigned(row, 1)?,
                    process: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
    }
    Ok(attempt)
}

fn attempts_by_op(conn: &Connection, op_id: &str) -> rusqlite::Result<Vec<HubAttempt>> {
    let mut stmt = conn
        .prepare("SELECT request_key FROM hub_attempt_send WHERE op_id=?1 ORDER BY request_key")?;
    let keys = stmt
        .query_map([op_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    keys.iter()
        .map(|key| load_attempt(conn, key)?.ok_or(rusqlite::Error::QueryReturnedNoRows))
        .collect()
}

pub(crate) fn record_attempt_outcome(
    tx: &Transaction<'_>,
    write: &HubAttemptWrite,
    outcome: &HubAttemptOutcome,
) -> rusqlite::Result<bool> {
    // A publish can land after its replacement was saved with new encrypted
    // bytes. Match the target, step and sent op id, not the latest bytes.
    let changed = tx.execute(
        "UPDATE hub_attempt SET outcome=?6,outcome_op_id=?7,outcome_at_ms=?8
         WHERE request_key=?1 AND params_digest=?2 AND key=?3 AND expected=?4 AND step=?5
         AND outcome IS NULL
         AND EXISTS(SELECT 1 FROM hub_attempt_send WHERE request_key=?1 AND op_id=?7)",
        params![
            write.request_key,
            write.params_digest,
            write.key,
            to_i64(write.expected)?,
            write.step,
            serde_json::to_string(&outcome.value).map_err(decode_error)?,
            outcome.op_id,
            outcome.recorded_at_ms,
        ],
    )?;
    if changed == 1 {
        let refusal = match outcome.value["status"].as_str() {
            Some("refused") => Some(outcome.value.clone()),
            Some("head_moved") => Some(serde_json::json!({
                "code":"head_moved", "message":"hub log position is occupied",
            })),
            Some("superseded") => Some(serde_json::json!({
                "code":"hub_write_superseded", "message":"a newer hub revision replaced the expected value",
                "detail":{"op_id":outcome.op_id,"revision":outcome.value["revision"]},
            })),
            _ => None,
        };
        if let Some(refusal) = refusal {
            let fence: Option<String> = tx.query_row(
                "SELECT json_extract(continuation,'$.review_fence') FROM hub_attempt WHERE request_key=?1",
                [&write.request_key], |row| row.get(0),
            )?;
            if let Some(fence) = fence {
                let fence: crate::catalog_review_v2::ReviewFence =
                    serde_json::from_str(&fence).map_err(decode_error)?;
                fence.refuse(tx, &refusal, outcome.recorded_at_ms)?;
            }
        }
    }
    Ok(changed == 1)
}

fn save_attempt(
    tx: &Transaction<'_>,
    write: &HubAttemptWrite,
    send: &HubAttemptSend,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO hub_attempt(request_key,params_digest,key,expected,value,step)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(request_key) DO UPDATE SET
             key=excluded.key,expected=excluded.expected,value=excluded.value,step=excluded.step,
             outcome=NULL,outcome_op_id=NULL,outcome_at_ms=NULL",
        params![
            write.request_key,
            write.params_digest,
            write.key,
            to_i64(write.expected)?,
            write.value,
            write.step
        ],
    )?;
    // Keep the first send's clock and process. A later resend must not
    // extend the time that a lease can be held for the same op id.
    tx.execute(
        "INSERT INTO hub_attempt_send(request_key,op_id,sent_at_ms,process) VALUES(?1,?2,?3,?4)
         ON CONFLICT(request_key,op_id) DO NOTHING",
        params![
            write.request_key,
            send.op_id,
            to_i64(send.sent_at_ms)?,
            send.process
        ],
    )?;
    Ok(())
}

const OPEN_HUB_ATTEMPTS: &str = "SELECT request_key FROM hub_attempt WHERE outcome IS NULL
    AND substr(step,1,length(?1))=?1 ORDER BY request_key";

pub(crate) fn hub_local_reply(
    conn: &Connection,
    key: &str,
    digest: &str,
) -> Result<Option<Vec<u8>>, RegistryError> {
    let row = conn
        .query_row(
            "SELECT params_digest,reply FROM hub_local_reply WHERE request_key=?1",
            [key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    match row {
        Some((saved, _)) if saved != digest => Err(crate::mutations::domain(
            "request_key_conflict",
            "request key has different arguments",
        )),
        Some((_, reply)) => Ok(Some(reply.into_bytes())),
        None => Ok(None),
    }
}

impl RegistryStore {
    pub fn hub_created_agent(
        &self,
        request_key: &str,
    ) -> Result<Option<(i64, crate::agent::AgentRow)>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT j.seq + MAX(0, COALESCE(json_array_length(CAST(j.entry AS TEXT),'$.agents'),0) - 1),
                        json_extract(j.payload_json,'$.entry.row') FROM registry_journal j
                   JOIN hub_attempt_send s ON s.op_id=j.entry_id
                   JOIN hub_log_writer w ON w.position=j.log_position AND w.entry_id=j.entry_id
                  WHERE s.request_key=?1 AND j.op='agent.create' LIMIT 1",
                [request_key],
                |row| {
                    let body: String = row.get(1)?;
                    Ok((
                        row.get(0)?,
                        serde_json::from_str(&body).map_err(decode_error)?,
                    ))
                },
            )
            .optional()
        })
    }

    pub fn hub_agent_creator(&self, id: &str) -> Result<Option<(String, u64)>, RegistryError> {
        self.hub_agent_creator_through(id, i64::MAX)
    }

    pub fn hub_agent_creator_through(
        &self,
        id: &str,
        through: i64,
    ) -> Result<Option<(String, u64)>, RegistryError> {
        self.read(|conn| agent_creator(conn, id, through))
    }

    /// Like `hub_agent_creator_through`, count only verified creates, not
    /// agents imported from a snapshot. A later write doesn't change the maker.
    pub fn hub_live_creates_in_earlier_episodes(
        &self,
        maker: &str,
        episode: u64,
    ) -> Result<Vec<(String, u64)>, RegistryError> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "WITH creates AS (
                     SELECT a.agent_id,w.box,w.episode,
                            ROW_NUMBER() OVER (PARTITION BY a.agent_id ORDER BY w.position) AS ord
                       FROM registry_journal j JOIN hub_log_writer w
                         ON w.position=j.log_position AND w.entry_id=j.entry_id
                       JOIN agent a ON a.agent_id=json_extract(j.payload_json,'$.entry.agent_id')
                      WHERE j.op='agent.create' AND a.terminal_reason IS NULL
                        AND w.position <= (SELECT last_applied_position FROM identity_log_state WHERE id=1)
                 ) SELECT agent_id,episode FROM creates WHERE ord=1 AND box=?1 AND episode<?2
                   ORDER BY agent_id",
            )?;
            let rows = statement.query_map(params![maker,to_i64(episode)?], |row| {
                Ok((row.get(0)?, unsigned(row, 1)?))
            })?;
            rows.collect()
        })
    }

    pub fn hub_kv_cached(&self, key: &str) -> Result<Option<HubKvCached>, RegistryError> {
        self.read(|conn| kv_cached(conn, key))
    }

    pub fn hub_kv_residence_rows(&self) -> Result<Vec<(String, HubKvCached)>, RegistryError> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT revision,accepted_revision,value,body,read_at_ms,integrity_failed,key
                   FROM hub_kv_cache
                  WHERE key LIKE 'residence.%' AND integrity_failed = 0 AND body IS NOT NULL
                  ORDER BY key",
            )?;
            let mut rows = statement.query([])?;
            let mut residences = Vec::new();
            while let Some(row) = rows.next()? {
                let key: String = row.get(6)?;
                if let Some(agent_id) = key.strip_prefix("residence.") {
                    residences.push((agent_id.to_owned(), decode_kv_cached(row)?));
                }
            }
            Ok(residences)
        })
    }

    pub fn hub_own_mint(&self) -> Result<Option<HubOwnMint>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT epoch,mint_id,state,revision FROM hub_epoch_status WHERE id=1",
                [],
                |row| {
                    Ok(HubOwnMint {
                        epoch: unsigned(row, 0)?,
                        mint_id: row.get(1)?,
                        committed: row.get::<_, String>(2)? == "committed",
                        revision: unsigned(row, 3)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn record_hub_own_mint(&self, mint: &HubOwnMint) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO hub_epoch_status(id,epoch,state,mint_id,revision) VALUES(1,?1,?2,?3,?4)
                 ON CONFLICT(id) DO UPDATE SET epoch=?1,state=?2,mint_id=?3,revision=?4
                 WHERE hub_epoch_status.revision<=?4",
                params![to_i64(mint.epoch)?, if mint.committed { "committed" } else { "pending" }, mint.mint_id, to_i64(mint.revision)?],
            )?;
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn clear_hub_own_mint(&self, epoch: u64, mint_id: &str) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM hub_epoch_status WHERE id=1 AND epoch=?1 AND mint_id=?2",
                    params![to_i64(epoch)?, mint_id],
                )?;
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    pub fn record_hub_held_epochs(
        &self,
        source: HubEpochSource<'_>,
        epochs: &[u64],
    ) -> Result<(), RegistryError> {
        let (kind, id) = source.parts();
        self.db
            .with_conn_fenced(|tx| {
                for epoch in epochs {
                    tx.execute(
                        "INSERT INTO hub_held_epoch(epoch,source_kind,source_id) VALUES(?1,?2,?3)
                     ON CONFLICT(epoch,source_kind,source_id) DO NOTHING",
                        params![to_i64(*epoch)?, kind, id],
                    )?;
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    /// Each join row names an epoch actually carried by that join wrap.
    pub fn hub_holds_epoch(&self, epoch: u64, mint_id: &str) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM hub_held_epoch WHERE epoch=?1 AND
                            (source_kind='join' OR (source_kind='mint' AND source_id=?2)))",
                params![to_i64(epoch)?, mint_id],
                |row| row.get(0),
            )
        })
    }

    pub fn hub_has_epoch(&self, epoch: u64) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM hub_held_epoch WHERE epoch=?1)",
                [to_i64(epoch)?],
                |row| row.get(0),
            )
        })
    }

    /// Install a verified value (or an allowed delete with no body). A refusal
    /// advances the observed revision but preserves the previously accepted value.
    pub fn record_hub_kv(
        &self,
        key: &str,
        revision: u64,
        accepted: Option<(&[u8], Option<&Value>)>,
        now: i64,
    ) -> Result<bool, RegistryError> {
        self.record_hub_kv_with_reseed(key, revision, accepted, now, None)
    }

    pub fn record_hub_epoch_after_reseed(
        &self,
        revision: u64,
        value: &[u8],
        body: &Value,
        now: i64,
        race: &crate::hub_move::HubEpochReseedRace,
    ) -> Result<bool, RegistryError> {
        self.record_hub_kv_with_reseed(
            "epoch",
            revision,
            Some((value, Some(body))),
            now,
            Some(race),
        )
    }

    fn record_hub_kv_with_reseed(
        &self,
        key: &str,
        revision: u64,
        accepted: Option<(&[u8], Option<&Value>)>,
        now: i64,
        race: Option<&crate::hub_move::HubEpochReseedRace>,
    ) -> Result<bool, RegistryError> {
        self.with_where_hub_changes(key, |tx| {
            if let Some((value, body)) = accepted {
                if let Some(race) = race {
                    if !crate::hub_move::seed_mint_matches(tx, race.base, &race.mint_id)? {
                        return Ok(false);
                    }
                }
                let updated = tx.execute(
                    "INSERT INTO hub_kv_cache(key,revision,accepted_revision,value,body,read_at_ms,integrity_failed)
                     VALUES(?1,?2,?2,?3,?4,?5,0)
                     ON CONFLICT(key) DO UPDATE SET revision=?2,accepted_revision=?2,value=?3,body=?4,read_at_ms=?5,integrity_failed=0
                      WHERE revision<?2 OR (revision=?2 AND integrity_failed=0
                        AND (accepted_revision IS NOT revision OR value=?3))",
                    params![key, to_i64(revision)?, value, body.map(Value::to_string), now],
                )? != 0;
                if updated {
                    if let (Some(role), Some(gen)) = (key.strip_prefix("role."), body.and_then(|v| v["gen"].as_i64())) {
                        crate::role_cache::raise_gen(tx, role, gen)?;
                    }
                    if let Some(body) = body.filter(|body| key == "epoch" && body["state"] == "committed") {
                        tx.execute(
                            "INSERT INTO hub_committed_epoch VALUES(1,?1,?2)
                             ON CONFLICT(id) DO UPDATE SET value=excluded.value, body=excluded.body",
                            params![value, body.to_string()],
                        )?;
                        if let Some(race) = race {
                            for removal in &race.removals {
                                tx.execute("INSERT OR IGNORE INTO hub_epoch_requeue VALUES(?1)", [removal.to_string()])?;
                            }
                        }
                        if let Some(epoch) = body["e"].as_u64() {
                            tx.execute("DELETE FROM hub_seed_epoch_marker WHERE epoch<?1", [to_i64(epoch)?])?;
                        }
                    }
                }
                Ok(updated)
            } else {
                Ok(tx.execute(
                    "INSERT INTO hub_kv_cache(key,revision,integrity_failed,read_at_ms) VALUES(?1,?2,1,?3)
                     ON CONFLICT(key) DO UPDATE SET revision=?2,integrity_failed=1
                     WHERE revision<?2 OR (revision=?2 AND integrity_failed=0)",
                    params![key, to_i64(revision)?, now],
                )? != 0)
            }
        })
        .map_err(RegistryError::Store)
    }

    /// Rebase an accepted `hub_kv_cache` row down to `revision` after the hub
    /// replayed a verified lower revision and the caller proved no authority
    /// state rolled back (for example a lost role lease renewal or this
    /// computer's own node record after an unsynced hub power loss).
    ///
    /// Compare-and-swaps against `expected_old_revision` so a concurrent newer
    /// revision is never overwritten, and never lowers `role_gen_floor`.
    pub fn rebase_hub_kv(
        &self,
        key: &str,
        expected_old_revision: u64,
        revision: u64,
        value: &[u8],
        body: &Value,
        now: i64,
    ) -> Result<bool, RegistryError> {
        if revision >= expected_old_revision {
            return Ok(false);
        }
        self.with_where_hub_changes(key, |tx| {
            let expected_old = to_i64(expected_old_revision)?;
            let next_rev = to_i64(revision)?;
            let updated = tx.execute(
                "UPDATE hub_kv_cache
                    SET revision=?3, accepted_revision=?3, value=?4, body=?5,
                        read_at_ms=?6, integrity_failed=0
                  WHERE key=?1 AND revision=?2 AND accepted_revision=?2 AND integrity_failed=0",
                params![key, expected_old, next_rev, value, body.to_string(), now],
            )? != 0;
            if updated && (key.starts_with("node.") || key.starts_with("nodehold.")) {
                // Drop orphaned self-advertisement and receiver-hold attempts
                // recorded against `>= next_rev` before the hub crash so the
                // next publish writes cleanly instead of replaying a lost write.
                tx.execute(
                    "DELETE FROM hub_attempt
                      WHERE key=?1 AND expected>=?2 AND continuation IS NULL
                        AND step IN ('node.advertise', 'nodehold.publish')",
                    params![key, next_rev],
                )?;
            }
            Ok(updated)
        })
        .map_err(RegistryError::Store)
    }

    /// A held revision is neither accepted nor refused. Keep the last accepted
    /// value for judgement when replay or a roster change makes this one verifiable.
    pub fn hold_hub_kv(&self, key: &str, revision: u64) -> Result<(), RegistryError> {
        self.with_where_hub_changes(key, |tx| {
            tx.execute(
                "INSERT INTO hub_kv_cache(key,revision,integrity_failed) VALUES(?1,?2,0)
                 ON CONFLICT(key) DO UPDATE SET revision=?2,integrity_failed=0
                 WHERE revision<?2",
                params![key, to_i64(revision)?],
            )?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    pub fn open_hub_attempts(&self, step_prefix: &str) -> Result<Vec<HubAttempt>, RegistryError> {
        self.read(|conn| {
            let mut stmt = conn.prepare(OPEN_HUB_ATTEMPTS)?;
            let keys = stmt.query_map([step_prefix], |row| row.get::<_, String>(0))?;
            let mut rows = Vec::new();
            for key in keys {
                if let Some(row) = load_attempt(conn, &key?)? {
                    rows.push(row);
                }
            }
            Ok(rows)
        })
    }

    pub fn open_catalog_use_attempts(
        &self,
        agent: &str,
    ) -> Result<Vec<CatalogUseAttempt>, RegistryError> {
        self.read(|conn| {
            let mut query = conn.prepare(
                "SELECT request_key,json_extract(continuation,'$.reply.result.incarnation'),json_extract(continuation,'$.now')
                 FROM hub_attempt WHERE outcome IS NULL AND step='local:catalog.use'
                 AND EXISTS(SELECT 1 FROM json_each(continuation,'$.catalog_use_agents') WHERE value=?1)
                 ORDER BY request_key",
            )?;
            let keys = query.query_map([agent], |row| Ok((row.get::<_, String>(0)?,row.get(1)?,row.get(2)?)))?;
            let mut attempts = Vec::new();
            for key in keys {
                let (key, incarnation, now) = key?;
                if let Some(attempt) = load_attempt(conn, &key)? {
                    attempts.push(CatalogUseAttempt { attempt, incarnation, now });
                }
            }
            Ok(attempts)
        })
    }

    /// Load the saved scan. Builds that don't know `member.vouch` skipped such
    /// entries and saved a cursor past them, so forget the part of their scan
    /// this store has not applied: the caller then reads those entries again.
    /// Entries already applied can't include a skipped vouch, because those
    /// builds stop at one.
    pub fn hub_membership_scan(&self) -> Result<HubMembershipScan, RegistryError> {
        let (scan, complete) = self.read(|conn| {
            let scan = membership_scan(conn)?;
            let complete = scan.through == 0
                || conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM hub_membership_scan WHERE sequence=?1)",
                    [VOUCH_SCAN_MARK],
                    |row| row.get(0),
                )?;
            Ok((scan, complete))
        })?;
        if complete {
            return Ok(scan);
        }
        self.db
            .with_conn_fenced(|tx| {
                let applied: i64 = tx.query_row(
                    "SELECT MAX(COALESCE(last_applied_position - hub_log_base, 0), 0)
                       FROM identity_log_state WHERE id=1",
                    [],
                    |row| row.get(0),
                )?;
                tx.execute(
                    "DELETE FROM hub_membership_scan WHERE candidate IS NULL OR sequence > ?1",
                    [applied],
                )?;
                if applied > 0 {
                    save_scan_cursor(tx, applied)?;
                }
                membership_scan(tx)
            })
            .map_err(RegistryError::Store)
    }

    /// Read all proof inputs together so a hub switch can't mix logs and anchors.
    pub fn hub_membership_read(&self) -> Result<Option<HubMembershipRead>, RegistryError> {
        self.read(Self::hub_membership_read_on)
    }

    pub(crate) fn hub_membership_read_on(
        conn: &Connection,
    ) -> rusqlite::Result<Option<HubMembershipRead>> {
        let (hub_id, base, applied) = conn.query_row(
            "SELECT CASE WHEN state != 'disabled' THEN installed_hub_id END,
                        hub_log_base,last_applied_position FROM identity_log_state WHERE id=1",
            [],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let Some(hub_id) = hub_id else {
            return Ok(None);
        };
        let fleet = match fleet_identity(conn) {
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            result => result?,
        };
        Ok(Some(HubMembershipRead {
            fleet,
            hub_id,
            base,
            applied,
            anchors: membership_anchors(conn)?,
            scan: membership_scan(conn)?,
        }))
    }

    pub fn checkpoint_hub_membership_scan(
        &self,
        through: u64,
        candidates: &[(u64, Vec<u8>)],
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let through = to_i64(through)?;
                tx.execute(
                    "DELETE FROM hub_membership_scan
                      WHERE candidate IS NULL AND sequence < ?1 AND sequence != ?2",
                    [through, VOUCH_SCAN_MARK],
                )?;
                for (sequence, value) in candidates {
                    tx.execute(
                        "INSERT INTO hub_membership_scan(sequence,candidate) VALUES(?1,?2)
                     ON CONFLICT(sequence) DO NOTHING",
                        params![to_i64(*sequence)?, value],
                    )?;
                }
                save_scan_cursor(tx, through)
            })
            .map_err(RegistryError::Store)
    }

    pub fn hub_anchors(&self) -> Result<Vec<HubAnchor>, RegistryError> {
        self.read(membership_anchors)
    }

    pub fn persist_hub_anchors(&self, anchors: &[HubAnchor]) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                for anchor in anchors {
                    let count = tx.execute(
                        "INSERT INTO hub_anchor(box,episode,key_version,pub) VALUES(?1,?2,?3,?4)
                     ON CONFLICT(box,episode,key_version) DO UPDATE SET pub=excluded.pub
                     WHERE hub_anchor.pub=excluded.pub",
                        params![
                            anchor.box_id,
                            to_i64(anchor.episode)?,
                            anchor.version,
                            anchor.public_key
                        ],
                    )?;
                    if count != 1 {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "conflicting public keys for one hub anchor".into(),
                        ));
                    }
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    pub fn hub_snapshot_applied(&self, base: i64) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM registry_journal
                                WHERE op IN ('shared.snapshot', 'hub.snapshot') AND log_position>?1)",
                [base],
                |r| r.get(0),
            )
        })
    }

    pub fn hub_log_base(&self) -> Result<Option<i64>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT hub_log_base FROM identity_log_state WHERE id=1",
                [],
                |row| row.get(0),
            )
        })
    }

    pub fn journal_log_position(&self, entry_id: &str) -> Result<Option<i64>, RegistryError> {
        self.read(|conn| {
            conn.query_row(JOURNAL_LOG_POSITION_SQL, [entry_id], |row| row.get(0))
                .optional()
        })
    }

    pub fn hub_attempt(&self, request_key: &str) -> Result<Option<HubAttempt>, RegistryError> {
        self.read(|conn| load_attempt(conn, request_key))
    }

    /// Node advertisements replace machine facts only at the expected key revision.
    /// Delete an obsolete attempt only if no other task has updated its row.
    pub fn discard_node_advertisement_attempt(
        &self,
        previous: &HubAttempt,
    ) -> Result<bool, RegistryError> {
        let write = &previous.write;
        if write.step != "node.advertise"
            || !write.key.starts_with("node.")
            || !write.request_key.starts_with("node.advertise:")
        {
            return Ok(false);
        }
        self.review_transaction(|tx| {
            if load_attempt(tx, &write.request_key)?.as_ref() != Some(previous) {
                return Ok(false);
            }
            Ok(tx.execute(
                "DELETE FROM hub_attempt WHERE request_key=?1 AND continuation IS NULL",
                params![write.request_key],
            )? == 1)
        })
    }

    /// A derived snapshot id can appear in more than one local request.
    /// Reads on the read connection, so it never waits for the writer.
    pub fn hub_attempts_by_op(&self, op_id: &str) -> Result<Vec<HubAttempt>, RegistryError> {
        self.read(|conn| attempts_by_op(conn, op_id))
    }

    /// Save the bytes and send identity together before publishing. To change
    /// the bytes or step, pass the exact open row previously read. On a false
    /// result do not send: reload the row to resolve the conflict or replay.
    pub fn persist_hub_attempt(
        &self,
        write: &HubAttemptWrite,
        send: &HubAttemptSend,
        previous: Option<&HubAttempt>,
    ) -> Result<bool, RegistryError> {
        self.persist_hub_attempt_with_local(write, send, previous, None)
    }

    pub fn persist_hub_attempt_with_local(
        &self,
        write: &HubAttemptWrite,
        send: &HubAttemptSend,
        previous: Option<&HubAttempt>,
        continuation: Option<&crate::HubContinuation>,
    ) -> Result<bool, RegistryError> {
        self.persist_hub_attempt_with_local_at(
            write,
            send,
            previous,
            continuation,
            crate::now_unix_millis,
        )
    }

    pub fn persist_hub_attempt_with_local_at(
        &self,
        write: &HubAttemptWrite,
        send: &HubAttemptSend,
        previous: Option<&HubAttempt>,
        continuation: Option<&crate::HubContinuation>,
        clock: fn() -> i64,
    ) -> Result<bool, RegistryError> {
        let mut moving = Vec::new();
        let saved = self.review_transaction(|tx| {
            let current = load_attempt(tx, &write.request_key)?;
            if current.as_ref() != previous
                || current.as_ref().is_some_and(|row| {
                    row.outcome.is_some() || row.write.params_digest != write.params_digest
                })
            {
                return Ok(false);
            }
            // The move admission and first send use the same database.
            // If the send wins, the move source can find and settle it
            // before handing over. If the move wins, the send is refused.
            if previous.is_none() {
                if let Some(review) = continuation.and_then(|local| local.review_fence.as_ref()) {
                    review.check(tx, clock())?;
                }
                for agent in continuation
                    .into_iter()
                    .flat_map(|local| &local.catalog_use_agents)
                {
                    if crate::move_store::where_moves(tx, agent)?.0.is_some() {
                        moving.push(serde_json::json!({"kind":"agent","id":agent}));
                    }
                }
                if !moving.is_empty() {
                    return Ok(false);
                }
            }
            if write.step == "local:catalog.install_target_set" {
                if let Some(local) = continuation {
                    crate::catalog_install_target::require_unblocked_pins(
                        tx,
                        &local.catalog_install_pins,
                    )?;
                } else {
                    check_hub_catalog_install(tx, &write.request_key)?;
                }
            }
            save_attempt(tx, write, send)?;
            if let Some(continuation) = continuation {
                tx.execute(
                    "UPDATE hub_attempt SET continuation=?1 WHERE request_key=?2",
                    params![
                        serde_json::to_string(continuation).map_err(decode_error)?,
                        write.request_key
                    ],
                )?;
            }
            Ok(true)
        })?;
        if !moving.is_empty() {
            return Err(RegistryError::Domain {
                code: "use_user_not_resident".into(),
                message: "some users are not resident on this computer".into(),
                detail: Some(serde_json::json!({"users":moving})),
            });
        }
        Ok(saved)
    }

    pub fn hub_local_reply(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        self.read(|conn| Ok(hub_local_reply(conn, key, digest)))?
    }

    pub fn hub_local_time(&self, key: &str) -> Result<Option<i64>, RegistryError> {
        self.read(|conn| conn.query_row("SELECT json_extract(continuation,'$.now') FROM hub_attempt WHERE request_key=?1 AND continuation IS NOT NULL", [key], |r| r.get(0)).optional())
    }

    pub fn hub_install_continuation(
        &self,
        key: &str,
    ) -> Result<Option<crate::HubContinuation>, RegistryError> {
        self.read(|conn| {
            let json: Option<String> = conn.query_row("SELECT continuation FROM hub_attempt WHERE request_key=?1 AND step='local:catalog.install_target_set' AND continuation IS NOT NULL", [key], |r| r.get(0)).optional()?;
            json.map(|json| serde_json::from_str(&json).map_err(|error| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error)))).transpose()
        })
    }

    pub fn check_hub_catalog_install(&self, key: &str) -> Result<(), RegistryError> {
        self.read(|conn| Ok(check_hub_catalog_install(conn, key)))?
    }

    pub fn check_catalog_install_pins(
        &self,
        pins: &[crate::catalog_agent::CatalogPin],
    ) -> Result<(), RegistryError> {
        self.read(|conn| {
            Ok(crate::catalog_install_target::require_unblocked_pins(
                conn, pins,
            ))
        })?
    }

    /// Close requests matching an applied operation and its current target.
    /// An op id in the send history alone does not identify the current step.
    pub fn record_hub_attempt_outcome_by_op(
        &self,
        key: &str,
        position: u64,
        outcome: &HubAttemptOutcome,
        matches_current: impl Fn(&HubAttemptWrite, u64) -> bool,
    ) -> Result<usize, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let mut settled = 0;
                for row in attempts_by_op(tx, &outcome.op_id)? {
                    if row.outcome.is_none()
                        && row.write.key == key
                        && matches_current(&row.write, position)
                        && record_attempt_outcome(tx, &row.write, outcome)?
                    {
                        settled += 1;
                    }
                }
                Ok(settled)
            })
            .map_err(RegistryError::Store)
    }

    /// Replace a landed intermediate step and save the next send in one
    /// transaction. The targets must differ so a late delivery from the
    /// earlier step can never settle the new one.
    pub fn advance_hub_attempt(
        &self,
        previous: &HubAttempt,
        landed_op_id: &str,
        next: &HubAttemptWrite,
        send: &HubAttemptSend,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let prior = &previous.write;
                if prior.request_key != next.request_key
                    || prior.params_digest != next.params_digest
                    || prior.key == next.key
                    || prior.step == next.step
                    || previous.outcome.is_some()
                    || !previous.op_ids.iter().any(|op| op.op_id == landed_op_id)
                    || previous.op_ids.iter().any(|op| op.op_id == send.op_id)
                    || load_attempt(tx, &prior.request_key)?.as_ref() != Some(previous)
                {
                    return Ok(false);
                }
                save_attempt(tx, next, send)?;
                Ok(true)
            })
            .map_err(RegistryError::Store)
    }

    /// Close an open attempt without deleting it. Replaying a close does not
    /// replace its result or reset its retention deadline.
    pub fn record_hub_attempt_outcome(
        &self,
        write: &HubAttemptWrite,
        outcome: &HubAttemptOutcome,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| record_attempt_outcome(tx, write, outcome))
            .map_err(RegistryError::Store)
    }

    /// Prune concluded requests whose outcomes are at least seven days old, and
    /// lease renewals after an hour. Open attempts never expire, regardless of
    /// when they were sent, except a renewal that a stop interrupted: once a
    /// later one of the same role has landed, it can't land any more.
    pub fn prune_hub_attempts(&self, now_ms: i64) -> Result<usize, RegistryError> {
        let Some(cutoff) = now_ms.checked_sub(ATTEMPT_RETENTION_MS) else {
            return Ok(0);
        };
        self.db
            .with_conn_fenced(|tx| {
                let renewals = now_ms.saturating_sub(RENEWAL_RETENTION_MS);
                let mut pruned = tx.execute(
                    "DELETE FROM hub_attempt WHERE rowid IN (
                       SELECT rowid FROM hub_attempt
                        WHERE outcome_at_ms <= ?1 AND step = 'role.renew'
                        ORDER BY outcome_at_ms LIMIT ?2)",
                    [renewals, RENEWALS_PER_PRUNE],
                )?;
                pruned += tx.execute(
                    "DELETE FROM hub_attempt WHERE outcome IS NULL AND step = 'role.renew'
                       AND EXISTS (SELECT 1 FROM hub_attempt later
                        WHERE later.outcome_at_ms > ?1 AND later.step = 'role.renew'
                          AND later.key = hub_attempt.key
                          AND later.expected > hub_attempt.expected
                          AND json_extract(later.outcome, '$.status') = 'landed')",
                    [renewals],
                )?;
                pruned += tx.execute(
                    "DELETE FROM hub_attempt WHERE outcome_at_ms <= ?1 AND NOT (
                       request_key GLOB 'hub.reconcile:*' AND EXISTS (SELECT 1 FROM pending_reconcile))",
                    [cutoff],
                )?;
                Ok(pruned)
            })
            .map_err(RegistryError::Store)
    }
}

#[cfg(test)]
#[path = "hub_store_tests.rs"]
mod tests;
