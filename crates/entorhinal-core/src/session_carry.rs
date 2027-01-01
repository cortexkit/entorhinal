//! Carrying an agent's session bindings, with their network history, from
//! the source machine of a move to the receiving machine.
//!
//! The shared move record names live bindings only by `(ref_kind, ref)`, so
//! without more data the receiver could only insert placeholder rows: no host
//! session, no runner, no history. Entorhinal therefore sends the full rows in
//! its own agent-data stream (ref kind [`SESSION_BINDINGS_KIND`], one ref per
//! agent), and the receiver installs them when the move activates. This
//! module holds the store side of that: reading the rows on the source and
//! installing them on the receiver. The stream framing lives in the module
//! crate.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    agent::AgentMutationError,
    move_record::MoveRef,
    move_store::{MoveSide, MoveStep},
    session_network::{network_history, NETWORK_HISTORY_MAX, NETWORK_VALUES},
    session_refusal, NetworkEntry, RegistryError, RegistryStore,
};

/// The agent-data ref kind of the stream that carries an agent's bindings.
/// Its ref is the agent id.
pub const SESSION_BINDINGS_KIND: &str = "session-bindings";

/// The ref kind of entorhinal's catalog package closure.
pub const PACKAGE_CLOSURE_KIND: &str = "package-closure";

/// The most bindings one move or archive may carry, finished ones included.
pub const CARRIED_ROWS_MAX: usize = 16_384;

/// The most bytes the carried bindings may take, encoded as one JSON line each.
pub const CARRIED_BYTES_MAX: u64 = 64 * 1_048_576;

/// Whether a move ref names a session binding. The reserved `agent`,
/// `package-closure` and `session-bindings` kinds name whole-agent or
/// entorhinal-owned data, not a host session. They must never become
/// `session_binding` rows or be looked up as sessions.
pub fn is_binding_ref_kind(ref_kind: &str) -> bool {
    ref_kind != "agent" && ref_kind != PACKAGE_CLOSURE_KIND && ref_kind != SESSION_BINDINGS_KIND
}

/// One binding as carried between machines: every column of its
/// `session_binding` row except the agent id (the move names the agent), and
/// its whole network history, oldest first, with the source's `since_ms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarriedBinding {
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    pub runner: Option<String>,
    pub harness: Option<String>,
    pub session_id: Option<String>,
    pub project_root: String,
    pub registered_by: String,
    pub registered_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub network_history: Vec<NetworkEntry>,
    /// Only metadata travels for a finished session outside the frozen ref set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_on: Option<String>,
}

impl CarriedBinding {
    pub fn key(&self) -> (&str, &str) {
        (&self.ref_kind, &self.session_ref)
    }

    /// Check the row's fields and history against the receiving store's
    /// constraints, so a malformed row is refused when the stream is
    /// imported, before the agent's claim moves, rather than failing the
    /// activation transaction afterwards.
    pub fn check(&self) -> Result<(), String> {
        if self.ref_kind.is_empty() || self.session_ref.is_empty() {
            return Err("binding has an empty ref".into());
        }
        if !is_binding_ref_kind(&self.ref_kind) {
            return Err(format!("{} is not a session binding kind", self.ref_kind));
        }
        if !matches!(
            self.registered_by.as_str(),
            "orchestrator" | "host" | "move"
        ) {
            return Err(format!("unknown registered_by {}", self.registered_by));
        }
        if self.harness.is_some() != self.session_id.is_some() {
            return Err("harness and session id must both be present or both absent".into());
        }
        if self.held_on.as_ref().is_some_and(|id| id.is_empty())
            || (self.held_on.is_some() && self.ended_at_ms.is_none())
        {
            return Err("only finished bindings may name a nonempty data holder".into());
        }
        if self.network_history.len() > NETWORK_HISTORY_MAX as usize {
            return Err("network history exceeds its cap".into());
        }
        let mut previous = None;
        for entry in &self.network_history {
            if !NETWORK_VALUES.contains(&entry.network.as_str()) {
                return Err(format!("unknown network value {}", entry.network));
            }
            // Readers find the value in effect at a time by the last entry
            // at or before it, so entries must keep strictly rising times.
            if previous.is_some_and(|p| p >= entry.since_ms) {
                return Err("network history is not in strictly rising time order".into());
            }
            previous = Some(entry.since_ms);
        }
        Ok(())
    }
}

/// What installing carried bindings at activation did, for health counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CarriedInstall {
    /// Carried rows written as they were on the source.
    pub installed: u64,
    /// Carried rows written as placeholders because their host session or
    /// runner session already names another binding on this machine.
    pub placeholders: u64,
    /// Carried rows skipped because this machine already had the binding.
    pub kept: u64,
    /// Finished metadata skipped because a local binding owns its host or
    /// runner session key: (incoming ref, local binding ref).
    pub skipped_finished: Vec<(MoveRef, MoveRef)>,
}

/// The session-binding refs of a stored move plan, sorted and without
/// duplicates. A ref shared by several participants appears once.
pub fn plan_binding_refs(plan: &Value) -> BTreeSet<MoveRef> {
    plan.get("participants")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|p| p.get("refs").and_then(Value::as_array))
        .flatten()
        .filter_map(|r| serde_json::from_value::<MoveRef>(r.clone()).ok())
        .filter(|r| is_binding_ref_kind(&r.ref_kind))
        .collect()
}

/// The agent's first `limit` head bindings in `(ref_kind, ref)` order, without
/// their network histories.
fn head_rows(
    conn: &Connection,
    agent_id: &str,
    limit: usize,
) -> rusqlite::Result<Vec<CarriedBinding>> {
    let mut statement = conn.prepare(
        "SELECT ref_kind, ref, runner, harness, session_id, project_root, registered_by,
                registered_at_ms, ended_at_ms, held_on
         FROM session_binding WHERE agent_id=?1 AND role='head' ORDER BY ref_kind, ref
         LIMIT ?2",
    )?;
    let rows = statement
        .query_map(params![agent_id, limit as i64], |row| {
            Ok(CarriedBinding {
                ref_kind: row.get(0)?,
                session_ref: row.get(1)?,
                runner: row.get(2)?,
                harness: row.get(3)?,
                session_id: row.get(4)?,
                project_root: row.get(5)?,
                registered_by: row.get(6)?,
                registered_at_ms: row.get(7)?,
                ended_at_ms: row.get(8)?,
                network_history: Vec::new(),
                held_on: row.get(9)?,
            })
        })?
        .collect();
    rows
}

/// Counts the bytes written to it and keeps none of them.
struct ByteCount(u64);

impl std::io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Read each row's network history, stopping as soon as the rows read so far
/// would encode to more than `max_bytes`. Returns whether all of them fit.
fn load_histories(
    conn: &Connection,
    rows: &mut [CarriedBinding],
    max_bytes: u64,
) -> rusqlite::Result<bool> {
    let mut encoded = ByteCount(0);
    for row in rows {
        row.network_history = network_history(conn, &row.ref_kind, &row.session_ref)?;
        serde_json::to_writer(&mut encoded, row).expect("a binding always serializes");
        // The newline that ends the row's line.
        encoded.0 += 1;
        if encoded.0 > max_bytes {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Every head binding of the agent with its network history.
#[cfg(test)]
fn carried_rows(conn: &Connection, agent_id: &str) -> rusqlite::Result<Vec<CarriedBinding>> {
    let mut rows = head_rows(conn, agent_id, CARRIED_ROWS_MAX)?;
    assert!(load_histories(conn, &mut rows, CARRIED_BYTES_MAX)?);
    Ok(rows)
}

/// What a move or archive carries for a Fonso beside its modules' data: its
/// session bindings and data references.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CarriedAgentState {
    pub bindings: Vec<CarriedBinding>,
    /// The Fonso's data references in ascending `(ref_kind, ref)` order.
    pub data_refs: Vec<MoveRef>,
}

/// Check the data references a source sent beside its `bindings` against
/// `planned`, every session and data reference its move names. Each data
/// reference must be planned and must not name a binding too, and every other
/// planned reference must have its binding. Otherwise the receiver would bind
/// an unexplained reference as a session. A source that sends no data
/// references may leave bindings out, as older versions do.
pub fn check_carried_data_refs<'a>(
    planned: impl IntoIterator<Item = &'a MoveRef>,
    bindings: &[CarriedBinding],
    data_refs: &[MoveRef],
) -> Result<(), String> {
    if data_refs.is_empty() {
        return Ok(());
    }
    crate::agent_data_refs::check_data_refs(data_refs)?;
    let planned: BTreeSet<&MoveRef> = planned.into_iter().collect();
    let bound: BTreeSet<(&str, &str)> = bindings.iter().map(CarriedBinding::key).collect();
    let is_bound = |r: &MoveRef| bound.contains(&(r.ref_kind.as_str(), r.reference.as_str()));
    for r in data_refs {
        if is_bound(r) {
            return Err(format!(
                "{}:{} is carried both as a session and as a data reference",
                r.ref_kind, r.reference
            ));
        }
        if !planned.contains(r) {
            return Err(format!(
                "the move does not name the data reference {}:{}",
                r.ref_kind, r.reference
            ));
        }
    }
    match planned
        .into_iter()
        .find(|r| !is_bound(r) && !data_refs.contains(r))
    {
        Some(r) => Err(format!(
            "the move names {}:{}, but it was carried neither as a session nor as a data reference",
            r.ref_kind, r.reference
        )),
        None => Ok(()),
    }
}

impl RegistryStore {
    /// The bindings of [`Self::export_agent_state`], without the data references.
    pub fn export_session_bindings(
        &self,
        cut_id: &str,
        agent_id: &str,
    ) -> Result<Vec<CarriedBinding>, AgentMutationError> {
        self.export_agent_state(cut_id, agent_id)
            .map(|state| state.bindings)
    }

    /// Every head binding of the agent moving out under `cut_id`, with its network
    /// history, and its data references, read in one snapshot. The snapshot also shows the open source
    /// move, which since admission has refused every new registration for
    /// the agent, and its plan, whose refs must be exactly the live bindings,
    /// the data references and possibly some ended bindings: a mismatch is
    /// refused `invalid_state` rather than carrying a set the receiver was
    /// never told about.
    ///
    /// An ended binding whose reference is also a data reference is left out:
    /// the reference travels once, as data, because a receiver refuses one
    /// that arrives as both. The binding stays on this computer.
    ///
    /// A Fonso with more than [`CARRIED_ROWS_MAX`] bindings, or whose bindings
    /// encode to more than [`CARRIED_BYTES_MAX`], is refused `not_exportable`
    /// before the rest of its network histories are read into memory.
    pub fn export_agent_state(
        &self,
        cut_id: &str,
        agent_id: &str,
    ) -> Result<CarriedAgentState, AgentMutationError> {
        self.read(|conn| {
            let row = crate::move_store::load_move(conn, cut_id).optional()?;
            // Prepare runs while the source has not yet published the cut;
            // a restarted source repeats it from the exported and sealed
            // steps, and every step here still refuses registration.
            let Some(row) = row.filter(|row| {
                row.agent_id == agent_id
                    && row.side == MoveSide::Source
                    && matches!(
                        row.step,
                        MoveStep::Preparing | MoveStep::Exported | MoveStep::Sealed
                    )
            }) else {
                return Ok(Err(session_refusal(
                    "invalid_state",
                    "no open source move freezes this Fonso",
                    None,
                )));
            };
            let data_refs = crate::agent_data_refs::data_refs(conn, agent_id)?;
            // One row past the cap proves it is exceeded, after at most one
            // row per data reference is left out.
            let mut rows = head_rows(conn, agent_id, CARRIED_ROWS_MAX + 1 + data_refs.len())?;
            {
                let as_data: BTreeSet<(&str, &str)> = data_refs
                    .iter()
                    .map(|r| (r.ref_kind.as_str(), r.reference.as_str()))
                    .collect();
                rows.retain(|b| !as_data.contains(&b.key()));
            }
            if rows.len() > CARRIED_ROWS_MAX {
                return Ok(Err(session_refusal(
                    "not_exportable",
                    format!("the Fonso has more than {CARRIED_ROWS_MAX} session bindings"),
                    None,
                )));
            }
            let planned = plan_binding_refs(&row.plan);
            let mut read: BTreeSet<MoveRef> = rows
                .iter()
                .map(|b| MoveRef {
                    ref_kind: b.ref_kind.clone(),
                    reference: b.session_ref.clone(),
                })
                .collect();
            if data_refs
                .iter()
                .any(|r| !planned.contains(r) || !read.insert(r.clone()))
            {
                return Ok(Err(session_refusal(
                    "invalid_state",
                    "the Fonso's data references differ from the admitted move",
                    None,
                )));
            }
            if !planned.is_subset(&read)
                || rows.iter().any(|b| {
                    b.ended_at_ms.is_none()
                        && !planned.contains(&MoveRef {
                            ref_kind: b.ref_kind.clone(),
                            reference: b.session_ref.clone(),
                        })
                })
            {
                return Ok(Err(session_refusal(
                    "invalid_state",
                    "the Fonso's bindings differ from the admitted move",
                    None,
                )));
            }
            let origin: Option<String> = conn
                .query_row("SELECT machine_id FROM store_origin", [], |r| r.get(0))
                .optional()?;
            for binding in &mut rows {
                if !planned.contains(&MoveRef {
                    ref_kind: binding.ref_kind.clone(),
                    reference: binding.session_ref.clone(),
                }) && binding.held_on.is_none()
                {
                    let Some(origin) = &origin else {
                        return Ok(Err(session_refusal(
                            "invalid_state",
                            "store origin is unknown",
                            None,
                        )));
                    };
                    binding.held_on = Some(origin.clone());
                }
            }
            if !load_histories(conn, &mut rows, CARRIED_BYTES_MAX)? {
                return Ok(Err(session_refusal(
                    "not_exportable",
                    "the Fonso's session bindings are too large to carry",
                    None,
                )));
            }
            Ok(Ok(CarriedAgentState {
                bindings: rows,
                data_refs,
            }))
        })
        .map_err(|e: RegistryError| session_refusal("storage_error", e.to_string(), None))?
    }
}

/// Stamp an end time on the head bindings a finished move or archive took off
/// this computer, in the transaction that records the source's terminal step.
/// `plan` is the move's stored plan, whose binding refs are the head sessions
/// that were live when the move froze the Fonso and now continue on the
/// receiver (or nowhere, for an archive). This computer can no longer serve
/// them, so its open-only session lists must stop naming them. A binding that
/// has already ended keeps its first end time. Returns whether a binding with
/// no host session changed, which a key cannot describe to session watches.
pub(crate) fn end_moved_away_bindings(
    tx: &Transaction<'_>,
    agent_id: &str,
    plan: &Value,
    ended_at_ms: i64,
    changed: &mut Vec<crate::SessionChangeKey>,
) -> rusqlite::Result<bool> {
    let mut resync = false;
    for r in plan_binding_refs(plan) {
        let ended = tx.execute(
            "UPDATE session_binding SET ended_at_ms=?4
             WHERE ref_kind=?1 AND ref=?2 AND agent_id=?3 AND role='head'
               AND ended_at_ms IS NULL",
            params![r.ref_kind, r.reference, agent_id, ended_at_ms],
        )?;
        if ended != 0 {
            note_change(tx, &r, changed, &mut resync)?;
        }
    }
    Ok(resync)
}

/// Queue a session-watch key for a changed binding, or ask for a resync when
/// the binding has no host session to name.
fn note_change(
    tx: &Transaction<'_>,
    r: &MoveRef,
    changed: &mut Vec<crate::SessionChangeKey>,
    resync: &mut bool,
) -> rusqlite::Result<()> {
    match crate::session_notify::key_for_ref(tx, &r.ref_kind, &r.reference)? {
        Some(key) => changed.push(key),
        None => *resync = true,
    }
    Ok(())
}

/// End the agent's head bindings left open on this computer that the incoming
/// move does not carry as live. They were left behind when the Fonso moved away
/// earlier, so they no longer run anywhere it can reach. A carried copy of the
/// same ref supplies the end time and data holder recorded on the source;
/// otherwise the binding ends at activation.
fn end_left_behind_bindings(
    tx: &Transaction<'_>,
    agent_id: &str,
    activated_at_ms: Option<i64>,
    live: &BTreeSet<(&str, &str)>,
    carried: &BTreeMap<(&str, &str), &CarriedBinding>,
    origin: Option<&str>,
    changed: &mut Vec<crate::SessionChangeKey>,
) -> rusqlite::Result<bool> {
    let open: Vec<MoveRef> = tx
        .prepare(
            "SELECT ref_kind, ref FROM session_binding
             WHERE agent_id=?1 AND role='head' AND ended_at_ms IS NULL",
        )?
        .query_map([agent_id], |row| {
            Ok(MoveRef {
                ref_kind: row.get(0)?,
                reference: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut resync = false;
    for r in open {
        let key = (r.ref_kind.as_str(), r.reference.as_str());
        if live.contains(&key) {
            continue;
        }
        let copy = carried.get(&key).filter(|row| row.ended_at_ms.is_some());
        let Some(ended_at_ms) = copy.and_then(|row| row.ended_at_ms).or(activated_at_ms) else {
            continue;
        };
        let held_on = copy
            .and_then(|row| row.held_on.as_deref())
            .filter(|holder| Some(*holder) != origin);
        tx.execute(
            "UPDATE session_binding SET ended_at_ms=?3, held_on=?4
             WHERE ref_kind=?1 AND ref=?2 AND ended_at_ms IS NULL",
            params![r.ref_kind, r.reference, ended_at_ms, held_on],
        )?;
        note_change(tx, &r, changed, &mut resync)?;
    }
    Ok(resync)
}

/// The refs that were live when the agent last left this computer, by a
/// finished move or archive. Until the agent comes back, an end time on one of
/// their rows here only records that it left (or that its host stopped while
/// it was leaving), not that the session finished: the session went on
/// elsewhere, and where it finished is for the incoming copy to say. Empty
/// when the agent never left.
fn refs_live_at_departure(
    tx: &Transaction<'_>,
    agent_id: &str,
) -> rusqlite::Result<BTreeSet<MoveRef>> {
    // By insertion order, because a clock set back would misorder the times.
    let plan: Option<String> = tx
        .query_row(
            "SELECT plan FROM agent_move
             WHERE agent_id=?1 AND side='source'
               AND ((kind IS NULL AND step IN ('released','taken_over'))
                    OR (kind='archive' AND step='done'))
             ORDER BY rowid DESC LIMIT 1",
            [agent_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(plan
        .and_then(|plan| serde_json::from_str::<Value>(&plan).ok())
        .map(|plan| plan_binding_refs(&plan))
        .unwrap_or_default())
}

/// The one local row that holds the carried row's host or runner session, when
/// it is an ended head binding of the same agent. That is this computer's own
/// earlier row for the session, under the reference it had before it was
/// registered again elsewhere. `None` when another agent's row, an open one or
/// more than one row holds the session.
fn earlier_row_of_session(
    tx: &Transaction<'_>,
    agent_id: &str,
    row: &CarriedBinding,
) -> rusqlite::Result<Option<MoveRef>> {
    let mut holders = tx
        .prepare(
            "SELECT ref_kind, ref, agent_id=?1 AND role='head' AND ended_at_ms IS NOT NULL
             FROM session_binding
             WHERE session_id=?3 AND (harness=?2 OR runner=?4)",
        )?
        .query_map(
            params![agent_id, row.harness, row.session_id, row.runner],
            |row| {
                Ok((
                    MoveRef {
                        ref_kind: row.get(0)?,
                        reference: row.get(1)?,
                    },
                    row.get::<_, bool>(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(match holders.pop() {
        Some((holder, true)) if holders.is_empty() => Some(holder),
        _ => None,
    })
}

/// Give the local row `old` the carried row's reference, host and end, keeping
/// its project root, registration and network history.
fn rekey_to_carried(
    tx: &Transaction<'_>,
    old: &MoveRef,
    row: &CarriedBinding,
    held_on: Option<&str>,
    changed: &mut Vec<crate::SessionChangeKey>,
    resync: &mut bool,
) -> rusqlite::Result<()> {
    // Session watches also need the host key the row had until now.
    note_change(tx, old, changed, resync)?;
    let revision = crate::session_lifecycle::next_registration_revision(tx)?;
    // The history rows reference the binding by its key, so the key can only
    // change in both tables when the check waits for the commit.
    tx.execute_batch("PRAGMA defer_foreign_keys=ON")?;
    tx.execute(
        "UPDATE session_binding
         SET ref_kind=?3, ref=?4, harness=?5, runner=COALESCE(?6, runner), ended_at_ms=?7,
             held_on=?8, registration_revision=?9
         WHERE ref_kind=?1 AND ref=?2",
        params![
            old.ref_kind,
            old.reference,
            row.ref_kind,
            row.session_ref,
            row.harness,
            row.runner,
            row.ended_at_ms,
            held_on,
            revision,
        ],
    )?;
    tx.execute(
        "UPDATE session_network SET ref_kind=?3, ref=?4 WHERE ref_kind=?1 AND ref=?2",
        params![old.ref_kind, old.reference, row.ref_kind, row.session_ref],
    )?;
    let new = MoveRef {
        ref_kind: row.ref_kind.clone(),
        reference: row.session_ref.clone(),
    };
    note_change(tx, &new, changed, resync)
}

/// Write the moved-in bindings inside the activation transaction. `refs` are
/// the move's binding refs; `carried` are the rows the source sent, already
/// checked when the stream was imported. Finished metadata outside `refs`
/// is installed too, but never creates a placeholder. A live ref with no
/// carried row gets a placeholder, as a move that carries nothing always did.
/// Afterwards the agent's open head bindings here are exactly `refs`: a local
/// row of a live ref is reopened, and every other open head row is ended. A
/// session that left here and came back under another reference keeps its
/// local row, which takes the new reference.
pub(crate) fn install_moved_bindings(
    tx: &Transaction<'_>,
    agent_id: &str,
    activated_at_ms: Option<i64>,
    refs: &[MoveRef],
    carried: &[CarriedBinding],
    changed: &mut Vec<crate::SessionChangeKey>,
) -> rusqlite::Result<(CarriedInstall, bool)> {
    let carried: BTreeMap<(&str, &str), &CarriedBinding> =
        carried.iter().map(|b| (b.key(), b)).collect();
    let mut outcome = CarriedInstall::default();
    let mut resync = false;
    let mut seen = BTreeSet::new();
    let metadata_refs: Vec<MoveRef> = carried
        .values()
        .filter(|b| b.held_on.is_some())
        .map(|b| MoveRef {
            ref_kind: b.ref_kind.clone(),
            reference: b.session_ref.clone(),
        })
        .collect();
    let origin: Option<String> = tx
        .query_row("SELECT machine_id FROM store_origin", [], |r| r.get(0))
        .optional()?;
    let live: BTreeSet<(&str, &str)> = refs
        .iter()
        .map(|r| (r.ref_kind.as_str(), r.reference.as_str()))
        .collect();
    resync |= end_left_behind_bindings(
        tx,
        agent_id,
        activated_at_ms,
        &live,
        &carried,
        origin.as_deref(),
        changed,
    )?;
    let departed = refs_live_at_departure(tx, agent_id)?;
    for r in refs.iter().chain(metadata_refs.iter()) {
        if !seen.insert((r.ref_kind.as_str(), r.reference.as_str())) {
            continue;
        }
        let row = carried
            .get(&(r.ref_kind.as_str(), r.reference.as_str()))
            .copied();
        // A binding this machine already has keeps its own row and history;
        // the carried copy is skipped without comparing the two. That copy
        // was opened or moved in here before, and this machine's host may have
        // registered or ended it since, so replacing it could undo local
        // changes. Placeholders always followed the same rule through
        // `ON CONFLICT DO NOTHING`. One exception: a live ref was still open
        // on the source when the move froze the Fonso, which is newer than
        // any end this machine recorded after the Fonso left, including the
        // end stamped when it moved away. Such a row is reopened, and loses any
        // other holder because the session's data arrives with this move.
        // Likewise, a session that left here live and has finished since did
        // not finish here: it takes the end and data holder it came back with.
        let local: Option<(String, Option<i64>)> = tx
            .query_row(
                "SELECT agent_id, ended_at_ms FROM session_binding WHERE ref_kind=?1 AND ref=?2",
                params![r.ref_kind, r.reference],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        // This computer's own data is never marked as held elsewhere.
        let held_on = row
            .and_then(|row| row.held_on.as_deref())
            .filter(|holder| Some(*holder) != origin.as_deref());
        if let Some((owner, local_ended)) = local {
            if row.is_some() {
                outcome.kept += 1;
            }
            if local_ended.is_some() && live.contains(&(r.ref_kind.as_str(), r.reference.as_str()))
            {
                let revision = crate::session_lifecycle::next_registration_revision(tx)?;
                tx.execute(
                    "UPDATE session_binding
                     SET ended_at_ms=NULL, held_on=NULL, registration_revision=?3
                     WHERE ref_kind=?1 AND ref=?2",
                    params![r.ref_kind, r.reference, revision],
                )?;
                note_change(tx, r, changed, &mut resync)?;
            } else if let Some(row) =
                row.filter(|_| local_ended.is_some() && owner == agent_id && departed.contains(r))
            {
                let updated = tx.execute(
                    "UPDATE session_binding SET ended_at_ms=?3, held_on=?4
                     WHERE ref_kind=?1 AND ref=?2
                       AND (ended_at_ms IS NOT ?3 OR held_on IS NOT ?4)",
                    params![r.ref_kind, r.reference, row.ended_at_ms, held_on],
                )?;
                if updated != 0 {
                    note_change(tx, r, changed, &mut resync)?;
                }
            }
            continue;
        }
        let Some(row) = row else {
            resync |= insert_placeholder(tx, agent_id, activated_at_ms, r)?;
            continue;
        };
        if collides(tx, row)? {
            // The session came back under another reference than it left with.
            // Its earlier row here holds the host session, so left alone it
            // would block both the carried row and every later registration
            // of the session. Finished metadata replaces that row only when
            // the session left here live; otherwise the local end is its own.
            let earlier = earlier_row_of_session(tx, agent_id, row)?.filter(|old| {
                let key = (old.ref_kind.as_str(), old.reference.as_str());
                !live.contains(&key)
                    && (row.held_on.is_none()
                        || (departed.contains(old) && !carried.contains_key(&key)))
            });
            if let Some(old) = earlier {
                rekey_to_carried(tx, &old, row, held_on, changed, &mut resync)?;
                outcome.kept += 1;
                continue;
            }
            // A local host key wins too. Remote finished metadata must never
            // turn into a live placeholder that a later move would export.
            if row.held_on.is_some() {
                outcome.kept += 1;
                let local = tx.query_row(
                    "SELECT ref_kind,ref FROM session_binding
                     WHERE (harness=?1 AND session_id=?2) OR (runner=?3 AND session_id=?2)
                     ORDER BY ref_kind,ref LIMIT 1",
                    params![row.harness, row.session_id, row.runner],
                    |r| {
                        Ok(MoveRef {
                            ref_kind: r.get(0)?,
                            reference: r.get(1)?,
                        })
                    },
                )?;
                outcome.skipped_finished.push((r.clone(), local));
                continue;
            }
            // The unique indexes allow one binding per host session and one
            // per runner session. Another binding here already holds this
            // one's, so it lands as a placeholder, as it would have before
            // rows were carried, and the move goes on. Its history still
            // travels: it is keyed by the ref, which does not collide.
            resync |= insert_placeholder(tx, agent_id, activated_at_ms, r)?;
            outcome.placeholders += 1;
        } else {
            let revision = crate::session_lifecycle::next_registration_revision(tx)?;
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,
                     registered_by,registered_at_ms,runner,ended_at_ms,held_on,registered_here,registration_revision)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,0,?12)",
                params![
                    row.ref_kind,
                    row.session_ref,
                    agent_id,
                    row.harness,
                    row.session_id,
                    row.project_root,
                    row.registered_by,
                    row.registered_at_ms,
                    row.runner,
                    row.ended_at_ms,
                    held_on,
                    revision,
                ],
            )?;
            outcome.installed += 1;
            if let Some(key) =
                crate::session_notify::key_for_ref(tx, &row.ref_kind, &row.session_ref)?
            {
                changed.push(key);
            } else {
                resync = true;
            }
        }
        // Verbatim, including `since_ms` from the source machine's clock: the
        // display rows these values are compared with were stamped by that
        // same clock.
        for entry in &row.network_history {
            tx.execute(
                "INSERT INTO session_network(ref_kind, ref, network, since_ms) VALUES(?1,?2,?3,?4)",
                params![row.ref_kind, row.session_ref, entry.network, entry.since_ms],
            )?;
        }
    }
    Ok((outcome, resync))
}

fn insert_placeholder(
    tx: &Transaction<'_>,
    agent_id: &str,
    activated_at_ms: Option<i64>,
    r: &MoveRef,
) -> rusqlite::Result<bool> {
    // A placeholder has no host session, runner or end time. All three stay
    // NULL until this machine's host registers the session, and that
    // registration records the runner. Retention never prunes a row whose
    // end time is NULL, so a moved-in reference survives for a later move
    // back.
    let revision = crate::session_lifecycle::next_registration_revision(tx)?;
    let inserted = tx.execute(
        "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,registered_here,registration_revision)
         VALUES(?1,?2,?3,NULL,NULL,'','move',?4,0,?5) ON CONFLICT(ref_kind,ref) DO NOTHING",
        params![r.ref_kind, r.reference, agent_id, activated_at_ms, revision],
    )?;
    Ok(inserted != 0)
}

/// Whether another binding on this machine already holds the carried row's host
/// session or runner session.
fn collides(tx: &Transaction<'_>, row: &CarriedBinding) -> rusqlite::Result<bool> {
    if let (Some(harness), Some(session_id)) = (&row.harness, &row.session_id) {
        let taken = tx
            .query_row(
                "SELECT 1 FROM session_binding WHERE harness=?1 AND session_id=?2",
                params![harness, session_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if taken {
            return Ok(true);
        }
    }
    if let (Some(runner), Some(session_id)) = (&row.runner, &row.session_id) {
        let taken = tx
            .query_row(
                "SELECT 1 FROM session_binding WHERE runner=?1 AND session_id=?2",
                params![runner, session_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if taken {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod ref_kind_tests {
    #[test]
    fn reserved_whole_agent_refs_are_never_session_bindings() {
        for kind in ["agent", "package-closure", "session-bindings"] {
            assert!(!super::is_binding_ref_kind(kind), "{kind}");
        }
        assert!(super::is_binding_ref_kind("broca-session"));
    }
}

#[cfg(test)]
#[path = "session_carry_tests.rs"]
mod tests;

#[cfg(test)]
mod round_trip_tests {
    use rusqlite::params;
    use serde_json::json;

    use super::*;
    use crate::{
        move_store::AgentMove, mutations::tests::Fixture, SessionBinding, SessionRegistration,
    };

    const AGENT: &str = "agent_0123456789abcdef";

    /// One computer that can register sessions of [`AGENT`].
    fn computer(id: &str) -> Fixture {
        let f = Fixture::new(&format!("round-trip-{id}"));
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                     VALUES(?1,'Ada','test','assistant',1,1)",
                    [AGENT],
                )?;
                tx.execute(
                    "INSERT INTO registry_journal(op,payload_json) VALUES(?1,'{}')",
                    [crate::agent::IDENTITY_MARKER_OP],
                )
            })
            .unwrap();
        f.store.check_store_origin(Some(id), 1).unwrap();
        f
    }

    /// Register a host session under a reference of `kind`, which also names
    /// the harness. Every session has the same runner.
    fn register(
        f: &Fixture,
        kind: &str,
        reference: &str,
        session: &str,
    ) -> Result<SessionBinding, AgentMutationError> {
        f.store.register_session(&SessionRegistration {
            agent_id: AGENT,
            ref_kind: kind,
            session_ref: reference,
            harness: kind,
            session_id: session,
            project_root: Some("/project"),
            registered_by: "host",
            runner: Some("runner"),
            role: None,
            network: None,
            now_ms: 10,
        })
    }

    fn record(cut: &str, side: MoveSide, step: MoveStep, refs: &[MoveRef]) -> AgentMove {
        AgentMove {
            cut_id: cut.into(),
            agent_id: AGENT.into(),
            side,
            peer: "peer".into(),
            step,
            plan: json!({"participants":[{"module_id":"runner","refs":refs}]}),
            request_body: None,
            record_version: 1,
            claim_version: None,
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: None,
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 1,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        }
    }

    /// Move the Fonso from one computer to another, source release included.
    fn hop(source: &Fixture, receiver: &Fixture, cut: &str, now_ms: i64) -> CarriedInstall {
        let refs = source.store.agent_bound_refs(AGENT).unwrap();
        let mut leaving = record(cut, MoveSide::Source, MoveStep::Preparing, &refs);
        source.store.insert_agent_move(&leaving).unwrap();
        let rows = source.store.export_session_bindings(cut, AGENT).unwrap();
        let mut arriving = record(cut, MoveSide::Receiver, MoveStep::Activating, &refs);
        receiver.store.insert_agent_move(&arriving).unwrap();
        arriving.step = MoveStep::Activated;
        arriving.activated_at_ms = Some(now_ms);
        let (mut arrived, installed) = receiver
            .store
            .activate_agent_move_carrying(&arriving, &refs, &rows)
            .unwrap();
        arrived.step = MoveStep::Done;
        receiver
            .store
            .checkpoint_agent_move(&arrived, false)
            .unwrap();
        leaving.step = MoveStep::Released;
        leaving.updated_at_ms = now_ms;
        source.store.checkpoint_agent_move(&leaving, false).unwrap();
        installed
    }

    fn row(f: &Fixture, session: &str) -> CarriedBinding {
        f.store
            .read(|conn| carried_rows(conn, AGENT))
            .unwrap()
            .into_iter()
            .find(|row| row.session_id.as_deref() == Some(session))
            .unwrap()
    }

    #[test]
    fn a_session_rekeyed_elsewhere_can_register_again_after_it_returns() {
        // The second form changes the host kind on the same runner, so the
        // rows collide by runner instead of by harness.
        for (label, kind) in [("ref", "broca"), ("host", "broca-2")] {
            let a = computer(&format!("a-{label}"));
            let b = computer(&format!("b-{label}"));
            register(&a, "broca", "r0", "s").unwrap();
            a.store
                .set_session_network("broca", "s", "no", || 100)
                .unwrap();
            hop(&a, &b, "ab", 6000);
            register(&b, kind, "r1", "s").unwrap();
            b.store
                .set_session_network(kind, "s", "yes", || 200)
                .unwrap();
            let installed = hop(&b, &a, "ba", 7000);
            assert_eq!((installed.kept, installed.placeholders), (1, 0), "{label}");

            // The row keeps this computer's own history under the new ref.
            let returned = row(&a, "s");
            assert_eq!(returned.key(), (kind, "r1"));
            assert_eq!(returned.ended_at_ms, None);
            assert_eq!(returned.harness.as_deref(), Some(kind));
            assert_eq!(
                returned.network_history,
                vec![NetworkEntry {
                    network: "no".into(),
                    since_ms: 100,
                }]
            );
            let bound = register(&a, kind, "r1", "s").unwrap();
            assert_eq!(bound.session_ref, "r1");
            assert_eq!(a.store.agent_bound_refs(AGENT).unwrap().len(), 1);
        }
    }

    #[test]
    fn a_session_finished_on_another_computer_is_held_there_after_the_fonso_returns() {
        let (a, b, c) = (computer("a"), computer("b"), computer("c"));
        for session in ["x", "y", "z"] {
            register(&a, "broca", &format!("ref-{session}"), session).unwrap();
        }
        hop(&a, &b, "ab", 6000);
        // `y` also gets a new reference before it ends.
        register(&b, "broca", "ref-y2", "y").unwrap();
        for session in ["x", "y"] {
            b.store
                .end_session("broca", session, None, false, 6500)
                .unwrap();
        }
        let (sender, changes) = std::sync::mpsc::channel();
        a.store
            .set_session_change_listener(std::sync::Arc::new(move |batch| {
                sender.send(batch).unwrap();
            }));
        hop(&b, &a, "ba", 7000);
        let announced = changes.try_recv().unwrap().keys;
        for (session, reference) in [("x", "ref-x"), ("y", "ref-y2")] {
            let returned = row(&a, session);
            assert_eq!(returned.session_ref, reference);
            assert_eq!(returned.ended_at_ms, Some(6500));
            assert_eq!(returned.held_on.as_deref(), Some("b"));
            assert!(announced.iter().any(|key| key.session_id == session));
            // Its data is on the other computer, so it can't reopen here.
            let refused = register(&a, "broca", reference, session).unwrap_err();
            assert_eq!(refused.code, "session_on_other_machine");
            assert_eq!(refused.detail, Some(json!({"machine_id":"b"})));
        }
        assert_eq!(row(&a, "z").ended_at_ms, None);
        // The next computer hears about the real holder, not about this one.
        hop(&a, &c, "ac", 8000);
        for session in ["x", "y"] {
            assert_eq!(row(&c, session).held_on.as_deref(), Some("b"));
        }
    }

    #[test]
    fn a_session_finished_here_stays_held_here_across_a_round_trip() {
        let (a, b) = (computer("a"), computer("b"));
        for session in ["x", "z"] {
            register(&a, "broca", &format!("ref-{session}"), session).unwrap();
        }
        hop(&a, &b, "ab", 6000);
        hop(&b, &a, "ba", 7000);
        a.store
            .end_session("broca", "x", None, false, 7500)
            .unwrap();
        hop(&a, &b, "ab-2", 8000);
        // It was live when it last left `b`, but it finished on `a`.
        assert_eq!(row(&b, "x").held_on.as_deref(), Some("a"));
        hop(&b, &a, "ba-2", 9000);
        let returned = row(&a, "x");
        assert_eq!(returned.ended_at_ms, Some(7500));
        assert_eq!(returned.held_on, None);
        register(&a, "broca", "ref-x", "x").unwrap();
    }

    #[test]
    fn export_refuses_too_many_bindings_and_stops_reading_histories_past_the_byte_cap() {
        let f = computer("a");
        let add = |from: usize, to: usize| {
            f.store
                .db
                .with_conn_fenced(|tx| {
                    let mut insert = tx.prepare(
                        "INSERT INTO session_binding(ref_kind,ref,agent_id,project_root,
                             registered_by,registered_at_ms,ended_at_ms)
                         VALUES('broca',?1,?2,'','move',1,2)",
                    )?;
                    for i in from..to {
                        insert.execute(params![format!("{i:05}"), AGENT])?;
                    }
                    Ok(())
                })
                .unwrap();
        };
        add(0, CARRIED_ROWS_MAX);
        f.store
            .insert_agent_move(&record("cut", MoveSide::Source, MoveStep::Preparing, &[]))
            .unwrap();
        let rows = f.store.export_session_bindings("cut", AGENT).unwrap();
        assert_eq!(rows.len(), CARRIED_ROWS_MAX);
        add(CARRIED_ROWS_MAX, CARRIED_ROWS_MAX + 1);
        let refused = f.store.export_session_bindings("cut", AGENT).unwrap_err();
        assert_eq!(refused.code, "not_exportable");

        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO session_network(ref_kind,ref,network,since_ms)
                     SELECT ref_kind,ref,'yes',1 FROM session_binding WHERE ref<'00003'",
                    [],
                )
            })
            .unwrap();
        f.store
            .read(|conn| {
                let mut rows = head_rows(conn, AGENT, 3)?;
                assert!(load_histories(conn, &mut rows, u64::MAX)?);
                let sizes: Vec<u64> = rows
                    .iter()
                    .map(|row| serde_json::to_vec(row).unwrap().len() as u64 + 1)
                    .collect();
                assert!(load_histories(conn, &mut rows, sizes.iter().sum())?);
                // The second row crosses the cap, so the third is never read.
                let mut rows = head_rows(conn, AGENT, 3)?;
                assert!(!load_histories(conn, &mut rows, sizes[0] + sizes[1] - 1)?);
                assert_eq!(rows[1].network_history.len(), 1);
                assert!(rows[2].network_history.is_empty());
                Ok(())
            })
            .unwrap();
    }
}
