//! When a bound session ended, which llm-runner hosts it, the per-agent list
//! of sessions, and the retention of ended bindings.
//!
//! All of it lives on `session_binding`, which is machine-local: nothing here
//! is written to `registry_journal` or sent to the identity log, so `verify`
//! and journal replay never see it.

use std::{
    borrow::Borrow,
    sync::atomic::{AtomicI64, Ordering},
};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;

use crate::{
    agent::AgentMutationError, session_network::network_history, session_refusal, RegistryError,
    RegistryStore,
};

/// Migration 15. `runner` names the module id of the llm-runner hosting the
/// session (for example `broca`); `ended_at_ms` is when the session was seen
/// to end. Rows written before this migration have neither. The first index
/// serves the per-agent list in its page order, newest registration first.
/// The second makes a runner's session id name one binding: a runner owns its
/// session namespace, so callers that know only `{runner, session}` can find
/// the harness and project root behind it. Rows with no runner are outside it.
pub const V15_SESSION_LIFECYCLE: &str = r#"
ALTER TABLE session_binding ADD COLUMN runner TEXT NULL;
ALTER TABLE session_binding ADD COLUMN ended_at_ms INTEGER NULL;
CREATE INDEX session_binding_agent
    ON session_binding(agent_id, registered_at_ms DESC, ref_kind, ref);
CREATE UNIQUE INDEX session_binding_runner
    ON session_binding(runner, session_id) WHERE runner IS NOT NULL;
"#;

/// Remote finished sessions retain metadata without pretending their data
/// moved. The partial index lets open-only paging skip the ended backlog.
pub const V17_SESSION_LOCATION: &str = r#"
ALTER TABLE session_binding ADD COLUMN held_on TEXT NULL;
CREATE INDEX session_binding_open_agent
    ON session_binding(agent_id, registered_at_ms DESC, ref_kind, ref)
    WHERE ended_at_ms IS NULL;
"#;

/// Existing bindings default to `head`. Delegated work and its runner stay on
/// the computer that launched them when the head agent moves.
pub const V24_SESSION_ROLE: &str = "ALTER TABLE session_binding ADD COLUMN role TEXT NOT NULL DEFAULT 'head' CHECK(role IN ('head','delegated'));";

// Backfill delegated sessions registered before Prefrontal sent a role.
// Prefrontal registers delegated runs as `alfonso:` plus Broca's label.
// Heads use `alfonso:head:<agent_id>[:<epoch>]` or the raw runner session ID.
macro_rules! delegated_session_prefix_backfill {
    () => {
        r#"
WITH delegated_prefixes(prefix) AS (
    VALUES ('alfonso:bg_'), ('alfonso:consult-'), ('alfonso:sidekick-'), ('alfonso:oneshot-')
)
UPDATE session_binding SET role = 'delegated'
WHERE role = 'head' AND EXISTS (
    SELECT 1 FROM delegated_prefixes
    WHERE substr(session_binding.session_id, 1, length(prefix)) = prefix
);
"#
    };
}
pub(crate) use delegated_session_prefix_backfill;
pub(crate) const V34_DELEGATED_SESSION_PREFIX_BACKFILL: &str = delegated_session_prefix_backfill!();

/// One retention batch: delete up to `?2` delegated bindings that ended before
/// `?1`, keeping every binding of an agent with an open move. The partial
/// index covers only ended delegated bindings, so open bindings and head
/// bindings (which are kept forever) cost nothing to skip.
pub(crate) const PRUNE_ENDED_SQL: &str = "DELETE FROM session_binding WHERE rowid IN (
     SELECT rowid FROM session_binding INDEXED BY session_binding_ended_delegated
     WHERE ended_at_ms IS NOT NULL AND ended_at_ms < ?1
       AND role = 'delegated'
       AND agent_id NOT IN (
           SELECT agent_id FROM agent_move
           WHERE step NOT IN ('released','aborted','done','taken_over'))
      LIMIT ?2) RETURNING agent_id,harness,session_id";

pub(crate) fn is_head_role(role: &str) -> bool {
    role == "head"
}

pub(crate) fn registration_role(role: Option<&str>) -> Result<&str, AgentMutationError> {
    match role {
        None | Some("head") => Ok("head"),
        Some("delegated") => Ok("delegated"),
        Some(_) => Err(session_refusal(
            "invalid_request",
            "role must be head or delegated",
            None,
        )),
    }
}

/// How long a delegated binding is kept after its session ended. Head
/// bindings and bindings that never ended do not expire.
pub const SESSION_RETENTION_MS: i64 = 365 * 24 * 60 * 60 * 1000;

/// New registrations must name their hosting module, even when an older
/// binding has no runner recorded.
pub(crate) fn registration_runner(runner: Option<&str>) -> Result<&str, AgentMutationError> {
    let runner =
        runner.ok_or_else(|| session_refusal("invalid_request", "missing field `runner`", None))?;
    if runner.is_empty() || runner.len() > 64 {
        return Err(session_refusal(
            "invalid_request",
            "runner must be 1 to 64 bytes",
            None,
        ));
    }
    if runner.chars().any(char::is_control) {
        return Err(session_refusal(
            "invalid_request",
            "runner must not contain control characters",
            None,
        ));
    }
    Ok(runner)
}

/// Rows deleted per retention transaction, so a large backlog never holds the
/// writer connection for long and other writes interleave between batches.
const PRUNE_BATCH: i64 = 500;

/// What ending a session found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionEnd {
    /// No binding has this harness and session id.
    NotFound,
    /// The binding was open and is now ended at this time.
    Ended { ended_at_ms: i64 },
    /// The binding had already ended at this time; nothing was written.
    AlreadyEnded { ended_at_ms: i64 },
}

/// A clean end the liveness feed reported for one host session. `runner`,
/// when the feed named one, limits the stamp to a binding of that runner or
/// one with no runner recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoneSession {
    pub harness: String,
    pub session_id: String,
    pub runner: Option<String>,
    pub ended_at_ms: i64,
    pub registration_revision: i64,
}

// The liveness bucket watch captures this watermark without waiting for
// SQLite. Allocate a revision inside the binding write; a rollback may leave
// a gap, but a later registration must never reuse a queued delete's revision.
static REGISTRATION_CLOCK: AtomicI64 = AtomicI64::new(0);

pub(crate) fn observe_registration_clock(conn: &Connection) -> rusqlite::Result<()> {
    let revision = conn.query_row(
        "SELECT revision FROM session_registration_clock WHERE id=1",
        [],
        |row| row.get(0),
    )?;
    REGISTRATION_CLOCK.fetch_max(revision, Ordering::SeqCst);
    Ok(())
}

pub(crate) fn next_registration_revision(tx: &Transaction<'_>) -> rusqlite::Result<i64> {
    let revision = REGISTRATION_CLOCK
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |revision| {
            revision.checked_add(1)
        })
        .map_err(|_| rusqlite::Error::InvalidQuery)?
        + 1;
    tx.execute(
        "UPDATE session_registration_clock SET revision=?1 WHERE id=1",
        [revision],
    )?;
    Ok(revision)
}

/// One row of the per-agent session list. `session` is the stored host
/// session id; it and `harness` are null for a reference that moved in from
/// another machine and has not been opened here yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AgentSession {
    #[serde(skip_serializing_if = "is_head_role")]
    pub role: String,
    pub runner: Option<String>,
    pub session: Option<String>,
    pub harness: Option<String>,
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    pub project_root: Option<String>,
    pub registered_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    /// The network value currently in effect, `unknown` with no history.
    pub network: String,
    #[serde(rename = "heldOn", skip_serializing_if = "Option::is_none")]
    pub held_on: Option<String>,
}

impl AgentSession {
    pub(crate) fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            runner: row.get(0)?,
            session: row.get(1)?,
            harness: row.get(2)?,
            ref_kind: row.get(3)?,
            session_ref: row.get(4)?,
            project_root: row.get(5)?,
            registered_at_ms: row.get(6)?,
            ended_at_ms: row.get(7)?,
            network: row.get(8)?,
            held_on: row.get(9)?,
            role: row.get(10)?,
        })
    }
}

/// Where the next page starts: just after this row in list order. Keyset
/// paging keeps a cursor valid across inserts, which land on earlier pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionCursor {
    pub registered_at_ms: i64,
    pub ref_kind: String,
    pub session_ref: String,
}

/// A session binding found by either a runner-and-session pair or a
/// harness-and-session pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunnerSessionBinding {
    #[serde(skip_serializing_if = "is_head_role")]
    pub role: String,
    pub agent_id: String,
    pub runner: Option<String>,
    pub session: String,
    pub harness: Option<String>,
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    pub project_root: Option<String>,
    pub ended_at_ms: Option<i64>,
    /// The network value currently in effect, `unknown` with no history.
    pub network: String,
    /// Every recorded network value, oldest first; empty with no history.
    pub network_history: Vec<crate::NetworkEntry>,
    #[serde(rename = "heldOn", skip_serializing_if = "Option::is_none")]
    pub held_on: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentSessionPage {
    pub sessions: Vec<AgentSession>,
    /// `None` on the last page.
    pub next: Option<SessionCursor>,
}

impl RegistryStore {
    pub fn session_registration_revision() -> i64 {
        REGISTRATION_CLOCK.load(Ordering::SeqCst)
    }

    /// Mark the binding of a host session ended. A runner named here fills a
    /// binding that has none, unless another binding already holds that
    /// runner and session id, in which case the end is still recorded and the
    /// runner left empty; one that differs from the recorded runner is
    /// refused `runner_mismatch` with nothing written. With `if_runnerless`,
    /// only a binding with no recorded runner may end: a recorded runner is
    /// refused `runner_present` with nothing written, and naming a runner as
    /// well refuses `invalid_params`. Ending an ended session returns its
    /// first end time and writes nothing, not even a missing runner; an
    /// already-ended binding stays ended under `if_runnerless` too.
    pub fn end_session(
        &self,
        harness: &str,
        session_id: &str,
        runner: Option<&str>,
        if_runnerless: bool,
        now_ms: i64,
    ) -> Result<SessionEnd, AgentMutationError> {
        let mut key = None;
        let outcome = self.db.with_conn_fenced(|tx| {
            let result =
                Self::end_session_in(tx, harness, session_id, runner, if_runnerless, now_ms);
            if matches!(result, Ok(SessionEnd::Ended { .. })) {
                key = crate::session_notify::key_for_host(tx, harness, session_id)?;
            }
            Ok(result)
        });
        if matches!(outcome, Ok(Ok(_))) {
            self.notify_session_changes(key.into_iter().collect());
        }
        match outcome {
            Ok(result) => result,
            Err(error) => Err(session_refusal("storage_error", error.to_string(), None)),
        }
    }

    // A refusal is returned inside `Ok`, which commits the transaction. That
    // is safe because every check runs before the single write at the end.
    fn end_session_in(
        tx: &Transaction<'_>,
        harness: &str,
        session_id: &str,
        runner: Option<&str>,
        if_runnerless: bool,
        now_ms: i64,
    ) -> Result<SessionEnd, AgentMutationError> {
        if if_runnerless && runner.is_some() {
            return Err(session_refusal(
                "invalid_params",
                "runner and if_runnerless cannot be combined",
                None,
            ));
        }
        let row: Option<(Option<String>, Option<i64>)> = tx
            .query_row(
                "SELECT runner, ended_at_ms FROM session_binding WHERE harness=?1 AND session_id=?2",
                params![harness, session_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((recorded, ended_at_ms)) = row else {
            return Ok(SessionEnd::NotFound);
        };
        if !if_runnerless {
            if let (Some(recorded), Some(named)) = (recorded.as_deref(), runner) {
                if recorded != named {
                    return Err(session_refusal(
                        "runner_mismatch",
                        format!("this session is hosted by runner {recorded}, not {named}"),
                        Some(serde_json::json!({"runner": recorded})),
                    ));
                }
            }
        }
        if let Some(ended_at_ms) = ended_at_ms {
            return Ok(SessionEnd::AlreadyEnded { ended_at_ms });
        }
        if if_runnerless {
            if let Some(recorded) = recorded.as_deref() {
                return Err(session_refusal(
                    "runner_present",
                    format!("this session is hosted by runner {recorded}"),
                    Some(serde_json::json!({"runner": recorded})),
                ));
            }
        }
        let runner = match runner {
            Some(named)
                if recorded.is_none() && runner_session_owner(tx, named, session_id)?.is_some() =>
            {
                None
            }
            named => named,
        };
        tx.execute(
            "UPDATE session_binding SET ended_at_ms=?3, runner=COALESCE(runner, ?4)
             WHERE harness=?1 AND session_id=?2",
            params![harness, session_id, now_ms, runner],
        )?;
        Ok(SessionEnd::Ended {
            ended_at_ms: now_ms,
        })
    }

    /// Stamp the end time on the open bindings of sessions the liveness feed
    /// reported `gone`, in one transaction. A newer registration supersedes
    /// the stamp, and an already-ended binding keeps its first end time.
    /// Reads the stamps only after obtaining the writer, so a caller can
    /// discard any pending deletes cancelled while waiting to write.
    /// Returns how many bindings were stamped.
    pub fn stamp_gone_sessions(
        &self,
        stamps: impl IntoIterator<Item = impl Borrow<GoneSession>>,
    ) -> Result<usize, RegistryError> {
        let mut keys = Vec::new();
        let result = self
            .db
            .with_conn_fenced(|tx| {
                let mut statement = tx.prepare_cached(
                    "UPDATE session_binding SET ended_at_ms=?3
                     WHERE harness=?1 AND session_id=?2 AND ended_at_ms IS NULL
                        AND registration_revision<=?5
                       AND (?4 IS NULL OR runner IS NULL OR runner=?4)",
                )?;
                let mut stamped = 0;
                for stamp in stamps {
                    let stamp = stamp.borrow();
                    let changed = statement.execute(params![
                        stamp.harness,
                        stamp.session_id,
                        stamp.ended_at_ms,
                        stamp.runner,
                        stamp.registration_revision,
                    ])?;
                    stamped += changed;
                    if changed != 0 {
                        if let Some(key) = crate::session_notify::key_for_host(
                            tx,
                            &stamp.harness,
                            &stamp.session_id,
                        )? {
                            keys.push(key);
                        }
                    }
                }
                Ok(stamped)
            })
            .map_err(RegistryError::Store);
        if result.is_ok() {
            self.notify_session_changes(keys);
        }
        result
    }

    /// Delete delegated bindings whose session ended more than
    /// [`SESSION_RETENTION_MS`] before `now_ms`. Keep bindings at the exact
    /// boundary, heads, and bindings that never ended. Keep every binding of
    /// an agent with an open move, because it still reads the agent's
    /// references. Returns how many were deleted.
    pub fn prune_ended_sessions(&self, now_ms: i64) -> Result<usize, RegistryError> {
        let cutoff = now_ms.saturating_sub(SESSION_RETENTION_MS);
        let mut pruned = 0;
        loop {
            let mut keys = Vec::new();
            let deleted = self
                .db
                .with_conn_fenced(|tx| {
                    let mut statement = tx.prepare(PRUNE_ENDED_SQL)?;
                    let rows = statement
                        .query_map(params![cutoff, PRUNE_BATCH], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, Option<String>>(1)?,
                                row.get::<_, Option<String>>(2)?,
                            ))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    let deleted = rows.len();
                    for (agent_id, harness, session_id) in rows {
                        if let (Some(harness), Some(session_id)) = (harness, session_id) {
                            keys.push(crate::SessionChangeKey {
                                agent_id,
                                harness,
                                session_id,
                            });
                        }
                    }
                    Ok(deleted)
                })
                .map_err(RegistryError::Store)?;
            self.notify_session_changes(keys);
            pruned += deleted;
            if (deleted as i64) < PRUNE_BATCH {
                return Ok(pruned);
            }
        }
    }

    /// The binding a runner's session id names. A binding registered without
    /// a runner is not found here; callers fall back to looking it up by
    /// harness and session id.
    pub fn session_binding_for_runner(
        &self,
        runner: &str,
        session: &str,
    ) -> Result<Option<RunnerSessionBinding>, RegistryError> {
        self.session_binding_for_key("runner", runner, session)
    }

    /// The binding a harness's session id names, including bindings registered
    /// before a runner was recorded.
    pub fn session_binding_for_harness(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<Option<RunnerSessionBinding>, RegistryError> {
        self.session_binding_for_key("harness", harness, session)
    }

    fn session_binding_for_key(
        &self,
        key_column: &str,
        key: &str,
        session: &str,
    ) -> Result<Option<RunnerSessionBinding>, RegistryError> {
        self.read(|conn| session_binding_for_key_in(conn, key_column, key, session))
    }

    /// One page of an agent's session bindings, newest registration first,
    /// ties in `(ref_kind, ref)` order. A retired or merged agent still lists
    /// its bindings; an id no agent ever had is refused `unknown_agent`. The
    /// agent check and the page are read in one snapshot from the read-only
    /// connection.
    pub fn agent_sessions(
        &self,
        agent_id: &str,
        after: Option<&SessionCursor>,
        limit: usize,
    ) -> Result<AgentSessionPage, AgentMutationError> {
        self.agent_sessions_filtered(agent_id, after, limit, false)
    }

    /// The same keyset page, optionally limited to bindings not yet ended.
    pub fn agent_sessions_filtered(
        &self,
        agent_id: &str,
        after: Option<&SessionCursor>,
        limit: usize,
        open: bool,
    ) -> Result<AgentSessionPage, AgentMutationError> {
        self.read(|conn| {
            if crate::agent::load_row(conn, agent_id)?.is_none() {
                return Ok(Err(session_refusal(
                    "unknown_agent",
                    format!("unknown agent {agent_id}"),
                    None,
                )));
            }
            let open_clause = if open { "AND ended_at_ms IS NULL" } else { "" };
            let mut statement = conn.prepare(&format!(
                "SELECT runner, session_id, harness, ref_kind, ref, NULLIF(project_root,''),
                        registered_at_ms, ended_at_ms,
                        COALESCE((SELECT network FROM session_network AS history
                                  WHERE history.ref_kind=session_binding.ref_kind
                                    AND history.ref=session_binding.ref
                                  ORDER BY since_ms DESC LIMIT 1), ?6), held_on, role
                 FROM session_binding
                  WHERE agent_id=?1
                    {open_clause}
                   AND (?2 IS NULL OR registered_at_ms < ?2
                        OR (registered_at_ms = ?2
                            AND (ref_kind > ?3 OR (ref_kind = ?3 AND ref > ?4))))
                 ORDER BY registered_at_ms DESC, ref_kind, ref
                 LIMIT ?5",
            ))?;
            let mut sessions = statement
                .query_map(
                    params![
                        agent_id,
                        after.map(|cursor| cursor.registered_at_ms),
                        after.map(|cursor| cursor.ref_kind.as_str()),
                        after.map(|cursor| cursor.session_ref.as_str()),
                        // One extra row says whether another page follows.
                        i64::try_from(limit).unwrap_or(i64::MAX).saturating_add(1),
                        crate::NETWORK_ABSENT,
                    ],
                    AgentSession::from_row,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = if sessions.len() > limit {
                sessions.truncate(limit);
                sessions.last().map(|last| SessionCursor {
                    registered_at_ms: last.registered_at_ms,
                    ref_kind: last.ref_kind.clone(),
                    session_ref: last.session_ref.clone(),
                })
            } else {
                None
            };
            Ok(Ok(AgentSessionPage { sessions, next }))
        })?
    }
}

/// The `(ref_kind, ref, agent_id)` of the binding holding this runner and
/// session id, if any.
pub(crate) fn runner_session_owner(
    tx: &Transaction<'_>,
    runner: &str,
    session_id: &str,
) -> rusqlite::Result<Option<(String, String, String)>> {
    tx.query_row(
        "SELECT ref_kind, ref, agent_id FROM session_binding WHERE runner=?1 AND session_id=?2",
        params![runner, session_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
}

#[cfg(test)]
#[path = "session_lifecycle_tests.rs"]
mod tests;

pub(crate) fn session_binding_for_key_in(
    conn: &Connection,
    key_column: &str,
    key: &str,
    session: &str,
) -> rusqlite::Result<Option<RunnerSessionBinding>> {
    conn.query_row(
        &format!(
            "SELECT agent_id, runner, session_id, harness, ref_kind, ref,
                NULLIF(project_root,''), ended_at_ms, held_on, role
         FROM session_binding WHERE {key_column}=?1 AND session_id=?2"
        ),
        params![key, session],
        |row| {
            Ok(RunnerSessionBinding {
                agent_id: row.get(0)?,
                runner: row.get(1)?,
                session: row.get(2)?,
                harness: row.get(3)?,
                ref_kind: row.get(4)?,
                session_ref: row.get(5)?,
                project_root: row.get(6)?,
                ended_at_ms: row.get(7)?,
                network: crate::NETWORK_ABSENT.to_owned(),
                network_history: Vec::new(),
                held_on: row.get(8)?,
                role: row.get(9)?,
            })
        },
    )
    .optional()?
    .map(|mut binding| {
        // Read in the same snapshot as the binding.
        binding.network_history = network_history(conn, &binding.ref_kind, &binding.session_ref)?;
        if let Some(current) = binding.network_history.last() {
            binding.network = current.network.clone();
        }
        Ok(binding)
    })
    .transpose()
}
