//! The chats on this computer that belong to retired agents, so the module
//! that stores chat data (Magic Context) can delete it without working out
//! merge chains and retirements itself.
//!
//! An agent retired with reason `deleted` (stored as `terminal_reason =
//! 'retired'`) or merged into another agent never becomes live again, and
//! registration refuses a gone agent, so a binding recorded under such an
//! agent can never later belong to a live one. A merge never moves bindings:
//! when B merges into A, B's bindings stay under B. A binding therefore
//! belongs to a retired agent when its own agent is retired, or when its
//! agent's chain of `merged_into` links ends at a retired agent.

use std::collections::{HashMap, HashSet};

use rusqlite::{params, Connection};
use serde::Serialize;

use crate::{RegistryError, RegistryStore};

/// Migration 35. `agent.retired_chats` lists, for every chat it returns, the
/// other bindings on this computer that share its host session id under a
/// different harness. Every existing `session_binding` index starts with
/// another column, so finding bindings by session id alone needs its own.
pub(crate) const V35_SESSION_ID_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS session_binding_session_id ON session_binding(session_id);";

/// Where the next page starts: the last listed chat's sort key. A binding's
/// `(ref_kind, ref)` is its primary key, so together with the retired agent
/// it orders every chat, including those with no host session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetiredChatCursor {
    pub retired_agent_id: String,
    pub ref_kind: String,
    pub session_ref: String,
}

/// Another binding on this computer holding the same host session id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChatHolder {
    pub agent_id: String,
    pub harness: String,
}

/// One chat of a retired agent. Field order is the wire order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetiredChat {
    /// The agent retired with reason `deleted` at the end of the merge chain.
    pub retired_agent_id: String,
    /// The agent the binding is recorded under; equal to `retired_agent_id`
    /// when that agent was retired directly.
    pub agent_id: String,
    /// Whether a host session was opened for this binding on this computer.
    /// A binding carried in by a move and never opened has no harness or
    /// session, but the chat's data may still be stored here.
    pub opened_here: bool,
    pub harness: Option<String>,
    /// The host session id, when `opened_here`.
    pub session: Option<String>,
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    /// Omitted for `head`, the same rule `agent.sessions` follows.
    #[serde(skip_serializing_if = "crate::session_lifecycle::is_head_role")]
    pub role: String,
    /// Bindings under other harnesses with the same session id whose agent
    /// is outside this chat's retired chain, in `(agent_id, harness)` order.
    /// Always empty for a chat not opened here: it has no session id.
    pub also_held_by: Vec<ChatHolder>,
}

/// One page of retired chats, read in a single snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetiredChatPage {
    pub chats: Vec<RetiredChat>,
    pub next: Option<RetiredChatCursor>,
    /// Whether this computer has a hub identity log installed, read in the
    /// same snapshot as the chats.
    pub on_hub: bool,
}

/// Map every agent whose merge chain ends at a retired agent (including the
/// retired agent itself) to that retired agent. A chain that ends at a live
/// or unknown agent maps to nothing. Merge cycles should never exist, but a
/// corrupt or hand-edited store could hold one, so each walk remembers the
/// agents it visited and stops, excluding the chain, when it meets one again.
pub(crate) fn retired_chain_ends(conn: &Connection) -> rusqlite::Result<HashMap<String, String>> {
    let mut statement = conn.prepare(
        "SELECT agent_id, terminal_reason, merged_into FROM agent
         WHERE terminal_reason IS NOT NULL",
    )?;
    let terminal = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                (row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?),
            ))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?;
    Ok(chain_ends(&terminal))
}

/// `terminal` maps each gone agent to its stored `(terminal_reason,
/// merged_into)`.
fn chain_ends(terminal: &HashMap<String, (String, Option<String>)>) -> HashMap<String, String> {
    let mut ends = HashMap::new();
    for start in terminal.keys() {
        let mut current = start;
        let mut visited = HashSet::new();
        let end = loop {
            if !visited.insert(current) {
                break None;
            }
            match terminal.get(current) {
                Some((reason, _)) if reason == "retired" => break Some(current),
                Some((reason, Some(next))) if reason == "merged" => current = next,
                // A merge into a live or unknown agent: nothing retired.
                _ => break None,
            }
        };
        if let Some(end) = end {
            ends.insert(start.clone(), end.clone());
        }
    }
    ends
}

impl RegistryStore {
    /// One page of the chats on this computer whose agent is retired, or
    /// merged into a chain that ends at a retired agent, in
    /// `(retired_agent_id, ref_kind, ref)` order after `after`. Bindings with
    /// no local host registration (carried in by a move) are listed
    /// too, because data for the chat may still be stored on this computer.
    /// The page, the other holders of each session id and whether a hub log
    /// is installed come from one read snapshot on the read-only connection.
    pub fn agent_retired_chats(
        &self,
        after: Option<&RetiredChatCursor>,
        limit: usize,
    ) -> Result<RetiredChatPage, RegistryError> {
        self.read(|conn| {
            let on_hub: bool = conn.query_row(
                "SELECT hub_log_base IS NOT NULL FROM identity_log_state WHERE id=1",
                [],
                |row| row.get(0),
            )?;
            let ends = retired_chain_ends(conn)?;
            if ends.is_empty() {
                return Ok(RetiredChatPage {
                    chats: Vec::new(),
                    next: None,
                    on_hub,
                });
            }
            let ends_json = serde_json::to_string(&ends)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let mut statement = conn.prepare(
                "WITH ends(agent_id, retired_agent_id) AS (SELECT key, value FROM json_each(?1))
                 SELECT ends.retired_agent_id, b.agent_id, b.harness, b.session_id,
                        b.ref_kind, b.ref, b.role, b.registered_here
                 FROM session_binding AS b JOIN ends ON ends.agent_id = b.agent_id
                 WHERE ?2 IS NULL OR ends.retired_agent_id > ?2
                       OR (ends.retired_agent_id = ?2
                           AND (b.ref_kind > ?3 OR (b.ref_kind = ?3 AND b.ref > ?4)))
                 ORDER BY ends.retired_agent_id, b.ref_kind, b.ref
                 LIMIT ?5",
            )?;
            let mut chats = statement
                .query_map(
                    params![
                        ends_json,
                        after.map(|cursor| cursor.retired_agent_id.as_str()),
                        after.map(|cursor| cursor.ref_kind.as_str()),
                        after.map(|cursor| cursor.session_ref.as_str()),
                        // One extra row says whether another page follows.
                        i64::try_from(limit).unwrap_or(i64::MAX).saturating_add(1),
                    ],
                    |row| {
                        let session: Option<String> = row.get(3)?;
                        let registered_here: bool = row.get(7)?;
                        let opened_here = registered_here && session.is_some();
                        Ok(RetiredChat {
                            retired_agent_id: row.get(0)?,
                            agent_id: row.get(1)?,
                            opened_here,
                            harness: if opened_here { row.get(2)? } else { None },
                            session: session.filter(|_| opened_here),
                            ref_kind: row.get(4)?,
                            session_ref: row.get(5)?,
                            role: row.get(6)?,
                            also_held_by: Vec::new(),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = if chats.len() > limit {
                chats.truncate(limit);
                chats.last().map(|last| RetiredChatCursor {
                    retired_agent_id: last.retired_agent_id.clone(),
                    ref_kind: last.ref_kind.clone(),
                    session_ref: last.session_ref.clone(),
                })
            } else {
                None
            };
            let mut holders = conn.prepare(
                "SELECT agent_id, harness FROM session_binding
                 WHERE session_id = ?1 AND harness IS NOT NULL AND harness IS NOT ?2
                 ORDER BY agent_id, harness",
            )?;
            for chat in &mut chats {
                // With no session id there is nothing to share.
                let Some(session) = &chat.session else {
                    continue;
                };
                let rows = holders
                    .query_map(params![session, chat.harness], |row| {
                        Ok(ChatHolder {
                            agent_id: row.get(0)?,
                            harness: row.get(1)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                // A holder in the same retired chain is the same retired
                // agent's chat, not a reason to keep the session.
                chat.also_held_by = rows
                    .into_iter()
                    .filter(|holder| ends.get(&holder.agent_id) != Some(&chat.retired_agent_id))
                    .collect();
            }
            Ok(RetiredChatPage {
                chats,
                next,
                on_hub,
            })
        })
    }
}

#[cfg(test)]
#[path = "retired_chats_tests.rs"]
mod tests;
