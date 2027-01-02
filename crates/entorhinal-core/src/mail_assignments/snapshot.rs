use cortexkit_mail_source::{HistoryError, Rule, RuleEntry, RuleHistory};
use rusqlite::{params, Connection, OptionalExtension, Params, Row};
use serde::{Deserialize, Serialize};

use super::operations::sql_error;
use super::rules::read_enum;
use super::{parse_rule, refusal, AssignmentState, MailAckReason, MailAckStatus, MailSource};
use crate::{RegistryError, RegistryStore};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailHistoryInterval {
    pub revision: String,
    pub rule: Rule,
    pub effective_ms: i64,
    pub until_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailAssignment {
    pub assignment_id: String,
    pub agent_id: String,
    pub revision: String,
    pub source: MailSource,
    pub module_id: String,
    pub computer_id: String,
    pub address_id: String,
    pub address: String,
    pub rule: Rule,
    pub state: AssignmentState,
    pub effective_ms: Option<i64>,
    pub updated_at_ms: i64,
    pub history: Vec<MailHistoryInterval>,
}

impl MailAssignment {
    /// Turn the prior intervals and current rule into the source matcher's input.
    pub fn rule_history(&self) -> Result<Option<RuleHistory>, HistoryError> {
        let Some(effective_ms) = self.effective_ms else {
            return Ok(None);
        };
        let mut entries = self
            .history
            .iter()
            .map(|prior| RuleEntry::new(&prior.revision, prior.effective_ms, prior.rule.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        entries.push(RuleEntry::new(
            &self.revision,
            effective_ms,
            self.rule.clone(),
        )?);
        RuleHistory::new(entries).map(Some)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailRestriction {
    pub agent_id: String,
    pub restriction_revision: String,
    pub broad_access_restricted: bool,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailComputerAck {
    pub agent_id: String,
    pub computer_id: String,
    pub restriction_revision: String,
    pub status: MailAckStatus,
    pub reason: Option<MailAckReason>,
    pub module_id: Option<String>,
    pub provider_set: Vec<String>,
    pub updated_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer_episode: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailAssignmentsForAgent {
    pub agent_id: String,
    pub assignments: Vec<MailAssignment>,
    pub restriction: Option<MailRestriction>,
    pub computer_acks: Vec<MailComputerAck>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailActiveCursor {
    pub agent_id: String,
    pub assignment_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailActivePage {
    pub assignments: Vec<MailAssignment>,
    pub next: Option<MailActiveCursor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailRestrictionsPage {
    pub restrictions: Vec<MailRestriction>,
    pub next: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MailProviderAccess {
    pub restriction_revision: String,
    pub broad_access_restricted: bool,
    pub assignments: Vec<MailAssignment>,
}

const ASSIGNMENT_COLUMNS: &str = "assignment_id,agent_id,revision,source,module_id,computer_id,
    address_id,address,rule_json,state,effective_ms,updated_at_ms";
const RESTRICTION_COLUMNS: &str =
    "agent_id,restriction_revision,broad_access_restricted,updated_at_ms";

fn decode_assignment(r: &Row<'_>) -> rusqlite::Result<MailAssignment> {
    Ok(MailAssignment {
        assignment_id: r.get(0)?,
        agent_id: r.get(1)?,
        revision: r.get::<_, i64>(2)?.to_string(),
        source: read_enum(r, 3)?,
        module_id: r.get(4)?,
        computer_id: r.get(5)?,
        address_id: r.get(6)?,
        address: r.get(7)?,
        rule: parse_rule(r.get_ref(8)?.as_str()?).map_err(sql_error)?,
        state: read_enum(r, 9)?,
        effective_ms: r.get(10)?,
        updated_at_ms: r.get(11)?,
        history: Vec::new(),
    })
}

fn assignments(
    conn: &Connection,
    suffix: &str,
    args: impl Params,
) -> rusqlite::Result<Vec<MailAssignment>> {
    conn.prepare(&format!(
        "SELECT {ASSIGNMENT_COLUMNS} FROM mail_assignment {suffix}"
    ))?
    .query_map(args, decode_assignment)?
    .collect()
}

fn load_history(conn: &Connection, assignments: &mut [MailAssignment]) -> rusqlite::Result<()> {
    if assignments.is_empty() {
        return Ok(());
    }
    let mut stmt = conn.prepare(
        "SELECT revision,rule_json,effective_ms,until_ms FROM mail_assignment_history
         WHERE assignment_id=?1 ORDER BY revision",
    )?;
    for a in assignments {
        a.history = stmt
            .query_map([&a.assignment_id], |r| {
                Ok(MailHistoryInterval {
                    revision: r.get::<_, i64>(0)?.to_string(),
                    rule: parse_rule(r.get_ref(1)?.as_str()?).map_err(sql_error)?,
                    effective_ms: r.get(2)?,
                    until_ms: r.get(3)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
    }
    Ok(())
}

fn decode_restriction(row: &Row<'_>) -> rusqlite::Result<MailRestriction> {
    Ok(MailRestriction {
        agent_id: row.get(0)?,
        restriction_revision: row.get::<_, i64>(1)?.to_string(),
        broad_access_restricted: row.get(2)?,
        updated_at_ms: row.get(3)?,
    })
}

pub(super) fn restriction_revision(conn: &Connection, agent_id: &str) -> rusqlite::Result<i64> {
    Ok(conn
        .query_row(
            "SELECT restriction_revision FROM mail_restriction WHERE agent_id=?1",
            [agent_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0))
}

fn page_size(limit: usize) -> i64 {
    // Read one extra row to distinguish a final full page from an ongoing scan.
    i64::try_from(limit).unwrap_or(i64::MAX).saturating_add(1)
}

/// Retiring or merging an agent can remove assignments through a trigger.
/// A snapshot can change served mail state without replaying mail entries.
/// `mail.computer_ack` is omitted so provider confirmations never wake
/// `entorhinal.changes` readers; Desktop tracks confirmation status on
/// `mail.assignments_watch` instead.
pub(super) fn current_mail_change_generation(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM mail_restriction) THEN
             COALESCE((SELECT MAX(seq) FROM registry_journal
              WHERE op IN ('mail.assign', 'mail.move', 'mail.edit', 'mail.unassign',
                           'mail.lift_limit', 'mail.end_all', 'mail.activate', 'agent.dispose', 'agent.merge',
                           'shared.snapshot', 'hub.snapshot')), 0)
         ELSE 0 END",
        [],
        |row| row.get(0),
    )
}

pub(super) fn live_mail_agent_name(
    conn: &Connection,
    agent_id: &str,
) -> Result<String, RegistryError> {
    let row = crate::agent::load_row(conn, agent_id)?
        .ok_or_else(|| refusal("unknown_agent", "Unknown Fonso", None))?;
    if row.status != "live" {
        return Err(refusal("gone", "Fonso is gone", row.gone()));
    }
    Ok(row.name)
}

impl RegistryStore {
    pub fn mail_change_generation(&self) -> Result<i64, RegistryError> {
        self.read(current_mail_change_generation)
    }

    pub fn live_mail_agent_name(&self, agent_id: &str) -> Result<String, RegistryError> {
        self.read(|conn| Ok(live_mail_agent_name(conn, agent_id)))?
    }

    pub fn mail_address_assignment(
        &self,
        computer: &str,
        source: MailSource,
        address_id: &str,
    ) -> Result<Option<MailAssignment>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT {ASSIGNMENT_COLUMNS} FROM mail_assignment WHERE computer_id=?1 AND source=?2 AND address_id=?3"),
                params![computer, source.as_str(), address_id],
                decode_assignment,
            ).optional()
        })
    }

    pub fn mail_active_agents(&self, computer: &str) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            conn.prepare("SELECT DISTINCT agent_id FROM mail_assignment WHERE computer_id=?1 AND state='active'")?
                .query_map([computer], |row| row.get(0))?
                .collect()
        })
    }

    /// Every Fonso that has an address assigned, on any computer and in any state.
    pub fn mail_assigned_agents(&self) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            conn.prepare("SELECT DISTINCT agent_id FROM mail_assignment ORDER BY agent_id")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
    }

    pub fn mail_assignments_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<MailAssignmentsForAgent, RegistryError> {
        self.read(|conn| {
            let mut rows = assignments(conn, "WHERE agent_id=?1 ORDER BY assignment_id", [agent_id])?;
            load_history(conn, &mut rows)?;
            let restriction = conn.query_row(
                &format!("SELECT {RESTRICTION_COLUMNS} FROM mail_restriction WHERE agent_id=?1"),
                [agent_id], decode_restriction,
            ).optional()?;
            let computer_acks = conn.prepare(
                "SELECT a.computer_id,a.restriction_revision,a.status,a.reason,a.module_id,a.provider_set_json,a.updated_at_ms,
                    (SELECT w.episode FROM registry_journal j JOIN hub_log_writer w
                       ON w.position=j.log_position AND w.entry_id=j.entry_id
                     WHERE j.op='mail.computer_ack' AND w.box=a.computer_id AND j.created_at=a.updated_at_ms
                       AND json_extract(j.payload_json,'$.entry.agent_id')=a.agent_id
                     ORDER BY j.log_position DESC LIMIT 1)
                 FROM mail_computer_ack a WHERE a.agent_id=?1 ORDER BY a.computer_id",
            )?.query_map([agent_id], |r| {
                Ok(MailComputerAck {
                    agent_id: agent_id.into(),
                    computer_id: r.get(0)?,
                    restriction_revision: r.get::<_, i64>(1)?.to_string(),
                    status: read_enum(r, 2)?,
                    reason: if matches!(r.get_ref(3)?, rusqlite::types::ValueRef::Null) { None } else { Some(read_enum(r, 3)?) },
                    module_id: r.get(4)?,
                    provider_set: serde_json::from_str(r.get_ref(5)?.as_str()?).map_err(crate::shared_entry::decode_error)?,
                    updated_at_ms: r.get(6)?,
                    writer_episode: r.get::<_, Option<i64>>(7)?
                        .map(|episode| u64::try_from(episode).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(7, episode)))
                        .transpose()?,
                })
            })?.collect::<rusqlite::Result<_>>()?;
            Ok(MailAssignmentsForAgent { agent_id:agent_id.into(), assignments:rows, restriction, computer_acks })
        })
    }

    pub fn mail_active_page(
        &self,
        local_computer_id: &str,
        held_here_agents: &[String],
        cursor: Option<&MailActiveCursor>,
        limit: usize,
    ) -> Result<MailActivePage, RegistryError> {
        let held = serde_json::to_string(held_here_agents).expect("agent IDs serialize");
        self.read(|conn| {
            let mut rows = assignments(
                conn,
                "WHERE state='active' AND computer_id=?1
                 AND agent_id IN (SELECT value FROM json_each(?2))
                 AND (?3 IS NULL OR (agent_id,assignment_id)>(?3,?4))
                 ORDER BY agent_id,assignment_id LIMIT ?5",
                params![
                    local_computer_id,
                    held,
                    cursor.map(|c| &c.agent_id),
                    cursor.map(|c| &c.assignment_id),
                    page_size(limit)
                ],
            )?;
            let next = if rows.len() > limit {
                rows.truncate(limit);
                rows.last().map(|a| MailActiveCursor {
                    agent_id: a.agent_id.clone(),
                    assignment_id: a.assignment_id.clone(),
                })
            } else {
                None
            };
            load_history(conn, &mut rows)?;
            Ok(MailActivePage {
                assignments: rows,
                next,
            })
        })
    }

    /// The group whose limits this store holds, once its first entry is here.
    pub fn mail_fleet_id(&self) -> Result<Option<String>, RegistryError> {
        self.read(|conn| match crate::hub_store::fleet_identity(conn) {
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            result => result,
        })
    }

    pub fn mail_restrictions_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<MailRestrictionsPage, RegistryError> {
        self.read(|conn| {
            let mut rows = conn
                .prepare(&format!(
                    "SELECT {RESTRICTION_COLUMNS} FROM mail_restriction
                 WHERE (?1 IS NULL OR agent_id>?1) ORDER BY agent_id LIMIT ?2",
                ))?
                .query_map(params![cursor, page_size(limit)], decode_restriction)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = if rows.len() > limit {
                rows.truncate(limit);
                rows.last().map(|r| r.agent_id.clone())
            } else {
                None
            };
            Ok(MailRestrictionsPage {
                restrictions: rows,
                next,
            })
        })
    }

    pub fn mail_access_for_provider(
        &self,
        agent_id: &str,
        local_computer_id: &str,
        module_id: &str,
    ) -> Result<MailProviderAccess, RegistryError> {
        self.read(|conn| {
            let (revision, restricted): (i64, bool) = conn.query_row(
                "SELECT restriction_revision,broad_access_restricted FROM mail_restriction WHERE agent_id=?1",
                [agent_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?.unwrap_or((0, false));
            let mut rows = assignments(
                conn,
                "WHERE agent_id=?1 AND computer_id=?2 AND module_id=?3 ORDER BY assignment_id",
                params![agent_id, local_computer_id, module_id],
            )?;
            load_history(conn, &mut rows)?;
            Ok(MailProviderAccess {
                restriction_revision: revision.to_string(),
                broad_access_restricted: restricted,
                assignments: rows,
            })
        })
    }
}
