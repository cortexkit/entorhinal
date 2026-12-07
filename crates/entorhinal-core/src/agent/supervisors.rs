use std::collections::HashSet;

use rusqlite::Connection;
use serde_json::json;

use super::{load_row, AgentMutationError};
use crate::{RegistryError, RegistryStore};

pub const SET_OP: &str = "agent.set_supervisor";

pub(super) fn validate_link(
    conn: &Connection,
    agent_id: Option<&str>,
    workspace: Option<&str>,
    supervisor: &str,
) -> Result<(), AgentMutationError> {
    let invalid = || {
        AgentMutationError::new(
            "invalid_supervisor",
            "supervisor must be another live workspace head in the same workspace",
        )
    };
    if Some(supervisor) == agent_id {
        return Err(invalid());
    }
    let mut row = load_row(conn, supervisor)?
        .filter(|row| {
            row.role == "workspace_head"
                && row.status == "live"
                && workspace.is_some()
                && row.workspace_id.as_deref() == workspace
        })
        .ok_or_else(invalid)?;

    // Walk the existing chain in the same transaction as the proposed edit.
    // Remember visited IDs so an already-invalid chain cannot loop forever.
    let mut visited = HashSet::new();
    visited.insert(row.agent_id);
    while let Some(next) = row.supervisor_agent_id {
        if Some(next.as_str()) == agent_id || !visited.insert(next.clone()) {
            return Err(AgentMutationError::new(
                "supervisor_cycle",
                "supervisor link would create a cycle",
            ));
        }
        let Some(parent) = load_row(conn, &next)? else {
            break;
        };
        row = parent;
    }
    Ok(())
}

pub(super) fn ensure_no_live_reports(
    conn: &Connection,
    agent_id: &str,
) -> Result<(), AgentMutationError> {
    let reports = conn
        .prepare(
            "SELECT agent_id FROM agent WHERE supervisor_agent_id=?1 AND terminal_reason IS NULL
             AND role IN ('head','workspace_head') ORDER BY agent_id",
        )?
        .query_map([agent_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !reports.is_empty() {
        return Err(
            AgentMutationError::new("has_reports", "agent still has live reports")
                .with_detail(json!({"reports": reports})),
        );
    }
    Ok(())
}

pub(crate) fn ensure_project_links_stay_in_workspace(
    conn: &Connection,
    project_id: &str,
    workspace_id: &str,
) -> Result<(), RegistryError> {
    let links = conn
        .prepare(
            "SELECT report.agent_id FROM agent report
             JOIN agent supervisor ON supervisor.agent_id=report.supervisor_agent_id
             WHERE report.project_id=?1 AND report.role='head' AND report.terminal_reason IS NULL
             AND supervisor.workspace_id IS NOT ?2 ORDER BY report.agent_id",
        )?
        .query_map([project_id, workspace_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !links.is_empty() {
        return Err(RegistryError::Domain {
            code: "invalid_supervisor".into(),
            message: "project move would leave a supervisor in another workspace".into(),
            detail: Some(json!({"reason":"supervisor_link_crosses_workspace","links":links})),
        });
    }
    Ok(())
}

impl RegistryStore {
    pub fn ensure_agent_has_no_live_reports(
        &self,
        agent_id: &str,
    ) -> Result<(), AgentMutationError> {
        self.read_agent(|conn| ensure_no_live_reports(conn, agent_id))
    }
}
