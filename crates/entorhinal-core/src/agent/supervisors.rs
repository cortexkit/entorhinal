use std::collections::HashSet;

use cortexkit_causes::Value as CauseValue;
use rusqlite::{params, Connection, Transaction};
use serde_json::json;

use super::{
    journal, load_row,
    store::{require_cutover, write_row},
    AgentChangeEntry, AgentMutationError,
};
use crate::{
    causes::{fit_name, settings},
    mutations::Action,
    JournalWriter, RegistryError, RegistryStore,
};

pub const SET_OP: &str = "agent.set_supervisor";
pub const HEAD_HANDOVER_OP: &str = "agent.head_handover";
pub(crate) const CROSSING_WORKSPACE_LINK: &str = "supervisor_link_crosses_workspace";

const REPORTS_FROM: &str = "\
    FROM agent report
    JOIN agent supervisor ON supervisor.agent_id = report.supervisor_agent_id";
const ORPHAN_PREDICATE: &str = "\
    report.terminal_reason IS NULL
      AND supervisor.role = 'head'
      AND supervisor.project_id = report.project_id
      AND supervisor.terminal_reason IS NOT NULL";

#[derive(Debug, PartialEq, Eq)]
pub struct OrphanedProjectReports {
    pub project_id: String,
    pub live_head_agent_id: String,
    /// Pairs of report ID and previous supervisor ID, ordered by report ID.
    pub reports: Vec<(String, String)>,
}

pub(super) fn orphaned_reports(
    conn: &Connection,
    project_id: &str,
    head_id: &str,
) -> rusqlite::Result<Vec<(String, String)>> {
    conn.prepare(&format!(
        "SELECT report.agent_id, supervisor.agent_id {REPORTS_FROM}
         WHERE report.project_id = ?1 AND report.agent_id != ?2 AND {ORPHAN_PREDICATE}
         ORDER BY report.agent_id"
    ))?
    .query_map([project_id, head_id], |r| Ok((r.get(0)?, r.get(1)?)))?
    .collect()
}

pub(super) fn adopt_reports(
    tx: &Transaction<'_>,
    head_id: &str,
    reports: &[(String, String)],
    actor: &str,
    last_key: Option<&str>,
    now: i64,
    principal: &str,
) -> Result<Option<Action>, AgentMutationError> {
    let mut last = None;
    for (index, (id, _)) in reports.iter().enumerate() {
        let mut row = load_row(tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        row.supervisor_agent_id = Some(head_id.to_owned());
        row.agent_generation = row
            .agent_generation
            .checked_add(1)
            .ok_or_else(|| AgentMutationError::new("storage_error", "Fonso generation overflow"))?;
        row.updated_at_ms = now;
        write_row(tx, &row)?;
        let action = journal::record(
            tx,
            AgentChangeEntry::new(SET_OP, row, vec![]),
            json!({"changed":true,"moved":reports.len()}),
            actor,
            (index + 1 == reports.len()).then_some(last_key).flatten(),
            now,
            principal,
        )?;
        tx.execute(
            "UPDATE registry_journal SET payload_json=?1 WHERE seq=?2",
            params![action.payload.to_string(), action.seq],
        )?;
        last = Some(action);
    }
    Ok(last)
}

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
            AgentMutationError::new("has_reports", "Fonso still has live reports")
                .with_detail(json!({"reports": reports})),
        );
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct CrossingLink {
    pub agent_id: String,
    pub supervisor_agent_id: String,
    pub(crate) workspace_id: Option<String>,
    pub fonso: String,
    pub supervisor: String,
    pub workspace: Option<String>,
}

impl CrossingLink {
    pub(crate) fn reply(&self) -> serde_json::Value {
        let mut reply =
            json!({"fonso": fit_name(&self.fonso), "supervisor": fit_name(&self.supervisor)});
        if let Some(workspace) = self
            .workspace
            .as_deref()
            .filter(|name| !name.trim().is_empty())
        {
            reply["workspace"] = json!(fit_name(workspace));
        }
        reply
    }
}

pub(crate) fn project_crossing_links(
    conn: &Connection,
    project_id: &str,
    workspace_id: &str,
) -> rusqlite::Result<Vec<CrossingLink>> {
    let mut query = conn.prepare(
        "SELECT report.agent_id, supervisor.agent_id, supervisor.workspace_id,
                report.name, supervisor.name, workspace.name FROM agent report
         JOIN agent supervisor ON supervisor.agent_id=report.supervisor_agent_id
         LEFT JOIN workspace ON workspace.workspace_id=supervisor.workspace_id
         WHERE report.project_id=?1 AND report.role='head' AND report.terminal_reason IS NULL
         AND supervisor.workspace_id IS NOT ?2 ORDER BY report.agent_id",
    )?;
    let rows = query.query_map([project_id, workspace_id], |row| {
        Ok(CrossingLink {
            agent_id: row.get(0)?,
            supervisor_agent_id: row.get(1)?,
            workspace_id: row.get(2)?,
            fonso: row.get(3)?,
            supervisor: row.get(4)?,
            workspace: row.get(5)?,
        })
    })?;
    rows.collect()
}

pub(crate) fn crossing_link_causes(links: &[CrossingLink]) -> Vec<cortexkit_causes::Cause> {
    const NAMED_LINKS: usize = 2;
    let mut causes = Vec::new();
    for link in links.iter().take(NAMED_LINKS) {
        let mut cause = settings("reports_across_workspaces")
            .with_value("fonso", CauseValue::name(fit_name(&link.fonso)))
            .with_value("supervisor", CauseValue::name(fit_name(&link.supervisor)));
        if let Some(workspace) = link
            .workspace
            .as_deref()
            .filter(|name| !name.trim().is_empty())
        {
            cause = cause.with_value("workspace", CauseValue::name(fit_name(workspace)));
        }
        causes.push(cause);
    }
    if links.len() > NAMED_LINKS {
        causes.push(settings("more_reports_across_workspaces").with_value(
            "count",
            CauseValue::count((links.len() - NAMED_LINKS) as u64),
        ));
    }
    causes
}

pub(crate) fn crossing_link_refusal(links: &[CrossingLink]) -> RegistryError {
    let causes = crossing_link_causes(links);
    let ids = links.iter().map(|link| &link.agent_id).collect::<Vec<_>>();
    RegistryError::Domain {
        code: "invalid_supervisor".into(),
        message: "project move would leave a supervisor in another workspace".into(),
        detail: Some(json!({"reason":CROSSING_WORKSPACE_LINK,"links":ids,"causes":causes})),
    }
}

impl RegistryStore {
    /// List projects whose current head can take over reports of an ended head.
    pub fn orphaned_project_reports(
        &self,
    ) -> Result<Vec<OrphanedProjectReports>, AgentMutationError> {
        self.read_agent(|conn| {
            if let Err(error) = require_cutover(conn) {
                return if error.code == "authority_not_cut_over" {
                    Ok(vec![])
                } else {
                    Err(error)
                };
            }
            let mut stmt = conn.prepare(&format!(
                "SELECT head.project_id, head.agent_id, report.agent_id, supervisor.agent_id
                 {REPORTS_FROM}
                 JOIN agent head ON head.project_id = report.project_id
                                AND head.role = 'head' AND head.terminal_reason IS NULL
                 WHERE report.agent_id != head.agent_id AND {ORPHAN_PREDICATE}
                 ORDER BY head.project_id, report.agent_id"
            ))?;
            let mut rows = stmt.query([])?;
            let mut plans: Vec<OrphanedProjectReports> = Vec::new();
            while let Some(row) = rows.next()? {
                let project_id: String = row.get(0)?;
                if plans
                    .last()
                    .is_none_or(|plan| plan.project_id != project_id)
                {
                    plans.push(OrphanedProjectReports {
                        project_id,
                        live_head_agent_id: row.get(1)?,
                        reports: vec![],
                    });
                }
                plans
                    .last_mut()
                    .unwrap()
                    .reports
                    .push((row.get(2)?, row.get(3)?));
            }
            Ok(plans)
        })
    }

    pub fn ensure_agent_has_no_live_reports(
        &self,
        agent_id: &str,
    ) -> Result<(), AgentMutationError> {
        self.read_agent(|conn| ensure_no_live_reports(conn, agent_id))
    }
}

impl JournalWriter<'_> {
    /// Recheck the plan under the writer lock. The caller selected the head by
    /// residence and derived the request key from these exact report links.
    pub fn adopt_orphaned_project_reports(
        &self,
        plan: &OrphanedProjectReports,
        request_key: &str,
        now: i64,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.adopt_project_reports(plan, request_key, now, false)
    }

    /// Mixed-version fleets can only publish one report per log entry.
    pub fn adopt_orphaned_project_report(
        &self,
        plan: &OrphanedProjectReports,
        request_key: &str,
        now: i64,
    ) -> Result<Vec<u8>, AgentMutationError> {
        if plan.reports.len() != 1 {
            return Err(AgentMutationError::new(
                "invalid_request",
                "expected one orphaned report",
            ));
        }
        self.adopt_project_reports(plan, request_key, now, true)
    }

    fn adopt_project_reports(
        &self,
        plan: &OrphanedProjectReports,
        request_key: &str,
        now: i64,
        single: bool,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.mutation_with_error(SET_OP, Some(request_key), |tx| {
            require_cutover(tx)?;
            let still_head: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE project_id=?1 AND agent_id=?2
                 AND role='head' AND terminal_reason IS NULL)",
                params![plan.project_id, plan.live_head_agent_id],
                |r| r.get(0),
            )?;
            if still_head {
                let mut reports = orphaned_reports(tx, &plan.project_id, &plan.live_head_agent_id)?;
                if single {
                    reports.retain(|report| report.0 == plan.reports[0].0);
                }
                if reports == plan.reports {
                    if let Some(action) = adopt_reports(
                        tx,
                        &plan.live_head_agent_id,
                        &reports,
                        "module",
                        Some(request_key),
                        now,
                        self.principal,
                    )? {
                        return Ok(action);
                    }
                }
            }
            Ok(Action {
                changed: false,
                seq: None,
                value: json!({"changed":false,"moved":0}),
                payload: json!({}),
            })
        })
    }
}
