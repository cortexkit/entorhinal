//! Deterministic shared after-images. Paths and execution authority never travel.

use std::collections::BTreeMap;

use rusqlite::{params_from_iter, types::ValueRef, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::agent::AgentChangeEntry;
pub use crate::member_box::MemberBox;

pub type SharedRow = BTreeMap<String, Value>;

/// The machine-neutral tables a shared entry may change, parents before their
/// dependents. SQL built here takes table and column names only from this list
/// and the live schema, never from a received entry, so a malformed entry
/// can't inject SQL.
pub const PROJECT_SHARED_TABLES: &[&str] = &[
    "workspace",
    "project",
    "project_workspace",
    "project_alias",
    "project_root_key",
    "user_profile",
    "user_expertise",
    "placement_state",
    "placement_fact",
    "project_pack",
    "catalog_install_pin",
    "catalog_install_lock",
    "catalog_use",
    "catalog_kind_default",
    "catalog_kind_default_statement",
    crate::catalog_default_install::FLEET_TABLE,
    crate::catalog_default_install::RECORD_TABLE,
    crate::project_removal_receipt::TABLE,
    crate::catalog_auto_updates::SWITCH_TABLE,
    crate::catalog_auto_updates::AUDIT_TABLE,
    crate::catalog_auto_updates::PROVENANCE_TABLE,
    crate::catalog_auto_updates::TRIED_TABLE,
    "mail_restriction",
    "mail_assignment",
    "mail_assignment_history",
    "mail_assignment_tombstone",
    "mail_computer_ack",
];
const INSTALL_SET_TABLES: &[&str] = &[
    "catalog_use",
    "catalog_kind_default",
    "catalog_kind_default_statement",
    crate::catalog_default_install::FLEET_TABLE,
    crate::catalog_default_install::RECORD_TABLE,
];

pub(crate) fn optional_install_snapshot_table(table: &str) -> bool {
    matches!(
        table,
        "project_pack" | "catalog_install_pin" | "catalog_install_lock"
    ) || INSTALL_SET_TABLES.contains(&table)
}

pub(crate) fn optional_snapshot_table(table: &str) -> bool {
    crate::mail_assignments::TABLES.contains(&table)
        || table == crate::project_removal_receipt::TABLE
        || crate::catalog_auto_updates::TABLE_OPS
            .iter()
            .any(|(name, _)| *name == table)
        || optional_install_snapshot_table(table)
}

const RETIRED_WORKSPACE_DOCUMENT: &str = "workspace_document";

pub(crate) fn retired_snapshot_table(table: &str) -> bool {
    matches!(
        table,
        "catalog_pin" | "catalog_pin_set" | RETIRED_WORKSPACE_DOCUMENT
    )
}
pub const AGENT_SHARED_TABLES: &[&str] = &["agent", "agent_name_claim"];
pub const MEMBER_SHARED_TABLES: &[&str] = &["member_name", "member_box"];
// Per-computer after-images are shared only as independently signed changes.
pub const SELF_ATTESTED_SHARED_TABLES: &[&str] = &["folder_presence"];

fn wire_column<'a>(table: &str, column: &'a str) -> &'a str {
    // Keep the historical snapshot field names for versioned project packs.
    if table == "project_pack" {
        column.strip_prefix("legacy_").unwrap_or(column)
    } else {
        column
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableChanges {
    pub upsert: Vec<SharedRow>,
    pub delete: Vec<SharedRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectEntry {
    pub op: String,
    pub tables: BTreeMap<String, TableChanges>,
    /// Agents in a bootstrap snapshot, or the `agent.set_namespace`
    /// after-images of a placement carry or the workspace correction, each in
    /// the same `AgentChangeEntry` format an agent write records, so one
    /// decoder serves all of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<AgentChangeEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_name: Option<MemberName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_box: Option<MemberBox>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requesting_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<crate::agent::consent::Authorization>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberName {
    pub author: String,
    pub display_name: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberNameEntry {
    pub op: String,
    #[serde(flatten)]
    pub name: MemberName,
}

impl MemberName {
    pub fn validate(&self) -> rusqlite::Result<()> {
        if self.author.len() != 32
            || !self
                .author
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || self.display_name != self.display_name.trim()
            || !(1..=64).contains(&self.display_name.chars().count())
        {
            return Err(invalid("invalid member name"));
        }
        Ok(())
    }

    pub fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        self.validate()?;
        tx.execute("INSERT INTO member_name(author,display_name) VALUES(?1,?2) ON CONFLICT(author) DO UPDATE SET display_name=excluded.display_name", [&self.author, &self.display_name])?;
        Ok(())
    }
}

pub(crate) fn replay_member_name(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: MemberNameEntry = serde_json::from_value(value).map_err(decode_error)?;
    if entry.op != "member.set_name" {
        return Err(invalid("invalid member name op"));
    }
    entry.name.restore(tx)
}

/// Captured inside the write transaction, on both sides of the operation.
/// Agent tables participate in classification even though their wire format is
/// the existing AgentChangeEntry, rather than the generic project format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedState(BTreeMap<String, Vec<SharedRow>>);

fn invalid(message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    )))
}

pub(crate) fn decode_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn columns(conn: &Connection, table: &str) -> rusqlite::Result<(Vec<String>, Vec<String>)> {
    let info = conn
        .prepare(&format!("PRAGMA table_info({table})"))?
        .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(5)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let all = info.iter().map(|(name, _)| name.clone()).collect();
    let mut keys = info
        .into_iter()
        .filter(|(_, pk)| *pk > 0)
        .collect::<Vec<_>>();
    keys.sort_by_key(|(_, pk)| *pk);
    Ok((all, keys.into_iter().map(|(name, _)| name).collect()))
}

fn row_key(row: &SharedRow, keys: &[String]) -> SharedRow {
    keys.iter()
        .map(|key| (key.clone(), row[key].clone()))
        .collect()
}

pub(crate) fn restore_join_roots(
    tx: &Transaction<'_>,
    table: &str,
    rows: &[SharedRow],
) -> rusqlite::Result<()> {
    let (names, _) = columns(tx, table)?;
    let sql = format!(
        "INSERT INTO {table}({}) VALUES({})",
        names.join(","),
        vec!["?"; names.len()].join(",")
    );
    for row in rows {
        validate_row(row, &names, table)?;
        tx.execute(
            &sql,
            params_from_iter(
                names
                    .iter()
                    .map(|name| sql_value(&row[name]))
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            ),
        )?;
    }
    Ok(())
}

impl SharedState {
    pub(crate) fn rows(&self, table: &str) -> &[SharedRow] {
        &self.0[table]
    }

    pub(crate) fn canonical_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        // The map keys and each table's rows already have a deterministic order.
        serde_json::to_vec(&self.0)
    }

    pub fn capture(conn: &Connection) -> rusqlite::Result<Self> {
        let mut tables = BTreeMap::new();
        for table in PROJECT_SHARED_TABLES
            .iter()
            .chain(AGENT_SHARED_TABLES)
            .chain(MEMBER_SHARED_TABLES)
            .chain(SELF_ATTESTED_SHARED_TABLES)
        {
            let (names, keys) = columns(conn, table)?;
            if names.is_empty()
                && (INSTALL_SET_TABLES.contains(table)
                    || crate::mail_assignments::TABLES.contains(table)
                    || SELF_ATTESTED_SHARED_TABLES.contains(table)
                    || *table == crate::project_removal_receipt::TABLE
                    || crate::catalog_auto_updates::TABLE_OPS
                        .iter()
                        .any(|(name, _)| name == table))
            {
                tables.insert((*table).into(), vec![]);
                continue;
            }
            let filter = if *table == "project_alias" {
                " WHERE substr(old_id,1,13) <> 'pj-implicit1-'"
            } else {
                ""
            };
            let mut stmt = conn.prepare(&format!(
                "SELECT {} FROM {table}{filter} ORDER BY {}",
                names.join(","),
                keys.join(",")
            ))?;
            let rows = stmt
                .query_map([], |r| {
                    names
                        .iter()
                        .enumerate()
                        .map(|(i, name)| {
                            let value = match r.get_ref(i)? {
                                ValueRef::Null => Value::Null,
                                ValueRef::Integer(n) => Value::from(n),
                                ValueRef::Text(bytes) => Value::from(
                                    std::str::from_utf8(bytes)
                                        .map_err(|e| invalid(e.to_string()))?,
                                ),
                                _ => {
                                    return Err(invalid(format!(
                                        "unsupported shared storage class: {table}.{name}"
                                    )))
                                }
                            };
                            Ok((wire_column(table, name).to_owned(), value))
                        })
                        .collect::<rusqlite::Result<SharedRow>>()
                        .map(|mut row| {
                            if *table == "project" {
                                if row.get("domain") == Some(&Value::Null) {
                                    row.remove("domain");
                                }
                                if row.get("rootless").and_then(Value::as_i64) == Some(0) {
                                    row.remove("rootless");
                                }
                            }
                            if *table == "catalog_install_lock"
                                && row.get("incarnation").and_then(Value::as_str)
                                    == Some(crate::catalog_install_target::LEGACY_INCARNATION)
                            {
                                row.remove("incarnation");
                            }
                            if *table == "catalog_install_pin" {
                                let omitted = if row.get("source").is_some_and(|s| s == "github") {
                                    &[
                                        "manifest_sha256",
                                        "archive_sha256",
                                        "publisher_fingerprint",
                                        "role",
                                    ][..]
                                } else {
                                    &["source", "repository", "skill", "content_sha256"][..]
                                };
                                for field in omitted {
                                    row.remove(*field);
                                }
                            }
                            row
                        })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tables.insert((*table).into(), rows);
        }
        Ok(Self(tables))
    }

    pub fn project_delta(&self, after: &Self, conn: &Connection) -> rusqlite::Result<ProjectEntry> {
        let mut tables = BTreeMap::new();
        for table in PROJECT_SHARED_TABLES {
            // Pins and assignments have their own operations, not project changes.
            if optional_install_snapshot_table(table)
                || crate::mail_assignments::TABLES.contains(table)
            {
                continue;
            }
            let (_, keys) = columns(conn, table)?;
            let before = self.0[*table]
                .iter()
                .map(|row| (canonical_bytes(&row_key(row, &keys)), row))
                .collect::<BTreeMap<_, _>>();
            let later = after.0[*table]
                .iter()
                .map(|row| (canonical_bytes(&row_key(row, &keys)), row))
                .collect::<BTreeMap<_, _>>();
            let changes = TableChanges {
                upsert: later
                    .iter()
                    .filter(|(key, row)| before.get(*key) != Some(*row))
                    .map(|(_, row)| (*row).clone())
                    .collect(),
                delete: before
                    .iter()
                    .filter(|(key, _)| !later.contains_key(*key))
                    .map(|(_, row)| row_key(row, &keys))
                    .collect(),
            };
            if !changes.upsert.is_empty() || !changes.delete.is_empty() {
                tables.insert((*table).into(), changes);
            }
        }
        Ok(ProjectEntry {
            op: "project.shared".into(),
            tables,
            agents: vec![],
            member_name: None,
            member_box: None,
            requesting_agent_id: None,
            authorization: None,
        })
    }

    /// Supply agents from the committed agent snapshot. Snapshot partitioning is
    /// the log coordinator's responsibility; no row is split by this layer.
    pub fn snapshot(&self, mut agents: Vec<AgentChangeEntry>) -> ProjectEntry {
        agents.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        ProjectEntry {
            op: "shared.snapshot".into(),
            tables: PROJECT_SHARED_TABLES
                .iter()
                // Omit optional empty tables to preserve snapshots for fleets
                // that have not written a user profile or placement history.
                .filter(|table| {
                    !(matches!(
                        **table,
                        "user_profile" | "user_expertise" | "placement_state" | "placement_fact"
                    ) || optional_snapshot_table(table))
                        || !self.0[**table].is_empty()
                })
                .map(|table| {
                    (
                        (*table).into(),
                        TableChanges {
                            upsert: self.0[*table].clone(),
                            delete: vec![],
                        },
                    )
                })
                .collect(),
            agents,
            member_name: None,
            member_box: None,
            requesting_agent_id: None,
            authorization: None,
        }
    }
}

/// Recursively sort object keys, independently of serde_json's map feature set.
pub fn canonical_bytes(value: &impl Serialize) -> Vec<u8> {
    fn sorted(value: Value) -> Value {
        match value {
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(k, v)| (k, sorted(v)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            Value::Array(values) => Value::Array(values.into_iter().map(sorted).collect()),
            other => other,
        }
    }
    serde_json::to_vec(&sorted(
        serde_json::to_value(value).expect("shared values serialize"),
    ))
    .expect("shared values encode")
}

/// Mark the journal row at `seq` as this transaction's one shared entry.
/// When the transaction carried agents or handed over a team, encode every
/// after-image with the project delta in one `project.shared` entry.
pub(crate) fn record_local_entry(
    tx: &Transaction<'_>,
    op: &str,
    seq: i64,
    payload: &str,
    before: &SharedState,
    after: &SharedState,
    mut agents: Vec<AgentChangeEntry>,
) -> rusqlite::Result<()> {
    if crate::log_schema::log_enabled(tx)?
        && (before != after
            || op == crate::project_pack::SET_OP
            || crate::mail_assignments::OPS.contains(&op))
        && !matches!(
            op,
            "agent.import"
                | "root_key.assign"
                | "root_key.backfill"
                | crate::folder_approval::APPROVE_PROJECTS
        )
    {
        let mut payload: Value = serde_json::from_str(payload).map_err(decode_error)?;
        if op == crate::catalog_agent::PIN_OP {
            // Catalog pin records have a strict wire shape. Consent evidence
            // stays in the local journal and audit, not the replicated pin set.
            if let Some(entry) = payload.get_mut("entry").and_then(Value::as_object_mut) {
                entry.remove("requesting_agent_id");
                entry.remove("authorization");
            }
        }
        let attribution = |entry: &mut ProjectEntry| -> rusqlite::Result<()> {
            entry.requesting_agent_id = payload
                .get("requesting_agent_id")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(decode_error)?;
            entry.authorization = payload
                .get("authorization")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(decode_error)?
                // The setting authorizes only this computer. Leaving its evidence
                // local also lets older computers decode the shared change.
                .filter(|authorization| {
                    *authorization != crate::agent::consent::Authorization::AgentRequestsNoQuestion
                });
            Ok(())
        };
        let body = if !agents.is_empty() {
            // Install the new supervisor before writing any foreign keys to it.
            agents.sort_by(|a, b| {
                (a.op != "agent.create", &a.agent_id).cmp(&(b.op != "agent.create", &b.agent_id))
            });
            let mut entry = before.project_delta(after, tx)?;
            entry.agents = agents;
            attribution(&mut entry)?;
            canonical_bytes(&entry)
        } else if op.starts_with("agent.")
            || crate::mail_assignments::OPS.contains(&op)
            || matches!(
                op,
                "member.set_name"
                    | "member.set_box"
                    | crate::catalog_cutover::OP
                    | "user.set"
                    | crate::catalog_auto_updates::SET_OP
                    | crate::catalog_auto_updates::TRIED_OP
                    | crate::project_pack::SET_OP
                    | crate::project_pack::defaults::ENTRY_OP
                    | crate::catalog_install_target::SET_OP
                    | crate::catalog_remove::OP
                    | crate::catalog_use::ENTRY_OP
            )
        {
            canonical_bytes(payload.get("entry").unwrap_or(&payload))
        } else {
            let mut entry = before.project_delta(after, tx)?;
            if op == crate::UNPLACE_PROJECT_OP {
                // Give unplacement its own op so the hub writer can check
                // that every member supports it before publishing the delta.
                entry.op = op.to_owned();
            }
            attribution(&mut entry)?;
            canonical_bytes(&entry)
        };
        tx.execute(
            "UPDATE registry_journal SET stream='shared',entry=?1 WHERE seq=?2",
            rusqlite::params![body, seq],
        )?;
    }
    Ok(())
}

fn validate_row(row: &SharedRow, expected: &[String], table: &str) -> rusqlite::Result<()> {
    let missing = |name: &str| {
        matches!(
            (table, name),
            ("project", "domain" | "rootless")
                | ("catalog_install_lock", "incarnation")
                | (
                    "catalog_install_pin",
                    "source" | "repository" | "skill" | "content_sha256"
                )
        ) && !row.contains_key(name)
            || (table == "catalog_install_pin"
                && row.get("source").is_some_and(|s| s == "github")
                && matches!(
                    name,
                    "manifest_sha256" | "archive_sha256" | "publisher_fingerprint" | "role"
                )
                && !row.contains_key(name))
    };
    let omitted = expected.iter().filter(|name| missing(name)).count();
    if row.len() + omitted != expected.len()
        || expected
            .iter()
            .any(|name| !row.contains_key(name) && !missing(name))
    {
        return Err(invalid(format!("unknown or missing columns in {table}")));
    }
    for value in row.values() {
        sql_value(value)?;
    }
    if table == "project" && row.contains_key("domain") {
        let value = &row["domain"];
        if !value.is_null() && !value.is_string() {
            return Err(invalid("invalid project domain type"));
        }
        crate::memory::validate_domain(value.as_str()).map_err(|e| invalid(e.to_string()))?;
    }
    if table == "project" && row.get("rootless").is_some_and(|v| v.as_i64() != Some(1)) {
        return Err(invalid("shared project rootless marker must be 1"));
    }
    if table == "project_alias"
        && row
            .get("old_id")
            .and_then(Value::as_str)
            .is_some_and(|id| id.starts_with("pj-implicit1-"))
    {
        return Err(invalid("implicit aliases are machine-local"));
    }
    Ok(())
}

fn sql_value(value: &Value) -> rusqlite::Result<rusqlite::types::Value> {
    use rusqlite::types::Value as Sql;
    match value {
        Value::Null => Ok(Sql::Null),
        Value::String(text) => Ok(Sql::Text(text.clone())),
        Value::Number(n) if n.as_i64().is_some() => Ok(Sql::Integer(n.as_i64().unwrap())),
        _ => Err(invalid(
            "shared cells must be null, text or signed integers",
        )),
    }
}

fn workspace_key(row: &SharedRow) -> rusqlite::Result<&str> {
    row.get("workspace_id")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("workspace key must be text"))
}

impl ProjectEntry {
    fn validate_unplace(&self, conn: &Connection) -> rusqlite::Result<()> {
        let project_id = self
            .tables
            .get("project_workspace")
            .filter(|changes| changes.upsert.is_empty() && changes.delete.len() == 1)
            .and_then(|changes| changes.delete[0].get("project_id"))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("unplace must delete one project placement"))?;
        if self.member_name.is_some()
            || self.member_box.is_some()
            || !self.agents.is_empty()
            || self
                .tables
                .iter()
                .any(|(table, changes)| match table.as_str() {
                    "project_workspace" => false,
                    "placement_fact" => {
                        !changes.delete.is_empty()
                            || changes.upsert.len() != 1
                            || changes.upsert[0].get("project_id").and_then(Value::as_str)
                                != Some(project_id)
                            || changes.upsert[0].get("workspace_id") != Some(&Value::Null)
                    }
                    _ => true,
                })
        {
            return Err(invalid(
                "unplace may change only the project's placement and its history",
            ));
        }
        crate::agent::require_no_live_project_agents(conn, project_id)
            .map_err(|error| invalid(error.to_string()))
    }

    /// Add only primary-key deletes for rows absent from a replacement image.
    /// Received snapshots cannot supply deletes; the receiver computes them.
    pub(crate) fn delete_absent(
        &mut self,
        conn: &Connection,
        before: &SharedState,
    ) -> rusqlite::Result<()> {
        crate::mail_assignments::validate_supersede(before, self)?;
        for table in PROJECT_SHARED_TABLES {
            let (_, keys) = columns(conn, table)?;
            let changes = self.tables.entry((*table).into()).or_default();
            let present = changes
                .upsert
                .iter()
                .map(|row| canonical_bytes(&row_key(row, &keys)))
                .collect::<std::collections::BTreeSet<_>>();
            changes.delete = before.0[*table]
                .iter()
                .filter(|row| !present.contains(&canonical_bytes(&row_key(row, &keys))))
                .map(|row| row_key(row, &keys))
                .collect();
        }
        Ok(())
    }

    pub fn validate(&self, conn: &Connection) -> rusqlite::Result<()> {
        if !matches!(
            self.op.as_str(),
            "project.shared" | "shared.snapshot" | crate::UNPLACE_PROJECT_OP
        ) || (self.op == "project.shared"
            && (self.member_name.is_some() || self.member_box.is_some()))
        {
            return Err(invalid("unsupported project entry op"));
        }
        if self.op == "project.shared" {
            self.validate_carried_agents()?;
        }
        if self.op == crate::UNPLACE_PROJECT_OP {
            self.validate_unplace(conn)?;
        }
        for (table, changes) in &self.tables {
            // Old shared changes and snapshots can still carry this retired
            // table. Restore iterates only live tables, leaving log bytes intact.
            if table == RETIRED_WORKSPACE_DOCUMENT {
                continue;
            }
            if self.op == "project.shared" && table.starts_with("user_") {
                if table != "user_expertise" || !changes.upsert.is_empty() {
                    return Err(invalid("profile changes require user.set"));
                }
                for row in &changes.delete {
                    let (parent, key) = match row.get("scope_kind").and_then(Value::as_str) {
                        Some("project") => ("project", "project_id"),
                        Some("workspace") => ("workspace", "workspace_id"),
                        _ => return Err(invalid("invalid expertise deletion scope")),
                    };
                    if !self
                        .tables
                        .get(parent)
                        .is_some_and(|c| c.delete.iter().any(|p| p.get(key) == row.get("scope_id")))
                    {
                        return Err(invalid("expertise deletion requires scope removal"));
                    }
                }
            }
            if retired_snapshot_table(table) {
                if self.op == "shared.snapshot" {
                    continue;
                }
                return Err(invalid("per-agent pin tables are retired"));
            }
            if self.op == "project.shared" && table == "project_pack" {
                return Err(invalid("pack changes require project_pack.set"));
            }
            if self.op == "project.shared"
                && matches!(
                    table.as_str(),
                    "catalog_install_pin" | "catalog_install_lock"
                )
            {
                return Err(invalid(
                    "computer pin changes require catalog.install_target_set",
                ));
            }
            if self.op == "project.shared" && INSTALL_SET_TABLES.contains(&table.as_str()) {
                return Err(invalid("install set tables require catalog operations"));
            }
            if !PROJECT_SHARED_TABLES.contains(&table.as_str()) {
                return Err(invalid(format!("unknown shared table {table}")));
            }
            let mail_table = crate::mail_assignments::TABLES.contains(&table.as_str());
            if mail_table && (self.op != "shared.snapshot" || !changes.delete.is_empty()) {
                return Err(invalid("mail tables require mail operations or a snapshot"));
            }
            if table == crate::project_removal_receipt::TABLE {
                if !changes.delete.is_empty() {
                    return Err(invalid("project removal receipts cannot be deleted"));
                }
                if self.op != "shared.snapshot" && changes.upsert.len() != 1 {
                    return Err(invalid("a project removal adds one receipt"));
                }
            }
            let (names, keys) = columns(conn, table)?;
            let names = names
                .iter()
                .map(|name| wire_column(table, name).to_owned())
                .collect::<Vec<_>>();
            for row in &changes.upsert {
                validate_row(row, &names, table)?;
                if mail_table {
                    crate::mail_assignments::validate_snapshot_row(table, row)?;
                }
                if table == crate::project_removal_receipt::TABLE {
                    crate::project_removal_receipt::validate_shared_row(row)?;
                    if self.op != "shared.snapshot"
                        && (!self.tables.get("project").is_some_and(|projects| {
                            projects
                                .delete
                                .iter()
                                .any(|project| project.get("project_id") == row.get("project_id"))
                        }) || conn
                            .prepare("SELECT 1 FROM project_removal_receipt WHERE removal_id=?1")?
                            .exists([sql_value(&row["removal_id"])?])?)
                    {
                        return Err(invalid(
                            "a new receipt requires a project removal in the same entry",
                        ));
                    }
                }
                if table == crate::catalog_default_install::RECORD_TABLE
                    && !row["name"]
                        .as_str()
                        .is_some_and(crate::catalog_default_install::cortexkit_name)
                {
                    return Err(invalid("invalid default install record name"));
                }
                if table == "project"
                    && self.op == "project.shared"
                    && names.iter().any(|name| name == "rootless")
                {
                    let existing = conn
                        .query_row(
                            "SELECT rootless FROM project WHERE project_id=?1",
                            [sql_value(&row["project_id"])?],
                            |r| r.get::<_, bool>(0),
                        )
                        .optional()?;
                    if existing.is_some_and(|rootless| rootless != row.contains_key("rootless")) {
                        return Err(invalid(
                            "shared project cannot change whether it is rootless",
                        ));
                    }
                }
                if table == "project_pack" {
                    crate::project_pack::validate_snapshot_row(row, None)?;
                }
                if table == "catalog_install_pin" {
                    crate::catalog_install_target::validate_snapshot_row(row)?;
                }
            }
            for row in &changes.delete {
                validate_row(row, &keys, table)?;
            }
        }
        for agent in &self.agents {
            if self.op == "shared.snapshot" && agent.op != "agent.import" {
                return Err(invalid("snapshot agents must be imports"));
            }
        }
        if let Some(name) = &self.member_name {
            name.validate()?;
        }
        if let Some(member_box) = &self.member_box {
            member_box.validate()?;
        }
        Ok(())
    }

    fn validate_carried_agents(&self) -> rusqlite::Result<()> {
        if self
            .agents
            .iter()
            .all(|agent| agent.op == "agent.set_namespace")
        {
            return Ok(());
        }
        if self.agents.iter().any(|agent| {
            !matches!(
                agent.op.as_str(),
                "agent.set_namespace" | "agent.create" | crate::agent::SET_SUPERVISOR_OP
            )
        }) {
            return Err(invalid("unsupported project entry op"));
        }
        let invalid = || invalid("invalid head handover bundle");
        if !self.tables.is_empty() {
            return Err(invalid());
        }
        let first = &self.agents[0];
        let project_id = first.row.project_id.as_ref().ok_or_else(invalid)?;
        let (head, reports) = if first.op == "agent.create" {
            if first.row.role != "head" || first.row.status != "live" {
                return Err(invalid());
            }
            (Some(&first.row.agent_id), &self.agents[1..])
        } else {
            (None, self.agents.as_slice())
        };
        if reports.is_empty()
            || reports.iter().any(|agent| {
                agent.op != crate::agent::SET_SUPERVISOR_OP
                    || agent.row.project_id.as_ref() != Some(project_id)
                    || head.is_some_and(|head| agent.row.supervisor_agent_id.as_ref() != Some(head))
            })
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Applies an entry that has just arrived from the shared log. Replaying the
    /// journal calls `restore` instead, so an old workspace creation or removal
    /// cannot revoke a grant approved for the workspace since then.
    pub fn apply(&self, tx: &Transaction<'_>, seq: i64) -> rusqlite::Result<()> {
        let mut revoked = Vec::new();
        if let Some(changes) = self.tables.get("workspace") {
            // A grant saved before this computer first sees the workspace was
            // approved for an earlier one with the same id.
            let mut known = tx.prepare("SELECT 1 FROM workspace WHERE workspace_id=?1")?;
            for row in &changes.upsert {
                let id = workspace_key(row)?;
                if !known.exists([id])? {
                    revoked.push(id);
                }
            }
            for row in &changes.delete {
                revoked.push(workspace_key(row)?);
            }
        }
        self.restore(tx, seq, true)?;
        let now = crate::now_unix_millis();
        for id in revoked {
            crate::mutations::revoke_workspace_grants(tx, id, now)?;
        }
        Ok(())
    }

    pub(crate) fn restore(
        &self,
        tx: &Transaction<'_>,
        seq: i64,
        cascade: bool,
    ) -> rusqlite::Result<()> {
        self.validate(tx)?;
        // A snapshot is a fresh baseline of shared registrations; prior local
        // removals are not part of its projection.
        if self.op == "shared.snapshot" {
            crate::project_removed::clear_removed(tx)?;
        }
        let before = self
            .tables
            .contains_key("catalog_install_lock")
            .then(|| crate::catalog_install_target::read(tx))
            .transpose()?;
        if let Some(name) = &self.member_name {
            name.restore(tx)?;
        }
        if let Some(member_box) = &self.member_box {
            member_box.restore(tx)?;
        }
        // Defer foreign-key checks to the end of this transaction, so rows that
        // reference each other (for example an agent merged into another agent
        // in the same entry) can be installed in any order. The final state
        // must still satisfy every constraint.
        tx.execute_batch("PRAGMA defer_foreign_keys=ON;")?;
        // Install parent after-images before moving this machine's dependent rows.
        for table in ["workspace", "project"] {
            self.upsert_table(tx, table)?;
        }
        if cascade {
            self.cascade_local(tx, seq)?;
        }
        for table in PROJECT_SHARED_TABLES.iter().rev() {
            if let Some(changes) = self.tables.get(*table) {
                if *table == "project" && self.op != "shared.snapshot" {
                    // Read the name before deleting. Both live apply and journal
                    // replay pass this entry's journal seq, so both read the
                    // same created_at from registry_journal.
                    let removed_at_ms = crate::project_removed::journal_created_at(tx, seq)?;
                    for row in &changes.delete {
                        let id = row["project_id"]
                            .as_str()
                            .ok_or_else(|| invalid("project key must be text"))?;
                        crate::project_removed::record_removed(tx, id, removed_at_ms)?;
                    }
                }
                let (_, keys) = columns(tx, table)?;
                let predicate = keys
                    .iter()
                    .map(|name| format!("{name} IS ?"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                for row in &changes.delete {
                    tx.execute(
                        &format!("DELETE FROM {table} WHERE {predicate}"),
                        params_from_iter(
                            keys.iter()
                                .map(|key| sql_value(&row[key]))
                                .collect::<rusqlite::Result<Vec<_>>>()?,
                        ),
                    )?;
                }
            }
        }
        for table in PROJECT_SHARED_TABLES.iter().skip(2) {
            self.upsert_table(tx, table)?;
        }
        if self.tables.contains_key("project_root_key") && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_root_key k JOIN project p USING(project_id) WHERE p.rootless=1)",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(invalid("rootless projects cannot have shared root keys"));
        }
        for agent in &self.agents {
            crate::agent::replay_agent_entry(
                tx,
                &agent.op,
                &serde_json::to_value(agent).map_err(decode_error)?,
            )?;
        }
        if self
            .tables
            .keys()
            .any(|name| crate::mail_assignments::TABLES.contains(&name.as_str()))
        {
            crate::mail_assignments::validate_snapshot_projection(tx)?;
        }
        let install = crate::catalog_install_target::read(tx)?;
        install.digest()?;
        if before.is_some_and(|before| {
            before.closure != install.closure
                || before.incarnations != install.incarnations
                || before.connect_refs != install.connect_refs
        }) {
            crate::catalog_install_target::advance_marker(tx)?;
        }
        crate::user_profile::validate_projection(tx)?;
        // Which workspace a project belongs to is shared; `workspace_member` is
        // this machine's own index of it, so rebuild its local rows from the
        // shared placement. Rows of other kinds, written by older versions,
        // stay as they are.
        tx.execute("DELETE FROM workspace_member WHERE ref_kind='local'", [])?;
        tx.execute("INSERT INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) SELECT workspace_id,'local','',project_id FROM project_workspace", [])?;
        if self
            .tables
            .get("project_root_key")
            .is_some_and(|changes| !changes.delete.is_empty())
        {
            // Successor moves and key upserts have finished. A moved key keeps
            // its mapping, while a removed key leaves the local root unkeyed.
            crate::root_keys::clear_unowned_mappings(tx)?;
        }
        Ok(())
    }

    fn upsert_table(&self, tx: &Transaction<'_>, table: &str) -> rusqlite::Result<()> {
        let Some(changes) = self.tables.get(table) else {
            return Ok(());
        };
        let (names, keys) = columns(tx, table)?;
        let updates = names
            .iter()
            .filter(|name| !keys.contains(name))
            .map(|name| format!("{name}=excluded.{name}"))
            .collect::<Vec<_>>()
            .join(",");
        let conflict = if updates.is_empty() {
            "DO NOTHING".into()
        } else {
            format!("DO UPDATE SET {updates}")
        };
        let sql = format!(
            "INSERT INTO {table}({}) VALUES({}) ON CONFLICT({}) {conflict}",
            names.join(","),
            vec!["?"; names.len()].join(","),
            keys.join(",")
        );
        for row in &changes.upsert {
            tx.execute(
                &sql,
                params_from_iter(
                    names
                        .iter()
                        .map(|name| {
                            match row.get(wire_column(table, name)) {
                                Some(value) => sql_value(value),
                                None if table == "catalog_install_lock"
                                    && name == "incarnation" =>
                                {
                                    Ok(rusqlite::types::Value::Text(
                                        crate::catalog_install_target::LEGACY_INCARNATION.into(),
                                    ))
                                }
                                None if table == "project" && name == "rootless" => {
                                    Ok(rusqlite::types::Value::Integer(0))
                                }
                                // Older project and pin rows omit nullable fields.
                                None => sql_value(&Value::Null),
                            }
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                ),
            )?;
            if table == "project" {
                let id = row["project_id"]
                    .as_str()
                    .ok_or_else(|| invalid("project key must be text"))?;
                crate::project_removed::forget_removed(tx, id)?;
            }
        }
        Ok(())
    }

    fn cascade_local(&self, tx: &Transaction<'_>, seq: i64) -> rusqlite::Result<()> {
        if let Some(changes) = self.tables.get("workspace") {
            for row in &changes.delete {
                let id = sql_value(&row["workspace_id"])?;
                tx.execute("DELETE FROM workspace_root WHERE workspace_id=?1", [&id])?;
                tx.execute("DELETE FROM workspace_member WHERE workspace_id=?1", [&id])?;
            }
        }
        if let Some(changes) = self.tables.get("project") {
            for row in &changes.delete {
                let id = row["project_id"]
                    .as_str()
                    .ok_or_else(|| invalid("project key must be text"))?;
                crate::binding::retire_project_bindings(tx, id, seq)?;
                let successor = self
                    .tables
                    .get("project_alias")
                    .and_then(|changes| {
                        changes
                            .upsert
                            .iter()
                            .find(|row| row["old_id"].as_str() == Some(id))
                    })
                    .and_then(|row| row["project_id"].as_str());
                if let Some(successor) = successor {
                    tx.execute(
                        "UPDATE project_root SET project_id=?1 WHERE project_id=?2",
                        [successor, id],
                    )?;
                    tx.execute(
                        "UPDATE derived_root_parent SET project_id=?1 WHERE project_id=?2",
                        [successor, id],
                    )?;
                    tx.execute("UPDATE project_alias SET project_id=?1 WHERE project_id=?2 AND substr(old_id,1,13)='pj-implicit1-'", [successor, id])?;
                } else {
                    tx.execute("DELETE FROM project_root WHERE project_id=?1", [id])?;
                    tx.execute("DELETE FROM derived_root_parent WHERE project_id=?1", [id])?;
                    tx.execute("DELETE FROM project_alias WHERE project_id=?1 AND substr(old_id,1,13)='pj-implicit1-'", [id])?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootKeyMapping {
    pub canonical_root: String,
    pub kind: String,
    pub root_key: String,
}

/// Restores recorded root-key assignments. Which key a root got depended on its
/// git remotes at the time; the assignment is journaled, so replay restores it
/// as recorded and never reads git configuration, which may have changed since.
pub(crate) fn replay_root_keys(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Mappings {
        mappings: Vec<RootKeyMapping>,
    }
    let mappings: Mappings = serde_json::from_value(value).map_err(decode_error)?;
    for mapping in mappings.mappings {
        if !matches!(mapping.kind.as_str(), "remote" | "label") {
            return Err(invalid("unknown root key kind"));
        }
        tx.execute(
            "UPDATE project_root SET root_key=?1,root_key_kind=?2 WHERE canonical_root=?3",
            [&mapping.root_key, &mapping.kind, &mapping.canonical_root],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::Fixture;
    use serde_json::json;
    use std::collections::BTreeSet;

    #[test]
    fn schema_shared_tables_are_all_compared() {
        let f = Fixture::new("shared-coverage");
        f.store
            .read(|conn| {
                // The complement is deliberately independent of the comparison's
                // list: any new application table must be classified explicitly.
                let local = [
                    "registry_journal",
                    "workspace_member",
                    "project_root",
                    "project_root_replaced",
                    "derived_root_parent",
                    "root_binding",
                    "retired_binding",
                    "root_approval",
                    "root_owned_remotes",
                    "workspace_root",
                    "workspace_root_approval",
                    "identity_log_state",
                    "pending_entry",
                    "cortexkit_schema_version",
                    "cortexkit_schema_needed",
                    "cortexkit_fence",
                    "cortexkit_owner",
                    "agent_move",
                    "agent_waiting",
                    "agent_waiting_discard",
                    "agent_waiting_marker",
                    "move_setting",
                    "project_folder_job",
                    "unmanaged_project",
                    // Saved replies of batches registered and roots relocated on this computer.
                    "register_many_receipt",
                    "relocate_root_receipt",
                    "sqlite_sequence",
                    // Machine-local agent session and role state.
                    "session_binding",
                    "session_network",
                    "agent_data_ref",
                    "session_registration_clock",
                    "role_gen_high_water",
                    "self_identity",
                    // The computer name this machine's own Callosum last reported.
                    "member_name_sync",
                    "store_origin",
                    // Machine-local notices from Connected Devices.
                    "computer_replacement",
                    "computer_removal",
                    // These machine-local consent and agent tables are never sent to other machines:
                    // consent_grant, consent_request, consent_write_plan, consent_feed_cursor,
                    // agent_audit. They describe this machine's permissions and retries.
                    "consent_grant",
                    "consent_request",
                    "consent_write_plan",
                    "consent_feed_cursor",
                    "agent_audit",
                    "catalog_registry",
                    "catalog_scope_map",
                    "catalog_registry_key",
                    "catalog_registry_opt_out",
                    "catalog_auto_update_offer",
                    "catalog_feed",
                    "catalog_defaults",
                    // Rebuild starts from the local creation fact. Failures are
                    // observations from this computer, not part of fleet history.
                    "catalog_default_install_genesis",
                    "catalog_default_install_failure",
                    // This machine saves the approved plan and completed steps
                    // so it can resume installing default project memory packs.
                    "pack_seed_attempt",
                    "pack_seed_progress",
                    // This computer's verified project pack dependencies and publisher evidence.
                    "project_pack_resolution",
                    "project_pack_certification",
                    "catalog_status",
                    "catalog_publisher_revocation",
                    // When this machine last confirmed a version's status, and
                    // which pinned flows it polls every ten minutes.
                    "catalog_status_confirmation",
                    "catalog_fast_lane",
                    // This computer's registry observations and capability snapshot.
                    "catalog_update_poll",
                    // Unsigned public browse cache for local discovery reads.
                    "catalog_browse_state",
                    "theme_install",
                    "theme_status",
                    "catalog_browse_page",
                    "catalog_browse_package",
                    "placement_fact_published",
                    "catalog_starter_proof",
                    "catalog_publisher_grant",
                    "catalog_audit",
                    "catalog_plan",
                    "catalog_prepared",
                    "catalog_generation",
                    "catalog_transition",
                    "catalog_install_ack",
                    "catalog_install_approval",
                    "catalog_install_marker",
                    "catalog_install_pending_proof",
                    "catalog_install_source_failure",
                    "catalog_review_v2",
                    "catalog_review_v2_attempt",
                    // Which permission ids this computer's reviews offered and used.
                    "catalog_review_grant_id",
                    "mail_review",
                    "mail_commit_receipt",
                    "mail_history_outbox",
                    "mail_local_provider_ack",
                    "user_request",
                    // Hub transport state: this machine's cached KV values,
                    // unsettled writes, trust anchors and held key epochs.
                    "hub_kv_cache",
                    "first_list_place",
                    "hub_own_start",
                    "hub_log_writer",
                    "hub_log_entry",
                    "hub_move_admission",
                    "hub_move_committed_hold",
                    "hub_move_receipt",
                    "hub_leave_reservation",
                    "hub_leave_receipt",
                    "hub_recovery_record",
                    "hub_recovery_incident",
                    "hub_reconcile_incident",
                    "pending_reconcile",
                    "hub_reconcile_status",
                    "pending_join",
                    "hub_join_result",
                    "hub_committed_epoch",
                    "hub_seed_epoch_marker",
                    "hub_epoch_requeue",
                    "hub_attempt",
                    "hub_attempt_send",
                    // Cached replies include machine-local paths and consent outcomes.
                    "hub_local_reply",
                    "hub_anchor",
                    // Reconstructed from hub journal rows, not transferred as snapshot rows.
                    "hub_membership",
                    // Machine-local removal names and times rebuilt from the journal.
                    "removed_project",
                    "hub_membership_scan",
                    "hub_held_epoch",
                    "hub_epoch_status",
                ];
                let schema = conn
                    .prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<BTreeSet<_>>>()?;
                let shared = schema
                    .into_iter()
                    .filter(|name| !local.contains(&name.as_str()))
                    .collect::<BTreeSet<_>>();
                let compared = PROJECT_SHARED_TABLES
                    .iter()
                    .chain(AGENT_SHARED_TABLES)
                    .chain(MEMBER_SHARED_TABLES)
                    .chain(SELF_ATTESTED_SHARED_TABLES)
                    .map(|name| name.to_string())
                    .collect::<BTreeSet<_>>();
                assert_eq!(
                    shared, compared,
                    "schema and shared comparison coverage differ"
                );
                let captured = SharedState::capture(conn)?;
                assert_eq!(
                    captured.0.keys().cloned().collect::<BTreeSet<_>>(),
                    compared
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn memory_legacy_project_images_keep_old_bytes_and_strict_other_columns() {
        let f = Fixture::new("memory-legacy-image");
        let value = json!({"op":"project.shared","tables":{"project":{"upsert":[{"project_id":"P","name":"Project","implicit":0,"seed_identity":null,"created_at":1,"updated_at":1}],"delete":[]}}});
        let old_bytes = canonical_bytes(&value);
        let remote = crate::remote_apply::RemoteEntry {
            position: 1,
            entry_id: "01".repeat(16),
            author: "02".repeat(16),
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: "change".into(),
            entry: old_bytes.clone(),
        };
        let before = f.store.read(SharedState::capture).unwrap();
        f.store.apply_remote_entry(&remote, None).unwrap();
        assert!(f.store.verify().unwrap().ok);
        f.store.rebuild().unwrap();
        assert!(f.store.verify().unwrap().ok);
        f.store
            .read(|conn| {
                let image = SharedState::capture(conn)?;
                assert_eq!(image.0["project"][0].get("domain"), None);
                assert!(!image
                    .snapshot(vec![])
                    .tables
                    .contains_key(RETIRED_WORKSPACE_DOCUMENT));
                let captured = before.project_delta(&image, conn)?;
                assert_eq!(canonical_bytes(&captured), old_bytes);
                assert_eq!(captured.tables["project"].upsert, image.0["project"]);
                for field in ["name", "implicit", "created_at"] {
                    let mut bad = value.clone();
                    bad["tables"]["project"]["upsert"][0]
                        .as_object_mut()
                        .unwrap()
                        .remove(field);
                    assert!(serde_json::from_value::<ProjectEntry>(bad)
                        .unwrap()
                        .validate(conn)
                        .is_err());
                }
                let mut bad = value.clone();
                bad["tables"]["project"]["upsert"][0]["unknown"] = json!(true);
                assert!(serde_json::from_value::<ProjectEntry>(bad)
                    .unwrap()
                    .validate(conn)
                    .is_err());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn workspace_changes_on_another_computer_revoke_its_grants_here_once() {
        use crate::agent::consent::{GrantClass, StandingGrant};
        let f = Fixture::new("remote-workspace-grants");
        let receive = |position: i64, changes: Value| {
            f.store
                .apply_remote_entry(
                    &crate::remote_apply::RemoteEntry {
                        position,
                        entry_id: format!("{position:02x}").repeat(16),
                        author: "02".repeat(16),
                        signer: "test".into(),
                        key_id: "test".into(),
                        envelope_version: 1,
                        kind: "change".into(),
                        entry: canonical_bytes(
                            &json!({"op":"project.shared","tables":{"workspace":changes}}),
                        ),
                    },
                    None,
                )
                .unwrap();
        };
        let created = json!({"upsert":[{"workspace_id":"W","name":"W","created_at":1,"updated_at":1}],"delete":[]});
        let approve = |scope: &str| {
            let grant = StandingGrant {
                id: format!("grant-{scope}"),
                holder_agent_id: "agent_0123456789abcdef".into(),
                class: GrantClass::RegisterProject,
                scope_id: scope.into(),
                granted_at_ms: 1,
                card_ref: "card".into(),
                revoked_at_ms: None,
            };
            f.store
                .consent_transaction(|tx| tx.put_grant(&grant))
                .unwrap();
        };
        let live = || {
            f.store
                .consent_grants()
                .unwrap()
                .into_iter()
                .filter(|grant| grant.revoked_at_ms.is_none())
                .map(|grant| grant.scope_id)
                .collect::<Vec<_>>()
        };
        receive(1, created.clone());
        approve("Other");
        approve("W");
        assert_eq!(live(), ["Other", "W"]);

        receive(2, json!({"upsert":[],"delete":[{"workspace_id":"W"}]}));
        assert_eq!(live(), ["Other"]);
        receive(3, created.clone());
        assert_eq!(live(), ["Other"]);

        // A rebuild replays the removal, but must not revoke a grant that was
        // approved after the workspace was created again.
        approve("W");
        f.store.rebuild().unwrap();
        assert_eq!(live(), ["Other", "W"]);

        // An older build removed this workspace and left its grant live. A later
        // change to a workspace that exists here keeps a grant approved since.
        let mut reused = created;
        reused["upsert"][0]["workspace_id"] = json!("Other");
        reused["upsert"][0]["name"] = json!("Other");
        receive(4, reused.clone());
        assert_eq!(live(), ["W"]);
        approve("Other");
        reused["upsert"][0]["name"] = json!("Renamed");
        receive(5, reused);
        f.store.rebuild().unwrap();
        assert_eq!(live(), ["Other", "W"]);
    }

    #[test]
    fn comparison_records_full_upserts_keys_only_deletes_and_canonical_bytes() {
        let f = Fixture::new("shared-comparison");
        f.store.db.with_conn_fenced(|tx| {
            tx.execute_batch("INSERT INTO project (project_id,name,implicit,seed_identity,created_at,updated_at,domain) VALUES('P','old',0,NULL,10,10,NULL); INSERT INTO workspace VALUES('W','old',10,10); INSERT INTO project_alias VALUES('old-alias','P',10);")?;
            let before = SharedState::capture(tx)?;
            tx.execute_batch("UPDATE project SET name='new',updated_at=20; UPDATE workspace SET name='new',updated_at=20; INSERT INTO project_workspace VALUES('P','W'); DELETE FROM project_alias; INSERT INTO project_alias VALUES('explicit','P',20); INSERT INTO project_alias VALUES('pj-implicit1-local','P',20); INSERT INTO workspace_root VALUES('W','/private',20); INSERT INTO project_root_key VALUES('P','remote','owner/repo',20);")?;
            let after = SharedState::capture(tx)?;
            let entry = before.project_delta(&after, tx)?;
            assert_eq!(entry.tables.len(), 5);
            assert_eq!(entry.tables["project"].upsert, vec![serde_json::from_value::<SharedRow>(json!({"project_id":"P","name":"new","implicit":0,"seed_identity":null,"created_at":10,"updated_at":20})).unwrap()]);
            assert_eq!(entry.tables["project_alias"].delete, vec![serde_json::from_value::<SharedRow>(json!({"old_id":"old-alias"})).unwrap()]);
            assert_eq!(entry.tables["project_alias"].upsert.len(), 1);
            let bytes = canonical_bytes(&entry);
            let text = String::from_utf8(bytes.clone()).unwrap();
            assert!(!text.contains("/private") && !text.contains("pj-implicit1-"));
            assert!(text.starts_with("{\"op\":\"project.shared\",\"tables\":{\"project\":{\"delete\":[],\"upsert\":[{\"created_at\":10,\"implicit\":0,\"name\":\"new\""));
            tx.execute_batch("DELETE FROM project_alias WHERE old_id='explicit'; INSERT INTO project_alias VALUES('explicit','P',20);")?;
            assert_eq!(bytes, canonical_bytes(&before.project_delta(&SharedState::capture(tx)?, tx)?));
            tx.execute_batch("UPDATE workspace_root SET root='/different'; INSERT INTO project_alias VALUES('pj-implicit1-other','P',99);")?;
            assert_eq!(after, SharedState::capture(tx)?);
            assert!(after.project_delta(&SharedState::capture(tx)?, tx)?.tables.is_empty());
            Ok(())
        }).unwrap();
    }
}
