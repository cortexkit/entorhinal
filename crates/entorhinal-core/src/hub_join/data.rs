use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{types::ValueRef, Connection, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    agent::{normalize_agent_name, AgentChangeEntry},
    catalog_agent::{read_pins, CatalogPinSet},
    mutations::{append, domain},
    shared_entry::{
        canonical_bytes, decode_error, ProjectEntry, SharedRow, SharedState, TableChanges,
    },
    RegistryError, RegistryStore,
};

pub(crate) const LOCAL_ROOTS: &str = "hub.join_roots";

// Parent tables precede dependents in the local journal entry.
const ROOT_TABLES: &[&str] = &[
    "project_root",
    "derived_root_parent",
    "root_owned_remotes",
    "root_binding",
    "retired_binding",
    "root_approval",
    "workspace_root",
    "workspace_root_approval",
];

type Roots = BTreeMap<String, Vec<SharedRow>>;

pub struct JoinImage {
    shared: SharedState,
    agents: Vec<AgentChangeEntry>,
    pins: BTreeMap<String, CatalogPinSet>,
    roots: Roots,
}

#[derive(Serialize, Deserialize)]
pub struct JoinPlan {
    pub report: Value,
    pub id_changes: Vec<Value>,
    pub writes: Vec<Value>,
    pub claims: Vec<String>,
    roots: Roots,
}

impl RegistryStore {
    pub fn capture_hub_join(&self, with_roots: bool) -> Result<JoinImage, RegistryError> {
        self.read(|conn| {
            let shared = SharedState::capture(conn)?;
            let agents = crate::remote_apply::stored_agent_entries(conn)?;
            let mut pins = BTreeMap::new();
            let mut roots = BTreeMap::new();
            if with_roots {
                for row in shared.rows("catalog_pin_set") {
                    let id = text(row, "agent_id");
                    pins.insert(
                        id.into(),
                        CatalogPinSet {
                            op: "catalog.pin".into(),
                            agent_id: id.into(),
                            pin_digest: text(row, "pin_digest").into(),
                            pins: read_pins(conn, id)?,
                        },
                    );
                }
                for table in ROOT_TABLES {
                    roots.insert((*table).into(), read_roots(conn, table)?);
                }
            }
            Ok(JoinImage {
                shared,
                agents,
                pins,
                roots,
            })
        })
    }

    pub fn apply_hub_join_roots(
        &self,
        plan: &JoinPlan,
        now: i64,
        from: i64,
        to: i64,
    ) -> Result<(), RegistryError> {
        self.with_where_changes(|tx| {
            super::step(tx, from, to)?;
            if plan.roots.values().all(Vec::is_empty) {
                return Ok(());
            }
            let payload = serde_json::to_value(&plan.roots).map_err(decode_error)?;
            let seq = append(tx, LOCAL_ROOTS, &payload, "operator", None, now, "direct")?;
            replay_roots(tx, payload, seq)
        })
        .map_err(RegistryError::Store)
    }

    pub fn number_hub_join_claims(&self, body: &Value) -> Result<Value, RegistryError> {
        let mut body = body.clone();
        if body["op"].as_str() != Some("agent.create") {
            return Ok(body);
        }
        let mut next: i64 = self.read(|conn| {
            conn.query_row(
                "SELECT COALESCE(MAX(claim_id),0) FROM agent_name_claim",
                [],
                |r| r.get(0),
            )
        })?;
        if let Some(claims) = body["claims"].as_array_mut() {
            for claim in claims {
                next = next
                    .checked_add(1)
                    .ok_or_else(|| RegistryError::Database("agent claim id exhausted".into()))?;
                claim["claim_id"] = next.into();
            }
        }
        Ok(body)
    }
}

fn text<'a>(row: &'a SharedRow, field: &str) -> &'a str {
    row.get(field).and_then(Value::as_str).unwrap_or("")
}

fn table_write(table: &str, row: SharedRow) -> Value {
    json!(ProjectEntry {
        op: "project.shared".into(),
        tables: BTreeMap::from([(
            table.into(),
            TableChanges {
                upsert: vec![row],
                delete: vec![]
            }
        )]),
        agents: vec![],
        member_name: None,
        member_box: None,
        requesting_agent_id: None,
        authorization: None,
    })
}

fn plain(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn placement<'a>(state: &'a SharedState, id: &str) -> Option<&'a str> {
    state
        .rows("project_workspace")
        .iter()
        .find(|row| row["project_id"] == id)?
        .get("workspace_id")?
        .as_str()
}

impl JoinPlan {
    pub fn build(
        hub_id: &str,
        own: JoinImage,
        fleet: JoinImage,
        own_box: &str,
        machine_name: &str,
        now: i64,
    ) -> Result<Self, RegistryError> {
        let mut summary = Vec::new();
        let mut workspaces = Vec::new();
        let mut projects = Vec::new();
        let mut agents = Vec::new();
        let mut dropped_pins = Vec::new();
        let mut writes = Vec::new();
        let mut ids = Vec::new();
        let mut claims = Vec::new();
        let mut roots = own.roots;
        let mut mapping = BTreeMap::<String, String>::new();
        let a = &own.shared;
        let b = &fleet.shared;
        let machine_name = a
            .rows("member_name")
            .iter()
            .find(|row| row["author"] == own_box)
            .map(|row| text(row, "display_name"))
            .unwrap_or(machine_name);
        for row in a.rows("workspace") {
            let id = text(row, "workspace_id");
            let merged = b.rows("workspace").iter().any(|r| r["workspace_id"] == id);
            let old_doc = a
                .rows("workspace_document")
                .iter()
                .find(|r| r["workspace_id"] == id);
            let new_doc = b
                .rows("workspace_document")
                .iter()
                .any(|r| r["workspace_id"] == id);
            let document_dropped = old_doc.is_some() && new_doc;
            if !merged {
                writes.push(table_write("workspace", row.clone()));
            }
            if let Some(doc) = old_doc.filter(|_| !new_doc) {
                writes.push(table_write("workspace_document", doc.clone()));
            }
            summary.push(match (merged, document_dropped) {
                (_, true) => format!("Merge workspace {}; keep the fleet's document", plain(id)),
                (true, false) => format!("Merge workspace {}", plain(id)),
                (false, false) => format!("Add workspace {}", plain(id)),
            });
            workspaces.push(
                json!({"workspace_id":id,"merged":merged,"document_dropped":document_dropped}),
            );
        }
        for row in a.rows("project") {
            let old = text(row, "project_id");
            let mut matches = b
                .rows("project_root_key")
                .iter()
                .filter(|target| {
                    a.rows("project_root_key").iter().any(|local| {
                        local["project_id"] == old
                            && local["kind"] == "remote"
                            && local["kind"] == target["kind"]
                            && local["root_key"] == target["root_key"]
                    })
                })
                .map(|target| text(target, "project_id"))
                .collect::<BTreeSet<_>>();
            if b.rows("project").iter().any(|r| r["project_id"] == old) {
                matches.insert(old);
            }
            if matches.len() > 1 {
                return Err(domain(
                    "join_report_changed",
                    format!("project {old} matches more than one fleet project"),
                ));
            }
            let matched = !matches.is_empty();
            let new = matches.first().copied().unwrap_or(old);
            let placement_changed = matched && placement(a, old) != placement(b, new);
            let name = text(row, "name");
            if !matched {
                writes.push(table_write("project", row.clone()));
                if let Some(p) = a
                    .rows("project_workspace")
                    .iter()
                    .find(|p| p["project_id"] == old)
                {
                    writes.push(table_write("project_workspace", p.clone()));
                }
            }
            if old != new {
                ids.push(json!({"kind":"project","old_id":old,"new_id":new}));
                writes.push(table_write(
                    "project_alias",
                    BTreeMap::from([
                        ("old_id".into(), old.into()),
                        ("project_id".into(), new.into()),
                        ("created_at".into(), now.into()),
                    ]),
                ));
            }
            mapping.insert(old.into(), new.into());
            summary.push(if matched {
                format!(
                    "Match project {} ({old}) to {new}{}",
                    plain(name),
                    if placement_changed {
                        " in the fleet's workspace"
                    } else {
                        ""
                    }
                )
            } else {
                format!("Add project {} ({old})", plain(name))
            });
            projects.push(json!({"old_id":old,"new_id":new,"name":name,"matched":matched,"placement_changed":placement_changed}));
        }
        for table in ["project_root_key", "project_alias"] {
            for row in a.rows(table) {
                let mut row = row.clone();
                remap(&mut row, &mapping);
                let duplicate = if table == "project_alias" {
                    b.rows(table).iter().any(|r| r["old_id"] == row["old_id"])
                        || mapping.contains_key(text(&row, "old_id"))
                } else {
                    b.rows(table).iter().any(|r| {
                        r["project_id"] == row["project_id"]
                            && r["kind"] == row["kind"]
                            && r["root_key"] == row["root_key"]
                    })
                };
                if !duplicate {
                    writes.push(table_write(table, row));
                }
            }
        }
        for rows in roots.values_mut() {
            for row in rows {
                remap(row, &mapping);
            }
        }
        let mut named: BTreeSet<_> = fleet
            .agents
            .iter()
            .flat_map(|entry| &entry.claims)
            .filter(|c| c.released_at_ms.is_none())
            .map(|c| {
                (
                    c.namespace_kind.clone(),
                    c.namespace_key.clone(),
                    c.normalized_name.clone(),
                )
            })
            .collect();
        let mut heads: BTreeMap<_, _> = fleet
            .agents
            .iter()
            .filter(|entry| entry.row.role == "head" && entry.row.status == "live")
            .filter_map(|entry| {
                Some((
                    entry.row.project_id.clone()?,
                    (entry.row.agent_id.clone(), entry.row.name.clone()),
                ))
            })
            .collect();
        let mut carried = Vec::new();
        for mut entry in own.agents {
            let row = &mut entry.row;
            if fleet.agents.iter().any(|a| a.agent_id == row.agent_id) {
                return Err(domain(
                    "join_report_changed",
                    format!("agent id {} is already present in the fleet", row.agent_id),
                ));
            }
            let before = row.name.clone();
            let mut workspace = row.workspace_id.clone();
            if let Some(p) = &mut row.project_id {
                let old = p.clone();
                if let Some(new) = mapping.get(&old) {
                    *p = new.clone();
                }
                workspace = if b.rows("project").iter().any(|r| r["project_id"] == *p) {
                    placement(b, p)
                } else {
                    placement(a, &old)
                }
                .map(str::to_owned);
                if row.status == "live" {
                    row.workspace_id = None;
                }
            }
            let mut item = json!({"agent_id":row.agent_id,"name":before,"workspace_id":workspace});
            let mut merge_target = None;
            if row.status == "live" && row.role == "head" {
                if let Some(p) = &row.project_id {
                    if let Some((into, survivor)) = heads.get(p) {
                        merge_target = Some(survivor.clone());
                        ids.push(json!({"kind":"agent","old_id":row.agent_id,"new_id":into}));
                        item["merged_into"] = into.clone().into();
                        row.status = "merged".into();
                        row.merged_into = Some(into.clone());
                        row.terminal_at_ms = Some(now);
                        row.updated_at_ms = now;
                        row.agent_generation += 1;
                    } else {
                        heads.insert(p.clone(), (row.agent_id.clone(), row.name.clone()));
                    }
                }
            }
            // Old claim numbers belong to the old fleet's SQLite sequence.
            // Keep only the active claim, with a new number assigned at write time.
            entry
                .claims
                .retain(|c| c.released_at_ms.is_none() && row.status == "live");
            if let Some(claim) = entry.claims.first_mut() {
                if let Some(w) = &workspace {
                    claim.namespace_key = w.clone();
                }
                let key = |name: &str| {
                    (
                        claim.namespace_kind.clone(),
                        claim.namespace_key.clone(),
                        name.to_owned(),
                    )
                };
                if named.contains(&key(&claim.normalized_name)) {
                    let renamed =
                        renamed(&before, machine_name, |name| named.contains(&key(name)))?;
                    item["renamed_to"] = renamed.stored_name.clone().into();
                    claim.normalized_name = renamed.normalized_name;
                    claim.display_name = renamed.stored_name.clone();
                    row.name = renamed.stored_name;
                    row.name_version += 1;
                    row.agent_generation += 1;
                    row.updated_at_ms = now;
                    summary.push(format!(
                        "Rename agent {} to {}",
                        plain(&before),
                        plain(&row.name)
                    ));
                } else {
                    summary.push(format!("Add agent {}", plain(&before)));
                }
                named.insert(key(&claim.normalized_name));
                claims.push(row.agent_id.clone());
            } else if let Some(survivor) = &merge_target {
                summary.push(format!(
                    "Merge head {} into {}",
                    plain(&before),
                    plain(survivor)
                ));
            } else {
                summary.push(format!("Carry {} agent {}", row.status, plain(&before)));
            }
            if let Some(pin) = own
                .pins
                .get(&row.agent_id)
                .filter(|p| !p.pins.is_empty() && row.status != "live")
            {
                let packages: Vec<_> = pin
                    .pins
                    .iter()
                    .map(|p| format!("{}@{}", p.name, p.version))
                    .collect();
                dropped_pins.push(json!({"agent_id":row.agent_id,"packages":packages}));
                let notice = format!(
                    "{} packages of {} aren't carried over",
                    packages.len(),
                    plain(&before)
                );
                summary.push(match merge_target {
                    Some(survivor) => format!(
                        "{notice}; install them on {} if they're needed",
                        plain(&survivor)
                    ),
                    None => notice,
                });
            }
            agents.push(item);
            let op = match row.status.as_str() {
                "merged" => "agent.merge",
                "retired" => "agent.dispose",
                _ => "agent.create",
            };
            carried.push(AgentChangeEntry::new(op, entry.row, entry.claims));
        }
        let mut emitted: BTreeSet<_> = fleet.agents.iter().map(|a| a.agent_id.clone()).collect();
        while !carried.is_empty() {
            let index = carried
                .iter()
                .position(|a| {
                    a.row
                        .merged_into
                        .iter()
                        .chain(&a.row.supervisor_agent_id)
                        .all(|id| emitted.contains(id))
                })
                .ok_or_else(|| {
                    domain(
                        "join_report_changed",
                        "saved agents have an unresolved merge target or supervisor",
                    )
                })?;
            let entry = carried.remove(index);
            emitted.insert(entry.agent_id.clone());
            writes.push(json!(entry));
            if let Some(pin) = own
                .pins
                .get(&entry.agent_id)
                .filter(|_| entry.row.status == "live")
            {
                writes.push(json!(pin));
            }
        }
        for (table, op) in [
            ("member_name", "member.set_name"),
            ("member_box", "member.set_box"),
        ] {
            if let Some(row) = a.rows(table).iter().find(|r| r["author"] == own_box) {
                let mut row = row.clone();
                row.insert("op".into(), op.into());
                writes.push(json!(row));
            }
        }
        let profile_differs = ["user_profile", "user_expertise"]
            .iter()
            .any(|t| a.rows(t) != b.rows(t));
        if profile_differs {
            summary.push("Keep the fleet's profile".into());
        }
        let mut fleet_computers: Vec<_> = b
            .rows("member_name")
            .iter()
            .map(|row| plain(text(row, "display_name")))
            .collect();
        fleet_computers.sort();
        let fleet_label = match fleet_computers.as_slice() {
            [] => "the other fleet".into(),
            [a] => format!("the fleet with {a}"),
            [a, b] => format!("the fleet with {a} and {b}"),
            [a, b, c] => format!("the fleet with {a}, {b} and {c}"),
            [a, b, c, more @ ..] => format!("the fleet with {a}, {b}, {c} and {} more", more.len()),
        };
        summary.insert(
            0,
            format!(
                "Add this computer's {} agents and {} projects to {fleet_label}?",
                agents.len(),
                projects.len()
            ),
        );
        let mut report = json!({"hub_id":hub_id,"agents":agents,"projects":projects,"workspaces":workspaces,"profile_differs":profile_differs,"dropped_pins":dropped_pins,"fleet_computers":fleet_computers});
        report["report_digest"] = entorhinal_catalog::sha256_hex(canonical_bytes(&report)).into();
        report["state"] = "review".into();
        report["summary"] = json!(summary);
        Ok(Self {
            report,
            id_changes: ids,
            writes,
            claims,
            roots,
        })
    }
}

fn renamed(
    before: &str,
    machine: &str,
    taken: impl Fn(&str) -> bool,
) -> Result<crate::agent::NormalizedAgentName, RegistryError> {
    for n in 1..=u32::MAX {
        let suffix = if n == 1 {
            format!("-{machine}")
        } else {
            format!("-{machine}-{n}")
        };
        for keep in (1..=before.chars().count()).rev() {
            let stem: String = before.chars().take(keep).collect();
            if let Ok(name) = normalize_agent_name(&format!("{stem}{suffix}")) {
                if !taken(&name.normalized_name) {
                    return Ok(name);
                }
                break;
            } else if keep == 1 {
                return Err(domain(
                    "join_report_changed",
                    "the machine name cannot be used as an agent name suffix",
                ));
            }
        }
    }
    Err(domain(
        "join_report_changed",
        "could not assign a distinct agent name",
    ))
}

fn remap(row: &mut SharedRow, mapping: &BTreeMap<String, String>) {
    if let Some(new) = mapping.get(text(row, "project_id")) {
        row.insert("project_id".into(), new.clone().into());
    }
}

fn read_roots(conn: &Connection, table: &str) -> rusqlite::Result<Vec<SharedRow>> {
    let mut stmt = conn.prepare(&format!("SELECT * FROM {table} ORDER BY 1"))?;
    let columns: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let rows = stmt
        .query_map([], |row| {
            columns
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let value = match row.get_ref(i)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(n) => n.into(),
                        ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned().into(),
                        _ => {
                            return Err(rusqlite::Error::InvalidColumnType(
                                i,
                                name.clone(),
                                row.get_ref(i)?.data_type(),
                            ))
                        }
                    };
                    Ok((name.clone(), value))
                })
                .collect()
        })?
        .collect();
    rows
}

pub(crate) fn replay_roots(tx: &Transaction<'_>, payload: Value, seq: i64) -> rusqlite::Result<()> {
    let mut rows: Roots = serde_json::from_value(payload).map_err(decode_error)?;
    for table in ROOT_TABLES {
        let Some(mut rows) = rows.remove(*table) else {
            continue;
        };
        if *table == "workspace_root_approval" {
            for row in &mut rows {
                row.insert("journal_seq".into(), seq.into());
                // Local root snapshots written before volume UUIDs had no column.
                row.entry("volume_uuid".into()).or_insert(Value::Null);
            }
        }
        crate::shared_entry::restore_join_roots(tx, table, &rows)?;
    }
    Ok(())
}

pub(crate) fn public_roots_payload(payload: String) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(&payload) else {
        return payload;
    };
    let mut changed = false;
    if let Some(rows) = value
        .get_mut("workspace_root_approval")
        .and_then(Value::as_array_mut)
    {
        for row in rows.iter_mut().filter_map(Value::as_object_mut) {
            changed |= row.remove("volume_uuid").is_some();
        }
    }
    if changed {
        value.to_string()
    } else {
        payload
    }
}
