use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{types::ValueRef, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    agent::{normalize_agent_name, AgentChangeEntry},
    catalog_agent::{read_pins, CatalogPinSet},
    mutations::{append, domain, validate_project_id_prefix},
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
    residence: BTreeMap<String, CachedResidence>,
}

/// The claim cache's last verified residence record for one agent, as
/// `agent.where` reads it.
struct CachedResidence {
    revision: i64,
    body: Option<Value>,
    read_at_ms: Option<i64>,
    integrity_failed: bool,
}

/// Where the old fleet's last verified residence places a live agent.
enum Residence {
    /// Held by this computer, or archived by it.
    Here,
    /// Held by another computer, archived by one, or not claimed at all.
    Away(Option<String>),
    /// No verified record, or one that failed its integrity check.
    Unknown,
}

#[derive(Serialize, Deserialize)]
pub struct JoinPlan {
    pub report: Value,
    pub id_changes: Vec<Value>,
    pub writes: Vec<Value>,
    pub claims: Vec<String>,
    roots: Roots,
    /// The machine part used to rename agents whose names are taken, kept so
    /// that a name taken after the review is renamed by the same rule.
    #[serde(default)]
    pub machine_name: String,
}

impl RegistryStore {
    pub fn capture_hub_join(&self, with_roots: bool) -> Result<JoinImage, RegistryError> {
        self.read(|conn| {
            let shared = SharedState::capture(conn)?;
            let agents = crate::remote_apply::stored_agent_entries(conn)?;
            let mut pins = BTreeMap::new();
            let mut roots = BTreeMap::new();
            let mut residence = BTreeMap::new();
            if with_roots {
                residence = read_residence(conn)?;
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
                residence,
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

    /// Make a saved join record ready to publish against the fleet this store
    /// has caught up with, and refuse one that a fleet member could not apply.
    ///
    /// Claim numbers are assigned again. If a fleet computer took the
    /// agent's name after the review, the agent is renamed by the review's
    /// rule, and the new name is saved in the pending plan (its write,
    /// `id_changes` and the report's `renamed_to`) at checkpoint `step`.
    /// The record is then applied and rolled back; any refusal comes back as
    /// `join_record_refused`, since publishing it would stop every member's
    /// log reader at that entry.
    pub fn prepare_hub_join_record(
        &self,
        step: i64,
        author: &str,
        saved: &Value,
    ) -> Result<Value, RegistryError> {
        if saved["op"] == "project.shared" {
            // A saved plan may predate the prefix rule. Check it before a new
            // publish attempt, not while applying a record already in the log.
            for (table, fields) in [
                ("project", &["project_id"][..]),
                ("project_alias", &["old_id", "project_id"][..]),
            ] {
                if let Some(rows) = saved["tables"][table]["upsert"].as_array() {
                    for row in rows {
                        for field in fields {
                            if let Some(id) = row[*field].as_str() {
                                validate_project_id_prefix(id)?;
                            }
                        }
                    }
                }
            }
        }
        let mut body = self.number_hub_join_claims(saved)?;
        let folder = self.store_folder().to_path_buf();
        self.db
            .with_conn_fenced(|tx| {
                if let Err(error) = rename_taken(tx, step, &mut body)? {
                    return Ok(Err(error));
                }
                let position: i64 = tx.query_row(
                    "SELECT last_applied_position FROM identity_log_state WHERE id=1",
                    [],
                    |row| row.get(0),
                )?;
                let entry = crate::remote_apply::RemoteEntry {
                    position: position + 1,
                    entry_id: "hub-join-preview".into(),
                    author: author.into(),
                    signer: author.into(),
                    key_id: "preview".into(),
                    envelope_version: crate::remote_apply::ENVELOPE_VERSION,
                    kind: "change".into(),
                    entry: canonical_bytes(&body),
                };
                Ok(
                    match crate::remote_apply::preview_entry(tx, &entry, &folder)? {
                        Ok(()) => Ok(body),
                        Err(cause) => Err(domain(
                            "join_record_refused",
                            format!(
                                "the fleet would refuse this computer's {} record: {cause}",
                                body["op"].as_str().unwrap_or("")
                            ),
                        )),
                    },
                )
            })
            .map_err(RegistryError::Store)?
    }
}

/// Rename an agent whose active name claim is now taken in the store, and
/// save the new name in the pending plan for checkpoint `step`.
fn rename_taken(
    tx: &Transaction<'_>,
    step: i64,
    body: &mut Value,
) -> rusqlite::Result<Result<(), RegistryError>> {
    let Some(claim) = body["claims"]
        .as_array()
        .and_then(|claims| claims.first())
        .filter(|claim| body["op"] == "agent.create" && claim["released_at_ms"].is_null())
        .cloned()
    else {
        return Ok(Ok(()));
    };
    let taken = |name: &str| -> rusqlite::Result<bool> {
        tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_name_claim WHERE namespace_kind=?1 AND namespace_key=?2
               AND name_normalization_version=?3 AND normalized_name=?4 AND released_at_ms IS NULL)",
            rusqlite::params![
                claim["namespace_kind"].as_str(),
                claim["namespace_key"].as_str(),
                claim["name_normalization_version"].as_i64(),
                name
            ],
            |row| row.get(0),
        )
    };
    if !taken(claim["normalized_name"].as_str().unwrap_or(""))? {
        return Ok(Ok(()));
    }
    let Some(plan) = tx
        .query_row(
            "SELECT plan FROM pending_join WHERE id=1 AND step=?1",
            [step],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    else {
        return Ok(Err(domain(
            "join_report_changed",
            "the pending join changed",
        )));
    };
    let mut plan: Value = serde_json::from_str(&plan).map_err(decode_error)?;
    let before = body["row"]["name"].as_str().unwrap_or("").to_owned();
    let machine = plan["machine_name"].as_str().unwrap_or("").to_owned();
    // Probe each candidate; a database error ends the search as "taken" and
    // is reported afterwards.
    let failure = std::cell::RefCell::new(None);
    let renamed = renamed(&before, &machine, |name| {
        taken(name).unwrap_or_else(|error| {
            failure.borrow_mut().get_or_insert(error);
            true
        })
    });
    if let Some(error) = failure.into_inner() {
        return Err(error);
    }
    let renamed = match renamed {
        Ok(renamed) => renamed,
        Err(error) => return Ok(Err(error)),
    };
    let name = renamed.stored_name;
    body["row"]["name"] = name.clone().into();
    body["claims"][0]["display_name"] = name.clone().into();
    body["claims"][0]["normalized_name"] = renamed.normalized_name.into();
    let agent = body["agent_id"].clone();
    let index = usize::try_from(step - 3).ok();
    match index.and_then(|index| plan["writes"].get_mut(index)) {
        Some(write) if write["agent_id"] == agent => *write = body.clone(),
        _ => {
            return Ok(Err(domain(
                "join_report_changed",
                "the pending join changed",
            )))
        }
    }
    if let Some(changes) = plan["id_changes"].as_array_mut() {
        changes
            .push(json!({"kind":"agent_name","agent_id":agent,"old_name":before,"new_name":name}));
    }
    if let Some(item) = plan["report"]["agents"]
        .as_array_mut()
        .and_then(|items| items.iter_mut().find(|item| item["agent_id"] == agent))
    {
        item["renamed_to"] = name.into();
    }
    tx.execute(
        "UPDATE pending_join SET plan=?1 WHERE id=1 AND step=?2",
        rusqlite::params![plan.to_string(), step],
    )?;
    Ok(Ok(()))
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
                validate_project_id_prefix(old)?;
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
                validate_project_id_prefix(old)?;
                validate_project_id_prefix(new)?;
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
                    if table == "project_alias" {
                        validate_project_id_prefix(text(&row, "old_id"))?;
                        validate_project_id_prefix(text(&row, "project_id"))?;
                    }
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
        let residence_age = residence_age(&own.residence);
        let mut places = BTreeMap::new();
        let mut unknown = Vec::new();
        for entry in own.agents.iter().filter(|entry| entry.row.status == "live") {
            let place = residence(&own.residence, &entry.agent_id, own_box);
            if matches!(place, Residence::Unknown) {
                unknown.push(plain(&entry.row.name));
            }
            places.insert(entry.agent_id.clone(), place);
        }
        if !unknown.is_empty() {
            return Err(domain(
                "join_residence_unknown",
                format!(
                    "this computer has no verified record of where these agents run: {}; reconnect to the previous hub until they are known, then review the join again",
                    unknown.join(", ")
                ),
            ));
        }
        let fleet_ids: BTreeSet<&str> = fleet.agents.iter().map(|e| e.agent_id.as_str()).collect();
        // Retired and merged agents have no residence and travel as history,
        // except a merged agent whose survivor is neither carried nor in the
        // fleet: its record would point at an agent the fleet never sees.
        let mut kept: BTreeSet<String> = own
            .agents
            .iter()
            .filter(|e| {
                e.row.status != "live" || matches!(places.get(&e.agent_id), Some(Residence::Here))
            })
            .map(|e| e.agent_id.clone())
            .collect();
        while let Some(orphan) = own.agents.iter().find(|e| {
            e.row.status != "live"
                && kept.contains(&e.agent_id)
                && !fleet_ids.contains(e.agent_id.as_str())
                && e.row
                    .merged_into
                    .as_ref()
                    .is_some_and(|m| !kept.contains(m) && !fleet_ids.contains(m.as_str()))
        }) {
            kept.remove(&orphan.agent_id);
        }
        let mut staying = Vec::new();
        let mut carried = Vec::new();
        for mut entry in own.agents {
            let row = &mut entry.row;
            if let Some(Residence::Away(holder)) = places.get(&row.agent_id) {
                let holder_name = holder.as_deref().and_then(|h| computer_name(a, h));
                summary.push(match &holder_name {
                    Some(computer) => format!(
                        "Leave agent {} in the old fleet on {}",
                        plain(&row.name),
                        plain(computer)
                    ),
                    None => format!("Leave agent {} in the old fleet", plain(&row.name)),
                });
                staying.push(json!({"agent_id":row.agent_id,"name":row.name,"holder":holder,"holder_name":holder_name}));
                continue;
            }
            if let Some(theirs) = fleet.agents.iter().find(|a| a.agent_id == row.agent_id) {
                // An id the fleet already knows is this agent coming back to a
                // fleet it was carried out of. The fleet's row stands.
                let theirs = &theirs.row;
                if theirs.status != "live" {
                    if row.status == "live" {
                        return Err(domain(
                            "join_agent_retired_in_fleet",
                            format!(
                                "agent {} ({}) is {} in the selected fleet but live on this computer",
                                plain(&row.name),
                                row.agent_id,
                                theirs.status
                            ),
                        ));
                    }
                    continue;
                }
                if theirs.role != row.role {
                    return Err(domain(
                        "join_agent_conflict",
                        format!(
                            "agent {} ({}) is a {} in the selected fleet but a {} on this computer",
                            plain(&row.name),
                            row.agent_id,
                            theirs.role,
                            row.role
                        ),
                    ));
                }
                if row.status != "live" {
                    summary.push(format!(
                        "Keep the fleet's record of agent {}",
                        plain(&theirs.name)
                    ));
                    continue;
                }
                summary.push(format!("Return agent {}", plain(&theirs.name)));
                agents.push(json!({"agent_id":row.agent_id,"name":theirs.name,"workspace_id":theirs.workspace_id,"returning":true}));
                claims.push(row.agent_id.clone());
                continue;
            }
            if !kept.contains(&row.agent_id) {
                summary.push(format!(
                    "Leave {} agent {} in the old fleet",
                    row.status,
                    plain(&row.name)
                ));
                staying.push(json!({"agent_id":row.agent_id,"name":row.name,"holder":null,"holder_name":null}));
                continue;
            }
            if let Some(supervisor) = row
                .supervisor_agent_id
                .take_if(|s| !kept.contains(s) && !fleet_ids.contains(s.as_str()))
            {
                summary.push(format!(
                    "Agent {} joins without its supervisor {supervisor}, which stays in the old fleet",
                    plain(&row.name)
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
                        "join_agent_conflict",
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
        let mut question = format!(
            "Add this computer's {} agents and {} projects to {fleet_label}?",
            agents.len(),
            projects.len()
        );
        match staying.len() {
            0 => {}
            1 => question.push_str(" 1 agent stays in the old fleet."),
            n => question.push_str(&format!(" {n} agents stay in the old fleet.")),
        }
        summary.insert(0, question);
        let mut report = json!({"hub_id":hub_id,"agents":agents,"projects":projects,"workspaces":workspaces,"profile_differs":profile_differs,"dropped_pins":dropped_pins,"fleet_computers":fleet_computers,"staying":staying,"residence":residence_age});
        report["report_digest"] = entorhinal_catalog::sha256_hex(canonical_bytes(&report)).into();
        report["state"] = "review".into();
        report["summary"] = json!(summary);
        Ok(Self {
            report,
            id_changes: ids,
            writes,
            claims,
            roots,
            machine_name: machine_name.to_owned(),
        })
    }
}

/// A free name for an agent whose name is taken in the fleet: the old name
/// followed by `-{machine}`, then `-{machine}-2`, `-{machine}-3` and so on.
/// A name that would be too long first gives up characters of the old name.
/// When the whole machine name leaves no room for any of the old name, the
/// old name is kept whole and the machine part is shortened instead. When not
/// even one machine character fits beside the old name, the suffix is only the
/// number (`Robin-2`), shortening the old name if needed.
pub(crate) fn renamed(
    before: &str,
    machine: &str,
    taken: impl Fn(&str) -> bool,
) -> Result<crate::agent::NormalizedAgentName, RegistryError> {
    let machine_len = machine.chars().count();
    let fit = |suffix: &str| {
        (1..=before.chars().count()).rev().find_map(|keep| {
            let stem: String = before.chars().take(keep).collect();
            normalize_agent_name(&format!("{stem}{suffix}")).ok()
        })
    };
    for n in 1..=u32::MAX {
        let number = if n == 1 {
            String::new()
        } else {
            format!("-{n}")
        };
        let mut fitted = fit(&format!("-{machine}{number}")).or_else(|| {
            (1..machine_len).rev().find_map(|cut| {
                let part: String = machine.chars().take(cut).collect();
                normalize_agent_name(&format!("{before}-{part}{number}")).ok()
            })
        });
        if fitted.is_none() && n > 1 {
            fitted = fit(&number);
            if fitted.is_none() {
                break;
            }
        }
        if let Some(name) = fitted.filter(|name| !taken(&name.normalized_name)) {
            return Ok(name);
        }
    }
    Err(domain(
        "join_agent_name_unavailable",
        format!("no free name was found for agent {}", plain(before)),
    ))
}

fn remap(row: &mut SharedRow, mapping: &BTreeMap<String, String>) {
    if let Some(new) = mapping.get(text(row, "project_id")) {
        row.insert("project_id".into(), new.clone().into());
    }
}

fn read_residence(conn: &Connection) -> rusqlite::Result<BTreeMap<String, CachedResidence>> {
    let mut stmt = conn.prepare(
        "SELECT substr(key,11),revision,body,read_at_ms,integrity_failed
           FROM hub_kv_cache WHERE key LIKE 'residence.%'",
    )?;
    let rows = stmt.query_map([], |row| {
        let body = row
            .get::<_, Option<String>>(2)?
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(decode_error)?;
        Ok((
            row.get(0)?,
            CachedResidence {
                revision: row.get(1)?,
                body,
                read_at_ms: row.get(3)?,
                integrity_failed: row.get(4)?,
            },
        ))
    })?;
    rows.collect()
}

/// Which side of the join a live agent belongs to, from the claim cache.
///
/// The cache is the old fleet's last verified view, and it is read while
/// the bus already serves the selected fleet's hub, so it cannot be
/// refreshed. It is still authoritative for "held here or not": a
/// residence naming this computer changes only through this computer
/// (it releases its claim during a move or an archive, and no move or
/// archive can be open while a join is reviewed or applied), and an agent
/// held elsewhere can come here only through a move this computer takes
/// part in. The one exception, a forced take by another computer while
/// this one was cut off, is resolved by the old fleet.
fn residence(cache: &BTreeMap<String, CachedResidence>, agent: &str, own_box: &str) -> Residence {
    let Some(body) = cache
        .get(agent)
        .filter(|row| !row.integrity_failed)
        .and_then(|row| row.body.as_ref())
    else {
        return Residence::Unknown;
    };
    let holder = &body["holder"];
    let computer = if holder["kind"] == "archive" {
        body["writer"].as_str()
    } else {
        holder.as_str()
    };
    match computer {
        Some(computer) if computer == own_box => Residence::Here,
        other => Residence::Away(other.map(str::to_owned)),
    }
}

/// The newest verified residence revision and when it was read, so the
/// report shows how old the view behind the split is.
fn residence_age(cache: &BTreeMap<String, CachedResidence>) -> Value {
    cache
        .values()
        .filter(|row| row.body.is_some() && !row.integrity_failed)
        .max_by_key(|row| row.revision)
        .map_or(
            Value::Null,
            |row| json!({"revision":row.revision,"read_at_ms":row.read_at_ms}),
        )
}

/// The display name of the computer a residence record names by box id.
fn computer_name(state: &SharedState, holder: &str) -> Option<String> {
    let author = state
        .rows("member_box")
        .iter()
        .find(|row| row["box_id"] == holder)
        .map_or(holder, |row| text(row, "author"));
    state
        .rows("member_name")
        .iter()
        .find(|row| row["author"] == author)
        .map(|row| text(row, "display_name").to_owned())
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
