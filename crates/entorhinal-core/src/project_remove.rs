//! Operator removal plans and the local cursor over project removals.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    folder_presence::removal_computers,
    hub_store::HubMembershipRead,
    mutations::{cached, domain, RemoveRequest},
    project_removal_receipt::{invalid_field, validate_owners, Owner, Receipt, Scope},
    JournalWriter, RegistryError, RegistryStore,
};

#[derive(Clone, Debug)]
pub enum Target {
    Project(String),
    Workspace(String),
    Merge {
        project_id: String,
        into_project_id: String,
    },
}

impl Target {
    fn kind(&self) -> &'static str {
        match self {
            Self::Project(_) | Self::Merge { .. } => "project",
            Self::Workspace(_) => "workspace",
        }
    }

    fn id(&self) -> &str {
        match self {
            Self::Project(id) | Self::Workspace(id) => id,
            Self::Merge { project_id, .. } => project_id,
        }
    }

    fn card(&self, name: &str) -> Value {
        match self {
            Self::Project(id) => json!({"project_id":id,"name":name}),
            Self::Merge { project_id, .. } => json!({"project_id":project_id,"name":name}),
            Self::Workspace(id) => json!({"workspace_id":id,"name":name}),
        }
    }
}

type Members = dyn Fn(&HubMembershipRead) -> Result<BTreeSet<String>, RegistryError> + Send + Sync;
pub type OwnerContextRead =
    dyn Fn(&Connection, &BTreeSet<String>) -> Result<OwnerContext, RegistryError> + Send + Sync;

pub struct OwnerComputer {
    pub name: Option<String>,
    pub label: Option<String>,
}

pub struct OwnerContext {
    pub fleet: BTreeMap<String, OwnerComputer>,
    pub suffix: String,
}

#[derive(Clone)]
pub struct Computers {
    pub local: Option<String>,
    pub members: Arc<Members>,
    pub owner_context: Option<Arc<OwnerContextRead>>,
}

#[derive(Clone)]
pub struct Request {
    pub target: Target,
    pub plan_digest: String,
    pub request_key: String,
    pub owners: Option<Vec<Owner>>,
}

impl Request {
    pub fn validate(&self) -> Result<(), RegistryError> {
        if self.request_key.is_empty() {
            return Err(domain("invalid_params", "request_key must not be empty"));
        }
        if self.plan_digest.len() != 64
            || !self
                .plan_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(domain(
                "invalid_params",
                "plan_digest must be 64 lowercase hex characters",
            ));
        }
        if let Some(owners) = &self.owners {
            validate_owners(owners)?;
            if !matches!(self.target, Target::Project(_)) {
                return Err(domain("invalid_params", "owners requires project.remove"));
            }
        }
        Ok(())
    }

    fn owner_request_digest(&self) -> Option<String> {
        self.owners.as_ref().map(|owners| {
            entorhinal_catalog::sha256_hex(crate::shared_entry::canonical_bytes(&json!([
                self.target.id(),
                self.plan_digest,
                owners
            ])))
        })
    }

    fn check_receipt(&self, conn: &Connection, bytes: &[u8]) -> Result<(), RegistryError> {
        let body: Value = serde_json::from_slice(bytes)
            .map_err(|error| RegistryError::Database(error.to_string()))?;
        let receipt = &body["result"];
        let matches = match &self.target {
            Target::Project(id) => {
                receipt["project_id"].as_str() == Some(id) && receipt["into_project_id"].is_null()
            }
            Target::Merge {
                project_id,
                into_project_id,
            } => {
                receipt["project_id"].as_str() == Some(project_id)
                    && receipt["into_project_id"].as_str() == Some(into_project_id)
            }
            Target::Workspace(id) => {
                receipt["project_id"].is_null() && receipt["workspace_id"].as_str() == Some(id)
            }
        };
        let expected = self.owner_request_digest();
        let saved = if expected.is_some() || receipt.get("removal_id").is_some() {
            conn.query_row(
                "SELECT json_extract(payload_json,'$.removal_request_digest') FROM registry_journal WHERE op='remove' AND request_key=?1",
                [&self.request_key], |r| r.get::<_, Option<String>>(0),
            ).optional()?.flatten()
        } else {
            None
        };
        if !matches
            || expected != saved
            || expected.is_some() != receipt.get("removal_id").is_some()
        {
            return Err(domain(
                "request_key_conflict",
                "request_key already names a different removal",
            ));
        }
        Ok(())
    }
}

pub struct Plan {
    target: Target,
    name: String,
    workspace_id: Option<String>,
    projects_total: usize,
    preview: Value,
}

impl Plan {
    pub fn into_preview(self) -> Value {
        self.preview
    }

    pub fn summary(&self, suffix: &str) -> Result<String, RegistryError> {
        if let Some(summary) = self.preview["operator_summary"].as_str() {
            return Ok(summary.to_owned());
        }
        let (prefix, after) = match self.target {
            Target::Project(_) => (
                "Remove project ",
                format!("{suffix}? Folders and files stay."),
            ),
            Target::Merge { .. } => (
                "Merge project ",
                format!("{suffix}? The source registration is removed. Folders and files stay."),
            ),
            Target::Workspace(_) => {
                let projects = match self.projects_total {
                    1 => "1 project stays".to_owned(),
                    n => format!("{n} projects stay"),
                };
                (
                    "Remove workspace ",
                    format!(
                    "{suffix}? {projects} registered with no workspace. Folders and files stay."
                ),
                )
            }
        };
        crate::folder_approval::registration_summary(
            prefix,
            &self.name,
            self.preview["into"]["name"].as_str(),
            &after,
        )
        .ok_or_else(|| {
            domain(
                "operator_summary_too_long",
                "the removal does not fit in one presence prompt",
            )
        })
    }

    fn check(&self, digest: &str) -> Result<(), RegistryError> {
        if self.preview["plan_digest"].as_str() == Some(digest) {
            Ok(())
        } else {
            Err(stale())
        }
    }

    fn receipt(self) -> Value {
        match self.target {
            Target::Project(id) => {
                let mut value = json!({"project_id":id});
                if let Some(workspace) = self.workspace_id {
                    value["workspace_id"] = json!(workspace);
                }
                value
            }
            Target::Workspace(id) => {
                json!({"workspace_id":id,"projects_unplaced":self.projects_total})
            }
            Target::Merge {
                project_id,
                into_project_id,
            } => json!({"project_id":project_id,"into_project_id":into_project_id}),
        }
    }
}

fn stale() -> RegistryError {
    domain(
        "operator_approval_stale",
        "the removal plan changed; get a new preview",
    )
}

pub fn summary_unavailable() -> RegistryError {
    domain(
        "operator_summary_too_long",
        "the removal prompt must name every affected computer and fit in 200 characters",
    )
}

fn describe_owners(
    conn: &Connection,
    readers: &Computers,
    owners: &[Owner],
    shared: bool,
    members: &BTreeSet<String>,
    name: &str,
) -> Result<(Value, String), RegistryError> {
    let fleet_ids = if shared {
        members.clone()
    } else {
        readers.local.iter().cloned().collect()
    };
    let OwnerContext { fleet, suffix } =
        readers
            .owner_context
            .as_ref()
            .ok_or_else(summary_unavailable)?(conn, &fleet_ids)?;
    let mut affected = Vec::new();
    let mut clauses = BTreeMap::<(Scope, Vec<&str>), usize>::new();
    let mut total = 0;
    for (i, owner) in owners.iter().enumerate() {
        let ids = match owner.scope {
            Scope::ThisComputer => vec![owner.computer.as_str()],
            Scope::AllComputers => owner
                .shared_with
                .as_ref()
                .expect("validated shared_with")
                .iter()
                .map(String::as_str)
                .collect(),
        };
        if ids.iter().any(|id| !fleet_ids.contains(*id)) {
            let field = match owner.scope {
                Scope::ThisComputer => "computer",
                Scope::AllComputers => "shared_with",
            };
            return Err(invalid_field(
                &format!("owners[{i}].{field}"),
                "must name current fleet computers",
            ));
        }
        let computers = ids
            .iter()
            .map(|id| {
                let computer = fleet.get(*id).ok_or_else(summary_unavailable)?;
                let name = computer.name.as_deref().ok_or_else(summary_unavailable)?;
                Ok(json!({"id":id,"name":name}))
            })
            .collect::<Result<Vec<_>, RegistryError>>()?;
        let count = owner.selected.len();
        total += count;
        *clauses.entry((owner.scope, ids)).or_default() += count;
        affected.push(json!({"scope":owner.scope,"module":owner.module,"computers":computers,"selected_groups":count}));
    }

    let mut labels = BTreeMap::new();
    let mut used = BTreeSet::new();
    for id in clauses
        .keys()
        .flat_map(|(_, ids)| ids)
        .copied()
        .collect::<BTreeSet<_>>()
    {
        let label = fleet[id].label.as_deref().ok_or_else(summary_unavailable)?;
        if !used.insert(label) {
            return Err(summary_unavailable());
        }
        let label = crate::prompt_text::escape_label(label);
        labels.insert(id, format!("‹{label}›"));
    }
    let clauses = clauses
        .into_iter()
        .map(|((scope, ids), count)| {
            let labels = ids
                .iter()
                .map(|id| labels[*id].as_str())
                .collect::<Vec<_>>()
                .join(", ");
            match scope {
                Scope::AllComputers => format!("{count} on all computers ({labels})"),
                Scope::ThisComputer => format!("{count} on {labels}"),
            }
        })
        .collect::<Vec<_>>();
    let detail = if clauses.is_empty() {
        String::new()
    } else {
        format!(": {}", clauses.join(", "))
    };
    let name = crate::prompt_text::quote_untrusted(name);
    let summary =
        format!("Remove project {name} and delete {total} selected groups{detail}{suffix}");
    if summary.chars().count() > crate::agent::OPERATOR_SUMMARY_LIMIT {
        return Err(summary_unavailable());
    }
    Ok((json!(affected), summary))
}

#[test]
fn prompt_text_removal_escapes_registration_and_owner_labels() {
    use crate::prompt_text::fixtures::assert_prompt;
    assert_prompt(
        r#"Merge project "Sample Name" into "Sample Name"? The source registration is removed. Folders and files stay."#,
        |name| {
            Plan {
                target: Target::Merge {
                    project_id: "P".into(),
                    into_project_id: "Q".into(),
                },
                name: name.into(),
                workspace_id: None,
                projects_total: 0,
                preview: json!({"into":{"name":name}}),
            }
            .summary("")
            .unwrap()
        },
    );
    assert_prompt(
        r#"Remove project "Sample Name" and delete 0 selected groups: 0 on ‹Sample Name›"#,
        |name| {
            let label = name.to_owned();
            let computers = Computers {
                local: Some("computer".into()),
                members: Arc::new(|_| unreachable!()),
                owner_context: Some(Arc::new(move |_, _| {
                    Ok(OwnerContext {
                        fleet: BTreeMap::from([(
                            "computer".into(),
                            OwnerComputer {
                                name: Some(label.clone()),
                                label: Some(label.clone()),
                            },
                        )]),
                        suffix: String::new(),
                    })
                })),
            };
            let owner = Owner {
                computer: "computer".into(),
                module: "module".into(),
                scope: Scope::ThisComputer,
                review_digest: String::new(),
                selected: vec![],
                shared_with: None,
            };
            describe_owners(
                &Connection::open_in_memory().unwrap(),
                &computers,
                &[owner],
                false,
                &BTreeSet::new(),
                name,
            )
            .unwrap()
            .1
        },
    );
}

enum Condition {
    Flag(bool),
    Count(usize),
}

fn effects(entries: &[(&str, Condition)]) -> Vec<Value> {
    entries
        .iter()
        .filter_map(|(code, condition)| match condition {
            Condition::Flag(true) => Some(json!({"code":code})),
            Condition::Count(n) if *n > 0 => Some(json!({"code":code,"count":n})),
            _ => None,
        })
        .collect()
}

fn rows(conn: &Connection, sql: &str, id: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare(sql)?
        .query_map([id], |row| row.get(0))?
        .collect()
}

fn job_guard(conn: &Connection, target: &Target) -> Result<(), RegistryError> {
    let predicate = match target {
        Target::Project(_) | Target::Merge { .. } => "target_project_id=?1 OR (target_workspace_id IS NULL AND parent IN (
            SELECT w.root FROM workspace_root w JOIN project_workspace p USING(workspace_id) WHERE p.project_id=?1))",
        Target::Workspace(_) => "(target_workspace_id=?1 AND target_project_id IS NULL) OR
            (target_workspace_id IS NULL AND parent IN (SELECT root FROM workspace_root WHERE workspace_id=?1))",
    };
    let jobs = rows(
        conn,
        &format!(
            "SELECT job_id FROM project_folder_job WHERE ({predicate})
         AND (awaiting_hub OR json_extract(status,'$.state') NOT IN ('done','failed','cancelled'))
         ORDER BY job_id"
        ),
        target.id(),
    )?;
    if jobs.is_empty() {
        Ok(())
    } else {
        Err(RegistryError::Domain {
            code: "folder_job_running".into(),
            message: "wait for the project folder jobs to finish before removing this registration"
                .into(),
            detail: Some(json!({"job_ids":jobs})),
        })
    }
}

// Every lost or orphaned registry fact is covered by the digest, even if it is
// not part of the wording. Select stable identities as well as counts so a
// same-count replacement cannot reuse a confirmation.
fn project_facts(conn: &Connection, id: &str) -> rusqlite::Result<Value> {
    let queries = [
        ("roots", "SELECT json_array(canonical_root,added_at,root_key,root_key_kind) FROM project_root WHERE project_id=?1 ORDER BY 1"),
        ("bindings", "SELECT json_array(canonical_root,incarnation,registration_epoch,bound_seq,file_id,volume_uuid) FROM root_binding WHERE project_id=?1 ORDER BY 1"),
        ("approvals", "SELECT json_array(registration_epoch,approved_seq) FROM root_approval JOIN root_binding USING(registration_epoch) WHERE project_id=?1 ORDER BY 1"),
        ("aliases", "SELECT json_array(old_id,project_id,created_at) FROM project_alias WHERE project_id=?1 OR old_id=?1 ORDER BY 1"),
        ("root_keys", "SELECT json_array(kind,root_key,created_at) FROM project_root_key WHERE project_id=?1 ORDER BY 1"),
        ("containers", "SELECT json_array(canonical_parent,source_root,registration_epoch) FROM derived_root_parent WHERE project_id=?1 ORDER BY 1"),
        ("packs", "SELECT json_array(name,legacy_version,legacy_manifest_sha256,legacy_archive_sha256,legacy_publisher_fingerprint,set_at_ms,set_by) FROM project_pack WHERE project_id=?1 AND name IS NOT NULL"),
        ("catalog", "SELECT json_array(package,owner,detach,incarnation) FROM catalog_use WHERE user_kind='project' AND user_id=?1 ORDER BY 1"),
        ("expertise", "SELECT text FROM user_expertise WHERE scope_kind='project' AND scope_id=?1"),
        ("agents", "SELECT json_array(agent_id,terminal_reason,terminal_at_ms,merged_into) FROM agent WHERE project_id=?1 AND terminal_reason IS NOT NULL ORDER BY 1"),
        ("sessions", "SELECT json_array(s.ref_kind,s.ref,s.agent_id,s.harness,s.session_id,s.project_root,s.registered_at_ms) FROM session_binding s JOIN agent a USING(agent_id) WHERE a.project_id=?1 AND a.terminal_reason IS NOT NULL ORDER BY 1"),
        ("membership", "SELECT workspace_id FROM workspace_member WHERE ref_kind='local' AND project_id=?1"),
    ];
    read_facts(conn, id, &queries)
}

fn read_facts(conn: &Connection, id: &str, queries: &[(&str, &str)]) -> rusqlite::Result<Value> {
    let entries = queries
        .iter()
        .map(|(key, sql)| Ok(((*key).to_owned(), json!(rows(conn, sql, id)?))))
        .collect::<rusqlite::Result<serde_json::Map<_, _>>>()?;
    Ok(Value::Object(entries))
}

fn workspace_facts(conn: &Connection, id: &str) -> rusqlite::Result<Value> {
    read_facts(conn, id, &[
        ("roots", "SELECT json_array(root,updated_at) FROM workspace_root WHERE workspace_id=?1 AND root IS NOT NULL"),
        ("approvals", "SELECT json_array(root,file_id,journal_seq,actor,approved_at) FROM workspace_root_approval WHERE workspace_id=?1"),
        ("membership", "SELECT json_array(ref_kind,device_fingerprint,project_id) FROM workspace_member WHERE workspace_id=?1 ORDER BY 1"),
        ("expertise", "SELECT text FROM user_expertise WHERE scope_kind='workspace' AND scope_id=?1"),
    ])
}

fn plan(
    conn: &Connection,
    target: &Target,
    readers: &Computers,
    owners: Option<&[Owner]>,
) -> Result<Plan, RegistryError> {
    let id = target.id();
    let kind = target.kind();
    let (name, identity, has_domain) = conn.query_row(
        match target {
            Target::Project(_) | Target::Merge { .. } => "SELECT name,json_array(created_at,updated_at,implicit,seed_identity,rootless,domain),domain IS NOT NULL FROM project WHERE project_id=?1",
            Target::Workspace(_) => "SELECT name,json_array(created_at,updated_at),0 FROM workspace WHERE workspace_id=?1",
        },
        [id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, bool>(2)?)),
    ).optional()?.ok_or_else(|| domain("not_found", id))?;
    let into = if let Target::Merge {
        into_project_id, ..
    } = target
    {
        crate::mutations::validate_remove_successor(conn, id, into_project_id)?;
        let (name, state): (String, String) = conn.query_row(
            "SELECT name,json_array(name,created_at,updated_at,implicit,seed_identity,rootless,domain) FROM project WHERE project_id=?1",
            [into_project_id], |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Some((
            json!({"project_id":into_project_id,"name":name}),
            json!([state, project_facts(conn, into_project_id)?]),
        ))
    } else {
        None
    };
    crate::agent::check_unbound(conn, kind, id, true)?;
    job_guard(conn, target)?;

    let shared = crate::log_schema::log_enabled(conn)?;
    let members = if shared {
        match RegistryStore::hub_membership_read_on(conn)? {
            Some(saved) => (readers.members)(&saved)?,
            None => BTreeSet::new(),
        }
    } else {
        BTreeSet::new()
    };
    let facts = match target {
        Target::Project(_) | Target::Merge { .. } => project_facts(conn, id)?,
        Target::Workspace(_) => workspace_facts(conn, id)?,
    };
    let count = |key: &str| facts[key].as_array().expect("fact rows are arrays").len();
    let computers = removal_computers(
        conn,
        kind,
        id,
        &members,
        readers.local.as_deref(),
        count("roots"),
    )?;
    let presence = conn.prepare("SELECT json_array(machine,root_key) FROM folder_presence WHERE subject_kind=?1 AND subject_id=?2 ORDER BY 1")?
        .query_map(params![kind, id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut preview = json!({(kind): target.card(&name), "shared":shared, "computers":computers});
    let mut workspace_id = None;
    let mut projects = Vec::new();
    let public_effects = match target {
        Target::Project(_) | Target::Merge { .. } => {
            let workspace = conn.query_row(
                "SELECT w.workspace_id,w.name FROM workspace w JOIN project_workspace p USING(workspace_id) WHERE p.project_id=?1",
                [id], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            ).optional()?;
            if let Some((id, name)) = workspace {
                if into.is_none() {
                    preview["workspace"] = json!({"workspace_id":id,"name":name});
                }
                workspace_id = Some(id);
            }
            let mut list = if let Some((card, _)) = &into {
                preview["into"] = card.clone();
                effects(&[
                    ("registration_merged", Condition::Flag(true)),
                    (
                        "folders_reassigned",
                        Condition::Count(computers.iter().map(|computer| computer.folders).sum()),
                    ),
                    ("folders_kept", Condition::Flag(true)),
                    ("aliases_kept", Condition::Flag(true)),
                ])
            } else {
                effects(&[
                    ("registration_removed", Condition::Flag(true)),
                    ("folders_kept", Condition::Flag(true)),
                ])
            };
            list.extend(effects(&[
                ("workspace_kept", Condition::Flag(workspace_id.is_some())),
                ("project_kind_cleared", Condition::Flag(has_domain)),
                ("memory_pack_cleared", Condition::Flag(count("packs") > 0)),
                ("catalog_uses_removed", Condition::Count(count("catalog"))),
                (
                    "folder_approvals_removed",
                    Condition::Count(count("approvals")),
                ),
                (
                    "project_expertise_cleared",
                    Condition::Flag(count("expertise") > 0),
                ),
                ("retired_alfonsos_kept", Condition::Count(count("agents"))),
            ]));
            list
        }
        Target::Workspace(_) => {
            projects = conn.prepare("SELECT p.project_id,p.name FROM project p JOIN project_workspace w USING(project_id) WHERE w.workspace_id=?1 ORDER BY p.name,p.project_id")?
                .query_map([id], |row| Ok(json!({"project_id":row.get::<_, String>(0)?,"name":row.get::<_, String>(1)?})))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            preview["projects"] = json!(&projects[..projects.len().min(200)]);
            preview["projects_total"] = json!(projects.len());
            effects(&[
                ("workspace_removed", Condition::Flag(true)),
                ("projects_unplaced", Condition::Count(projects.len())),
                (
                    "workspace_folder_kept",
                    Condition::Flag(
                        count("roots") > 0 || computers.iter().any(|computer| computer.folders > 0),
                    ),
                ),
                (
                    "workspace_folder_approval_removed",
                    Condition::Flag(count("approvals") > 0),
                ),
                (
                    "workspace_expertise_cleared",
                    Condition::Flag(count("expertise") > 0),
                ),
            ])
        }
    };
    preview["effects"] = json!(public_effects);
    if let Some(owners) = owners {
        let (affected, summary) = describe_owners(conn, readers, owners, shared, &members, &name)?;
        preview["affected"] = affected;
        preview["operator_summary"] = json!(summary);
    }
    let mut digest_input = vec![
        json!("removal-v1"),
        preview.clone(),
        json!(identity),
        facts,
        json!(presence),
        json!(projects),
        json!(workspace_id),
        json!(into.map(|(_, state)| state)),
    ];
    if let Some(owners) = owners {
        digest_input.push(json!(owners));
    }
    preview["plan_digest"] = json!(entorhinal_catalog::sha256_hex(
        crate::shared_entry::canonical_bytes(&digest_input)
    ));
    Ok(Plan {
        target: target.clone(),
        name,
        workspace_id,
        projects_total: projects.len(),
        preview,
    })
}

impl RegistryStore {
    pub fn removal_plan(
        &self,
        target: &Target,
        computers: &Computers,
        owners: Option<&[Owner]>,
    ) -> Result<Plan, RegistryError> {
        if let Some(owners) = owners {
            validate_owners(owners)?;
        }
        self.read(|conn| Ok(plan(conn, target, computers, owners)))?
    }

    pub fn confirmed_removal_cache(
        &self,
        request: &Request,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let cached = self.shared_request_cache("remove", Some(&request.request_key))?;
        if let Some(bytes) = &cached {
            self.read(|conn| Ok(request.check_receipt(conn, bytes)))??;
        }
        Ok(cached)
    }
}

impl JournalWriter<'_> {
    pub fn confirmed_remove_at(
        &self,
        request: &Request,
        computers: &Computers,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        request.validate()?;
        let mut legacy = RemoveRequest {
            request_key: Some(request.request_key.clone()),
            ..Default::default()
        };
        match &request.target {
            Target::Project(id) => legacy.project_id = Some(id.clone()),
            Target::Workspace(id) => legacy.workspace_id = Some(id.clone()),
            Target::Merge {
                project_id,
                into_project_id,
            } => {
                legacy.project_id = Some(project_id.clone());
                legacy.successor_project_id = Some(into_project_id.clone());
            }
        }
        self.mutation_with_receipt(
            "remove",
            Some(&request.request_key),
            |tx| {
                if let Some(bytes) = cached(tx, "remove", Some(&request.request_key))? {
                    request.check_receipt(tx, &bytes)?;
                }
                Ok(())
            },
            |tx| {
                let approved = plan(tx, &request.target, computers, request.owners.as_deref())
                    .map_err(|error| match &error {
                        RegistryError::Domain { code, .. }
                            if matches!(
                                code.as_str(),
                                "not_found"
                                    | "bound_by_live_agent"
                                    | "folder_job_running"
                                    | "project_rootless"
                                    | "operator_summary_too_long"
                            ) =>
                        {
                            stale()
                        }
                        RegistryError::Domain { code, .. }
                            if request.owners.is_some() && code == "invalid_params" =>
                        {
                            stale()
                        }
                        _ => error,
                    })?;
                approved.check(&request.plan_digest)?;
                let mut action = self.remove_in(tx, &legacy, now)?;
                action.value = approved.receipt();
                if let Some(owners) = &request.owners {
                    let mut random = [0; 16];
                    getrandom::getrandom(&mut random)
                        .map_err(|err| domain("storage_error", err.to_string()))?;
                    let removal_id = random
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>();
                    let receipt = Receipt {
                        removal_id,
                        project_id: request.target.id().to_owned(),
                        removed_at_ms: now,
                        owners: owners.clone(),
                    };
                    receipt.insert(tx)?;
                    action.value["removal_id"] = json!(receipt.removal_id);
                    action.payload["removal_receipt"] = json!(receipt);
                    action.payload["removal_request_digest"] =
                        json!(request.owner_request_digest());
                }
                Ok(action)
            },
            false,
        )
    }
}

impl Request {
    pub fn precheck(
        &self,
        store: &RegistryStore,
        computers: &Computers,
        suffix: &str,
    ) -> Result<crate::agent::AgentPrecheck, RegistryError> {
        use crate::agent::AgentPrecheck;
        if let Some(reply) = store.confirmed_removal_cache(self)? {
            return Ok(AgentPrecheck::Cached(reply));
        }
        let plan = store
            .removal_plan(&self.target, computers, self.owners.as_deref())
            .map_err(|error| match &error {
                RegistryError::Domain { code, .. }
                    if self.owners.is_some()
                        && matches!(
                            code.as_str(),
                            "operator_summary_too_long"
                                | "invalid_params"
                                | "not_found"
                                | "bound_by_live_agent"
                                | "folder_job_running"
                                | "project_rootless"
                        ) =>
                {
                    stale()
                }
                _ => error,
            })?;
        plan.check(&self.plan_digest)?;
        Ok(AgentPrecheck::Ready(plan.summary(suffix)?))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovalsRequest {
    #[serde(default)]
    pub after_seq: i64,
    pub limit: Option<u16>,
}

#[derive(Serialize)]
struct Removal {
    seq: i64,
    project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    merged_into: Option<String>,
}

#[derive(Serialize)]
pub struct Removals {
    removals: Vec<Removal>,
    next_after_seq: i64,
}

// Hub replicas journal the changes to the registry tables, not the originating
// request. A merge creates an alias for the removed ID in the same journal row.
const REMOVAL_ROWS: &str = "FROM registry_journal WHERE seq > ?1 AND (
    (op='remove' AND COALESCE(json_extract(payload_json,'$.workspaceId'),json_extract(payload_json,'$.request.workspaceId')) IS NULL
                 AND COALESCE(json_extract(payload_json,'$.projectId'),json_extract(payload_json,'$.request.projectId')) IS NOT NULL)
    OR (op='project.shared' AND json_array_length(CAST(entry AS TEXT),'$.tables.project.delete') > 0)
)";

impl RegistryStore {
    pub fn project_removals(&self, request: RemovalsRequest) -> Result<Removals, RegistryError> {
        let limit = request.limit.unwrap_or(100);
        if request.after_seq < 0 || !(1..=200).contains(&limit) {
            return Err(domain(
                "invalid_params",
                "after_seq must be nonnegative and limit must be 1 through 200",
            ));
        }
        // Limit journal rows, but keep projects in the same journal row on one page.
        self.read(|conn| {
            let mut query = conn.prepare(&format!(
                "SELECT seq,op,payload_json,entry {REMOVAL_ROWS} ORDER BY seq LIMIT ?2"
            ))?;
            let mut rows = query.query(params![request.after_seq, limit])?;
            let mut next_after_seq = request.after_seq;
            let mut removals = Vec::new();
            while let Some(row) = rows.next()? {
                let seq = row.get(0)?;
                let op: String = row.get(1)?;
                next_after_seq = seq;
                if op == "remove" {
                    let payload: Value = serde_json::from_str(&row.get::<_, String>(2)?)
                        .map_err(crate::shared_entry::decode_error)?;
                    let request = payload.get("request").unwrap_or(&payload);
                    if let Some(id) = request["projectId"].as_str() {
                        removals.push(Removal {
                            seq,
                            project_id: id.into(),
                            merged_into: request["successorProjectId"].as_str().map(str::to_owned),
                        });
                    }
                } else {
                    let entry: crate::shared_entry::ProjectEntry =
                        serde_json::from_slice(&row.get::<_, Vec<u8>>(3)?)
                            .map_err(crate::shared_entry::decode_error)?;
                    for deleted in &entry.tables["project"].delete {
                        if let Some(id) = deleted["project_id"].as_str() {
                            let successor = entry.tables.get("project_alias").and_then(|aliases| {
                                aliases
                                    .upsert
                                    .iter()
                                    .find(|alias| alias["old_id"].as_str() == Some(id))
                                    .and_then(|alias| alias["project_id"].as_str())
                            });
                            removals.push(Removal {
                                seq,
                                project_id: id.into(),
                                merged_into: successor.map(str::to_owned),
                            });
                        }
                    }
                }
            }
            Ok(Removals {
                removals,
                next_after_seq,
            })
        })
    }

    pub fn project_removals_head(&self) -> Result<i64, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                &format!("SELECT COALESCE(MAX(seq),0) {REMOVAL_ROWS}"),
                [0],
                |row| row.get(0),
            )
        })
    }
}
