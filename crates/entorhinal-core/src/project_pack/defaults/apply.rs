use super::*;
use crate::catalog_install_target::{self as install, InstallPinSet, InstallSelection};
use crate::catalog_use::{Changes, Detach, Row, RowKey, User, UserKind};
use std::collections::BTreeMap;

pub const ENTRY_OP: &str = "project_pack.default_set";

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FollowUp {
    statement_seq: Option<i64>,
    domains: BTreeMap<String, String>,
    projects: BTreeMap<String, String>,
}

impl FollowUp {
    pub fn project_domain(&self, project: &str) -> Option<&str> {
        self.projects.get(project).map(String::as_str)
    }
}

#[derive(PartialEq, Eq)]
pub struct DefaultInputs {
    pub request: FollowUp,
    pub selection: InstallSelection,
    pub projects: BTreeMap<String, String>,
    pub held_domains: BTreeMap<String, String>,
    held_registry: Option<String>,
    advances: bool,
}

impl DefaultInputs {
    pub fn registry_certifying(&self, project: &str, package: &str) -> Option<&str> {
        let matches = self
            .request
            .projects
            .get(project)
            .and_then(|domain| self.held_domains.get(domain))
            .is_some_and(|held| held == package);
        self.held_registry.as_deref().filter(|_| matches)
    }

    pub fn changes_with(&self, selection: &InstallSelection) -> bool {
        self.advances
            || self.projects.values().any(|name| {
                selection
                    .closure
                    .iter()
                    .any(|pin| pin.name == *name && pin.role == Some(record::MemoryRole::Project))
            })
    }
}

fn held_statement(conn: &Connection) -> rusqlite::Result<FollowUp> {
    let held = catalog_defaults::selected_registry(conn)?
        .map(|registry| catalog_defaults::held(conn, &registry))
        .transpose()?
        .flatten();
    if let Some(held) = held {
        Ok(FollowUp {
            statement_seq: Some(
                i64::try_from(held.seq)
                    .map_err(|_| invalid("invalid stored statement sequence"))?,
            ),
            domains: entorhinal_catalog::defaults::held_mapping(&held.canonical)
                .map_err(decode_error)?,
            projects: BTreeMap::new(),
        })
    } else {
        Ok(FollowUp::default())
    }
}

pub(super) fn applied_seq(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT seq FROM catalog_kind_default_statement",
        [],
        |row| row.get(0),
    )
    .optional()
}

pub(super) fn applied_domains(conn: &Connection) -> rusqlite::Result<BTreeMap<String, String>> {
    conn.prepare("SELECT domain,package FROM catalog_kind_default")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

pub(crate) type Statement = (i64, BTreeMap<String, String>);

pub(crate) fn newer_statement(conn: &Connection) -> rusqlite::Result<Option<Statement>> {
    let held = held_statement(conn)?;
    let applied = applied_seq(conn)?;
    Ok(held
        .statement_seq
        .filter(|seq| Some(*seq) > applied)
        .map(|seq| (seq, held.domains)))
}

pub(crate) fn write_statement(
    tx: &Transaction<'_>,
    (seq, domains): &Statement,
) -> rusqlite::Result<()> {
    if Some(*seq) <= applied_seq(tx)? {
        return Err(invalid("invalid applied kind defaults statement"));
    }
    tx.execute("DELETE FROM catalog_kind_default_statement", [])?;
    tx.execute(
        "INSERT INTO catalog_kind_default_statement(seq) VALUES (?1)",
        [seq],
    )?;
    tx.execute("DELETE FROM catalog_kind_default", [])?;
    for (domain, package) in domains {
        validate_name(Some(package))?;
        tx.execute(
            "INSERT INTO catalog_kind_default(domain,package) VALUES (?1,?2)",
            params![domain, package],
        )?;
    }
    Ok(())
}

fn inputs(
    conn: &Connection,
    request: &FollowUp,
    explicit: Option<&DefaultRequest>,
) -> Result<DefaultInputs, RegistryError> {
    let held = held_statement(conn)?;
    let advances = request.statement_seq > applied_seq(conn)?;
    if advances && (held.statement_seq != request.statement_seq || held.domains != request.domains)
    {
        // A saved request cannot publish a statement that this computer no
        // longer holds. The next automatic pass can publish the replacement.
        return Err(no_default());
    }
    let domains = if advances {
        request.domains.clone()
    } else {
        applied_domains(conn)?
    };
    let mut projects = BTreeMap::new();
    for (id, domain_name) in &request.projects {
        if explicit.is_some_and(|explicit| explicit.project_id != *id) {
            continue;
        }
        let current: Option<Option<String>> = conn
            .query_row(
                "SELECT domain FROM project WHERE project_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        let stored = stored(conn, id)?;
        if explicit.is_some()
            && stored
                .as_ref()
                .is_some_and(|(pack, ..)| *pack != StoredPack::Cleared)
        {
            return Err(domain(
                "pack_already_set",
                "project already has a pack record",
            ));
        }
        if current.flatten().as_ref() == Some(domain_name)
            && (stored.is_none() || explicit.is_some())
        {
            if let Some(package) = domains.get(domain_name) {
                projects.insert(id.clone(), package.clone());
            }
        }
    }
    if explicit.is_some() && projects.is_empty() {
        return Err(no_default());
    }
    Ok(DefaultInputs {
        request: request.clone(),
        selection: install::read(conn)?,
        projects,
        held_domains: held.domains,
        held_registry: catalog_defaults::selected_registry(conn)?,
        advances,
    })
}

impl RegistryStore {
    pub fn project_defaults_request(
        &self,
        explicit: Option<&DefaultRequest>,
    ) -> Result<FollowUp, RegistryError> {
        self.read(|conn| Ok((|| {
            let mut request = held_statement(conn)?;
            request.projects = if let Some(explicit) = explicit {
                let id = &explicit.project_id;
                let project = project(conn, id)?;
                if matches!(project.stored, Some(StoredPack::Name(_) | StoredPack::Legacy(_))) {
                    return Err(domain("pack_already_set", "project already has a pack record"));
                }
                let name = project.domain.ok_or_else(|| domain("no_domain", "project has no domain"))?;
                BTreeMap::from([(id.clone(), name)])
            } else {
                conn.prepare("SELECT p.project_id,p.domain FROM project p LEFT JOIN project_pack pp USING(project_id) WHERE p.domain IS NOT NULL AND pp.project_id IS NULL ORDER BY p.project_id")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<rusqlite::Result<_>>()?
            };
            Ok(request)
        })()))?
    }

    pub fn project_defaults_inputs(
        &self,
        request: &FollowUp,
        explicit: Option<&DefaultRequest>,
    ) -> Result<DefaultInputs, RegistryError> {
        self.read(|conn| Ok(inputs(conn, request, explicit)))?
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    op: String,
    request: FollowUp,
    statement: Option<Statement>,
    selection: Option<InstallSelection>,
    projects: BTreeMap<String, String>,
    uses: Changes,
    set_at_ms: i64,
}

fn use_key(package: &str, user_kind: UserKind, id: &str) -> RowKey {
    RowKey {
        package: package.into(),
        user: User {
            kind: user_kind,
            id: id.into(),
        },
        owner: "entorhinal".into(),
    }
}

fn use_changes(
    before_domains: &BTreeMap<String, String>,
    statement_domains: Option<&BTreeMap<String, String>>,
    before: &InstallSelection,
    selection: &InstallSelection,
    projects: &BTreeMap<String, String>,
) -> rusqlite::Result<Changes> {
    let mut changes = Changes::default();
    if statement_domains.is_some() {
        changes.delete.extend(
            before_domains
                .iter()
                .map(|(domain, name)| use_key(name, UserKind::Kind, domain)),
        );
    }
    for (domain, name) in statement_domains.unwrap_or(before_domains) {
        if selection.incarnations.contains_key(name)
            && (statement_domains.is_some() || !before.incarnations.contains_key(name))
        {
            changes.write.push(Row {
                key: use_key(name, UserKind::Kind, domain),
                detach: Detach::Refuse,
                incarnation: selection.incarnation(name).into(),
            });
        }
    }
    for (project, name) in projects {
        if !selection.closure.iter().any(|pin| {
            pin.name == *name
                && pin.role == Some(record::MemoryRole::Project)
                && pin.kind == entorhinal_catalog::Kind::MemoryProfile
        }) {
            return Err(invalid(
                "default project pack does not match the install lock",
            ));
        }
        changes.write.push(Row {
            key: use_key(name, UserKind::Project, project),
            detach: Detach::Auto,
            incarnation: selection.incarnation(name).into(),
        });
    }
    Ok(changes)
}

impl Entry {
    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != ENTRY_OP || self.set_at_ms < 0 {
            return Err(invalid("invalid default pack entry"));
        }
        let prior = install::read(tx)?;
        let domains = applied_domains(tx)?;
        let next_domains = self.statement.as_ref().map(|(_, domains)| domains);
        if use_changes(
            &domains,
            next_domains,
            &prior,
            self.selection.as_ref().unwrap_or(&prior),
            &self.projects,
        )? != self.uses
        {
            return Err(invalid(
                "kind default use rows do not match the after-image",
            ));
        }
        if let Some(selection) = &self.selection {
            InstallPinSet {
                default_install: None,
                automatic_audit: vec![],
                automatic_tried: vec![],
                op: install::SET_OP.into(),
                selection: selection.clone(),
                edit: None,
                base_pin_digest: None,
            }
            .apply(tx)?;
        }
        if let Some(statement @ (seq, domains)) = &self.statement {
            if Some(*seq) != self.request.statement_seq || domains != &self.request.domains {
                return Err(invalid("invalid applied kind defaults statement"));
            }
            write_statement(tx, statement)?;
        }
        for (project, name) in &self.projects {
            if !self.request.projects.contains_key(project) {
                return Err(invalid(
                    "default entry applied a project outside its request",
                ));
            }
            apply_name(tx, project, Some(name), true, self.set_at_ms, SET_DEFAULT)?;
        }
        self.uses.apply(tx)
    }
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: Entry = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(decode_error)?;
    entry.apply(tx)
}

impl JournalWriter<'_> {
    pub fn write_kind_defaults(
        &self,
        planned: &DefaultInputs,
        mut selection: InstallSelection,
        explicit: Option<&DefaultRequest>,
        expected: Option<&PackIdentity>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let request = explicit.cloned().map(Request::Default);
        if let Some(request) = &request {
            request.validate()?;
        }
        self.mutation_checked(
            ENTRY_OP,
            request.as_ref().map(Request::key),
            |tx| {
                request
                    .as_ref()
                    .map(|request| request.cache(tx))
                    .transpose()
                    .map(|_| ())
            },
            |tx| {
                let current = inputs(tx, &planned.request, explicit)?;
                if current != *planned {
                    return Err(domain(
                        "head_moved",
                        "kind defaults or install selection changed during planning",
                    ));
                }
                let projects = current
                    .projects
                    .into_iter()
                    .filter(|(_, name)| {
                        selection.closure.iter().any(|pin| {
                            pin.name == *name
                                && pin.role == Some(record::MemoryRole::Project)
                                && pin.kind == entorhinal_catalog::Kind::MemoryProfile
                        })
                    })
                    .collect::<BTreeMap<_, _>>();
                let value = if let Some(explicit) = explicit {
                    let name = projects.get(&explicit.project_id).ok_or_else(no_default)?;
                    let pack = selection
                        .closure
                        .iter()
                        .find(|pin| &pin.name == name)
                        .map(PackIdentity::from_pin)
                        .ok_or_else(no_default)?;
                    if expected.is_some_and(|expected| expected != &pack) {
                        return Err(domain(
                            "operator_approval_stale",
                            "the default pack changed; preview the seed again",
                        ));
                    }
                    reply(
                        tx,
                        &explicit.project_id,
                        Some(&pack),
                        pack.is_local(self.store_folder()),
                    )?
                } else {
                    json!({"projects":projects.keys().collect::<Vec<_>>()})
                };
                if projects.is_empty() && !current.advances {
                    return Ok(Action {
                        changed: false,
                        seq: None,
                        value: json!({"noop":true}),
                        payload: json!({}),
                    });
                }
                let changed = selection != current.selection;
                if changed {
                    selection.validate_version_lengths()?;
                }
                let op_id = changed
                    .then(|| install::stamp_install(&mut selection, &current.selection))
                    .transpose()?;
                let statement = if current.advances {
                    Some((
                        current
                            .request
                            .statement_seq
                            .expect("advancing statement has a sequence"),
                        current.request.domains.clone(),
                    ))
                } else {
                    None
                };
                let entry = Entry {
                    uses: use_changes(
                        &applied_domains(tx)?,
                        statement.as_ref().map(|(_, domains)| domains),
                        &current.selection,
                        &selection,
                        &projects,
                    )?,
                    op: ENTRY_OP.into(),
                    request: current.request,
                    statement,
                    selection: changed.then_some(selection),
                    projects,
                    set_at_ms: now,
                };
                entry.apply(tx)?;
                let mut payload = json!({"entry":entry});
                if let Some(op_id) = op_id {
                    payload["op_id"] = json!(op_id);
                }
                if let Some(request) = &request {
                    payload["pack_request"] = json!(request);
                }
                let seq = append(
                    tx,
                    ENTRY_OP,
                    &payload,
                    SET_DEFAULT,
                    request.as_ref().map(Request::key),
                    now,
                    self.principal,
                )?;
                Ok(Action {
                    changed: true,
                    seq: Some(seq),
                    value,
                    payload,
                })
            },
        )
    }
}

#[cfg(test)]
mod tests;
