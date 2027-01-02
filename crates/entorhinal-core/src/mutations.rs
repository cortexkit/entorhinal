use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use cortexkit_paths::{IdentityError, ProjectRootId};
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{implicit_project_id, now_unix_millis, RegistryError, RegistryStore};
use crate::agent::{AgentChangeEntry, AgentMutationError, AgentPrecheck, PlacementConfirmation};
use crate::derived_tables::DERIVED_TABLES;

#[path = "pending.rs"]
pub(crate) mod pending;
pub use pending::{HubConsent, HubContinuation, HubRoots};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RegisterRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub derived_root_parents: Vec<String>,
    #[serde(default)]
    pub request_key: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
}

impl RegisterRequest {
    pub(crate) fn normalize(&mut self) -> Result<(), RegistryError> {
        crate::memory::validate_domain(self.domain.as_deref())?;
        if let Some(id) = &self.project_id {
            validate_explicit_project_id(id)?;
        }
        self.workspace_id = self
            .workspace_id
            .as_deref()
            .map(validate_workspace_id)
            .transpose()?;
        for paths in [&mut self.roots, &mut self.derived_root_parents] {
            *paths = paths
                .iter()
                .map(|p| canonical(p))
                .collect::<Result<_, _>>()?;
            paths.sort();
            paths.dedup();
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AssignWorkspaceRequest {
    pub project_id: String,
    pub workspace_id: String,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub request_key: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkspaceRequest {
    pub workspace_id: String,
    pub name: String,
}

/// Set or clear a workspace's root directory. `root: null` clears it.
///
/// The root is operator-set data, never derived from member paths: prefrontal
/// reads `<root>/.cortexkit/WORKSPACE.md` as operator text for every member
/// project, so a guessed root would put text the operator never chose in front
/// of their agents.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SetWorkspaceRootRequest {
    pub workspace_id: String,
    pub root: Option<String>,
    #[serde(default)]
    pub request_key: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct UpgradeImplicitRequest {
    #[serde(alias = "implicitProjectId", alias = "oldId")]
    pub implicit_id: String,
    #[serde(default)]
    pub project_id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub request_key: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RemoveRequest {
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub successor_project_id: Option<String>,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub request_key: Option<String>,
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SeedImportRequest {
    pub source: String,
    #[serde(default)]
    pub request_key: Option<String>,
    pub payload: SeedPayload,
    #[serde(default)]
    pub actor: Option<String>,
    /// Seed-time guard (room ruling, #workspace-projects-design): roots that
    /// are $HOME itself or an ancestor of the XDG config/data homes are
    /// excluded from the import by default. Such bindings are observation
    /// debris (a session whose cwd was $HOME), and a registered $HOME root
    /// would containment-swallow every unregistered path under it. Off-switch
    /// exists for stress runs only.
    #[serde(default = "default_true")]
    pub exclude_home_scoped: bool,
}

fn default_true() -> bool {
    true
}

/// Caller-supplied home paths; no defaults or process environment reads occur here.
#[derive(Debug, Clone, Copy, Default)]
pub struct SeedHomes<'a> {
    pub home: Option<&'a str>,
    pub userprofile: Option<&'a str>,
    pub xdg_config: Option<&'a str>,
    pub xdg_data: Option<&'a str>,
}

fn reduce_homes(homes: SeedHomes<'_>) -> Result<Vec<String>, RegistryError> {
    [
        homes.home,
        homes.userprofile,
        homes.xdg_config,
        homes.xdg_data,
    ]
    .into_iter()
    .flatten()
    .filter(|home| !home.is_empty() && Path::new(home).is_absolute())
    .map(|home| {
        RegistryStore::canonical_query_path(Path::new(home))
            .map(|(path, _)| path)
            .map_err(|error| domain("home_unreducible", format!("{home}: {error}")))
    })
    .collect()
}

fn is_home_scoped(root: &str, homes: &[String]) -> Result<bool, RegistryError> {
    let path = Path::new(root);
    // A bare filesystem root (`/`, `C:\`, `\\server\share`) could contain any
    // user's home, so it always counts as home-scoped. This is decided from the
    // text alone, before canonicalizing, so it holds even for a drive or share
    // that isn't mounted and can't be resolved.
    if path.has_root()
        && !path
            .components()
            .any(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return Ok(true);
    }
    let (root, _) = RegistryStore::canonical_query_path(path)?;
    Ok(homes
        .iter()
        .any(|home| Path::new(home).starts_with(Path::new(&root))))
}

/// Test-only home-scope check accepting caller-supplied HOME, USERPROFILE and XDG homes.
#[cfg(test)]
fn is_home_scoped_against(
    root: &str,
    home: Option<&str>,
    userprofile: Option<&str>,
    xdg_config: Option<&str>,
    xdg_data: Option<&str>,
) -> Result<bool, RegistryError> {
    is_home_scoped(
        root,
        &reduce_homes(SeedHomes {
            home,
            userprofile,
            xdg_config,
            xdg_data,
        })?,
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SeedPayload {
    #[serde(default)]
    pub pairs: Vec<SeedPair>,
    #[serde(default)]
    pub workspaces: Vec<SeedWorkspace>,
    #[serde(default)]
    pub members: Vec<SeedMember>,
    #[serde(default)]
    pub names: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SeedPair {
    pub canonical_root: String,
    pub mc_identity: String,
    #[serde(default)]
    pub identity_class: Option<String>,
    #[serde(default)]
    pub resolved_through_cooldown: bool,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SeedWorkspace {
    pub workspace_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SeedMember {
    pub mc_identity: String,
    pub workspace_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct VerifyReply {
    pub ok: bool,
    pub local_members: i64,
    pub project_workspaces: i64,
    pub mismatches: Vec<String>,
    pub generation: i64,
    pub replay: ReplayReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebuildReply {
    pub generation: i64,
    pub replay: ReplayReport,
}

/// Differences are relative to the journal: missing rows are restored by
/// replay, while unexpected live rows are removed. A changed row appears on
/// both sides, even when its primary key is unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayReport {
    pub ok: bool,
    pub tables: Vec<ReplayTableDifference>,
}

impl Default for ReplayReport {
    fn default() -> Self {
        Self {
            ok: true,
            tables: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayTableDifference {
    pub table: String,
    pub missing: u64,
    pub unexpected: u64,
    /// At most five primary keys across both sides, including every component
    /// of a composite key. Column names are the database's names.
    pub missing_keys: Vec<BTreeMap<String, Value>>,
    pub unexpected_keys: Vec<BTreeMap<String, Value>>,
}

#[derive(Debug)]
pub(crate) struct Action {
    pub(crate) changed: bool,
    pub(crate) seq: Option<i64>,
    pub(crate) value: Value,
    pub(crate) payload: Value,
}

pub(crate) fn domain(code: &str, message: impl Into<String>) -> RegistryError {
    RegistryError::Domain {
        code: code.to_string(),
        message: message.into(),
        detail: None,
    }
}

pub(crate) fn root_conflict(owner: &str, message: impl Into<String>) -> RegistryError {
    RegistryError::Domain {
        code: "root_conflict".into(),
        message: message.into(),
        detail: Some(json!({"project_id": owner})),
    }
}

/// Refuse a root that another project already has as a folder or a worker
/// container.
fn refuse_foreign_root(
    conn: &Connection,
    root: &str,
    project_id: &str,
) -> Result<(), RegistryError> {
    if let Some(owner) = conn
        .query_row(
            "SELECT project_id FROM project_root WHERE canonical_root=?1",
            [root],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        if owner != project_id {
            return Err(root_conflict(
                &owner,
                format!("root {root} is owned by {owner}"),
            ));
        }
    }
    if let Some(owner) = conn
        .query_row(
            "SELECT project_id FROM derived_root_parent WHERE canonical_parent=?1",
            [root],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        if owner != project_id {
            return Err(root_conflict(
                &owner,
                format!("root {root} is claimed by {owner}"),
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_workspace_id(raw: &str) -> Result<String, RegistryError> {
    super::agent::validate_workspace_id(raw)
        .map_err(|error| domain("invalid_workspace_id", error.to_string()))
}

pub(crate) fn validate_project_id_prefix(id: &str) -> Result<(), RegistryError> {
    if !id.starts_with("pj-") {
        return Err(domain(
            "reserved_project_id_namespace",
            format!("project ID must start with pj-: {id}"),
        ));
    }
    Ok(())
}

fn validate_explicit_project_id(id: &str) -> Result<(), RegistryError> {
    if reserved(id) {
        return Err(domain("reserved_project_id_namespace", id));
    }
    validate_project_id_prefix(id)
}

fn reserved(id: &str) -> bool {
    let rest = id.strip_prefix("pj-implicit");
    rest.is_some_and(|r| {
        r.split_once('-')
            .is_some_and(|(n, _)| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()))
    })
}

pub(crate) fn canonical(raw: &str) -> Result<String, RegistryError> {
    super::binding::read_root(raw, canonical_now).map_err(|failure| failure.refusal(raw))?
}

pub(crate) fn canonical_now(raw: &str) -> Result<String, RegistryError> {
    match ProjectRootId::from_path(raw) {
        Ok(id) => {
            let value = super::unicode_path(&id.into_path_buf())?;
            if value != raw {
                return Err(domain(
                    "not_canonical",
                    format!("path must be canonical: {raw}"),
                ));
            }
            Ok(value)
        }
        Err(IdentityError::NonExistentPath { .. }) => Err(domain(
            "root_not_found",
            format!("path does not exist: {raw}"),
        )),
        Err(error) => Err(domain("not_canonical", error.to_string())),
    }
}

pub(crate) fn append(
    tx: &Transaction<'_>,
    op: &str,
    payload: &Value,
    actor: &str,
    key: Option<&str>,
    now: i64,
    principal: &str,
) -> rusqlite::Result<i64> {
    tx.execute("INSERT INTO registry_journal(op,payload_json,actor,request_key,created_at,principal) VALUES(?1,?2,?3,?4,?5,?6)", params![op, serde_json::to_string(payload).unwrap(), actor, key, now, principal])?;
    Ok(tx.last_insert_rowid())
}

pub(crate) fn complete_journal_row(
    tx: &Transaction<'_>,
    seq: i64,
    payload: &Value,
    response: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE registry_journal SET payload_json=?1,response_json=?2 WHERE seq=?3",
        params![payload.to_string(), response, seq],
    )?;
    Ok(())
}

pub(crate) fn cached(
    tx: &Connection,
    op: &str,
    key: Option<&str>,
) -> rusqlite::Result<Option<Vec<u8>>> {
    // The op is part of the lookup: a request_key reused across DIFFERENT op
    // kinds must not serve the other op's cached reply as this op's result.
    key.and_then(|key| {
        tx.query_row(
            "SELECT response_json FROM registry_journal WHERE request_key=?1 AND op=?2",
            [key, op],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .transpose()
    })
    .transpose()
    .map(|v| v.flatten().map(String::into_bytes))
}

pub(crate) fn wire_value(value: Value) -> Result<Vec<u8>, RegistryError> {
    wire(value)
}

/// The placement writes whose carries a `Direct` caller confirms. They share
/// one precheck (`precheck_placement`) and one confirmation argument.
pub(crate) const PLACEMENT_METHODS: &[&str] = &[
    "register",
    "assign_workspace",
    "upgrade_implicit",
    "seed_import",
];

/// Read additional agent after-images from this transaction. Workspace carries
/// already have every payload on disk. A team handover keeps the primary
/// entry in memory until its response and any consent evidence are finalized.
fn carried_agents(
    tx: &Connection,
    head: i64,
    op: &str,
    seq: i64,
    payload: &Value,
) -> rusqlite::Result<Vec<AgentChangeEntry>> {
    let supervisor = crate::agent::SET_SUPERVISOR_OP;
    let handover = op == "agent.create" || op == supervisor;
    let mut agents = tx
        .prepare(
            "SELECT payload_json FROM registry_journal WHERE seq>?1
         AND (op='agent.set_namespace' OR (?2 AND op=?3 AND seq<>?4)) ORDER BY seq",
        )?
        .query_map(params![head, handover, supervisor, seq], |r| {
            r.get::<_, String>(0)
        })?
        .map(|payload| {
            let payload: Value =
                serde_json::from_str(&payload?).map_err(super::shared_entry::decode_error)?;
            serde_json::from_value(payload["entry"].clone())
                .map_err(super::shared_entry::decode_error)
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if handover && !agents.is_empty() {
        agents.push(
            serde_json::from_value(payload["entry"].clone())
                .map_err(super::shared_entry::decode_error)?,
        );
    }
    Ok(agents)
}

fn wire(value: Value) -> Result<Vec<u8>, RegistryError> {
    serde_json::to_vec(&json!({"result": value}))
        .map_err(|e| domain("encode_failed", e.to_string()))
}

impl RegistryStore {
    pub fn register(&self, req: RegisterRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").register(req)
    }

    pub fn assign_workspace(&self, req: AssignWorkspaceRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").assign_workspace(req)
    }

    pub fn set_workspace_root(
        &self,
        req: SetWorkspaceRootRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").set_workspace_root(req)
    }

    pub fn upgrade_implicit(&self, req: UpgradeImplicitRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").upgrade_implicit(req)
    }

    pub fn remove(&self, req: RemoveRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").remove(req)
    }

    pub fn seed_import(&self, req: SeedImportRequest) -> Result<Vec<u8>, RegistryError> {
        self.with_principal("entorhinal").seed_import(req)
    }
}

impl super::JournalWriter<'_> {
    pub fn create_workspace_at(
        &self,
        req: CreateWorkspaceRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.create_workspace_keyed_at(req, None, now)
    }

    /// Create a workspace, or return the saved reply if `request_key` already
    /// created one.
    pub fn create_workspace_keyed_at(
        &self,
        req: CreateWorkspaceRequest,
        request_key: Option<&str>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let workspace_id = validate_workspace_id(&req.workspace_id)?;
        let name = req.name.trim().to_owned();
        if name.is_empty() {
            return Err(domain("invalid_name", "workspace name must not be empty"));
        }
        self.mutation("create_workspace", request_key, |tx| {
            self.create_workspace_in(tx, &workspace_id, &name, request_key, now)
        })
    }

    pub(crate) fn create_workspace_in(
        &self,
        tx: &Transaction<'_>,
        id: &str,
        name: &str,
        key: Option<&str>,
        now: i64,
    ) -> Result<Action, RegistryError> {
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM workspace WHERE workspace_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(domain("workspace_exists", id));
        }
        let payload = json!({"workspace_id":id,"name":name});
        let seq = append(
            tx,
            "create_workspace",
            &payload,
            "module",
            key,
            now,
            self.principal,
        )?;
        tx.execute(
            "INSERT INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3)",
            params![id, name, now],
        )?;
        revoke_workspace_grants(tx, id, now)?;
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: json!({"workspaceId":id,"name":name}),
            payload,
        })
    }
    pub(crate) fn mutation<F>(
        &self,
        op: &str,
        key: Option<&str>,
        action: F,
    ) -> Result<Vec<u8>, RegistryError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<Action, RegistryError>,
    {
        self.mutation_with_error(op, key, action)
    }

    // Agent refusals carry structured detail while project callers keep their
    // existing error type. Both paths must share the same cache and rollback.
    pub(crate) fn mutation_with_error<F, E>(
        &self,
        op: &str,
        key: Option<&str>,
        action: F,
    ) -> Result<Vec<u8>, E>
    where
        F: FnOnce(&Transaction<'_>) -> Result<Action, E>,
        E: From<RegistryError>,
    {
        self.mutation_checked(op, key, |_| Ok(()), action)
    }

    pub(crate) fn mutation_checked<F, E>(
        &self,
        op: &str,
        key: Option<&str>,
        check_cached: impl FnOnce(&Transaction<'_>) -> Result<(), E>,
        action: F,
    ) -> Result<Vec<u8>, E>
    where
        F: FnOnce(&Transaction<'_>) -> Result<Action, E>,
        E: From<RegistryError>,
    {
        self.mutation_with_receipt(op, key, check_cached, action, true)
    }

    pub(crate) fn mutation_with_receipt<F, E>(
        &self,
        op: &str,
        key: Option<&str>,
        check_cached: impl FnOnce(&Transaction<'_>) -> Result<(), E>,
        action: F,
        with_noop: bool,
    ) -> Result<Vec<u8>, E>
    where
        F: FnOnce(&Transaction<'_>) -> Result<Action, E>,
        E: From<RegistryError>,
    {
        // Domain errors must ABORT the transaction, never commit around it:
        // with_conn_fenced commits on any Ok, so returning a domain error as
        // Ok(Err(_)) would commit whatever the action closure wrote before
        // failing (a journal row without its projection, or a row with NULL
        // response_json that then poisons request_key idempotency). The error
        // is stashed outside the closure and a rusqlite error is returned as
        // a rollback sentinel; the stash wins on the way out.
        let domain_error = std::cell::RefCell::new(None::<E>);
        let key = if self.consent.is_some() { None } else { key };
        if self.probe.is_some() {
            // The placement precheck runs the whole write, with its own
            // refusals, on a throwaway copy of the committed store and then
            // discards it: nothing reaches the live file, the journal or the
            // log. The write records what it would carry in the probe. The
            // copy holds only the tables such writes use, so its cost does not
            // grow with the store's sessions.
            let copy = self.read(|conn| {
                super::read_connection::copy_snapshot_of(
                    conn,
                    super::read_connection::WRITE_PRECHECK_TABLES,
                )
            })?;
            let tx = copy.unchecked_transaction().map_err(RegistryError::from)?;
            if let Some(commit) = &self.consent {
                super::agent::consent::admit_commit(&tx, commit)
                    .map_err(|e| E::from(RegistryError::from(e)))?;
            }
            let outcome = action(&tx);
            tx.rollback().map_err(RegistryError::from)?;
            return outcome.map(|_| Vec::new());
        }
        let out = self.with_where_changes(|tx| -> rusqlite::Result<Vec<u8>> {
            let fail = |e: E| -> rusqlite::Error {
                *domain_error.borrow_mut() = Some(e);
                rusqlite::Error::QueryReturnedNoRows
            };
            if let Some(commit) = &self.consent {
                if let Some(outcome) = super::agent::consent::admit_commit(tx, commit)
                    .map_err(|e| fail(RegistryError::from(e).into()))?
                {
                    return wire(outcome).map_err(|e| fail(e.into()));
                }
            }
            if let Some(blob) = cached(tx, op, key)? {
                check_cached(tx).map_err(fail)?;
                pending::finish(tx, None).map_err(|e| fail(e.into()))?;
                return Ok(blob);
            }
            // request_key is globally UNIQUE in the journal. A key that
            // exists under a DIFFERENT op is a caller bug: serving the
            // other op's reply would be silent corruption, and letting the
            // append hit the constraint would surface a raw database
            // error. Refuse with a typed domain error instead.
            if let Some(key) = key {
                if let Some(other) = tx
                    .query_row(
                        "SELECT op FROM registry_journal WHERE request_key=?1",
                        [key],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()?
                {
                    if other != op {
                        return Err(fail(
                            domain(
                                "request_key_reused_across_ops",
                                format!("request_key is already bound to op '{other}'"),
                            )
                            .into(),
                        ));
                    }
                }
            }
            let before = if super::log_schema::log_enabled(tx)? {
                let head: i64 = tx.query_row(
                    "SELECT COALESCE(MAX(seq),0) FROM registry_journal",
                    [],
                    |r| r.get(0),
                )?;
                Some((head, super::shared_entry::SharedState::capture(tx)?))
            } else {
                None
            };
            let placements = if super::log_schema::log_enabled(tx)? && crate::placement::active(tx)?
            {
                Some(crate::placement::placements(tx)?)
            } else {
                None
            };
            let mut action = action(tx).map_err(fail)?;
            if let Some(before) = placements {
                crate::placement::record_live(tx, &before, &mut action)
                    .map_err(|e| fail(e.into()))?;
            }
            if let Some(commit) = &self.consent {
                let evidence = if action.payload.get("entry").is_some() {
                    &mut action.payload["entry"]
                } else {
                    &mut action.payload
                };
                evidence["requesting_agent_id"] = json!(commit.request.identity.agent_id);
                evidence["authorization"] = json!(commit.authorization);
            }
            if let Some((head, before)) = before {
                let after = super::shared_entry::SharedState::capture(tx)?;
                if let Some(seq) = action.seq {
                    super::shared_entry::record_local_entry(
                        tx,
                        op,
                        seq,
                        &action.payload.to_string(),
                        &before,
                        &after,
                        carried_agents(tx, head, op, seq, &action.payload)?,
                    )?;
                }
            }
            // Placement and head creation can append rows after the operation
            // row whose response is cached. Return the latest journal sequence.
            let generation = if super::log_schema::log_enabled(tx)?
                || op == "agent.create"
                || action.value.get("folderApprovals").is_some()
                || (op == "set_workspace_root" && action.value.get("approval").is_some())
            {
                tx.query_row(
                    "SELECT COALESCE(MAX(seq),0) FROM registry_journal",
                    [],
                    |r| r.get(0),
                )?
            } else {
                action.seq.unwrap_or(tx.query_row(
                    "SELECT COALESCE(MAX(seq),0) FROM registry_journal",
                    [],
                    |r| r.get(0),
                )?)
            };
            let mut value = action.value;
            if let Value::Object(ref mut map) = value {
                if !matches!(
                    op,
                    crate::user_profile::SET_OP | crate::catalog_auto_updates::SET_OP
                ) {
                    map.insert("generation".to_string(), json!(generation));
                    // Agent replies keep core's reply keys, which have no `noop`.
                    if with_noop
                        && !op.starts_with("agent.")
                        && op != crate::folder_approval::APPROVE_PROJECTS
                    {
                        map.insert("noop".to_string(), json!(!action.changed));
                    }
                }
            }
            if let Some(commit) = &self.consent {
                super::agent::consent::complete(tx, commit, &value)
                    .map_err(|e| fail(RegistryError::from(e).into()))?;
            }
            let blob = wire(value).map_err(|error| fail(error.into()))?;
            if action.changed {
                complete_journal_row(
                    tx,
                    action.seq.unwrap(),
                    &action.payload,
                    &String::from_utf8_lossy(&blob),
                )?;
            }
            pending::finish(tx, action.seq).map_err(|e| fail(e.into()))?;
            Ok(blob)
        });
        match out {
            Ok(blob) => Ok(blob),
            Err(store_error) => Err(domain_error
                .into_inner()
                .unwrap_or_else(|| RegistryError::Store(store_error).into())),
        }
    }

    pub fn register(&self, req: RegisterRequest) -> Result<Vec<u8>, RegistryError> {
        self.register_at(req, now_unix_millis())
    }

    /// The shared write path supplies the same timestamp on every attempt.
    /// If another writer adds a log entry first, registration is rolled back,
    /// the new log entries are applied, and registration runs again. Reusing the
    /// timestamp keeps one request's recorded times unchanged across those runs.
    pub fn register_at(
        &self,
        mut req: RegisterRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        if self.consent.is_some() {
            req.request_key = None;
        }
        req.normalize()?;
        let key = req.request_key.clone();
        self.mutation("register", key.clone().as_deref(), move |tx| {
            self.register_in(tx, &req, now, None)
        })
    }

    /// Share registration's checks and journal shape with compound writes. A
    /// moved root keeps its recorded key rather than consulting changed remotes.
    pub(crate) fn register_in(
        &self,
        tx: &Transaction<'_>,
        req: &RegisterRequest,
        now: i64,
        root_keys: Option<&BTreeMap<String, Option<crate::RootKey>>>,
    ) -> Result<Action, RegistryError> {
        let key = req.request_key.clone();
        let actor = req.actor.clone().unwrap_or_else(|| "module".into());
        let mut payload =
            serde_json::to_value(req).map_err(|e| domain("encode_failed", e.to_string()))?;
        let mut owners = BTreeSet::new();
        for root in &req.roots {
            if let Some(owner) = tx
                .query_row(
                    "SELECT project_id FROM project_root WHERE canonical_root=?1",
                    [root],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                owners.insert(owner);
            }
        }
        for parent in &req.derived_root_parents {
            if let Some(owner) = tx
                .query_row(
                    "SELECT project_id FROM derived_root_parent WHERE canonical_parent=?1",
                    [parent],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                owners.insert(owner);
            }
        }
        let project_id = match req.project_id.clone() {
            Some(id) => {
                if project_id_was_removed(tx, &id)? {
                    return Err(domain("project_id_occupied", &id));
                }
                id
            }
            None => {
                if owners.len() == 1 {
                    owners.iter().next().unwrap().clone()
                } else if owners.len() > 1 {
                    return Err(domain(
                        "project_conflict",
                        format!(
                            "conflicting owners: {}",
                            owners.into_iter().collect::<Vec<_>>().join(",")
                        ),
                    ));
                } else {
                    match crate::unmanaged::promotion_id(tx, &req.roots)? {
                        Some(id) => id,
                        None => mint_registration_id(tx, &req.name, &req.roots)?,
                    }
                }
            }
        };
        let existing = tx
            .query_row(
                "SELECT name FROM project WHERE project_id=?1",
                [&project_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let no_folders = req.roots.is_empty() && req.derived_root_parents.is_empty();
        let existing_rootless =
            existing.is_some() && crate::rootless::is_rootless(tx, &project_id)?;
        if existing_rootless && !no_folders {
            return Err(crate::rootless::refusal(&project_id));
        }
        if let Some(name) = existing
            .as_ref()
            .filter(|_| req.project_id.is_none() && owners.is_empty())
        {
            let shared = super::log_schema::log_enabled(tx)?;
            // A local retry can reuse a rootless project, but must not silently
            // select or rename a different project that now occupies the ID.
            if no_folders && (shared || name != &req.name || !existing_rootless) {
                return Err(domain(
                    "project_id_occupied",
                    format!("project {name:?} ({project_id}) already has this ID; use the existing project or choose a different name"),
                ));
            }
            if shared {
                return Err(domain(
                    "project_id_occupied",
                    format!("{project_id}; use attach_root or an explicit project_id"),
                ));
            }
        }
        if req.project_id.is_some()
            && existing.is_none()
            && tx
                .query_row(
                    "SELECT project_id FROM project_alias WHERE old_id=?1",
                    [&project_id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .is_some()
        {
            return Err(domain("project_id_occupied", &project_id));
        }
        let mut chosen = BTreeMap::new();
        for root in &req.roots {
            refuse_foreign_root(tx, root, &project_id)?;
            chosen.insert(
                root.clone(),
                match root_keys.and_then(|keys| keys.get(root)) {
                    Some(key) => key.clone(),
                    None => {
                        super::root_keys::incoming(tx, &project_id, root, req.label.as_deref())?
                    }
                },
            );
            let (remotes, _) = super::ownership::root_remotes(tx, root)?;
            if let Some((repository, owner)) =
                super::binding::repository_owner(tx, &project_id, &remotes)?
            {
                return Err(domain(
                    "repository_owned",
                    format!("{repository} belongs to {owner}"),
                ));
            }
        }
        for parent in &req.derived_root_parents {
            let mut stmt = tx.prepare(
                "SELECT project_id,canonical_root FROM project_root WHERE project_id<>?1",
            )?;
            let rows = stmt.query_map([&project_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (owner, root) = row?;
                if super::path_prefix_or_equal(Path::new(parent), Path::new(&root)) {
                    return Err(domain(
                        "derived_parent_contains_foreign_root",
                        format!("parent {parent} conflicts with owner {owner}"),
                    ));
                }
            }
        }
        for root in &req.roots {
            let mut stmt = tx.prepare(
                "SELECT project_id,canonical_parent FROM derived_root_parent WHERE project_id<>?1",
            )?;
            let rows = stmt.query_map([&project_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (owner, parent) = row?;
                if super::path_prefix_or_equal(Path::new(&parent), Path::new(root)) {
                    return Err(domain(
                        "root_under_foreign_derived_parent",
                        format!("root {root} is under {parent}, owned by {owner}"),
                    ));
                }
            }
        }
        if let Some(w) = &req.workspace_id {
            if let Some(old) = tx
                .query_row(
                    "SELECT workspace_id FROM project_workspace WHERE project_id=?1",
                    [&project_id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if old != *w {
                    let project = match existing.as_ref().filter(|_| existing_rootless) {
                        Some(name) => format!("project {name:?} ({project_id})"),
                        None => format!("project {project_id}"),
                    };
                    return Err(domain(
                        "workspace_conflict",
                        format!("{project} belongs to workspace {old}"),
                    ));
                }
            }
        }
        // Placing an unplaced project carries its live heads' and hirees'
        // name claims into the workspace. A placed project either stays
        // where it is or was refused just above.
        let carries = match &req.workspace_id {
            Some(w)
                if tx
                    .query_row(
                        "SELECT 1 FROM project_workspace WHERE project_id=?1",
                        [&project_id],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()?
                    .is_none() =>
            {
                vec![super::agent::plan_carry(tx, &project_id, w)?]
            }
            _ => Vec::new(),
        };
        let mut aliases = Vec::new();
        for root in &req.roots {
            let old = implicit_project_id(root);
            if let Some(target) = tx
                .query_row(
                    "SELECT project_id FROM project_alias WHERE old_id=?1",
                    [&old],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if target != project_id {
                    aliases.push(json!({"oldId":old,"owner":target}));
                }
            }
        }
        let old_domain: Option<String> = tx
            .query_row(
                "SELECT domain FROM project WHERE project_id=?1",
                [&project_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let domain_changed = req.domain.is_some() && req.domain != old_domain;
        let domain_summary = if domain_changed {
            Some(crate::memory::domain_summary(
                &req.name,
                req.domain.as_deref(),
            )?)
        } else {
            None
        };
        let mut changed = existing.is_none() || domain_changed;
        changed |= existing.as_ref().is_some_and(|n| n != &req.name);
        changed |= req.roots.iter().any(|r| {
            tx.query_row(
                "SELECT 1 FROM project_root WHERE canonical_root=?1",
                [r],
                |x| x.get::<_, i64>(0),
            )
            .optional()
            .unwrap_or(None)
            .is_none()
        });
        changed |= req.derived_root_parents.iter().any(|r| {
            tx.query_row(
                "SELECT 1 FROM derived_root_parent WHERE canonical_parent=?1",
                [r],
                |x| x.get::<_, i64>(0),
            )
            .optional()
            .unwrap_or(None)
            .is_none()
        });
        if let Some(w) = &req.workspace_id {
            changed |= tx
                .query_row(
                    "SELECT 1 FROM project_workspace WHERE project_id=?1",
                    [&project_id],
                    |x| x.get::<_, i64>(0),
                )
                .optional()?
                .is_none();
            let _ = w;
        }
        let alias_new = req.roots.iter().any(|r| {
            tx.query_row(
                "SELECT 1 FROM project_alias WHERE old_id=?1",
                [implicit_project_id(r)],
                |x| x.get::<_, i64>(0),
            )
            .optional()
            .unwrap_or(None)
            .is_none()
        });
        changed |= alias_new;
        let mut response = json!({"projectId":project_id,"name":req.name,"roots":req.roots,"derivedRootParents":req.derived_root_parents,"warnings":aliases});
        let creates_rootless = existing.is_none() && no_folders;
        if creates_rootless || existing_rootless {
            response["rootless"] = json!(true);
        }
        if creates_rootless {
            // The marker is part of the journaled request, not the public input.
            // Older requests with no folders must replay without setting it.
            payload["rootless"] = json!(true);
        }
        crate::unmanaged::supersede(tx, &project_id, &req.roots)?;
        if !changed {
            return Ok(Action {
                changed: false,
                seq: None,
                value: response,
                payload,
            });
        }
        self.admit_carry_and_domain(tx, &carries, domain_summary)?;
        // Record the resolved ID so replay need not repeat live ID selection.
        payload["projectId"] = json!(project_id);
        let seq = append(
            tx,
            "register",
            &payload,
            &actor,
            key.as_deref(),
            now,
            self.principal,
        )?;
        if existing.is_none() {
            tx.execute("INSERT INTO project(project_id,name,implicit,seed_identity,created_at,updated_at,rootless) VALUES(?1,?2,0,NULL,?3,?3,?4)",params![&project_id,&req.name,now,creates_rootless])?;
        } else {
            tx.execute(
                "UPDATE project SET name=?1,updated_at=?2 WHERE project_id=?3",
                params![&req.name, &now, &project_id],
            )?;
        }
        if self.probe.is_none() {
            crate::project_removed::forget_removed(tx, &project_id)?;
        }
        if let Some(value) = &req.domain {
            tx.execute(
                "UPDATE project SET domain=?1 WHERE project_id=?2",
                [value, &project_id],
            )?;
        }
        let mut mappings = Vec::new();
        for root in &req.roots {
            let root_key = chosen.remove(root).flatten();
            tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)",params![root,&project_id,now])?;
            super::root_keys::assign(tx, &project_id, root, root_key, now, &mut mappings)?;
            let old = implicit_project_id(root);
            let _=tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)",params![old,&project_id,now])?;
        }
        super::root_keys::journal_assignments(tx, mappings, &actor, now, self.principal)?;
        for parent in &req.derived_root_parents {
            tx.execute("INSERT OR IGNORE INTO derived_root_parent(canonical_parent,project_id) VALUES(?1,?2)",[parent,&project_id])?;
        }
        if let Some(w) = &req.workspace_id {
            ensure_workspace(tx, w, w, now)?;
            tx.execute(
                "INSERT OR IGNORE INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)",
                [&project_id, w],
            )?;
            tx.execute("INSERT OR IGNORE INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)",[w,&project_id])?;
        }
        self.apply_carry(tx, &carries, &actor, now)?;
        response["implicitAliasCollisions"] = json!(aliases);
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: response,
            payload: json!({"request":payload,"implicitAliasCollisions":aliases}),
        })
    }

    pub fn assign_workspace(&self, req: AssignWorkspaceRequest) -> Result<Vec<u8>, RegistryError> {
        self.assign_workspace_at(req, now_unix_millis())
    }

    pub fn assign_workspace_at(
        &self,
        req: AssignWorkspaceRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.assign_workspace_at_checked(
            req,
            now,
            crate::project_unplace::AssignmentCheck::None,
            Default::default(),
        )
    }

    pub(crate) fn assign_workspace_at_checked(
        &self,
        mut req: AssignWorkspaceRequest,
        now: i64,
        check: crate::project_unplace::AssignmentCheck<'_>,
        options: crate::project_unplace::MoveOptions,
    ) -> Result<Vec<u8>, RegistryError> {
        use crate::agent::supervisors::{crossing_link_refusal, project_crossing_links};
        use crate::project_move::{MovePreview, ProjectPlacement};
        req.workspace_id = validate_workspace_id(&req.workspace_id)?;
        let key = req.request_key.clone();
        let actor = req.actor.clone().unwrap_or_else(|| "module".into());
        let mut payload =
            serde_json::to_value(&req).map_err(|e| domain("encode_failed", e.to_string()))?;
        options.record(&mut payload);
        let digest = check.phone_digest().map(str::to_owned);
        if let Some(digest) = &digest {
            payload["phone_creation_digest"] = json!(digest);
        }
        let proof = digest.and_then(|digest| key.clone().map(|key| (key, digest)));
        let cached_payload = payload.clone();
        let cached_key = key.clone();
        // A PROJECT CAN BE MOVED BETWEEN WORKSPACES.
        //
        // This used to refuse a second assignment with `workspace_conflict`,
        // which left a user who filed a project in the wrong workspace with no
        // way to correct it.
        //
        // Whatever this does must be mirrored in the `"assign_workspace"` arm of
        // `replay()`: the tables are a projection of the journal, so a move that
        // the live path applies and replay does not would silently REVERT the
        // next time anything calls `rebuild()`. Nothing fails in that case --
        // the move simply disappears -- so the replay test is the one that
        // matters.
        self.mutation_checked(
            "assign_workspace",
            key.clone().as_deref(),
            |tx| {
                if let Some((key, digest)) = proof {
                    crate::record_creation::check_phone_digest(tx, &key, &digest)?;
                } else if let Some(key) = cached_key.as_deref() {
                    crate::project_unplace::check_move_key(tx, key, &cached_payload)?;
                }
                Ok(())
            },
            move |tx| {
                let placement = check.verify(ProjectPlacement::read(tx, &req.project_id))?;
                let current = placement.workspace.as_deref();
                let moving = current != Some(&req.workspace_id);
                let mut links = if moving {
                    project_crossing_links(tx, &req.project_id, &req.workspace_id)?
                } else {
                    Vec::new()
                };
                let mut carry = None;
                if let Some(digest) = &options.plan_digest {
                    carry = check.verify(moving.then(|| super::agent::plan_carry(tx, &req.project_id, &req.workspace_id)).transpose().map_err(Into::into))?;
                    let preview = check.verify(MovePreview::read(tx, &req.project_id, &placement, &req.workspace_id, carry.as_ref(), links))?;
                    preview.check_digest(digest)?;
                    links = preview.links;
                }
                let ending = if options.ends_links() { links.as_slice() } else { &[] };
                check.review(tx, &req.project_id, &placement, Some((&req.workspace_id, req.workspace_name.as_deref())), ending)?;
                // Re-assigning to the same workspace stays a no-op and appends
                // NOTHING to the journal. Recording it would grow the journal on
                // repeated calls and make every rebuild replay work that changes
                // no state.
                if !moving {
                    check.verify(self.admit_carry(tx, &[]).map_err(Into::into))?;
                    return Ok(Action {
                        changed: false,
                        seq: None,
                        value: json!({"projectId":req.project_id,"workspaceId":req.workspace_id}),
                        payload,
                    });
                }
                // Placing or moving the project carries its live heads' and
                // hirees' name claims into the target workspace. Every name is
                // checked, and the confirmation too, before anything is written.
                let carries = check.verify((|| {
                    if !links.is_empty() && !options.ends_links() {
                        return Err(crossing_link_refusal(&links));
                    }
                    if !ending.is_empty() && self.principal == "direct" && !check.is_reviewed() {
                        return Err(crate::project_unplace::stale(None));
                    }
                    let mut carry = match carry {
                        Some(carry) => carry,
                        None => super::agent::plan_carry(tx, &req.project_id, &req.workspace_id)?,
                    };
                    carry.end_links(tx, ending)?;
                    let carries = vec![carry];
                    self.admit_assignment_carry(
                        tx,
                        &carries,
                        req.workspace_name.as_deref().unwrap_or(&req.workspace_id),
                    )?;
                    Ok(carries)
                })())?;
                let seq = append(
                    tx,
                    "assign_workspace",
                    &payload,
                    &actor,
                    key.as_deref(),
                    now,
                    self.principal,
                )?;
                ensure_workspace(
                    tx,
                    &req.workspace_id,
                    req.workspace_name.as_deref().unwrap_or(&req.workspace_id),
                    now,
                )?;
                // The old membership row is REMOVED, not merely superseded.
                // workspace_member carries UNIQUE(ref_kind, device_fingerprint,
                // project_id), so for a local ref exactly one row per project can
                // exist -- leaving the old one would make the insert below fail
                // outright rather than merely leaving the project listed under
                // its former workspace.
                if let Some(old) = current {
                    tx.execute(
                        "DELETE FROM workspace_member WHERE workspace_id=?1 AND ref_kind='local' AND device_fingerprint='' AND project_id=?2",
                        [old, req.project_id.as_str()],
                    )?;
                }
                tx.execute(
                    "INSERT INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)
                     ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id",
                    [&req.project_id, &req.workspace_id],
                )?;
                tx.execute("INSERT INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)",[&req.workspace_id,&req.project_id])?;
                self.apply_carry(tx, &carries, &actor, now)?;
                let mut value = json!({"projectId":req.project_id,"workspaceId":req.workspace_id});
                if !ending.is_empty() {
                    value["endedLinks"] = json!(ending.iter().map(|link| json!({
                        "agent_id": link.agent_id, "supervisor_agent_id": link.supervisor_agent_id,
                    })).collect::<Vec<_>>());
                }
                Ok(Action {
                    changed: true,
                    seq: Some(seq),
                    value,
                    payload,
                })
            },
        )
    }

    pub fn set_workspace_root(
        &self,
        req: SetWorkspaceRootRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        self.set_workspace_root_at(req, now_unix_millis())
    }

    /// Use the caller's operation timestamp, like the other project writes, so
    /// the module's injected clock also governs machine-local workspace roots.
    pub fn set_workspace_root_at(
        &self,
        mut req: SetWorkspaceRootRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        req.workspace_id = validate_workspace_id(&req.workspace_id)?;
        // Validated before the transaction: the path checks read the
        // filesystem, and the journal must record exactly the value the
        // projection holds so `rebuild` reproduces it without re-reading disk.
        if let Some(root) = req.root.as_deref() {
            crate::workspace_approval::validate_root(root)?;
        }
        self.mutation("set_workspace_root", req.request_key.as_deref(), |tx| {
            let current = tx
                .query_row(
                    "SELECT r.root FROM workspace w
                     LEFT JOIN workspace_root r ON r.workspace_id=w.workspace_id
                     WHERE w.workspace_id=?1",
                    [&req.workspace_id],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()?;
            let Some(current) = current else {
                return Err(domain("not_found", &req.workspace_id));
            };
            self.set_workspace_root_in(tx, &req, current, now)
        })
    }

    pub(crate) fn set_workspace_root_in(
        &self,
        tx: &Transaction<'_>,
        req: &SetWorkspaceRootRequest,
        current: Option<String>,
        now: i64,
    ) -> Result<Action, RegistryError> {
        // This helper only records the path change. WorkspaceRootWrite handles
        // approval separately, including when setting the same path again.
        if current == req.root {
            return Ok(Action {
                changed: false,
                seq: None,
                value: json!({"workspaceId": req.workspace_id, "root": req.root}),
                payload: serde_json::to_value(req)
                    .map_err(|e| domain("encode_failed", e.to_string()))?,
            });
        }
        let (seq, payload) = self.write_workspace_root(tx, req, now)?;
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: json!({"workspaceId": req.workspace_id, "root": req.root}),
            payload,
        })
    }

    /// Journal only the root change, using the same payload with or without approval.
    pub(crate) fn write_workspace_root(
        &self,
        tx: &Transaction<'_>,
        req: &SetWorkspaceRootRequest,
        now: i64,
    ) -> Result<(i64, Value), RegistryError> {
        let payload =
            serde_json::to_value(req).map_err(|e| domain("encode_failed", e.to_string()))?;
        let seq = append(
            tx,
            "set_workspace_root",
            &payload,
            req.actor.as_deref().unwrap_or("module"),
            req.request_key.as_deref(),
            now,
            self.principal,
        )?;
        set_workspace_root_projection(
            tx,
            &req.workspace_id,
            req.root.as_deref(),
            now,
            super::log_schema::log_enabled(tx)?,
        )?;
        Ok((seq, payload))
    }

    pub fn upgrade_implicit(&self, req: UpgradeImplicitRequest) -> Result<Vec<u8>, RegistryError> {
        self.upgrade_implicit_at(req, now_unix_millis())
    }

    pub fn upgrade_implicit_at(
        &self,
        mut req: UpgradeImplicitRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        if let Some(id) = &req.project_id {
            validate_explicit_project_id(id)?;
        }
        req.workspace_id = req
            .workspace_id
            .as_deref()
            .map(validate_workspace_id)
            .transpose()?;
        validate_project_id_prefix(&req.implicit_id)?;
        if let Some(r) = req.root.take() {
            req.roots.push(r)
        }
        req.roots = req
            .roots
            .iter()
            .map(|r| canonical(r))
            .collect::<Result<_, _>>()?;
        let key = req.request_key.clone();
        let actor = req.actor.clone().unwrap_or_else(|| "module".into());
        let mut payload =
            serde_json::to_value(&req).map_err(|e| domain("encode_failed", e.to_string()))?;
        self.mutation("upgrade_implicit", key.clone().as_deref(), move |tx| {
            let alias_target = tx.query_row("SELECT project_id FROM project_alias WHERE old_id=?1", [&req.implicit_id], |r| r.get::<_, String>(0)).optional()?;
            let id = match (req.project_id.as_deref(), alias_target.as_deref()) {
                (Some(id), _) => id.to_owned(),
                // A local retry follows its alias even if the first upgrade needed a salt.
                (None, Some(target)) if owns_any_local_root(tx, target, &req.roots)? => target.to_owned(),
                (None, _) => mint_new_local_project_id(tx, "upgrade1", &req.name, &req.roots)?,
            };
            payload["projectId"] = json!(id);
            crate::rootless::require_folders(tx, &id)?;
            if let Some(target) = alias_target {
                if target != id { return Err(domain("alias_conflict", target)); }
            }
            for root in &req.roots {
                refuse_foreign_root(tx, root, &id)?;
            }
            let existing = tx.query_row("SELECT name FROM project WHERE project_id=?1", [&id], |r| r.get::<_, String>(0)).optional()?;
            if req.project_id.is_none() && existing.is_some() && super::log_schema::log_enabled(tx)?
                && !owns_any_local_root(tx, &id, &req.roots)?
            {
                return Err(domain("project_id_occupied", format!("{id}; use attach_root or an explicit project_id")));
            }
            let mut changed = existing.is_none() || existing.as_ref().is_some_and(|n| n != &req.name);
            for r in &req.roots {
                changed |= tx.query_row("SELECT 1 FROM project_root WHERE canonical_root=?1", [r], |r| r.get::<_, i64>(0)).optional()?.is_none();
            }
            changed |= tx.query_row("SELECT project_id FROM project_alias WHERE old_id=?1", [&req.implicit_id], |r| r.get::<_, String>(0)).optional()?.is_none();
            crate::unmanaged::supersede(tx, &id, &req.roots)?;
            if !changed {
                return Ok(Action { changed: false, seq: None, value: json!({"projectId":id,"oldId":req.implicit_id}), payload });
            }
            // Placing an unplaced project carries its live heads' and hirees'
            // name claims into the workspace. A placed project keeps its
            // workspace (the placement insert below is a no-op for it).
            let carries = match &req.workspace_id {
                Some(w) if tx.query_row("SELECT 1 FROM project_workspace WHERE project_id=?1", [&id], |r| r.get::<_, i64>(0)).optional()?.is_none() => {
                    vec![super::agent::plan_carry(tx, &id, w)?]
                }
                _ => Vec::new(),
            };
            self.admit_carry(tx, &carries)?;
            let mut chosen = Vec::new();
            for root in &req.roots {
                chosen.push(super::root_keys::incoming(tx, &id, root, None)?);
            }
            let seq = append(tx, "upgrade_implicit", &payload, &actor, key.as_deref(), now, self.principal)?;
            if existing.is_none() {
                tx.execute("INSERT INTO project(project_id,name,implicit,seed_identity,created_at,updated_at) VALUES(?1,?2,0,NULL,?3,?3)", params![&id,&req.name,now])?;
            } else {
                tx.execute("UPDATE project SET name=?1,updated_at=?2 WHERE project_id=?3", params![&req.name,now,&id])?;
            }
            if self.probe.is_none() {
                crate::project_removed::forget_removed(tx, &id)?;
            }
            let mut mappings = Vec::new();
            for (r, root_key) in req.roots.iter().zip(chosen) {
                tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)", params![r,&id,now])?;
                super::root_keys::assign(tx, &id, r, root_key, now, &mut mappings)?;
                tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)", params![implicit_project_id(r),&id,now])?;
            }
            super::root_keys::journal_assignments(tx, mappings, &actor, now, self.principal)?;
            tx.execute("INSERT OR REPLACE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)", params![&req.implicit_id,&id,now])?;
            if let Some(w) = &req.workspace_id {
                ensure_workspace(tx, w, w, now)?;
                tx.execute("INSERT OR IGNORE INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)", [&id,w])?;
                tx.execute("INSERT OR IGNORE INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)", [w,&id])?;
            }
            self.apply_carry(tx, &carries, &actor, now)?;
            Ok(Action { changed: true, seq: Some(seq), value: json!({"projectId":id,"oldId":req.implicit_id}), payload })
        })
    }

    pub fn remove(&self, req: RemoveRequest) -> Result<Vec<u8>, RegistryError> {
        self.remove_at(req, now_unix_millis())
    }

    pub fn remove_at(&self, req: RemoveRequest, now: i64) -> Result<Vec<u8>, RegistryError> {
        let key = req.request_key.clone();
        self.mutation("remove", key.as_deref(), |tx| self.remove_in(tx, &req, now))
    }

    pub(crate) fn remove_in(
        &self,
        tx: &Transaction<'_>,
        req: &RemoveRequest,
        now: i64,
    ) -> Result<Action, RegistryError> {
        let key = req.request_key.as_deref();
        let actor = req.actor.as_deref().unwrap_or("module");
        let payload =
            serde_json::to_value(req).map_err(|e| domain("encode_failed", e.to_string()))?;
        if let Some(w) = &req.workspace_id {
            if tx
                .query_row("SELECT 1 FROM workspace WHERE workspace_id=?1", [w], |r| {
                    r.get::<_, i64>(0)
                })
                .optional()?
                .is_none()
            {
                return Err(domain("not_found", w));
            }
            super::agent::ensure_workspace_unbound(tx, w)?;
            let seq = append(tx, "remove", &payload, actor, key, now, self.principal)?;
            tx.execute("DELETE FROM project_workspace WHERE workspace_id=?1", [w])?;
            tx.execute("DELETE FROM workspace_member WHERE workspace_id=?1", [w])?;
            tx.execute("DELETE FROM workspace WHERE workspace_id=?1", [w])?;
            revoke_workspace_grants(tx, w, now)?;
            return Ok(Action {
                changed: true,
                seq: Some(seq),
                value: json!({"workspaceId":w}),
                payload,
            });
        }
        let id = req
            .project_id
            .clone()
            .ok_or_else(|| domain("invalid_params", "projectId is required"))?;
        if tx
            .query_row("SELECT 1 FROM project WHERE project_id=?1", [&id], |r| {
                r.get::<_, i64>(0)
            })
            .optional()?
            .is_none()
        {
            return Err(domain("not_found", id));
        }
        if let Some(s) = &req.successor_project_id {
            validate_remove_successor(tx, &id, s)?;
        }
        // Removing the source also merges its aliases when a successor is
        // supplied. Refusing every bound source prevents two live heads from
        // resolving to the successor and keeps existing agents on valid ids.
        super::agent::ensure_project_unbound(tx, &id)?;
        let dropped = tx
            .query_row(
                "SELECT workspace_id FROM project_workspace WHERE project_id=?1",
                [&id],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let seq = append(tx, "remove", &payload, actor, key, now, self.principal)?;
        super::binding::retire_project_bindings(tx, &id, seq)?;
        if let Some(s) = &req.successor_project_id {
            move_root_keys(tx, &id, Some(s))?;
            tx.execute(
                "UPDATE project_root SET project_id=?1 WHERE project_id=?2",
                [s, &id],
            )?;
            tx.execute(
                "UPDATE derived_root_parent SET project_id=?1 WHERE project_id=?2",
                [s, &id],
            )?;
            tx.execute(
                "UPDATE project_alias SET project_id=?1 WHERE project_id=?2",
                [s, &id],
            )?;
            tx.execute("DELETE FROM project_alias WHERE old_id=?1", [&id])?;
            tx.execute("INSERT OR REPLACE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)", params![&id,s,now])?;
        } else {
            move_root_keys(tx, &id, None)?;
            tx.execute("DELETE FROM project_root WHERE project_id=?1", [&id])?;
            tx.execute("DELETE FROM derived_root_parent WHERE project_id=?1", [&id])?;
            tx.execute(
                "DELETE FROM project_alias WHERE project_id=?1 OR old_id=?1",
                [&id],
            )?;
        }
        tx.execute("DELETE FROM project_workspace WHERE project_id=?1", [&id])?;
        tx.execute(
            "DELETE FROM workspace_member WHERE ref_kind='local' AND project_id=?1",
            [&id],
        )?;
        crate::project_removed::record_removed(tx, &id, now)?;
        tx.execute("DELETE FROM project WHERE project_id=?1", [&id])?;
        Ok(Action {
            changed: true,
            seq: Some(seq),
            value: json!({"projectId":id,"successorProjectId":req.successor_project_id,"droppedWorkspaceId":dropped}),
            payload,
        })
    }
}

/// Ends this computer's standing grants for a workspace that is being removed or
/// created. Workspace ids are chosen names, so a later workspace can reuse the
/// id, and a grant left live would then cover it without anyone approving that.
/// Revoking on creation too covers grants left behind by a build that removed
/// workspaces without revoking them.
///
/// Call this only when the removal or creation first happens here, never when
/// the journal is replayed. Grants are not rebuilt from the journal, so replaying
/// an old change would revoke a grant approved later for the same id.
pub(crate) fn revoke_workspace_grants(
    conn: &Connection,
    workspace_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE consent_grant SET revoked_at_ms=?2 WHERE scope_id=?1 AND class='register_project' AND revoked_at_ms IS NULL",
        params![workspace_id, now],
    )?;
    Ok(())
}

/// Creates the workspace a local write names, unless it already exists. Only a
/// workspace created here loses grants saved earlier under its id. Replay must
/// insert its rows without this function.
fn ensure_workspace(
    tx: &Transaction<'_>,
    workspace_id: &str,
    name: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let created = tx.execute(
        "INSERT OR IGNORE INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3)",
        params![workspace_id, name, now],
    )? == 1;
    if created {
        revoke_workspace_grants(tx, workspace_id, now)?;
    }
    Ok(())
}

pub(crate) fn validate_remove_successor(
    conn: &Connection,
    source: &str,
    into: &str,
) -> Result<(), RegistryError> {
    if source == into
        || !conn
            .prepare("SELECT 1 FROM project WHERE project_id=?1")?
            .exists([into])?
    {
        return Err(domain("not_found", into));
    }
    validate_project_id_prefix(source)?;
    validate_project_id_prefix(into)?;
    if !crate::rootless::is_rootless(conn, source)? {
        crate::rootless::require_folders(conn, into)?;
    }
    Ok(())
}

fn move_root_keys(tx: &Transaction<'_>, id: &str, successor: Option<&str>) -> rusqlite::Result<()> {
    if let Some(successor) = successor {
        // A label can already be present on the successor. Keep that existing
        // row instead of colliding with its composite primary key.
        tx.execute("DELETE FROM project_root_key WHERE project_id=?1 AND EXISTS(SELECT 1 FROM project_root_key k WHERE k.project_id=?2 AND k.kind=project_root_key.kind AND k.root_key=project_root_key.root_key)", [id, successor])?;
        tx.execute(
            "UPDATE project_root_key SET project_id=?1 WHERE project_id=?2",
            [successor, id],
        )?;
    } else {
        tx.execute("DELETE FROM project_root_key WHERE project_id=?1", [id])?;
    }
    Ok(())
}

pub(crate) fn mint(domain: &str, name: &str, roots: &[String]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(domain.as_bytes());
    h.update(b":");
    h.update(name.as_bytes());
    for r in roots {
        h.update(b"\0");
        h.update(r.as_bytes());
    }
    format!("pj-{}", &h.finalize().to_hex()[..16])
}

pub(crate) fn project_id_was_removed(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    // The origin records the remove request; other replicas record the
    // shared projection's project deletion instead.
    conn.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM registry_journal WHERE op='remove'
             AND COALESCE(json_extract(payload_json,'$.workspaceId'),json_extract(payload_json,'$.request.workspaceId')) IS NULL
             AND COALESCE(json_extract(payload_json,'$.projectId'),json_extract(payload_json,'$.request.projectId'))=?1
           UNION ALL
           SELECT 1 FROM registry_journal j
             JOIN json_each(CAST(j.entry AS TEXT),'$.tables.project.delete') deleted
             WHERE j.op='project.shared' AND json_extract(deleted.value,'$.project_id')=?1
         )",
        [id],
        |r| r.get(0),
    )
}

fn mint_registration_id(
    conn: &Connection,
    name: &str,
    roots: &[String],
) -> rusqlite::Result<String> {
    mint_new_local_project_id(conn, "register1", name, roots)
}

fn owns_any_local_root(conn: &Connection, id: &str, roots: &[String]) -> rusqlite::Result<bool> {
    for root in roots {
        if conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_root WHERE canonical_root=?1 AND project_id=?2
                           UNION ALL SELECT 1 FROM derived_root_parent WHERE canonical_parent=?1 AND project_id=?2)",
            params![root, id],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn mint_new_local_project_id(
    conn: &Connection,
    domain: &str,
    name: &str,
    roots: &[String],
) -> rusqlite::Result<String> {
    let id = mint(domain, name, roots);
    let (locally_rooted, live) = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project_root WHERE project_id=?1),
                EXISTS(SELECT 1 FROM project WHERE project_id=?1
                       UNION ALL SELECT 1 FROM project_alias WHERE old_id=?1)",
        [&id],
        |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
    )?;
    // Let the caller handle rootless registrations or a live ID with no local folders,
    // as it does for rootless collisions and remote projects.
    let salt_live = !roots.is_empty() && locally_rooted;
    if !salt_live
        && !crate::unmanaged::contains_id(conn, &id)?
        && (live || !project_id_was_removed(conn, &id)?)
    {
        return Ok(id);
    }
    let mut salt = 1u64;
    loop {
        let candidate = mint(&format!("{domain}/{salt}"), name, roots);
        let occupied = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1
                           UNION ALL SELECT 1 FROM project_alias WHERE old_id=?1)",
            [&candidate],
            |r| r.get::<_, bool>(0),
        )?;
        if !occupied
            && !crate::unmanaged::contains_id(conn, &candidate)?
            && !project_id_was_removed(conn, &candidate)?
        {
            return Ok(candidate);
        }
        salt += 1;
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct SeedReportEntry {
    kind: String,
    mc_identity: Option<String>,
    canonical_root: Option<String>,
    project_id: Option<String>,
    owner_project_id: Option<String>,
    new_project_id: Option<String>,
    roots: Option<Vec<String>>,
    reason: Option<String>,
}

impl super::JournalWriter<'_> {
    pub fn seed_import(&self, req: SeedImportRequest) -> Result<Vec<u8>, RegistryError> {
        self.seed_import_at(req, now_unix_millis())
    }

    pub fn seed_import_at(
        &self,
        req: SeedImportRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let home = std::env::var("HOME").ok();
        let userprofile = std::env::var("USERPROFILE").ok();
        let xdg_config = std::env::var("XDG_CONFIG_HOME").ok();
        let xdg_data = std::env::var("XDG_DATA_HOME").ok();
        self.seed_import_at_against(
            req,
            now,
            SeedHomes {
                home: home.as_deref(),
                userprofile: userprofile.as_deref(),
                xdg_config: xdg_config.as_deref(),
                xdg_data: xdg_data.as_deref(),
            },
        )
    }

    pub fn seed_import_at_against(
        &self,
        mut req: SeedImportRequest,
        now: i64,
        homes: SeedHomes<'_>,
    ) -> Result<Vec<u8>, RegistryError> {
        if req.source != "mc" {
            return Err(domain("invalid_source", &req.source));
        }
        for workspace in &mut req.payload.workspaces {
            workspace.workspace_id = validate_workspace_id(&workspace.workspace_id)?;
        }
        for member in &mut req.payload.members {
            member.workspace_id = validate_workspace_id(&member.workspace_id)?;
        }
        // Validate every consulted home before planning any journal or projection write.
        let homes = if req.exclude_home_scoped {
            reduce_homes(homes)?
        } else {
            Vec::new()
        };
        // Seeds import HISTORICAL topology: roots that no longer exist on disk
        // are skipped with per-root provenance (spec §10 rule 1), unlike live
        // mutations where existence-at-registration rejects. The journal payload
        // records survivors only, so rebuild never depends on disk state.
        let mut missing: Vec<SeedPair> = Vec::new();
        let mut canonicalization_failed: Vec<SeedPair> = Vec::new();
        let mut home_scoped: Vec<SeedPair> = Vec::new();
        let mut surviving = Vec::with_capacity(req.payload.pairs.len());
        for mut pair in std::mem::take(&mut req.payload.pairs) {
            if !Path::new(&pair.canonical_root).is_absolute() {
                canonicalization_failed.push(pair);
                continue;
            }
            if req.exclude_home_scoped {
                match is_home_scoped(&pair.canonical_root, &homes) {
                    Ok(true) => {
                        home_scoped.push(pair);
                        continue;
                    }
                    Ok(false) => {}
                    Err(_) => {
                        canonicalization_failed.push(pair);
                        continue;
                    }
                }
            }
            // Seeds are historically OBSERVED path strings, not caller input:
            // the module canonicalizes them itself (case drift on APFS, symlink
            // components). I6's strict canonical-input equality applies to live
            // mutations only.
            match ProjectRootId::from_path(&pair.canonical_root) {
                Ok(id) => match super::unicode_path(&id.into_path_buf()) {
                    Ok(root) => {
                        pair.canonical_root = root;
                        surviving.push(pair);
                    }
                    Err(_) => canonicalization_failed.push(pair),
                },
                Err(IdentityError::NonExistentPath { .. }) => {
                    missing.push(pair);
                }
                Err(_) => canonicalization_failed.push(pair),
            }
        }
        req.payload.pairs = surviving;
        canonicalization_failed.sort_by(|a, b| {
            a.mc_identity
                .cmp(&b.mc_identity)
                .then(a.canonical_root.cmp(&b.canonical_root))
        });
        missing.sort_by(|a, b| {
            a.mc_identity
                .cmp(&b.mc_identity)
                .then(a.canonical_root.cmp(&b.canonical_root))
        });
        home_scoped.sort_by(|a, b| {
            a.mc_identity
                .cmp(&b.mc_identity)
                .then(a.canonical_root.cmp(&b.canonical_root))
        });
        req.payload.pairs.sort_by(|a, b| {
            a.mc_identity
                .cmp(&b.mc_identity)
                .then(a.canonical_root.cmp(&b.canonical_root))
        });
        let mut dedup = Vec::new();
        let mut seen = BTreeSet::new();
        for pair in req.payload.pairs {
            if seen.insert((
                pair.canonical_root.clone(),
                pair.mc_identity.clone(),
                pair.identity_class.clone(),
            )) {
                dedup.push(pair);
            }
        }
        req.payload.pairs = dedup;
        let key = req.request_key.clone();
        let actor = req.actor.clone().unwrap_or_else(|| "seed_import".into());
        let payload =
            serde_json::to_value(&req).map_err(|e| domain("encode_failed", e.to_string()))?;
        self.mutation("seed_import",key.clone().as_deref(),move|tx|{
            let mut report=Vec::new(); let mut groups:BTreeMap<String,Vec<SeedPair>>=BTreeMap::new();
            let mut mappings = Vec::new();
            for p in &missing {report.push(SeedReportEntry{kind:"skipped".into(),mc_identity:Some(p.mc_identity.clone()),canonical_root:Some(p.canonical_root.clone()),project_id:None,owner_project_id:None,new_project_id:None,roots:None,reason:Some("missing".into())});}
            for p in &canonicalization_failed {report.push(SeedReportEntry{kind:"skipped".into(),mc_identity:Some(p.mc_identity.clone()),canonical_root:Some(p.canonical_root.clone()),project_id:None,owner_project_id:None,new_project_id:None,roots:None,reason:Some("canonicalization_failed".into())});}
            for p in &home_scoped {report.push(SeedReportEntry{kind:"skipped".into(),mc_identity:Some(p.mc_identity.clone()),canonical_root:Some(p.canonical_root.clone()),project_id:None,owner_project_id:None,new_project_id:None,roots:None,reason:Some("home_scoped".into())});}
            let mut by_root:BTreeMap<String,Vec<SeedPair>>=BTreeMap::new(); for p in &req.payload.pairs {by_root.entry(p.canonical_root.clone()).or_default().push(p.clone());}
            for (root, rows) in &by_root { let has_git=rows.iter().any(|p|p.identity_class.as_deref()==Some("git")||p.mc_identity.starts_with("git:")); let mut identities=BTreeSet::new(); for p in rows {if has_git&&p.identity_class.as_deref()==Some("dir"){report.push(SeedReportEntry{kind:"identity_class_precedence".into(),mc_identity:Some(p.mc_identity.clone()),canonical_root:Some(root.clone()),project_id:None,owner_project_id:None,new_project_id:None,roots:None,reason:Some("git identity wins".into())});}else{identities.insert(p.mc_identity.clone());}} if identities.len()>1 {for id in identities {report.push(SeedReportEntry{kind:"conflicted".into(),mc_identity:Some(id),canonical_root:Some(root.clone()),project_id:None,owner_project_id:None,new_project_id:None,roots:None,reason:Some("one root observed under multiple identities".into())});}} else if let Some(id)=identities.into_iter().next(){groups.entry(id).or_default().extend(rows.iter().filter(|p|!has_git||p.identity_class.as_deref()!=Some("dir")).cloned());}}
            let mut changed=false;
            let mut carries = Vec::new();
            for workspace in &req.payload.workspaces {
                let old=tx.query_row("SELECT name FROM workspace WHERE workspace_id=?1",[&workspace.workspace_id],|r|r.get::<_,String>(0)).optional()?;
                if old.as_deref()!=Some(&workspace.name) {
                    if old.is_some() { tx.execute("UPDATE workspace SET name=?1,updated_at=?2 WHERE workspace_id=?3",params![workspace.name,now,workspace.workspace_id])?; }
                    else { ensure_workspace(tx, &workspace.workspace_id, &workspace.name, now)?; }
                    changed=true;
                }
            }
            for (identity, rows) in groups { let minted=seed_id(&identity); let occupied_alias=tx.query_row("SELECT project_id FROM project_alias WHERE old_id=?1",[&minted],|r|r.get::<_,String>(0)).optional()?; let live=tx.query_row("SELECT seed_identity FROM project WHERE project_id=?1",[&minted],|r|r.get::<_,Option<String>>(0)).optional()?; let target=if let Some(ref seed)=live {if seed.as_deref()==Some(&identity){report.push(SeedReportEntry{kind:"rejoined".into(),mc_identity:Some(identity.clone()),canonical_root:None,project_id:Some(minted.clone()),owner_project_id:None,new_project_id:None,roots:None,reason:None});Some(minted.clone())}else{report.push(SeedReportEntry{kind:"conflicted".into(),mc_identity:Some(identity.clone()),canonical_root:None,project_id:Some(minted.clone()),owner_project_id:None,new_project_id:None,roots:None,reason:Some("minted id occupied by another project".into())});None}} else if occupied_alias.is_some(){report.push(SeedReportEntry{kind:"alias_occupied".into(),mc_identity:Some(identity.clone()),canonical_root:None,project_id:None,owner_project_id:occupied_alias,new_project_id:None,roots:None,reason:Some("minted id is an alias key".into())});None} else {Some(minted.clone())};
                let mut available=Vec::new(); let mut owners=BTreeMap::new(); for p in &rows {if let Some(owner)=tx.query_row("SELECT project_id FROM project_root WHERE canonical_root=?1",[&p.canonical_root],|r|r.get::<_,String>(0)).optional()? {owners.insert(p.canonical_root.clone(),owner.clone());report.push(SeedReportEntry{kind:"skipped".into(),mc_identity:Some(identity.clone()),canonical_root:Some(p.canonical_root.clone()),project_id:None,owner_project_id:Some(owner),new_project_id:target.clone(),roots:None,reason:Some("root already registered".into())});}else if target.is_some(){available.push(p.clone());}}
                if owners.values().collect::<BTreeSet<_>>().len()>1 || (target.is_some() && !owners.is_empty() && !available.is_empty()) {report.push(SeedReportEntry{kind:"identity_split".into(),mc_identity:Some(identity.clone()),canonical_root:None,project_id:None,owner_project_id:None,new_project_id:target.clone(),roots:Some(available.iter().map(|p|p.canonical_root.clone()).collect()),reason:None});}
                let Some(project) = target else { continue };
                if !available.is_empty() || live.is_none() {
                    let claims = req.payload.members.iter().filter(|m| m.mc_identity == identity).map(|m| m.workspace_id.clone()).collect::<BTreeSet<_>>();
                    if claims.len() == 1 && tx.query_row("SELECT 1 FROM project_workspace WHERE project_id=?1", [&project], |r| r.get::<_, i64>(0)).optional()?.is_none() {
                        // Placing an unplaced project carries its live heads'
                        // and hirees' name claims; checked after the loop.
                        carries.push(super::agent::plan_carry(tx, &project, claims.iter().next().unwrap())?);
                    }
                    let name = req.payload.names.get(&identity).cloned().or_else(|| rows.first().and_then(|p| p.name.clone())).unwrap_or_else(|| Path::new(&rows[0].canonical_root).file_name().map(|x| x.to_string_lossy().into_owned()).unwrap_or_else(|| identity.clone()));
                    if live.is_none() {
                        tx.execute("INSERT INTO project(project_id,name,implicit,seed_identity,created_at,updated_at) VALUES(?1,?2,0,?3,?4,?4)", params![project,name,identity,now])?;
                        if self.probe.is_none() {
                            crate::project_removed::forget_removed(tx, &project)?;
                        }
                        changed = true;
                    }
                    for p in &available {
                        let root_key = super::root_keys::incoming(tx, &project, &p.canonical_root, None)?;
                        tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)", params![p.canonical_root,project,now])?;
                        super::root_keys::assign(tx, &project, &p.canonical_root, root_key, now, &mut mappings)?;
                        tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)", params![implicit_project_id(&p.canonical_root),project,now])?;
                        changed = true;
                    }
                    if claims.len() == 1 {
                        let w = claims.iter().next().unwrap();
                        tx.execute("INSERT OR IGNORE INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)", params![project,w])?;
                        tx.execute("INSERT OR IGNORE INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)", params![w,project])?;
                        changed = true;
                    } else if claims.len() > 1 {
                        report.push(SeedReportEntry { kind: "multi_workspace".into(), mc_identity: Some(identity.clone()), canonical_root: None, project_id: Some(project.clone()), owner_project_id: None, new_project_id: None, roots: None, reason: Some("detached because export claimed multiple workspaces".into()) });
                    }
                }
            }
            let value=json!({"report":report}); if !changed {return Ok(Action{changed:false,seq:None,value,payload});}
            // Every carried name is checked against the state before this
            // call's own carries, and against each other, before the first
            // journal row; the transaction discards the placements on refusal.
            self.admit_carry(tx, &carries)?;
            let seq=append(tx,"seed_import",&payload,&actor,key.as_deref(),now,self.principal)?;
            super::root_keys::journal_assignments(tx, mappings, &actor, now, self.principal)?;
            self.apply_carry(tx, &carries, &actor, now)?;
            Ok(Action{changed:true,seq:Some(seq),value,payload})
        })
    }
}

impl RegistryStore {
    /// The precheck of a placement write from a `Direct` caller, run before
    /// any operator prompt, in this order: the reply already committed for
    /// this request key; the write's own refusals (`not_found`,
    /// `name_conflict` and the rest); `NoPrompt` when the write needs no
    /// approval; otherwise `Placement` with the plan the write
    /// re-checks under the writer lock. The write runs on a throwaway copy of
    /// the committed store, so nothing is written.
    pub(crate) fn precheck_placement(
        &self,
        op: &str,
        params: Value,
        now: i64,
    ) -> Result<AgentPrecheck, AgentMutationError> {
        fn decode<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, AgentMutationError> {
            serde_json::from_value(params)
                .map_err(|error| AgentMutationError::new("invalid_params", error.to_string()))
        }
        let summary = std::cell::RefCell::new(None);
        let writer = super::JournalWriter {
            store: self,
            principal: "direct",
            confirmation: PlacementConfirmation::NotRequired,
            probe: Some(&summary),
            consent: None,
            create_avatar: None,
        };
        let cached = |key: Option<&str>| self.shared_request_cache(op, key);
        macro_rules! probe {
            ($request:ty, $write:ident) => {{
                let request: $request = decode(params)?;
                if let Some(body) = cached(request.request_key.as_deref())? {
                    return Ok(AgentPrecheck::Cached(body));
                }
                writer.$write(request, now)?;
            }};
        }
        match op {
            "register" => probe!(RegisterRequest, register_at),
            "assign_workspace" => {
                let request: crate::WorkspaceAssignmentRequest = decode(params)?;
                if let Some(body) = request.cached(self)? {
                    return Ok(AgentPrecheck::Cached(body));
                }
                writer.assign_workspace_request_at(request, now)?;
            }
            "upgrade_implicit" => probe!(UpgradeImplicitRequest, upgrade_implicit_at),
            "seed_import" => probe!(SeedImportRequest, seed_import_at),
            _ => return Err(AgentMutationError::new("unknown_method", op)),
        }
        Ok(match summary.into_inner() {
            Some(plan) => AgentPrecheck::Placement(plan),
            None => AgentPrecheck::NoPrompt,
        })
    }

    pub fn verify(&self) -> Result<VerifyReply, RegistryError> {
        // Replay deletes and rewrites projections. Copy one committed snapshot
        // first so those writes never touch the live file or wait for its writer.
        // The copy keeps every table: verify replays the whole journal and
        // compares every projection it rebuilds, so no table can be left out.
        let conn = self.read(super::read_connection::copy_snapshot)?;
        verify_snapshot(&conn).map_err(RegistryError::from)
    }

    pub fn rebuild(&self) -> Result<RebuildReply, RegistryError> {
        self.with_where_changes(|tx| {
            let local_install = LocalInstallState::capture(tx)?;
            let replay = replay_and_compare(tx)?;
            local_install.restore(tx)?;
            Ok(RebuildReply {
                generation: self.generation_from_connection(tx)?,
                replay,
            })
        })
        .map_err(RegistryError::Store)
    }
}

pub(crate) fn journal_generation(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COALESCE(MAX(seq), 0) FROM registry_journal",
        [],
        |row| row.get(0),
    )
}

pub struct OfflineVerification {
    pub journal_matches: bool,
    pub outdated_root_paths: std::collections::BTreeSet<String>,
}

/// Verify an existing read-only snapshot, replaying only in memory. An outdated
/// root key is reported apart, because nothing stored is wrong then.
pub fn verify_connection(source: &Connection) -> rusqlite::Result<OfflineVerification> {
    let copy = super::read_connection::copy_snapshot(source)?;
    let outdated_root_paths = super::root_keys::disk_mismatches(&copy)?
        .into_iter()
        .map(|(root, _)| root)
        .collect();
    let verified = verify_snapshot(&copy)?;
    Ok(OfflineVerification {
        journal_matches: verified.replay.ok
            && verified
                .mismatches
                .iter()
                .all(|mismatch| mismatch.starts_with(ROOT_KEY_MISMATCH)),
        outdated_root_paths,
    })
}

const ROOT_KEY_MISMATCH: &str = "root_key_mismatch:";

fn verify_snapshot(conn: &Connection) -> rusqlite::Result<VerifyReply> {
    let tx = conn.unchecked_transaction()?;
    let mut mismatches = Vec::new();
    let local = tx.query_row(
        "SELECT COUNT(*) FROM workspace_member WHERE ref_kind='local'",
        [],
        |r| r.get(0),
    )?;
    let pairs = tx.query_row("SELECT COUNT(*) FROM project_workspace", [], |r| r.get(0))?;
    for query in [
                "SELECT wm.workspace_id,wm.project_id FROM workspace_member wm LEFT JOIN project_workspace pw ON pw.workspace_id=wm.workspace_id AND pw.project_id=wm.project_id WHERE wm.ref_kind='local' AND pw.project_id IS NULL",
                "SELECT pw.workspace_id,pw.project_id FROM project_workspace pw LEFT JOIN workspace_member wm ON wm.workspace_id=pw.workspace_id AND wm.project_id=pw.project_id AND wm.ref_kind='local' WHERE wm.project_id IS NULL",
            ] {
                let mut stmt = tx.prepare(query)?;
                for row in stmt.query_map([], |r| {
                    Ok(format!("{}:{}", r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })? {
                    mismatches.push(row?);
                }
            }
    let generation = journal_generation(&tx)?;
    mismatches.extend(
        super::root_keys::disk_mismatches(&tx)?
            .into_iter()
            .map(|(root, key)| format!("{ROOT_KEY_MISMATCH}{root}:{}:{}", key.kind, key.root_key)),
    );
    mismatches.extend(super::agent::placement_mismatches(&tx)?);
    let replay = replay_and_compare(&tx)?;
    tx.rollback()?;
    Ok(VerifyReply {
        ok: mismatches.is_empty() && replay.ok,
        local_members: local,
        project_workspaces: pairs,
        mismatches,
        generation,
        replay,
    })
}

// Setting a workspace's root writes the path and its timestamp to the
// machine-local `workspace_root` table and, while the log is off, still bumps
// `workspace.updated_at`, as it did when the path lived on the workspace row.
// Replay calls this same function, so a rebuilt store matches the live one,
// including a cleared path keeping the time it was cleared.
fn set_workspace_root_projection(
    tx: &Transaction<'_>,
    workspace_id: &str,
    root: Option<&str>,
    now: i64,
    enabled: bool,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO workspace_root(workspace_id,root,updated_at) VALUES(?1,?2,?3)
         ON CONFLICT(workspace_id) DO UPDATE SET root=excluded.root,updated_at=excluded.updated_at",
        params![workspace_id, root, now],
    )?;
    if !enabled {
        tx.execute(
            "UPDATE workspace SET updated_at=?1 WHERE workspace_id=?2",
            params![now, workspace_id],
        )?;
    }
    Ok(())
}

fn delete_and_replay(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    replay_journal(tx, true, None).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

/// Called after each replayed row with its sequence, operation, origin and
/// time, and every project's placement before and after it.
type ReplayObserver<'a> = &'a mut (dyn FnMut(
    i64,
    &str,
    &str,
    Option<i64>,
    &crate::placement::Placements,
    &crate::placement::Placements,
) -> Result<(), RegistryError>
             + 'a);

pub(crate) fn replay_with_observer(
    tx: &Transaction<'_>,
    strict_times: bool,
    observer: &mut impl FnMut(
        i64,
        &str,
        &str,
        Option<i64>,
        &crate::placement::Placements,
        &crate::placement::Placements,
    ) -> Result<(), RegistryError>,
) -> Result<(), RegistryError> {
    replay_journal(tx, strict_times, Some(observer))
}

// Verification requires a readable clock on every row. Backfill instead checks
// the clock only after a row changes placement, and returns its named refusal.
// Reading every project's placement around each row is expensive on a long
// journal, so it happens only when there is an observer to receive it.
pub(crate) fn replay_journal(
    tx: &Transaction<'_>,
    strict_times: bool,
    mut observer: Option<ReplayObserver<'_>>,
) -> Result<(), RegistryError> {
    // Historical claims and tombstoned ids are projections too. Defer foreign
    // keys because an agent's merge target or supervisor may be replayed later.
    tx.execute_batch("PRAGMA defer_foreign_keys=ON;")?;
    for table in DERIVED_TABLES {
        tx.execute(&format!("DELETE FROM {table}"), [])?;
    }
    crate::catalog_default_install::seed_replay(tx)?;
    let mut stmt =
        tx.prepare("SELECT seq,op,payload_json,created_at,stream,origin,entry,log_position FROM registry_journal ORDER BY seq")?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, rusqlite::types::Value>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<Vec<u8>>>(6)?,
                r.get::<_, Option<i64>>(7)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    // Whether the log was on at each point comes from the journal itself: it
    // turns on at the `identity_log.enable` row. Reading today's
    // `identity_log_state` instead would replay rows written before enabling
    // under the wrong rules. Replay never writes `identity_log_state`.
    let mut enabled = false;
    // Until the store is adopted or takes over a fleet's snapshot, its rows are
    // the history of the registry that was created here.
    let mut first_history = true;
    for (seq, op, payload, now, stream, origin, entry, position) in rows {
        let before = if observer.is_some() {
            Some(crate::placement::placements(tx)?)
        } else {
            None
        };
        let time = match now {
            rusqlite::types::Value::Integer(n) => Some(n),
            _ => None,
        };
        if strict_times && time.is_none() {
            return Err(domain(
                "journal_time_unreadable",
                format!("unreadable journal time at seq {seq}"),
            ));
        }
        let now = time.unwrap_or(0);
        let value: Value = serde_json::from_str(&payload)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        crate::placement::replay_facts(tx, &value)?;
        let request = value.get("request").cloned().unwrap_or(value);
        if op == "hub.own_start" {
            crate::hub_own_start::clear_old_projection(tx)?;
            enabled = false;
            first_history = false;
            continue;
        }
        if op == "store.adopt" {
            match request["restoreMode"].as_str() {
                Some("last_computer") => {
                    crate::store_restore::clear_restore_projections(
                        tx,
                        false,
                        &request["retainedNames"],
                    )?;
                }
                Some("same_computer") => {
                    crate::store_restore::clear_restore_projections(
                        tx,
                        true,
                        &request["retainedNames"],
                    )?;
                }
                _ => crate::store_origin::clear_local_projections(
                    tx,
                    request["resetShared"].as_bool().unwrap_or(false),
                )?,
            }
            enabled = false;
            first_history = false;
            continue;
        }
        if op == "identity_log.enable" {
            enabled = true;
            continue;
        }
        // Mail commands check their predecessors and cannot be applied twice.
        let mail_from_shared_log =
            stream == "shared" && crate::mail_assignments::OPS.contains(&op.as_str());
        if origin == "here"
            && op != "project.shared"
            && op != "shared.snapshot"
            && !mail_from_shared_log
        {
            if first_history {
                crate::catalog_default_install::seed_from_entry(tx, &request)?;
            }
            if op == crate::folder_presence::OP {
                crate::folder_presence::replay(tx, request)?;
            } else if op == crate::pending::HUB_LOCAL {
                crate::pending::replay_hub_local(tx, request)?;
            } else if op == crate::hub_join::LOCAL_ROOTS {
                crate::hub_join::replay_roots(tx, request, seq)?;
            } else if op == "member.set_name" {
                super::shared_entry::replay_member_name(tx, request)?;
            } else if op == "member.set_box" {
                crate::member_box::replay(tx, request)?;
            } else {
                replay(tx, seq, &op, request, now, enabled)?;
            }
        }
        if stream == "shared" || op == "project.shared" || op == "shared.snapshot" {
            let bytes = entry.ok_or_else(|| {
                rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("journal row {seq} ({op}) is shared but carries no entry bytes"),
                )))
            })?;
            let image: Value =
                serde_json::from_slice(&bytes).map_err(super::shared_entry::decode_error)?;
            if first_history {
                crate::catalog_default_install::seed_from_entry(tx, &image)?;
            }
            // A carry's or the correction's shared row holds a `project.shared`
            // entry with the agents' after-images, also when the row itself is
            // an `agent.set_namespace` row (the correction's last one).
            if op == "member.set_name" {
                super::shared_entry::replay_member_name(tx, image)?;
            } else if op == "member.set_box" {
                crate::member_box::replay(tx, image)?;
            } else if op == "log.migrated" {
                // The marker changes the log backend, not the shared projection.
            } else if op == crate::enable_state::HUB_SNAPSHOT {
                let snapshot =
                    serde_json::from_value(image).map_err(super::shared_entry::decode_error)?;
                crate::enable_state::replay_hub_snapshot(tx, &snapshot, seq)?;
                first_history = false;
            } else if crate::hub_store::MEMBERSHIP_OPS.contains(&op.as_str()) {
                let position = position.ok_or_else(|| {
                    domain(
                        "apply_failed",
                        format!("missing hub membership position at seq {seq}"),
                    )
                })?;
                crate::hub_store::replay_membership(tx, &op, &image, position)?;
            } else if let Some(apply) = typed_replay(&op) {
                apply(tx, image)?;
            } else if op.starts_with("agent.") && image["op"] != "project.shared" {
                super::agent::replay_agent_entry(tx, &op, &image)?;
            } else {
                let image: super::shared_entry::ProjectEntry =
                    serde_json::from_value(image).map_err(super::shared_entry::decode_error)?;
                image.restore(tx, seq, origin == "log")?;
            }
        }
        if let (Some(observer), Some(before)) = (observer.as_deref_mut(), &before) {
            observer(
                seq,
                &op,
                &origin,
                time,
                before,
                &crate::placement::placements(tx)?,
            )?;
        }
    }
    Ok(())
}

// Preserve SQLite storage classes and exact bytes, rather than converting rows
// to JSON (which could equate a blob with text, or lose integer precision).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum StoredCell {
    Null,
    Integer(i64),
    Real(u64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

impl StoredCell {
    fn from_sql(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(value) => Self::Integer(value),
            ValueRef::Real(value) => Self::Real(value.to_bits()),
            ValueRef::Text(value) => Self::Text(value.to_vec()),
            ValueRef::Blob(value) => Self::Blob(value.to_vec()),
        }
    }

    fn sample_value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Integer(value) => json!(value),
            Self::Real(bits) => json!(f64::from_bits(*bits)),
            Self::Text(bytes) => json!(String::from_utf8_lossy(bytes)),
            Self::Blob(bytes) => json!(bytes),
        }
    }
}

struct TableSnapshot {
    primary_columns: Vec<(usize, String)>,
    // A sorted multiset compares every column deterministically, including
    // duplicate rows allowed by SQLite's nullable non-integer primary keys.
    rows: BTreeMap<Vec<StoredCell>, u64>,
}

fn snapshot_table(conn: &Connection, table: &str) -> rusqlite::Result<TableSnapshot> {
    let primary_columns = conn
        .prepare(&format!("PRAGMA table_info({table})"))?
        .query_map([], |r| {
            Ok((
                crate::sql_integer::unsigned(r, 0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|(_, _, key_position)| *key_position > 0)
        .map(|(index, name, _)| (index, name))
        .collect();
    let mut stmt = conn.prepare(&format!("SELECT * FROM {table}"))?;
    let columns = stmt.column_count();
    let mut rows = BTreeMap::new();
    for row in stmt.query_map([], |r| {
        (0..columns)
            .map(|index| r.get_ref(index).map(StoredCell::from_sql))
            .collect::<rusqlite::Result<Vec<_>>>()
    })? {
        *rows.entry(row?).or_insert(0) += 1;
    }
    Ok(TableSnapshot {
        primary_columns,
        rows,
    })
}

fn differing_rows(
    source: &TableSnapshot,
    other: &TableSnapshot,
    sample_limit: usize,
) -> (u64, Vec<BTreeMap<String, Value>>) {
    let mut count = 0;
    let mut keys = Vec::new();
    for (row, occurrences) in &source.rows {
        let difference = occurrences.saturating_sub(*other.rows.get(row).unwrap_or(&0));
        count += difference;
        if difference > 0 && keys.len() < sample_limit {
            keys.push(
                source
                    .primary_columns
                    .iter()
                    .map(|(index, name)| (name.clone(), row[*index].sample_value()))
                    .collect(),
            );
        }
    }
    (count, keys)
}

type PendingProofRow = (i64, String, String, String);
type SourceFailureRow = (i64, String, String, String);

// Replay applies catalog remove, cutover and kind-default entries through
// `InstallPinSet::apply`, which prunes `catalog_install_pending_proof` and
// advances `catalog_install_marker` (also clearing stale
// `catalog_install_source_failure`); shared install-lock restores also advance
// the marker, and triggers on `catalog_generation` bump it too. These tables are
// machine-local, not journal-derived. `verify` rolls its replay transaction
// back, whereas `rebuild` commits, so `rebuild` saves these rows first and
// restores them before its transaction commits.
struct LocalInstallState {
    marker: Option<(i64, Option<String>)>,
    pending_proof: Vec<PendingProofRow>,
    source_failure: Vec<SourceFailureRow>,
}

fn read_install_marker(conn: &Connection) -> rusqlite::Result<Option<(i64, Option<String>)>> {
    conn.query_row(
        "SELECT revision,error_code FROM catalog_install_marker WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

fn read_pending_proof(conn: &Connection) -> rusqlite::Result<Vec<PendingProofRow>> {
    conn.prepare(
        "SELECT slot,name,version,card_id FROM catalog_install_pending_proof ORDER BY slot",
    )?
    .query_map([], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    })?
    .collect()
}

fn read_source_failure(conn: &Connection) -> rusqlite::Result<Vec<SourceFailureRow>> {
    conn.prepare(
        "SELECT slot,pin_digest,incarnation_digest,detail FROM catalog_install_source_failure ORDER BY slot",
    )?
    .query_map([], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    })?
    .collect()
}

impl LocalInstallState {
    fn capture(conn: &Connection) -> rusqlite::Result<Self> {
        Ok(Self {
            marker: read_install_marker(conn)?,
            pending_proof: read_pending_proof(conn)?,
            source_failure: read_source_failure(conn)?,
        })
    }

    fn restore(self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        match self.marker {
            Some((revision, error_code)) => {
                tx.execute(
                    "INSERT INTO catalog_install_marker(id,revision,error_code) VALUES(1,?1,?2)
                     ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,error_code=excluded.error_code
                     WHERE catalog_install_marker.revision IS NOT excluded.revision
                        OR catalog_install_marker.error_code IS NOT excluded.error_code",
                    params![revision, error_code],
                )?;
            }
            None => {
                tx.execute("DELETE FROM catalog_install_marker", [])?;
            }
        }
        if read_pending_proof(tx)? != self.pending_proof {
            tx.execute("DELETE FROM catalog_install_pending_proof", [])?;
            for (slot, name, version, card_id) in &self.pending_proof {
                tx.execute(
                    "INSERT INTO catalog_install_pending_proof VALUES(?1,?2,?3,?4)",
                    params![slot, name, version, card_id],
                )?;
            }
        }
        if read_source_failure(tx)? != self.source_failure {
            tx.execute("DELETE FROM catalog_install_source_failure", [])?;
            for (slot, pin_digest, incarnation_digest, detail) in &self.source_failure {
                tx.execute(
                    "INSERT INTO catalog_install_source_failure VALUES(?1,?2,?3,?4)",
                    params![slot, pin_digest, incarnation_digest, detail],
                )?;
            }
        }
        Ok(())
    }
}

fn replay_and_compare(tx: &Transaction<'_>) -> rusqlite::Result<ReplayReport> {
    let live = DERIVED_TABLES
        .iter()
        .map(|table| snapshot_table(tx, table))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    delete_and_replay(tx)?;
    let mut tables = Vec::new();
    for (table, before) in DERIVED_TABLES.iter().zip(live) {
        let after = snapshot_table(tx, table)?;
        let (missing, missing_keys) = differing_rows(&after, &before, 5);
        let (unexpected, unexpected_keys) = differing_rows(&before, &after, 5 - missing_keys.len());
        if missing > 0 || unexpected > 0 {
            tables.push(ReplayTableDifference {
                table: (*table).into(),
                missing,
                unexpected,
                missing_keys,
                unexpected_keys,
            });
        }
    }
    Ok(ReplayReport {
        ok: tables.is_empty(),
        tables,
    })
}

fn seed_id(identity: &str) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"seed1:");
    h.update(identity.as_bytes());
    format!("pj-{}", &h.finalize().to_hex()[..16])
}

pub(crate) fn replay(
    tx: &Transaction<'_>,
    seq: i64,
    op: &str,
    v: Value,
    now: i64,
    enabled: bool,
) -> rusqlite::Result<()> {
    if matches!(op, "register" | "add_root" | "attach_root") && v["folder_approval_only"] == true {
        // The compound operation only cached a reply; its individual
        // approvals are replayed from their own rows.
        return Ok(());
    }
    if op == "workspace.set_document" {
        // The journal retains the write, but its projection was retired.
        return Ok(());
    }
    if op == "project.set_domain" {
        let req: crate::SetProjectDomainRequest =
            serde_json::from_value(v).map_err(super::shared_entry::decode_error)?;
        tx.execute(
            "UPDATE project SET domain=?1,updated_at=?2 WHERE project_id=?3",
            params![req.domain, now, req.project_id],
        )?;
        return Ok(());
    }
    if let Some(apply) = typed_replay(op) {
        return apply(tx, v);
    }
    if super::agent::replay_agent_entry(tx, op, &v)? {
        return Ok(());
    }
    if op == "create_workspace" {
        let req: CreateWorkspaceRequest =
            serde_json::from_value(v).map_err(super::shared_entry::decode_error)?;
        tx.execute(
            "INSERT INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3)",
            params![req.workspace_id, req.name, now],
        )?;
        return Ok(());
    }
    if super::binding::replay_binding_op(tx, seq, op, &v)?
        || super::binding::replay_root_op(tx, seq, op, &v, now)?
        || super::ownership::replay_ownership_op(tx, op, &v)?
    {
        return Ok(());
    }
    match op {
        "attach_root" => super::root_keys::replay_attach(tx, seq, &v, now)?,
        crate::relocate_root::OP => crate::relocate_root::replay(tx, seq, v, now)?,
        "root_key.assign" | "root_key.backfill" => super::shared_entry::replay_root_keys(tx, v)?,
        "root_key.release" => {
            let release = serde_json::from_value(v).map_err(super::shared_entry::decode_error)?;
            super::root_keys::release(tx, &release)?;
        }
        "workspace_root.backfill" => super::log_schema::replay_workspace_root_backfill(tx, v)?,
        "register" => {
            let rootless = v["rootless"] == true;
            let r: RegisterRequest = serde_json::from_value(v)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            // Older journal rows record the request, not the resolved id. Infer
            // ownership from the state replayed so far, just as live register does.
            let id = if let Some(id) = r.project_id {
                id
            } else {
                let mut owners = BTreeSet::new();
                for root in &r.roots {
                    if let Some(owner) = tx
                        .query_row(
                            "SELECT project_id FROM project_root WHERE canonical_root=?1",
                            [root],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()?
                    {
                        owners.insert(owner);
                    }
                }
                for parent in &r.derived_root_parents {
                    if let Some(owner) = tx
                        .query_row(
                            "SELECT project_id FROM derived_root_parent WHERE canonical_parent=?1",
                            [parent],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()?
                    {
                        owners.insert(owner);
                    }
                }
                if owners.len() == 1 {
                    owners.into_iter().next().unwrap()
                } else if owners.len() > 1 {
                    return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(domain(
                        "project_conflict",
                        format!(
                            "conflicting owners: {}",
                            owners.into_iter().collect::<Vec<_>>().join(",")
                        ),
                    ))));
                } else {
                    mint("register1", &r.name, &r.roots)
                }
            };
            // Mirrors the live `register`, which renames an existing project and
            // places a new one in its workspace. Replay used to do neither, so a
            // `rebuild` reverted renames and silently unplaced every project that
            // was put in a workspace at registration. Live agents carried by the
            // placement are restored by the `agent.set_namespace` rows that
            // follow this one, so a bound project is not refused here.
            tx.execute("INSERT INTO project(project_id,name,implicit,seed_identity,created_at,updated_at,rootless) VALUES(?1,?2,0,NULL,?3,?3,?4) ON CONFLICT(project_id) DO UPDATE SET name=excluded.name,updated_at=excluded.updated_at",params![id,r.name,now,rootless])?;
            crate::project_removed::forget_removed(tx, &id)?;
            if let Some(value) = &r.domain {
                tx.execute(
                    "UPDATE project SET domain=?1 WHERE project_id=?2",
                    [value, &id],
                )?;
            }
            if let Some(w) = &r.workspace_id {
                tx.execute("INSERT OR IGNORE INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?1,?2,?2)",params![w,now])?;
                tx.execute("INSERT OR IGNORE INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)",params![id,w])?;
                tx.execute("INSERT OR IGNORE INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)",params![w,id])?;
            }
            for root in r.roots {
                tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)",params![root,id,now])?;
                tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)",params![implicit_project_id(&root),id,now])?;
            }
            for p in r.derived_root_parents {
                tx.execute("INSERT OR IGNORE INTO derived_root_parent(canonical_parent,project_id) VALUES(?1,?2)",params![p,id])?;
            }
        }
        crate::workspace_approval::APPROVE | crate::workspace_approval::UNAPPROVE => {
            crate::workspace_approval::replay(tx, seq, v, now)?;
        }
        crate::workspace_approval::UPDATE_IDENTITY => {
            crate::workspace_approval::replay_identity_update(tx, v)?;
        }
        // Mirrors the live `set_workspace_root`. The journal holds the value
        // that was validated when it was set, so replay never re-reads disk: a
        // root directory removed since then still rebuilds to what was recorded.
        "set_workspace_root" => {
            let r: SetWorkspaceRootRequest = serde_json::from_value(v)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            set_workspace_root_projection(tx, &r.workspace_id, r.root.as_deref(), now, enabled)?;
        }
        crate::UNPLACE_PROJECT_OP => crate::project_unplace::replay(tx, &v)?,
        "assign_workspace" => {
            let r: AssignWorkspaceRequest = serde_json::from_value(v)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            tx.execute("INSERT OR IGNORE INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3)",params![r.workspace_id,r.workspace_name.as_ref().unwrap_or(&r.workspace_id),now])?;
            // REPLAY MUST CONVERGE ON THE LAST ENTRY, NOT THE FIRST.
            //
            // These were `INSERT OR IGNORE`, which was correct only while a
            // second assignment was refused. Now that a project can move,
            // ignoring a conflict would keep the EARLIEST workspace: replaying
            // assign(P,A) then assign(P,B) would leave P in A, so a rebuilt
            // store would silently disagree with the live tables and the move
            // would revert with nothing reporting a failure.
            //
            // Mirrors the live path in `assign_workspace`, including removing
            // the stale membership row -- UNIQUE(ref_kind, device_fingerprint,
            // project_id) means the insert below would otherwise fail on the
            // second assignment and abort the whole rebuild. A move that
            // carried live agents is followed by their `agent.set_namespace`
            // rows, which replay restores, so live agents don't refuse it.
            let previous = tx
                .query_row(
                    "SELECT workspace_id FROM project_workspace WHERE project_id=?1",
                    [&r.project_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            if let Some(old) = previous.as_deref() {
                tx.execute(
                    "DELETE FROM workspace_member WHERE workspace_id=?1 AND ref_kind='local' AND device_fingerprint='' AND project_id=?2",
                    [old, r.project_id.as_str()],
                )?;
            }
            tx.execute(
                "INSERT INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)
                 ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id",
                params![r.project_id, r.workspace_id],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO workspace_member VALUES(?1,'local','',?2)",
                params![r.workspace_id, r.project_id],
            )?;
        }
        "upgrade_implicit" => {
            let r: UpgradeImplicitRequest = serde_json::from_value(v)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let id = r
                .project_id
                .unwrap_or_else(|| mint("upgrade1", &r.name, &r.roots));
            tx.execute("INSERT INTO project(project_id,name,implicit,seed_identity,created_at,updated_at) VALUES(?1,?2,0,NULL,?3,?3) ON CONFLICT(project_id) DO UPDATE SET name=excluded.name,updated_at=excluded.updated_at", params![id,r.name,now])?;
            crate::project_removed::forget_removed(tx, &id)?;
            for root in r.roots {
                tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)",params![root,id,now])?;
                tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)",params![implicit_project_id(&root),id,now])?;
            }
            tx.execute("INSERT OR REPLACE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)",params![r.implicit_id,id,now])?;
            if let Some(w) = &r.workspace_id {
                tx.execute("INSERT OR IGNORE INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?1,?2,?2)",params![w,now])?;
                tx.execute("INSERT OR IGNORE INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)",params![id,w])?;
                tx.execute("INSERT OR IGNORE INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)",params![w,id])?;
            }
        }
        "seed_import" => {
            let r: SeedImportRequest = serde_json::from_value(v)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            // The payload contains surviving observations, including identities
            // that live seed_import declined. Reapply those decisions against
            // replayed state rather than treating every observation as a binding.
            let mut by_root: BTreeMap<String, Vec<SeedPair>> = BTreeMap::new();
            for p in r.payload.pairs {
                by_root.entry(p.canonical_root.clone()).or_default().push(p);
            }
            let mut groups: BTreeMap<String, Vec<SeedPair>> = BTreeMap::new();
            for rows in by_root.values() {
                let has_git = rows.iter().any(|p| {
                    p.identity_class.as_deref() == Some("git") || p.mc_identity.starts_with("git:")
                });
                let candidates = rows
                    .iter()
                    .filter(|p| !has_git || p.identity_class.as_deref() != Some("dir"));
                let identities = candidates
                    .clone()
                    .map(|p| p.mc_identity.clone())
                    .collect::<BTreeSet<_>>();
                if identities.len() == 1 {
                    groups
                        .entry(identities.into_iter().next().unwrap())
                        .or_default()
                        .extend(candidates.cloned());
                }
            }
            for w in r.payload.workspaces {
                let old = tx
                    .query_row(
                        "SELECT name FROM workspace WHERE workspace_id=?1",
                        [&w.workspace_id],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?;
                if old.as_deref() != Some(w.name.as_str()) {
                    tx.execute("INSERT INTO workspace(workspace_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3) ON CONFLICT(workspace_id) DO UPDATE SET name=excluded.name,updated_at=excluded.updated_at",params![w.workspace_id,w.name,now])?;
                }
            }
            for (identity, rows) in groups {
                let id = seed_id(&identity);
                let live = tx
                    .query_row(
                        "SELECT seed_identity FROM project WHERE project_id=?1",
                        [&id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()?;
                if let Some(seed) = &live {
                    if seed.as_deref() != Some(identity.as_str()) {
                        continue;
                    }
                } else if tx
                    .query_row(
                        "SELECT project_id FROM project_alias WHERE old_id=?1",
                        [&id],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?
                    .is_some()
                {
                    continue;
                }
                let mut available = Vec::new();
                for p in &rows {
                    if tx
                        .query_row(
                            "SELECT project_id FROM project_root WHERE canonical_root=?1",
                            [&p.canonical_root],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()?
                        .is_none()
                    {
                        available.push(p);
                    }
                }
                if available.is_empty() && live.is_some() {
                    continue;
                }
                if live.is_none() {
                    let name = r
                        .payload
                        .names
                        .get(&identity)
                        .cloned()
                        .or_else(|| rows.first().and_then(|p| p.name.clone()))
                        .unwrap_or_else(|| {
                            Path::new(&rows[0].canonical_root)
                                .file_name()
                                .map(|x| x.to_string_lossy().into_owned())
                                .unwrap_or_else(|| identity.clone())
                        });
                    tx.execute("INSERT INTO project(project_id,name,implicit,seed_identity,created_at,updated_at) VALUES(?1,?2,0,?3,?4,?4)",params![id,name,identity,now])?;
                    crate::project_removed::forget_removed(tx, &id)?;
                }
                for p in available {
                    tx.execute("INSERT OR IGNORE INTO project_root(canonical_root,project_id,added_at) VALUES(?1,?2,?3)",params![p.canonical_root,id,now])?;
                    tx.execute("INSERT OR IGNORE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)",params![implicit_project_id(&p.canonical_root),id,now])?;
                }
                let claims = r
                    .payload
                    .members
                    .iter()
                    .filter(|m| m.mc_identity == identity)
                    .map(|m| &m.workspace_id)
                    .collect::<BTreeSet<_>>();
                if claims.len() == 1 {
                    let w = claims.into_iter().next().unwrap();
                    tx.execute("INSERT OR IGNORE INTO project_workspace(project_id,workspace_id) VALUES(?1,?2)",params![id,w])?;
                    tx.execute("INSERT OR IGNORE INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)",params![w,id])?;
                }
            }
        }
        "remove" => {
            crate::project_removal_receipt::replay(tx, &v)?;
            let r: RemoveRequest = serde_json::from_value(v)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            if let Some(workspace) = r.workspace_id {
                super::agent::ensure_workspace_unbound(tx, &workspace)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                tx.execute(
                    "DELETE FROM project_workspace WHERE workspace_id=?1",
                    [&workspace],
                )?;
                tx.execute(
                    "DELETE FROM workspace_member WHERE workspace_id=?1",
                    [&workspace],
                )?;
                tx.execute("DELETE FROM workspace WHERE workspace_id=?1", [&workspace])?;
            } else if let Some(id) = r.project_id {
                super::agent::ensure_project_unbound(tx, &id)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                super::binding::retire_project_bindings(tx, &id, seq)?;
                if let Some(successor) = r.successor_project_id {
                    move_root_keys(tx, &id, Some(&successor))?;
                    tx.execute(
                        "UPDATE project_root SET project_id=?1 WHERE project_id=?2",
                        params![successor, id],
                    )?;
                    tx.execute(
                        "UPDATE derived_root_parent SET project_id=?1 WHERE project_id=?2",
                        params![successor, id],
                    )?;
                    tx.execute(
                        "UPDATE project_alias SET project_id=?1 WHERE project_id=?2",
                        params![successor, id],
                    )?;
                    tx.execute("DELETE FROM project_alias WHERE old_id=?1", [&id])?;
                    tx.execute("INSERT OR REPLACE INTO project_alias(old_id,project_id,created_at) VALUES(?1,?2,?3)", params![id,successor,now])?;
                } else {
                    move_root_keys(tx, &id, None)?;
                    tx.execute("DELETE FROM project_root WHERE project_id=?1", [&id])?;
                    tx.execute("DELETE FROM derived_root_parent WHERE project_id=?1", [&id])?;
                    tx.execute(
                        "DELETE FROM project_alias WHERE project_id=?1 OR old_id=?1",
                        [&id],
                    )?;
                }
                tx.execute("DELETE FROM project_workspace WHERE project_id=?1", [&id])?;
                tx.execute(
                    "DELETE FROM workspace_member WHERE ref_kind='local' AND project_id=?1",
                    [&id],
                )?;
                crate::project_removed::record_removed(tx, &id, now)?;
                tx.execute("DELETE FROM project WHERE project_id=?1", [&id])?;
            }
        }
        _ => {}
    }
    Ok(())
}

type Replay = fn(&Transaction<'_>, Value) -> rusqlite::Result<()>;

fn typed_replay(op: &str) -> Option<Replay> {
    Some(match op {
        crate::user_profile::SET_OP => super::user_profile::replay_user,
        crate::catalog_auto_updates::SET_OP => crate::catalog_auto_updates::replay,
        crate::catalog_auto_updates::TRIED_OP => crate::catalog_auto_updates::replay_tried,
        crate::folder_presence::OP => crate::folder_presence::replay,
        op if crate::mail_assignments::OPS.contains(&op) => crate::mail_assignments::replay,
        _ => return crate::catalog_replay::for_op(op),
    })
}

#[cfg(test)]
mod agent_lifecycle_tests {
    use super::{tests::*, *};
    use crate::agent::{normalize_agent_name, AgentChangeEntry, AgentNameClaim};
    use rusqlite::types::Value as SqlValue;

    fn fixture(label: &str) -> Fixture {
        let mut f = Fixture::new(label);
        f.store.use_sequential_ids();
        f.store
            .apply_entry("agent.cutover", "{}", "module", None, |_| Ok(()))
            .unwrap();
        f
    }

    fn placed(f: &Fixture, project: &str, workspace: Option<&str>) {
        f.store
            .with_principal("direct")
            .register(RegisterRequest {
                project_id: Some(project.into()),
                name: project.into(),
                workspace_id: workspace.map(str::to_owned),
                ..Default::default()
            })
            .unwrap();
    }

    fn create(
        f: &Fixture,
        role: &str,
        project: Option<&str>,
        workspace: Option<&str>,
        name: &str,
    ) -> String {
        let value = result(&f.store.with_principal("reserved:prefrontal-core").agent_mutation(
            "agent.create",
            json!({"role":role,"project_id":project,"workspace_id":workspace,"name":name,"tag":"test","request_key":format!("create-{name}")}),
            10,
        ).unwrap());
        value["agent"]["agent_id"].as_str().unwrap().into()
    }

    fn dispose(f: &Fixture, id: &str) {
        f.store
            .agent_mutation(
                "agent.dispose",
                json!({"agent_id":id,"request_key":format!("dispose-{id}")}),
                20,
            )
            .unwrap();
    }

    // Journal a full imported row and claim to exercise bindings that normal
    // create cannot produce: an unplaced project or a different stored workspace.
    fn import_bound(f: &Fixture, role: &str, project: &str, stored_workspace: &str) -> String {
        let template = create(f, "assistant", None, None, "Template");
        let mut row = f.store.agent_row(&template).unwrap().unwrap();
        row.agent_id = "agent_00001234".into();
        row.name = "Imported".into();
        row.role = role.into();
        row.project_id = Some(project.into());
        row.workspace_id = Some(stored_workspace.into());
        row.request_key = None;
        let id = row.agent_id.clone();
        f.store
            .apply_entry("agent.import", "{}", "test", None, |tx| {
                let claim_id = tx.query_row(
                    "SELECT COALESCE(MAX(claim_id),0)+1 FROM agent_name_claim",
                    [],
                    |r| r.get(0),
                )?;
                let claim = AgentNameClaim {
                    claim_id,
                    agent_id: id.clone(),
                    namespace_kind: "workspace".into(),
                    namespace_key: stored_workspace.into(),
                    normalized_name: normalize_agent_name(&row.name).unwrap().normalized_name,
                    name_normalization_version: 1,
                    display_name: row.name.clone(),
                    claimed_at_ms: 10,
                    released_at_ms: None,
                };
                let mut entry = AgentChangeEntry::new("agent.import", row.clone(), vec![claim]);
                entry.seq =
                    tx.query_row("SELECT MAX(seq) FROM registry_journal", [], |r| r.get(0))?;
                let payload = json!({"entry":entry});
                assert!(crate::agent::replay_agent_entry(
                    tx,
                    "agent.import",
                    &payload
                )?);
                tx.execute(
                    "UPDATE registry_journal SET payload_json=?1 WHERE seq=?2",
                    params![payload.to_string(), entry.seq],
                )?;
                Ok(())
            })
            .unwrap();
        id
    }

    fn projection(f: &Fixture) -> BTreeMap<&'static str, Vec<Vec<SqlValue>>> {
        f.store
            .read(|conn| {
                let mut tables = BTreeMap::new();
                for table in [
                    "project",
                    "project_root",
                    "project_alias",
                    "derived_root_parent",
                    "project_workspace",
                    "workspace_member",
                    "workspace",
                    "agent",
                    "agent_name_claim",
                    "registry_journal",
                    "root_binding",
                    "retired_binding",
                    "root_approval",
                ] {
                    let columns = conn
                        .prepare(&format!("SELECT * FROM {table}"))?
                        .column_count();
                    let order = (1..=columns)
                        .map(|n| n.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let rows = conn
                        .prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))?
                        .query_map([], |row| {
                            (0..columns)
                                .map(|n| row.get(n))
                                .collect::<rusqlite::Result<Vec<SqlValue>>>()
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    tables.insert(table, rows);
                }
                Ok(tables)
            })
            .unwrap()
    }

    fn refused(f: &Fixture, call: impl FnOnce() -> Result<Vec<u8>, RegistryError>) {
        let before = projection(f);
        let error = call().unwrap_err();
        assert!(
            matches!(&error, RegistryError::Domain { code, .. } if code == "bound_by_live_agent"),
            "{error}"
        );
        assert_eq!(
            projection(f),
            before,
            "refusal changed stored state or journal"
        );
    }

    #[test]
    fn remove_bound_project_refuses_and_writes_nothing() {
        for role in ["head", "hiree"] {
            let f = fixture(role);
            placed(&f, "pj-P", Some("W"));
            let id = create(&f, role, Some("pj-P"), None, "Bound");
            refused(&f, || {
                f.store.remove(RemoveRequest {
                    project_id: Some("pj-P".into()),
                    request_key: Some("remove".into()),
                    ..Default::default()
                })
            });
            dispose(&f, &id);
            f.store
                .remove(RemoveRequest {
                    project_id: Some("pj-P".into()),
                    request_key: Some("remove".into()),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(f.store.agent_row(&id).unwrap().unwrap().status, "retired");
        }
    }

    #[test]
    fn project_merge_by_alias_refuses_two_live_heads() {
        let f = fixture("merge-heads");
        placed(&f, "pj-P", Some("W"));
        placed(&f, "pj-Q", Some("W"));
        let source = create(&f, "head", Some("pj-P"), None, "Source");
        let target = create(&f, "head", Some("pj-Q"), None, "Target");
        let req = RemoveRequest {
            project_id: Some("pj-P".into()),
            successor_project_id: Some("pj-Q".into()),
            request_key: Some("merge".into()),
            ..Default::default()
        };
        refused(&f, || f.store.remove(req.clone()));
        dispose(&f, &source);
        f.store.remove(req).unwrap();
        assert_eq!(
            f.store
                .agent_row(&target)
                .unwrap()
                .unwrap()
                .project_id
                .as_deref(),
            Some("pj-Q")
        );
        assert_eq!(
            f.store
                .read(|conn| conn.query_row(
                    "SELECT project_id FROM project_alias WHERE old_id='pj-P'",
                    [],
                    |r| r.get::<_, String>(0)
                ))
                .unwrap(),
            "pj-Q"
        );
    }

    #[test]
    fn remove_bound_workspace_refuses_heads_and_live_hires() {
        for role in ["workspace_head", "head", "hiree"] {
            let f = fixture(role);
            placed(&f, "pj-P", Some("W"));
            if role == "hiree" {
                let head = create(&f, "head", Some("pj-P"), None, "RetiredHead");
                dispose(&f, &head);
            }
            let id = if role == "workspace_head" {
                create(&f, role, None, Some("W"), "Bound")
            } else {
                create(&f, role, Some("pj-P"), None, "Bound")
            };
            let req = RemoveRequest {
                workspace_id: Some("W".into()),
                request_key: Some("remove-w".into()),
                ..Default::default()
            };
            refused(&f, || f.store.remove(req.clone()));
            dispose(&f, &id);
            f.store.remove(req).unwrap();
            assert!(f
                .store
                .read(|conn| conn
                    .query_row(
                        "SELECT workspace_id FROM project_workspace WHERE project_id='pj-P'",
                        [],
                        |r| r.get::<_, String>(0)
                    )
                    .optional())
                .unwrap()
                .is_none());
        }
    }

    #[test]
    fn removing_a_workspace_revokes_its_standing_grants_for_good() {
        use crate::agent::consent::{GrantClass, StandingGrant};
        let f = fixture("workspace-grants");
        placed(&f, "pj-P", Some("W"));
        placed(&f, "pj-Q", Some("Other"));
        let holder = create(&f, "assistant", None, None, "Holder");
        let approve = |scope: &str| {
            let grant = StandingGrant {
                id: format!("grant-{scope}"),
                holder_agent_id: holder.clone(),
                class: GrantClass::RegisterProject,
                scope_id: scope.into(),
                granted_at_ms: 20,
                card_ref: "card".into(),
                revoked_at_ms: None,
            };
            f.store
                .consent_transaction(|tx| tx.put_grant(&grant))
                .unwrap();
        };
        let covered = |scope: &str| {
            f.store
                .covering_consent_grant(&holder, GrantClass::RegisterProject, scope)
                .unwrap()
                .is_some()
        };
        approve("W");
        approve("Other");
        assert!(covered("W") && covered("Other"));

        let writer = f.store.with_principal("direct");
        writer
            .remove_at(
                RemoveRequest {
                    workspace_id: Some("W".into()),
                    ..Default::default()
                },
                50,
            )
            .unwrap();
        writer
            .create_workspace_at(
                CreateWorkspaceRequest {
                    workspace_id: "W".into(),
                    name: "Another team".into(),
                },
                60,
            )
            .unwrap();
        assert!(!covered("W"), "the old grant covered the new workspace");
        assert!(covered("Other"), "another workspace's grant must stay live");
        let revoked = f
            .store
            .consent_grants()
            .unwrap()
            .into_iter()
            .map(|grant| (grant.scope_id, grant.revoked_at_ms))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(revoked["W"], Some(50));
        assert_eq!(revoked["Other"], None);

        // A rebuild replays the removal, but must not revoke a grant that was
        // approved after the workspace was created again.
        approve("W");
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert!(covered("W"));
    }

    #[test]
    fn creating_a_workspace_revokes_grants_left_under_its_id() {
        use crate::agent::consent::{GrantClass, StandingGrant};
        let f = fixture("orphaned-grants");
        for project in ["pj-Assigned", "pj-Moved"] {
            placed(&f, project, None);
        }
        let holder = create(&f, "assistant", None, None, "Holder");
        let approve = |scope: &str| {
            let grant = StandingGrant {
                id: format!("grant-{scope}"),
                holder_agent_id: holder.clone(),
                class: GrantClass::RegisterProject,
                scope_id: scope.into(),
                granted_at_ms: 20,
                card_ref: "card".into(),
                revoked_at_ms: None,
            };
            f.store
                .consent_transaction(|tx| tx.put_grant(&grant))
                .unwrap();
        };
        let covered = |scope: &str| {
            f.store
                .covering_consent_grant(&holder, GrantClass::RegisterProject, scope)
                .unwrap()
                .is_some()
        };
        // An older build removed these workspaces and left the grants live.
        let ids = ["Created", "Registered", "Assigned", "Upgraded", "Seeded"];
        for id in ids {
            approve(id);
        }

        let writer = f.store.with_principal("direct");
        writer
            .create_workspace_at(
                CreateWorkspaceRequest {
                    workspace_id: "Created".into(),
                    name: "Team".into(),
                },
                60,
            )
            .unwrap();
        placed(&f, "pj-Registered", Some("Registered"));
        writer
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-Assigned".into(),
                workspace_id: "Assigned".into(),
                ..Default::default()
            })
            .unwrap();
        writer
            .upgrade_implicit(UpgradeImplicitRequest {
                implicit_id: "pj-old-id".into(),
                project_id: Some("pj-New".into()),
                name: "New".into(),
                roots: vec![f.dir("upgraded")],
                workspace_id: Some("Upgraded".into()),
                ..Default::default()
            })
            .unwrap();
        let seed = |name: &str| SeedImportRequest {
            source: "mc".into(),
            payload: SeedPayload {
                workspaces: vec![SeedWorkspace {
                    workspace_id: "Seeded".into(),
                    name: name.into(),
                }],
                ..Default::default()
            },
            ..Default::default()
        };
        writer
            .seed_import_at_against(seed("Team"), 60, SeedHomes::default())
            .unwrap();
        for id in ids {
            assert!(!covered(id), "an old grant covered the new workspace {id}");
        }

        // Writes that name an existing workspace, and replaying its creation,
        // keep a grant approved since then.
        for id in ids {
            approve(id);
        }
        placed(&f, "pj-Second", Some("Registered"));
        writer
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-Moved".into(),
                workspace_id: "Assigned".into(),
                ..Default::default()
            })
            .unwrap();
        writer
            .seed_import_at_against(seed("Renamed"), 70, SeedHomes::default())
            .unwrap();
        assert!(f.store.rebuild().unwrap().replay.ok);
        for id in ids {
            assert!(covered(id), "the grant for {id} must stay live");
        }
    }

    #[test]
    fn stored_workspace_alone_does_not_bind_but_project_placement_does() {
        for role in ["head", "hiree"] {
            let f = fixture(role);
            placed(&f, "pj-P", Some("W2"));
            placed(&f, "pj-Spare", Some("W1"));
            let id = import_bound(&f, role, "pj-P", "W1");
            let row = f.store.agent_row(&id).unwrap();
            let claims = f.store.agent_claims(&id).unwrap();
            f.store
                .remove(RemoveRequest {
                    workspace_id: Some("W1".into()),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(f.store.agent_row(&id).unwrap(), row);
            assert_eq!(f.store.agent_claims(&id).unwrap(), claims);
            refused(&f, || {
                f.store.remove(RemoveRequest {
                    workspace_id: Some("W2".into()),
                    ..Default::default()
                })
            });
            let before = projection(&f);
            f.store.rebuild().unwrap();
            assert_eq!(projection(&f), before);
        }
    }

    // The journal rows appended after `seq`, as (op, request_key).
    fn journal_since(f: &Fixture, seq: i64) -> Vec<(String, Option<String>)> {
        f.store
            .read(|conn| {
                conn.prepare(
                    "SELECT op,request_key FROM registry_journal WHERE seq>?1 ORDER BY seq",
                )?
                .query_map([seq], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
            })
            .unwrap()
    }

    // A carried head or hiree stores no workspace, and its only active claim
    // is keyed on the workspace it was carried to.
    fn assert_carried(f: &Fixture, id: &str, workspace: &str) {
        assert_eq!(f.store.agent_row(id).unwrap().unwrap().workspace_id, None);
        let active = f
            .store
            .agent_claims(id)
            .unwrap()
            .into_iter()
            .filter(|claim| claim.released_at_ms.is_none())
            .map(|claim| (claim.namespace_kind, claim.namespace_key))
            .collect::<Vec<_>>();
        assert_eq!(active, vec![("workspace".into(), workspace.into())]);
    }

    // Verify finds no mismatch and rebuild reproduces the stored projection.
    fn clean_after(f: &Fixture) {
        let verified = f.store.verify().unwrap();
        assert!(verified.ok, "{verified:?}");
        let before = projection(f);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(projection(f), before);
    }

    #[test]
    fn assign_workspace_carries_live_agents_and_same_workspace_stays_a_noop() {
        for role in ["head", "hiree"] {
            for workspace in [Some("W1"), None] {
                let f = fixture(role);
                placed(&f, "pj-P", workspace);
                let id = if workspace.is_some() {
                    create(&f, role, Some("pj-P"), None, "Bound")
                } else {
                    import_bound(&f, role, "pj-P", "W1")
                };
                let head = f.store.generation().unwrap();
                let out = result(
                    &f.store
                        .with_principal("direct")
                        .assign_workspace(AssignWorkspaceRequest {
                            project_id: "pj-P".into(),
                            workspace_id: "W2".into(),
                            request_key: Some("move".into()),
                            ..Default::default()
                        })
                        .unwrap(),
                );
                assert_eq!(out["noop"], false);
                assert_eq!(
                    journal_since(&f, head),
                    vec![
                        ("assign_workspace".into(), Some("move".into())),
                        ("agent.set_namespace".into(), None)
                    ]
                );
                assert_carried(&f, &id, "W2");
                clean_after(&f);
                let before = projection(&f);
                let out = result(
                    &f.store
                        .assign_workspace(AssignWorkspaceRequest {
                            project_id: "pj-P".into(),
                            workspace_id: "W2".into(),
                            ..Default::default()
                        })
                        .unwrap(),
                );
                assert_eq!(out["noop"], true);
                assert_eq!(projection(&f), before);
            }
        }
    }

    #[test]
    fn register_carries_live_agents_when_it_places_an_unplaced_project() {
        for role in ["head", "hiree"] {
            let f = fixture(role);
            seed_project_without_local_checkout(&f.store, "pj-P", "pj-P", None);
            let id = import_bound(&f, role, "pj-P", "W1");
            let claims = f.store.agent_claims(&id).unwrap();
            let mut req = RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "Renamed".into(),
                roots: vec![f.dir("new-root")],
                request_key: Some("register".into()),
                ..Default::default()
            };
            // A rename that leaves the project unplaced carries nothing.
            f.store.register(req.clone()).unwrap();
            assert_eq!(f.store.agent_claims(&id).unwrap(), claims);
            req.workspace_id = Some("W2".into());
            req.request_key = Some("place".into());
            let head = f.store.generation().unwrap();
            f.store.with_principal("direct").register(req).unwrap();
            assert_eq!(
                journal_since(&f, head),
                vec![
                    ("register".into(), Some("place".into())),
                    ("agent.set_namespace".into(), None)
                ]
            );
            assert_carried(&f, &id, "W2");
            clean_after(&f);
        }
    }

    #[test]
    fn upgrade_implicit_carries_live_agents_when_it_places_an_unplaced_project() {
        for role in ["head", "hiree"] {
            let f = fixture(role);
            seed_project_without_local_checkout(&f.store, "pj-P", "pj-P", None);
            let id = import_bound(&f, role, "pj-P", "W1");
            let claims = f.store.agent_claims(&id).unwrap();
            let mut req = UpgradeImplicitRequest {
                implicit_id: "pj-old-id".into(),
                project_id: Some("pj-P".into()),
                name: "Renamed".into(),
                roots: vec![f.dir("new-root")],
                request_key: Some("upgrade".into()),
                ..Default::default()
            };
            f.store.upgrade_implicit(req.clone()).unwrap();
            assert_eq!(f.store.agent_claims(&id).unwrap(), claims);
            req.implicit_id = "pj-other-old-id".into();
            req.workspace_id = Some("W2".into());
            req.request_key = Some("place".into());
            let head = f.store.generation().unwrap();
            f.store
                .with_principal("direct")
                .upgrade_implicit(req)
                .unwrap();
            assert_eq!(
                journal_since(&f, head),
                vec![
                    ("upgrade_implicit".into(), Some("place".into())),
                    ("agent.set_namespace".into(), None)
                ]
            );
            assert_carried(&f, &id, "W2");
            clean_after(&f);
        }
    }

    #[test]
    fn seed_import_carries_live_agents_of_a_project_it_places() {
        for role in ["head", "hiree"] {
            let f = fixture(role);
            let identity = "git:bound";
            let project = seed_id(identity);
            let first = SeedPair {
                canonical_root: f.dir("first"),
                mc_identity: identity.into(),
                ..Default::default()
            };
            f.store
                .with_principal("entorhinal")
                .seed_import_at_against(
                    SeedImportRequest {
                        source: "mc".into(),
                        payload: SeedPayload {
                            pairs: vec![first.clone()],
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    10,
                    crate::SeedHomes::default(),
                )
                .unwrap();
            let id = import_bound(&f, role, &project, "W1");
            let req = SeedImportRequest {
                source: "mc".into(),
                request_key: Some("seed".into()),
                payload: SeedPayload {
                    pairs: vec![
                        first,
                        SeedPair {
                            canonical_root: f.dir("second"),
                            mc_identity: identity.into(),
                            ..Default::default()
                        },
                    ],
                    workspaces: vec![SeedWorkspace {
                        workspace_id: "W2".into(),
                        name: "Team".into(),
                    }],
                    members: vec![SeedMember {
                        mc_identity: identity.into(),
                        workspace_id: "W2".into(),
                    }],
                    ..Default::default()
                },
                ..Default::default()
            };
            let head = f.store.generation().unwrap();
            f.store
                .with_principal("direct")
                .seed_import_at_against(req, 10, SeedHomes::default())
                .unwrap();
            assert_eq!(
                journal_since(&f, head),
                vec![
                    ("seed_import".into(), Some("seed".into())),
                    ("agent.set_namespace".into(), None)
                ]
            );
            assert_eq!(
                f.store
                    .read(|conn| conn.query_row(
                        "SELECT workspace_id FROM project_workspace WHERE project_id=?1",
                        [&project],
                        |r| r.get::<_, String>(0)
                    ))
                    .unwrap(),
                "W2"
            );
            assert_carried(&f, &id, "W2");
            clean_after(&f);
        }
    }

    #[test]
    fn all_terminal_agents_allow_operator_moves_and_new_workspace_creation() {
        let f = fixture("terminal-move");
        placed(&f, "pj-P", Some("W1"));
        let head = create(&f, "head", Some("pj-P"), None, "Head");
        let hire = create(&f, "hiree", Some("pj-P"), None, "Hire");
        dispose(&f, &head);
        let target = create(&f, "assistant", None, None, "Target");
        f.store
            .agent_mutation(
                "agent.merge",
                json!({"agent_id":hire,"into_agent_id":target,"request_key":"merge-hire"}),
                30,
            )
            .unwrap();
        let claims = f.store.agent_claims(&hire).unwrap();
        f.store
            .with_principal("direct")
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-P".into(),
                workspace_id: "New".into(),
                workspace_name: Some("Team".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(f.store.read(|conn| conn.query_row("SELECT w.workspace_id,w.name FROM workspace w JOIN project_workspace pw USING(workspace_id) WHERE pw.project_id='pj-P'", [], |r| Ok((r.get::<_, String>(0)?,r.get::<_, String>(1)?)))).unwrap(), ("New".into(), "Team".into()));
        assert_eq!(f.store.agent_claims(&hire).unwrap(), claims);
        let before = projection(&f);
        f.store.rebuild().unwrap();
        assert_eq!(projection(&f), before);
    }

    #[test]
    fn rebuild_refuses_historical_removals_of_live_bindings_but_replays_placements() {
        for op in [
            "register",
            "assign_workspace",
            "upgrade_implicit",
            "seed_import",
            "remove-project",
            "remove-workspace",
        ] {
            let f = fixture(op);
            let project = seed_id("git:bound");
            let root = f.dir("root");
            let request = match op {
                "register" => json!({"projectId":project,"name":"Renamed","workspaceId":"W2"}),
                "assign_workspace" => json!({"projectId":project,"workspaceId":"W2"}),
                "upgrade_implicit" => {
                    json!({"implicitId":"old","projectId":project,"name":"Renamed","workspaceId":"W2"})
                }
                "seed_import" => {
                    json!({"source":"mc","payload":{"pairs":[{"canonicalRoot":root,"mcIdentity":"git:bound"}],"workspaces":[{"workspaceId":"W2","name":"Team"}],"members":[{"mcIdentity":"git:bound","workspaceId":"W2"}]}})
                }
                "remove-project" => json!({"projectId":project}),
                "remove-workspace" => json!({"workspaceId":"W1"}),
                _ => unreachable!(),
            };
            if op == "seed_import" {
                f.store
                    .with_principal("entorhinal")
                    .seed_import_at_against(
                        SeedImportRequest {
                            source: "mc".into(),
                            payload: SeedPayload {
                                pairs: vec![SeedPair {
                                    canonical_root: f.dir("initial"),
                                    mc_identity: "git:bound".into(),
                                    ..Default::default()
                                }],
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                        10,
                        crate::SeedHomes::default(),
                    )
                    .unwrap();
            } else {
                placed(&f, &project, (op == "remove-workspace").then_some("W1"));
            }
            import_bound(&f, "head", &project, "W1");
            let journal_op = if op.starts_with("remove-") {
                "remove"
            } else {
                op
            };
            f.store
                .apply_entry(journal_op, &request.to_string(), "test", None, |_| Ok(()))
                .unwrap();
            if !op.starts_with("remove-") {
                // A placement that carried live agents is followed by their
                // `agent.set_namespace` rows, so replaying it never refuses.
                f.store.rebuild().unwrap();
                continue;
            }
            let before = projection(&f);
            let error = f.store.rebuild().unwrap_err();
            assert!(
                error.to_string().contains("bound_by_live_agent"),
                "{op}: {error}"
            );
            assert_eq!(projection(&f), before, "failed rebuild changed {op} state");
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    static NEXT: AtomicU64 = AtomicU64::new(0);
    pub(crate) struct Fixture {
        pub(crate) root: PathBuf,
        pub(crate) store: RegistryStore,
        _cleanup: crate::scratch_cleanup::ScratchCleanup,
    }
    impl Fixture {
        pub(crate) fn new(label: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "ck-entorhinal-mutations-{label}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&root).unwrap();
            let descriptor = StorageDescriptor {
                module_id: format!("test-{label}-{}", NEXT.load(Ordering::Relaxed)),
                storage_namespace: "tests".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: root.join("store.db").to_string_lossy().into_owned(),
                },
            };
            Self {
                _cleanup: crate::scratch_cleanup::ScratchCleanup(root.clone()),
                root,
                store: RegistryStore::open(&descriptor).unwrap(),
            }
        }
        pub(crate) fn dir(&self, name: &str) -> String {
            let path = self.root.join(name);
            fs::create_dir_all(&path).unwrap();
            RegistryStore::canonical_mutation_root(path.to_str().unwrap()).unwrap()
        }
    }

    /// Seed a historical registration without a local checkout, rather than a
    /// permanent rootless project. Also works on schemas before migration 53.
    pub(crate) fn seed_project_without_local_checkout(
        store: &RegistryStore,
        id: &str,
        name: &str,
        workspace: Option<&str>,
    ) {
        let payload = json!({"projectId":id,"name":name,"workspaceId":workspace,"roots":[]});
        store.apply_entry("register", &payload.to_string(), "fixture", None, |tx| {
            let now: i64 = tx.query_row("SELECT created_at FROM registry_journal WHERE seq=?1", [tx.last_insert_rowid()], |row| row.get(0))?;
            tx.execute("INSERT INTO project (project_id,name,created_at,updated_at) VALUES(?1,?2,?3,?3)", params![id,name,now])?;
            if let Some(workspace) = workspace {
                tx.execute("INSERT OR IGNORE INTO workspace (workspace_id,name,created_at,updated_at) VALUES(?1,?1,?2,?2)", params![workspace,now])?;
                tx.execute("INSERT INTO project_workspace (project_id,workspace_id) VALUES(?1,?2)", [id,workspace])?;
                tx.execute("INSERT INTO workspace_member (workspace_id,ref_kind,device_fingerprint,project_id) VALUES(?1,'local','',?2)", [workspace,id])?;
            }
            Ok(())
        }).unwrap();
    }
    pub(crate) fn result(blob: &[u8]) -> Value {
        serde_json::from_slice::<Value>(blob).unwrap()["result"].clone()
    }
    pub(crate) fn code(error: RegistryError, expected: &str) {
        assert!(error.to_string().starts_with(expected), "{error}");
    }
    pub(crate) fn register(f: &Fixture, id: &str, root: String) -> Vec<u8> {
        f.store
            .register(RegisterRequest {
                project_id: Some(id.into()),
                name: id.into(),
                roots: vec![root],
                ..Default::default()
            })
            .unwrap()
    }

    fn relocate_for_id_reuse(f: &Fixture, id: &str, from: &str, to: &str) {
        use crate::relocate_root::{Precheck, Request};

        f.store.bind_root(from, "test").unwrap();
        fs::rename(from, to).unwrap();
        let Precheck::Ready(plan) = f
            .store
            .precheck_relocate_root(Request {
                project_id: id.into(),
                from_root: from.into(),
                to_root: to.into(),
                request_key: None,
                expected_registration_revision: None,
                confirm_token: None,
                actor: None,
            })
            .unwrap()
        else {
            panic!("expected a relocation plan");
        };
        f.store
            .with_principal("test")
            .relocate_root(*plan, now_unix_millis(), |_| Ok(()))
            .unwrap();
        fs::create_dir(from).unwrap();
    }

    fn assert_project_at(f: &Fixture, id: &str, root: &str, replaced: &[&str]) {
        let project = f
            .store
            .enumerate(None)
            .unwrap()
            .projects
            .into_iter()
            .find(|project| project.project_id == id)
            .unwrap();
        assert_eq!(project.name, "Orchard");
        let records = project.root_records.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].root, root);
        assert_eq!(records[0].replaced_roots, replaced);
    }

    fn assert_relocate_root_id_reuse(upgrade: bool) {
        for sharing in [false, true] {
            let f = Fixture::new("relocate-id-reuse");
            if sharing {
                f.store
                    .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
                        tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                        Ok(())
                    })
                    .unwrap();
            }
            let a = f.dir("orchard");
            let b = format!("{a}-moved");
            let c = format!("{a}-moved-again");
            let write = || {
                let reply = if upgrade {
                    f.store.upgrade_implicit(UpgradeImplicitRequest {
                        implicit_id: implicit_project_id(&a),
                        name: "Orchard".into(),
                        roots: vec![a.clone()],
                        ..Default::default()
                    })
                } else {
                    f.store.register(RegisterRequest {
                        name: "Orchard".into(),
                        roots: vec![a.clone()],
                        ..Default::default()
                    })
                };
                result(&reply.unwrap())["projectId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            };

            let first = write();
            relocate_for_id_reuse(&f, &first, &a, &b);
            let second = write();
            assert_ne!(second, first, "sharing={sharing}");
            let generation = f.store.generation().unwrap();
            assert_eq!(write(), second, "sharing={sharing}");
            assert_eq!(f.store.generation().unwrap(), generation);
            assert_project_at(&f, &first, &b, &[&a]);
            assert_project_at(&f, &second, &a, &[]);

            relocate_for_id_reuse(&f, &second, &a, &c);
            let third = write();
            assert_ne!(third, first, "sharing={sharing}");
            assert_ne!(third, second, "sharing={sharing}");
            assert!(f.store.verify().unwrap().ok);
            assert!(f.store.rebuild().unwrap().replay.ok);
            assert_project_at(&f, &first, &b, &[&a]);
            assert_project_at(&f, &second, &c, &[&a]);
            assert_project_at(&f, &third, &a, &[]);
        }
    }

    #[test]
    fn relocate_root_register_salts_past_live_project_ids() {
        assert_relocate_root_id_reuse(false);
    }

    #[test]
    fn relocate_root_upgrade_implicit_salts_past_live_project_ids() {
        assert_relocate_root_id_reuse(true);
    }

    #[test]
    fn project_id_namespace_upgrade_implicit_checks_project_and_alias_ids() {
        let f = Fixture::new("upgrade-id-prefix");
        let root = f.dir("root");
        let implicit_id = implicit_project_id(&root);
        let valid = UpgradeImplicitRequest {
            implicit_id: implicit_id.clone(),
            project_id: Some("pj-atlas".into()),
            name: "Atlas".into(),
            roots: vec![root],
            ..Default::default()
        };
        for request in [
            UpgradeImplicitRequest {
                project_id: Some("agent:atlas".into()),
                ..valid.clone()
            },
            UpgradeImplicitRequest {
                implicit_id: "agent:atlas".into(),
                ..valid.clone()
            },
        ] {
            code(
                f.store.upgrade_implicit(request).unwrap_err(),
                "reserved_project_id_namespace",
            );
            assert_eq!(f.store.generation().unwrap(), 0);
        }
        let reply = f.store.upgrade_implicit(valid).unwrap();
        assert_eq!(result(&reply)["projectId"], "pj-atlas");
        assert_eq!(
            f.store.resolve_project_id(&implicit_id).unwrap().via,
            "alias"
        );
    }

    #[test]
    fn project_id_namespace_remove_refuses_to_turn_a_recorded_id_into_an_alias() {
        let f = Fixture::new("remove-id-prefix");
        let legacy = "agent:atlas";
        f.store
            .apply_entry(
                "register",
                &json!({"projectId":legacy,"name":"Legacy"}).to_string(),
                "test",
                None,
                |_| Ok(()),
            )
            .unwrap();
        f.store.rebuild().unwrap();
        register(&f, "pj-atlas", f.dir("root"));
        let request = RemoveRequest {
            project_id: Some(legacy.into()),
            successor_project_id: Some("pj-atlas".into()),
            ..Default::default()
        };
        let generation = f.store.generation().unwrap();
        code(
            f.store.remove(request.clone()).unwrap_err(),
            "reserved_project_id_namespace",
        );
        assert_eq!(f.store.generation().unwrap(), generation);
        f.store
            .remove(RemoveRequest {
                successor_project_id: None,
                ..request
            })
            .unwrap();
    }

    #[test]
    fn register_happy_path_universal_alias_and_closed_noop() {
        let f = Fixture::new("register");
        let root = f.dir("root");
        let first = register(&f, "pj-p1", root.clone());
        assert_eq!(result(&first)["generation"], 1);
        assert_eq!(
            f.store
                .resolve_project_id(&implicit_project_id(&root))
                .unwrap()
                .via,
            "alias"
        );
        let second = f
            .store
            .register(RegisterRequest {
                project_id: Some("pj-p1".into()),
                name: "pj-p1".into(),
                roots: vec![root],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&second)["noop"], true);
        assert_eq!(result(&second)["generation"], 1);
    }

    #[test]
    fn request_key_replay_is_byte_identical_and_noop_is_not_frozen() {
        let f = Fixture::new("request-key");
        let root = f.dir("root");
        let request = RegisterRequest {
            project_id: Some("pj-p".into()),
            name: "pj-p".into(),
            roots: vec![root],
            request_key: Some("rk".into()),
            ..Default::default()
        };
        let first = f.store.register(request.clone()).unwrap();
        let replay = f.store.register(request).unwrap();
        assert_eq!(first, replay);
        assert_eq!(f.store.generation().unwrap(), 1);
    }

    #[test]
    fn register_rejections_are_typed_and_name_the_owner() {
        let f = Fixture::new("reject");
        let root = f.dir("root");
        code(
            f.store
                .register(RegisterRequest {
                    project_id: Some("pj-implicit1-bad".into()),
                    name: "pj-x".into(),
                    roots: vec![],
                    ..Default::default()
                })
                .unwrap_err(),
            "reserved_project_id_namespace",
        );
        code(
            f.store
                .register(RegisterRequest {
                    project_id: Some("pj-x".into()),
                    name: "pj-x".into(),
                    roots: vec![Path::new(&root).join(".").to_str().unwrap().into()],
                    ..Default::default()
                })
                .unwrap_err(),
            "not_canonical",
        );
        register(&f, "pj-owner", root.clone());
        let conflict = f
            .store
            .register(RegisterRequest {
                project_id: Some("pj-other".into()),
                name: "pj-other".into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap_err();
        assert!(conflict.to_string().contains("pj-owner"));
        code(
            f.store
                .assign_workspace(AssignWorkspaceRequest {
                    project_id: "missing".into(),
                    workspace_id: "w".into(),
                    ..Default::default()
                })
                .unwrap_err(),
            "not_found",
        );
        code(
            f.store
                .remove(RemoveRequest {
                    project_id: Some("missing".into()),
                    ..Default::default()
                })
                .unwrap_err(),
            "not_found",
        );
    }

    #[test]
    fn assign_workspace_refuses_invalid_ids_without_writes() {
        let f = Fixture::new("assign-invalid-id");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        let generation = f.store.generation().unwrap();
        for id in ["", " \u{2003}\t", &"é".repeat(257)] {
            let reply = f.store.assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: id.into(),
                request_key: Some("invalid-assignment".into()),
                ..Default::default()
            });
            assert!(
                matches!(reply, Err(RegistryError::Domain { ref code, .. }) if code == "invalid_workspace_id"),
                "expected invalid_workspace_id for workspace ID {id:?}, got {:?}; workspaces: {:?}",
                reply.map(|bytes| result(&bytes)),
                f.store.enumerate(None).unwrap().workspaces,
            );
            assert!(f.store.enumerate(None).unwrap().workspaces.is_empty());
            assert_eq!(f.store.resolve(&root).unwrap().workspace_id, None);
            assert_eq!(f.store.generation().unwrap(), generation);
        }
    }

    #[test]
    fn assign_workspace_replays_historical_empty_id_verbatim() {
        let f = Fixture::new("assign-legacy-id");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        // The old request path could write this payload before IDs were checked.
        f.store
            .apply_entry(
                "assign_workspace",
                r#"{"projectId":"pj-p","workspaceId":""}"#,
                "module",
                None,
                |_| Ok(()),
            )
            .unwrap();
        f.store.rebuild().unwrap();
        assert_eq!(
            f.store.resolve(&root).unwrap().workspace_id.as_deref(),
            Some("")
        );
        let reply = f.store.enumerate(Some("")).unwrap();
        assert_eq!(reply.workspaces.len(), 1);
        assert_eq!(reply.workspaces[0].workspace_id, "");
        assert_eq!(reply.projects[0].project_id, "pj-p");
        assert!(f.store.verify().unwrap().ok);
    }

    /// A project filed in the wrong workspace can be moved to another one.
    ///
    /// Asserts the move BOTH ways round: present under the new workspace AND
    /// absent from the old. Only the first half would pass if the old
    /// membership row were left behind, and a project listed under two
    /// workspaces is the shape that makes `enumerate` lie.
    #[test]
    fn assign_workspace_moves_between_workspaces() {
        let f = Fixture::new("assign_move");
        let root = f.dir("root");
        register(&f, "pj-p", root);
        for ws in ["w1", "w2"] {
            f.store
                .assign_workspace(AssignWorkspaceRequest {
                    project_id: "pj-p".into(),
                    workspace_id: ws.into(),
                    ..Default::default()
                })
                .unwrap();
        }
        assert_eq!(f.store.enumerate(Some("w2")).unwrap().projects.len(), 1);
        assert_eq!(
            f.store.enumerate(Some("w1")).unwrap().projects.len(),
            0,
            "project still listed under the workspace it was moved out of"
        );
        // The unscoped enumerate carries placement per row (the peer-roster
        // join field): placed projects say where, unplaced say nothing.
        let all = f.store.enumerate(None).unwrap();
        let placed = all
            .projects
            .iter()
            .find(|p| p.project_id == "pj-p")
            .unwrap();
        assert_eq!(
            placed.workspace_id.as_deref(),
            Some("w2"),
            "enumerate must carry the project's current workspace"
        );
        let unplaced_root = f.dir("unplaced");
        register(&f, "pj-q", unplaced_root);
        let all = f.store.enumerate(None).unwrap();
        let unplaced = all
            .projects
            .iter()
            .find(|p| p.project_id == "pj-q")
            .unwrap();
        assert_eq!(
            unplaced.workspace_id, None,
            "an unplaced project must carry NO workspace, not an empty one"
        );
    }

    /// THE LOAD-BEARING ONE: a rebuild must land on the LAST assignment.
    ///
    /// The tables are a projection of the journal, so a move the live path
    /// applies and `replay()` does not would revert on the next `rebuild()`
    /// with nothing reporting a failure -- the move would simply be gone.
    ///
    /// It asserts through BOTH read surfaces because they read different
    /// tables that the replay arm writes separately: `resolve` reads
    /// `project_workspace`, `enumerate` reads `workspace_member`. Asserting
    /// only through `enumerate` would leave the `project_workspace` write
    /// unchecked, and the two can disagree.
    #[test]
    fn assign_workspace_replay_converges_on_last_assignment() {
        let f = Fixture::new("assign_replay");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        for ws in ["w1", "\u{2003}w2 "] {
            f.store
                .assign_workspace(AssignWorkspaceRequest {
                    project_id: "pj-p".into(),
                    workspace_id: ws.into(),
                    ..Default::default()
                })
                .unwrap();
        }
        f.store.rebuild().unwrap();
        assert_eq!(
            f.store.resolve(&root).unwrap().workspace_id.as_deref(),
            Some("w2"),
            "rebuild did not converge on the last assignment"
        );
        assert_eq!(
            f.store.enumerate(Some("w2")).unwrap().projects.len(),
            1,
            "rebuild left the project out of its current workspace"
        );
        assert_eq!(
            f.store.enumerate(Some("w1")).unwrap().projects.len(),
            0,
            "rebuild left the project under its former workspace"
        );
    }

    #[test]
    fn assign_workspace_dual_write_and_noop() {
        let f = Fixture::new("assign");
        let root = f.dir("root");
        register(&f, "pj-p", root);
        let a = f
            .store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&a)["generation"], 2);
        let e = f.store.enumerate(Some("w")).unwrap();
        assert_eq!(e.projects.len(), 1);
        let n = f
            .store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&n)["noop"], true);
        assert_eq!(f.store.generation().unwrap(), 2);
    }

    #[test]
    fn upgrade_creates_explicit_and_preserves_old_id_alias() {
        let f = Fixture::new("upgrade");
        let root = f.dir("root");
        let old = implicit_project_id(&root);
        let out = f
            .store
            .upgrade_implicit(UpgradeImplicitRequest {
                implicit_id: old.clone(),
                project_id: Some("pj-explicit".into()),
                name: "named".into(),
                root: Some(root),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&out)["projectId"], "pj-explicit");
        let resolved = f.store.resolve_project_id(&old).unwrap();
        assert_eq!(resolved.project_id, "pj-explicit");
        assert!(!resolved.gone);
    }

    #[test]
    fn upgrade_implicit_refuses_a_root_owned_by_another_project() {
        let f = Fixture::new("upgrade-foreign-root");
        let owned = f.dir("owned");
        let container = f.dir("container");
        let other = f.dir("other");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-owner".into()),
                name: "Owner".into(),
                roots: vec![owned.clone()],
                derived_root_parents: vec![container.clone()],
                ..Default::default()
            })
            .unwrap();
        register(&f, "pj-other", other.clone());
        let generation = f.store.generation().unwrap();
        // The first request would create a project. The second changes nothing
        // but still must not report the root as belonging to pj-other.
        for (project, implicit, root) in [
            ("pj-new", "pj-implicit-new".to_owned(), &owned),
            ("pj-other", implicit_project_id(&other), &owned),
            ("pj-new", "pj-implicit-new".to_owned(), &container),
        ] {
            let error = f
                .store
                .upgrade_implicit(UpgradeImplicitRequest {
                    implicit_id: implicit,
                    project_id: Some(project.into()),
                    name: project.into(),
                    roots: vec![root.clone()],
                    ..Default::default()
                })
                .unwrap_err();
            match error {
                RegistryError::Domain { code, detail, .. } => {
                    assert_eq!(code, "root_conflict", "{project}");
                    assert_eq!(detail, Some(json!({"project_id": "pj-owner"})));
                }
                error => panic!("expected a refusal, got {error:?}"),
            }
        }
        assert_eq!(f.store.generation().unwrap(), generation);
        assert_eq!(f.store.resolve(&owned).unwrap().project_id, "pj-owner");
    }

    #[test]
    fn replay_reads_placements_only_for_an_observer() {
        let f = Fixture::new("replay-placements");
        register(&f, "pj-p", f.dir("root"));
        let copy = f.store.read(crate::read_connection::copy_snapshot).unwrap();
        // A project id that isn't text makes every later placement read fail,
        // so a replay that finishes never read the placements.
        copy.execute_batch(
            "CREATE TRIGGER unreadable_placement AFTER INSERT ON project
             WHEN typeof(NEW.project_id)='text' BEGIN
                INSERT INTO project(project_id,name) VALUES(x'00','unreadable');
             END;",
        )
        .unwrap();
        let tx = copy.unchecked_transaction().unwrap();
        delete_and_replay(&tx).unwrap();
        assert!(crate::placement::placements(&tx).is_err());
        assert!(replay_with_observer(&tx, true, &mut |_, _, _, _, _, _| Ok(())).is_err());
    }

    #[test]
    fn project_remove_refuses_reusing_an_explicit_project_id() {
        let f = Fixture::new("removed-explicit-id");
        let req = RegisterRequest {
            project_id: Some("pj-retired".into()),
            name: "Old project".into(),
            ..Default::default()
        };
        f.store.register(req.clone()).unwrap();
        f.store
            .remove(RemoveRequest {
                project_id: req.project_id.clone(),
                ..Default::default()
            })
            .unwrap();

        let err = f
            .store
            .register(RegisterRequest {
                name: "New project".into(),
                ..req
            })
            .unwrap_err();
        assert!(
            matches!(err, RegistryError::Domain { ref code, ref message, detail: None }
            if code == "project_id_occupied" && message == "pj-retired"),
            "{err:?}"
        );
    }

    #[test]
    fn project_remove_mints_a_fresh_id_on_each_reregistration_and_replays_it() {
        let f = Fixture::new("removed-minted-id");
        let root = f.dir("checkout");
        let req = RegisterRequest {
            name: "Same project name".into(),
            roots: vec![root.clone()],
            ..Default::default()
        };
        let mut ids = BTreeSet::new();
        let mut current = String::new();
        for attempt in 0..3 {
            let reply = f.store.register(req.clone()).unwrap();
            current = result(&reply)["projectId"].as_str().unwrap().to_owned();
            assert!(ids.insert(current.clone()), "reused project ID {current}");
            if attempt < 2 {
                f.store
                    .remove(RemoveRequest {
                        project_id: Some(current.clone()),
                        ..Default::default()
                    })
                    .unwrap();
            }
        }

        let verified = f.store.verify().unwrap();
        assert!(verified.ok, "{verified:?}");
        let rebuilt = f.store.rebuild().unwrap();
        assert!(rebuilt.replay.ok, "{rebuilt:?}");
        assert_eq!(f.store.resolve(&root).unwrap().project_id, current);
    }

    #[test]
    fn remove_merge_disposition_keeps_remote_and_drops_local_membership() {
        let f = Fixture::new("remove");
        let r1 = f.dir("one");
        let r2 = f.dir("two");
        register(&f, "pj-removed", r1.clone());
        register(&f, "pj-successor", r2);
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-removed".into(),
                workspace_id: "old-w".into(),
                ..Default::default()
            })
            .unwrap();
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-successor".into(),
                workspace_id: "new-w".into(),
                ..Default::default()
            })
            .unwrap();
        f.store.apply_entry("remote", "{}", "test", None, |tx| { tx.execute("INSERT INTO workspace_member(workspace_id,ref_kind,device_fingerprint,project_id) VALUES('old-w','remote','device','pj-removed')",[])?; Ok(()) }).unwrap();
        let out = f
            .store
            .remove(RemoveRequest {
                project_id: Some("pj-removed".into()),
                successor_project_id: Some("pj-successor".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&out)["droppedWorkspaceId"], "old-w");
        assert_eq!(f.store.resolve(&r1).unwrap().project_id, "pj-successor");
        assert_eq!(
            f.store.resolve_project_id("pj-removed").unwrap().project_id,
            "pj-successor"
        );
        let remote: i64 = f
            .store
            .db
            .with_conn(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM workspace_member WHERE ref_kind='remote'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(remote, 1);
        let local_old:i64=f.store.db.with_conn(|c|c.query_row("SELECT COUNT(*) FROM workspace_member WHERE ref_kind='local' AND project_id='pj-removed'",[],|r|r.get(0))).unwrap();
        assert_eq!(local_old, 0);
    }

    #[test]
    fn seed_import_is_deterministic_rejoined_and_records_identity_split() {
        let f = Fixture::new("seed");
        let owned = f.dir("owned");
        let fresh = f.dir("fresh");
        register(&f, "pj-existing", owned.clone());
        let request = SeedImportRequest {
            source: "mc".into(),
            request_key: None,
            payload: SeedPayload {
                pairs: vec![
                    SeedPair {
                        canonical_root: owned.clone(),
                        mc_identity: "git:one".into(),
                        identity_class: Some("git".into()),
                        ..Default::default()
                    },
                    SeedPair {
                        canonical_root: fresh.clone(),
                        mc_identity: "git:one".into(),
                        identity_class: Some("git".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            ..Default::default()
        };
        let first = f
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(request.clone(), 10, crate::SeedHomes::default())
            .unwrap();
        let second = f
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(request, 10, crate::SeedHomes::default())
            .unwrap();
        assert!(result(&first)["report"].is_array());
        assert!(result(&second)["report"].is_array());
        assert_eq!(result(&second)["noop"], true);
        assert!(result(&first)["report"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["kind"] == "identity_split"));
        let id: Option<String> = f
            .store
            .db
            .with_conn(|c| {
                c.query_row(
                    "SELECT seed_identity FROM project WHERE project_id=?1",
                    [seed_id("git:one")],
                    |r| r.get(0),
                )
                .optional()
            })
            .unwrap();
        assert_eq!(id.as_deref(), Some("git:one"));
    }

    #[test]
    fn rebuild_replays_journal_and_preserves_generation_and_seed_provenance() {
        let f = Fixture::new("rebuild");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        let before: Vec<(String, String)> = f
            .store
            .db
            .with_conn(|c| {
                let mut s = c.prepare(
                    "SELECT canonical_root,project_id FROM project_root ORDER BY canonical_root",
                )?;
                let rows = s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect();
                rows
            })
            .unwrap();
        let generation = f.store.generation().unwrap();
        assert_eq!(f.store.rebuild().unwrap().generation, generation);
        let after: Vec<(String, String)> = f
            .store
            .db
            .with_conn(|c| {
                let mut s = c.prepare(
                    "SELECT canonical_root,project_id FROM project_root ORDER BY canonical_root",
                )?;
                let rows = s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect();
                rows
            })
            .unwrap();
        assert_eq!(before, after);
    }

    #[test]
    fn rebuild_preserves_machine_local_catalog_marker_and_pending_proof() {
        use crate::catalog_install_target::{InstallPin, InstallSelection, InstalledBy};
        use crate::catalog_pin_source::{CatalogDigests, PinSource};
        use crate::catalog_remove::{Checked, Plan, Request};
        use crate::catalog_use::Membership;
        use crate::project_pack::PackIdentity;
        use entorhinal_catalog::{record::MemoryRole, Kind};

        const PROJECT: &str = "pj-cutover-pack";
        const PACK: &str = "@cortexkit/memory-cut";
        const BASE: &str = "@cortexkit/memory-base";
        const PLUGIN: &str = "@example/plugin";

        let f = Fixture::new("rebuild-install-local-state");
        seed_project_without_local_checkout(&f.store, PROJECT, "cutover-project", None);
        seed_project_without_local_checkout(&f.store, "pj-named-pack", "named-project", None);

        let pack = PackIdentity {
            name: PACK.into(),
            version: "1.2.0".into(),
            manifest_sha256: "1".repeat(64),
            archive_sha256: "2".repeat(64),
            publisher_fingerprint: "3".repeat(64),
        };
        let root = InstallPin {
            name: pack.name.clone(),
            version: pack.version.clone(),
            kind: Kind::MemoryProfile,
            role: Some(MemoryRole::Project),
            source: PinSource::Catalog(CatalogDigests {
                manifest_sha256: pack.manifest_sha256.clone(),
                archive_sha256: pack.archive_sha256.clone(),
                publisher_fingerprint: pack.publisher_fingerprint.clone(),
            }),
            installed_by: InstalledBy::Person,
            card_id: None,
            set_at_ms: 100,
        };
        let mut base = root.exact_pin();
        base.name = BASE.into();
        base.role = Some(MemoryRole::Base);
        base.root = false;
        base.range = None;
        let plugin = crate::catalog_install_target::tests::pin(PLUGIN);
        let initial = InstallSelection {
            closure: vec![base, root.exact_pin(), plugin.exact_pin()],
            pins: vec![root.clone(), plugin],
            ..Default::default()
        };

        // Journal: install pins, a historical catalog.pin row, project-pack
        // writes, a cutover, and a removal of the plugin from every use.
        crate::catalog_install_target::tests::replace(&f.store, initial.clone(), "pins-1");
        let historical = json!({"op":"catalog.pin","agent_id":"agent_0000000000000001","pins":[],"pin_digest":"historical"});
        f.store
            .apply_entry(
                "catalog.pin",
                &json!({"entry":historical}).to_string(),
                "test",
                None,
                |_| Ok(()),
            )
            .unwrap();
        f.store
            .with_principal("test")
            .set_project_pack_for_test(json!({
                "op":"project_pack.set","project_id":PROJECT,"pack":pack,"set_at_ms":110,"set_by":"direct"
            }))
            .unwrap();
        f.store
            .with_principal("test")
            .set_project_pack_for_test(json!({
                "op":"project_pack.set","project_id":"pj-named-pack","package":{"name":PACK},"set_at_ms":115,"set_by":"direct"
            }))
            .unwrap();

        let cutover_plan = f.store.catalog_cutover_inputs().unwrap();
        f.store
            .with_principal("entorhinal")
            .write_catalog_cutover(
                &cutover_plan,
                initial,
                &BTreeSet::from([PACK.to_owned()]),
                200,
            )
            .unwrap();
        assert_eq!(f.store.catalog_legacy_pack_count().unwrap(), 0);

        let after_remove = InstallSelection {
            closure: f
                .store
                .catalog_install_selection()
                .unwrap()
                .closure
                .into_iter()
                .filter(|pin| pin.name != PLUGIN)
                .collect(),
            pins: vec![root],
            ..Default::default()
        };
        let remove_inputs = f
            .store
            .catalog_remove_inputs(&after_remove, Membership::Local(None))
            .unwrap();
        let remove_plan = Plan::new(PLUGIN, &remove_inputs, &after_remove, vec![]);
        f.store
            .with_principal("test")
            .catalog_remove_from_all(
                Checked {
                    request: Request {
                        package: PLUGIN.into(),
                        plan_digest: remove_plan.plan_digest.clone(),
                    },
                    key: "remove-plugin",
                    request_digest: "fixture",
                    inputs: remove_inputs,
                    plan: remove_plan,
                    selection: after_remove,
                    membership: Membership::Local(None),
                },
                400,
            )
            .unwrap();
        assert_eq!(f.store.catalog_install_selection().unwrap().pins.len(), 1);
        assert!(
            f.store.verify().unwrap().ok,
            "journal verifies before rebuild"
        );

        // Machine-local install state after the journal entries: a non-zero
        // marker revision with an error code, a pending proof that replay's
        // prune_missing_proof would drop (not in the install lock or pins), and
        // a source failure replay's advance_marker would delete.
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE catalog_install_marker SET revision=73,error_code='publisher_trust_required' WHERE id=1",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO catalog_install_pending_proof VALUES(1,'@example/removed-plugin','1.0.0','card-pending-1')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO catalog_install_source_failure VALUES(1,'stale-pin-digest','stale-incarnation-digest','{\"code\":\"source_hash_mismatch\"}')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();

        let marker = || {
            f.store
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT id,revision,error_code FROM catalog_install_marker",
                        [],
                        |r| {
                            Ok((
                                r.get::<_, i64>(0)?,
                                r.get::<_, i64>(1)?,
                                r.get::<_, Option<String>>(2)?,
                            ))
                        },
                    )
                })
                .unwrap()
        };
        let proof = || {
            f.store
                .db
                .with_conn(|c| {
                    c.prepare(
                        "SELECT slot,name,version,card_id FROM catalog_install_pending_proof",
                    )?
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
        };
        let failures = || {
            f.store
                .db
                .with_conn(|c| {
                    c.prepare(
                        "SELECT slot,pin_digest,incarnation_digest,detail FROM catalog_install_source_failure",
                    )?
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
        };

        let marker_before = marker();
        let proof_before = proof();
        let failures_before = failures();
        assert_eq!(
            marker_before,
            (1, 73, Some("publisher_trust_required".into()))
        );
        assert_eq!(proof_before.len(), 1);
        assert_eq!(failures_before.len(), 1);

        let rebuilt = f.store.rebuild().unwrap();
        assert!(
            rebuilt.replay.ok,
            "rebuild reproduces derived tables: {rebuilt:?}"
        );

        assert_eq!(marker(), marker_before, "catalog_install_marker changed");
        assert_eq!(
            proof(),
            proof_before,
            "catalog_install_pending_proof changed"
        );
        assert_eq!(failures(), failures_before, "source failure changed");
        let verified = f.store.verify().unwrap();
        assert!(verified.ok, "{verified:?}");
    }

    #[test]
    fn every_effectful_mutation_advances_generation_and_every_noop_does_not() {
        let f = Fixture::new("i8");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        let g = f.store.generation().unwrap();
        let noop = f
            .store
            .register(RegisterRequest {
                project_id: Some("pj-p".into()),
                name: "pj-p".into(),
                roots: vec![root],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&noop)["generation"], g);
        let assigned = f
            .store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&assigned)["generation"], g + 1);
        let noassign = f
            .store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(result(&noassign)["generation"], g + 1);
    }

    /// The generation must never decrease, and must never hand the same value to
    /// two different states, across a journal replay.
    ///
    /// This is an invariant rather than an implementation detail because
    /// consumers outside this module use the generation to decide whether
    /// something minted against an earlier identity snapshot is still valid. A
    /// generation that repeated after a replay would re-validate a stale
    /// assertion silently: nothing would error, and the holder would speak with
    /// authority it no longer has. So replay has to preserve the value AND leave
    /// the next mutation issuing a seq above every value ever issued, which is
    /// the part a reader cannot verify from `MAX(seq)` alone.
    #[test]
    fn generation_never_decreases_or_repeats_across_a_journal_replay() {
        let f = Fixture::new("generation-replay");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                ..Default::default()
            })
            .unwrap();
        let before = f.store.generation().unwrap();
        assert!(before > 0, "the fixture must have advanced the generation");

        assert_eq!(
            f.store.rebuild().unwrap().generation,
            before,
            "replay must not move the generation"
        );
        assert_eq!(
            f.store.generation().unwrap(),
            before,
            "the generation after replay must be the one replay reported"
        );

        // The claim that matters: the next effectful mutation must issue a value
        // ABOVE everything already issued, so no post-replay state can wear a
        // generation an earlier state already wore.
        let after = f
            .store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w2".into(),
                ..Default::default()
            })
            .unwrap();
        let next = result(&after)["generation"].as_i64().unwrap();
        assert!(
            next > before,
            "a mutation after replay must advance past every earlier generation, got {next} after {before}"
        );

        // And a second replay from the longer journal is still stable.
        assert_eq!(
            f.store.rebuild().unwrap().generation,
            next,
            "replay must stay stable once the journal has grown"
        );
    }
}

#[cfg(test)]
mod adversarial_tests {
    use super::tests::*;
    use super::*;
    use std::{fs, path::PathBuf};

    #[test]
    fn ancestry_rejects_both_directions_and_workspace_i2() {
        let f = Fixture::new("ancestry");
        let tree = f.dir("tree");
        let child = PathBuf::from(&tree).join("child");
        fs::create_dir_all(&child).unwrap();
        let child = RegistryStore::canonical_mutation_root(child.to_str().unwrap()).unwrap();
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-foreign".into()),
                name: "pj-foreign".into(),
                derived_root_parents: vec![tree.clone()],
                ..Default::default()
            })
            .unwrap();
        code(
            f.store
                .register(RegisterRequest {
                    project_id: Some("pj-late".into()),
                    name: "pj-late".into(),
                    roots: vec![child],
                    ..Default::default()
                })
                .unwrap_err(),
            "root_under_foreign_derived_parent",
        );
        let root2 = f.dir("root2");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-root-owner".into()),
                name: "pj-root-owner".into(),
                roots: vec![root2.clone()],
                ..Default::default()
            })
            .unwrap();
        let parent2 = root2.clone();
        code(
            f.store
                .register(RegisterRequest {
                    project_id: Some("pj-parent-owner".into()),
                    name: "pj-parent-owner".into(),
                    derived_root_parents: vec![parent2],
                    ..Default::default()
                })
                .unwrap_err(),
            "derived_parent_contains_foreign_root",
        );
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-foreign".into(),
                workspace_id: "w1".into(),
                ..Default::default()
            })
            .unwrap();
        // A SECOND ASSIGNMENT MOVES THE PROJECT; it does not violate I2.
        //
        // This asserted `workspace_conflict` and was named for I2, but refusing
        // a move never enforced I2 -- the primary key on project_workspace
        // does, and it holds equally after a move because the project still
        // belongs to exactly one workspace. The refusal was a separate
        // immutability rule that I2 did not require, and it left a user who
        // filed a project in the wrong workspace with no way to correct it.
        //
        // The spec's "I2 is never auto-resolved by preference" is scoped to
        // seed_import, where one project is claimed by several workspaces at
        // once and the importer has no basis to choose. An explicit
        // assign_workspace is the operator stating the preference, which is the
        // case that clause exists to defer to.
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-foreign".into(),
                workspace_id: "w2".into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            f.store.enumerate(Some("w2")).unwrap().projects.len(),
            1,
            "explicit re-assignment must move the project"
        );
    }

    #[test]
    fn seed_import_home_guard_excludes_by_default_and_flag_disables() {
        let f = Fixture::new("seed-home");
        let home = f.dir("home");
        let homes = SeedHomes {
            home: Some(&home),
            ..Default::default()
        };
        let live = f.dir("normal-project");
        let build = |exclude: bool| SeedImportRequest {
            source: "mc".into(),
            request_key: None,
            actor: None,
            exclude_home_scoped: exclude,
            payload: SeedPayload {
                pairs: vec![
                    SeedPair {
                        canonical_root: home.clone(),
                        mc_identity: "dir:home".into(),
                        identity_class: Some("dir".into()),
                        ..Default::default()
                    },
                    SeedPair {
                        canonical_root: live.clone(),
                        mc_identity: "git:cccc".into(),
                        identity_class: Some("git".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        };
        // Default: $HOME row skips with home_scoped provenance, normal row mints.
        let out = f
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(build(true), 10, homes)
            .unwrap();
        let v = result(&out);
        let entries = v["report"].as_array().unwrap();
        assert!(
            entries
                .iter()
                .any(|e| e["kind"] == "skipped" && e["reason"] == "home_scoped"),
            "$HOME root must skip with home_scoped provenance"
        );
        assert!(f.store.resolve(&live).is_ok());
        let gone = f.store.resolve_project_id(&seed_id("dir:home")).unwrap();
        assert!(gone.gone, "$HOME group must not mint under the guard");
        // Contrastive: guard off (stress runs) imports the row.
        let f2 = Fixture::new("seed-home-off");
        let out2 = f2
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(build(false), 10, homes)
            .unwrap();
        let v2 = result(&out2);
        assert!(
            !v2["report"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["reason"] == "home_scoped"),
            "guard off must not skip"
        );
        let minted = f2.store.resolve_project_id(&seed_id("dir:home")).unwrap();
        assert!(!minted.gone, "guard off mints the $HOME project");
    }

    #[test]
    fn seed_import_skips_dead_roots_with_provenance() {
        let f = Fixture::new("seed-dead");
        let live = f.dir("alive");
        let dead = format!("{}/long-gone-worktree", f.root.display());
        let out = f
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(
                SeedImportRequest {
                    source: "mc".into(),
                    request_key: None,
                    actor: None,
                    exclude_home_scoped: true,
                    payload: SeedPayload {
                        pairs: vec![
                            SeedPair {
                                canonical_root: live.clone(),
                                mc_identity: "git:aaaa".into(),
                                identity_class: Some("git".into()),
                                ..Default::default()
                            },
                            SeedPair {
                                canonical_root: dead.clone(),
                                mc_identity: "git:aaaa".into(),
                                identity_class: Some("git".into()),
                                ..Default::default()
                            },
                            SeedPair {
                                canonical_root: format!("{dead}-2"),
                                mc_identity: "git:bbbb".into(),
                                identity_class: Some("git".into()),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    },
                },
                10,
                crate::SeedHomes::default(),
            )
            .unwrap();
        let v = result(&out);
        let entries = v["report"].as_array().unwrap();
        let skipped: Vec<_> = entries
            .iter()
            .filter(|e| e["kind"] == "skipped" && e["reason"] == "missing")
            .collect();
        assert_eq!(skipped.len(), 2, "both dead roots skip with provenance");
        // The all-dead identity mints nothing; the survivor identity minted with its live root.
        assert!(f.store.resolve(&live).is_ok());
        let gone = f.store.resolve_project_id(&seed_id("git:bbbb")).unwrap();
        assert!(gone.gone, "all-dead group must not mint a project");
        // Journal payload records survivors only: rebuild works with dead paths still absent.
        f.store.rebuild().unwrap();
        assert!(f.store.resolve(&live).is_ok());
    }

    #[test]
    fn seed_import_records_alias_occupied_identity_class_and_multi_workspace() {
        let f = Fixture::new("seed-adversarial");
        let root = f.dir("root");
        let occupied = seed_id("git:occupied");
        register(&f, &occupied, root.clone());
        let successor_root = f.dir("pj-successor");
        register(&f, "pj-successor", successor_root);
        f.store
            .remove(RemoveRequest {
                project_id: Some(occupied),
                successor_project_id: Some("pj-successor".into()),
                ..Default::default()
            })
            .unwrap();
        let a = f.dir("a");
        let b = f.dir("b");
        let request = SeedImportRequest {
            source: "mc".into(),
            payload: SeedPayload {
                pairs: vec![
                    SeedPair {
                        canonical_root: a.clone(),
                        mc_identity: "git:mix".into(),
                        identity_class: Some("git".into()),
                        ..Default::default()
                    },
                    SeedPair {
                        canonical_root: a.clone(),
                        mc_identity: "dir:mix".into(),
                        identity_class: Some("dir".into()),
                        ..Default::default()
                    },
                    SeedPair {
                        canonical_root: b.clone(),
                        mc_identity: "git:occupied".into(),
                        identity_class: Some("git".into()),
                        ..Default::default()
                    },
                ],
                members: vec![
                    SeedMember {
                        mc_identity: "git:mix".into(),
                        workspace_id: "w1".into(),
                    },
                    SeedMember {
                        mc_identity: "git:mix".into(),
                        workspace_id: "w2".into(),
                    },
                ],
                workspaces: vec![
                    SeedWorkspace {
                        workspace_id: "w1".into(),
                        name: "one".into(),
                    },
                    SeedWorkspace {
                        workspace_id: "w2".into(),
                        name: "two".into(),
                    },
                ],
                ..Default::default()
            },
            ..Default::default()
        };
        let out = result(
            &f.store
                .with_principal("entorhinal")
                .seed_import_at_against(request, 10, crate::SeedHomes::default())
                .unwrap(),
        );
        let kinds = out["report"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["kind"].as_str())
            .collect::<Vec<_>>();
        assert!(kinds.contains(&"identity_class_precedence"));
        assert!(kinds.contains(&"alias_occupied"));
        assert!(kinds.contains(&"multi_workspace"));
    }
}

#[cfg(test)]
mod audit_fix_tests {
    use super::tests::Fixture;
    use super::*;

    /// Audit finding (glm C1 / grok c3): a domain error surfaced by the action
    /// closure must ROLL BACK the whole transaction. with_conn_fenced commits
    /// on any Ok, so the old Ok(Err(_)) shape would have committed partial
    /// writes. Contrastive: the failing register (root conflict) must leave
    /// the journal length and generation untouched.
    #[test]
    fn domain_error_rolls_back_instead_of_committing_partial_state() {
        let f = Fixture::new("rollback");
        let store = &f.store;
        let root_a = f.dir("a");
        let root_b = f.dir("b");
        store
            .register(RegisterRequest {
                project_id: Some("pj-p1".into()),
                name: "one".into(),
                roots: vec![root_a.clone()],
                derived_root_parents: vec![],
                workspace_id: None,
                request_key: None,
                actor: None,
                label: None,
                domain: None,
            })
            .unwrap();
        let generation_before = store.generation().unwrap();
        // Second project claiming p1's root: domain error root_conflict.
        let err = store
            .register(RegisterRequest {
                project_id: Some("pj-p2".into()),
                name: "two".into(),
                roots: vec![root_a.clone()],
                derived_root_parents: vec![],
                workspace_id: None,
                request_key: Some("rk-conflict".into()),
                actor: None,
                label: None,
                domain: None,
            })
            .unwrap_err();
        assert!(matches!(err, RegistryError::Domain { ref code, .. } if code == "root_conflict"));
        // Nothing committed: generation unchanged, no journal row carries the
        // failed request_key, and p2 does not exist.
        assert_eq!(store.generation().unwrap(), generation_before);
        let resolved = store.resolve_project_id("pj-p2");
        assert!(
            resolved.is_err() || resolved.unwrap().gone,
            "failed register must not mint the project"
        );
        // The failed request_key must not be poisoned: a corrected retry with
        // the same key succeeds rather than serving a cached NULL.
        store
            .register(RegisterRequest {
                project_id: Some("pj-p2".into()),
                name: "two".into(),
                roots: vec![root_b],
                derived_root_parents: vec![],
                workspace_id: None,
                request_key: Some("rk-conflict".into()),
                actor: None,
                label: None,
                domain: None,
            })
            .unwrap();
    }

    /// Audit finding (glm C15): request_key idempotency must be scoped to the
    /// op kind — the same key on a DIFFERENT op must not serve the first op's
    /// cached reply.
    #[test]
    fn request_key_cache_is_op_scoped() {
        let f = Fixture::new("opscope");
        let store = &f.store;
        let root_a = f.dir("a");
        let blob = store
            .register(RegisterRequest {
                project_id: Some("pj-p1".into()),
                name: "one".into(),
                roots: vec![root_a],
                derived_root_parents: vec![],
                workspace_id: None,
                request_key: Some("shared-key".into()),
                actor: None,
                label: None,
                domain: None,
            })
            .unwrap();
        let registered: serde_json::Value = serde_json::from_slice(&blob).unwrap();
        assert_eq!(registered["result"]["projectId"], "pj-p1");
        // Same request_key, different op: typed refusal — never the other
        // op's cached reply (silent corruption) and never a raw UNIQUE
        // constraint error.
        let err = store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p1".into(),
                workspace_id: "w1".into(),
                workspace_name: None,
                request_key: Some("shared-key".into()),
                actor: None,
            })
            .unwrap_err();
        assert!(
            matches!(err, RegistryError::Domain { ref code, .. } if code == "request_key_reused_across_ops"),
            "cross-op key reuse must refuse typed, got: {err}"
        );
        // Contrastive: SAME op with the same key replays the cached reply.
        let replay = store
            .register(RegisterRequest {
                project_id: Some("pj-ignored".into()),
                name: "pj-ignored".into(),
                roots: vec![],
                derived_root_parents: vec![],
                workspace_id: None,
                request_key: Some("shared-key".into()),
                actor: None,
                label: None,
                domain: None,
            })
            .unwrap();
        let replayed: serde_json::Value = serde_json::from_slice(&replay).unwrap();
        assert_eq!(
            replayed["result"], registered["result"],
            "same-op replay must serve the cached reply byte-for-byte"
        );
    }
}

#[cfg(test)]
mod workspace_root_tests {
    use super::tests::*;
    use super::*;

    fn placed_project(f: &Fixture) -> String {
        let root = f.dir("pj-member");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-member".into()),
                name: "pj-member".into(),
                workspace_id: Some("ws".into()),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        root
    }

    fn set(f: &Fixture, workspace: &str, root: Option<&str>) -> Result<Vec<u8>, RegistryError> {
        f.store.set_workspace_root(SetWorkspaceRootRequest {
            workspace_id: workspace.into(),
            root: root.map(str::to_string),
            ..Default::default()
        })
    }

    fn journal_len(f: &Fixture) -> i64 {
        f.store.generation().unwrap()
    }

    #[test]
    fn a_set_root_reaches_resolve_and_enumerate_and_clearing_returns_null() {
        let f = Fixture::new("ws-root-set");
        let member = placed_project(&f);
        let before = f.store.resolve(&member).unwrap();
        assert_eq!(before.workspace_id.as_deref(), Some("ws"));
        assert_eq!(
            before.workspace_root, None,
            "no root until the operator sets one"
        );

        let root = f.dir("workspace-root");
        set(&f, "ws", Some(&root)).unwrap();
        assert_eq!(
            f.store.resolve(&member).unwrap().workspace_root.as_deref(),
            Some(root.as_str())
        );
        let listed = f.store.enumerate(None).unwrap();
        assert_eq!(listed.workspaces[0].root.as_deref(), Some(root.as_str()));

        set(&f, "ws", None).unwrap();
        assert_eq!(f.store.resolve(&member).unwrap().workspace_root, None);
    }

    /// The key is always on the wire, as null when unset, so a reader can tell
    /// "this entorhinal has no root to report" from "this entorhinal predates
    /// the field".
    #[test]
    fn the_reply_carries_the_key_even_when_null() {
        let f = Fixture::new("ws-root-wire");
        let member = placed_project(&f);
        let wire = serde_json::to_value(f.store.resolve(&member).unwrap()).unwrap();
        assert!(
            wire.as_object().unwrap().contains_key("workspaceRoot"),
            "{wire}"
        );
        assert!(wire["workspaceRoot"].is_null());
        let listed = serde_json::to_value(f.store.enumerate(None).unwrap()).unwrap();
        assert!(
            listed["workspaces"][0]
                .as_object()
                .unwrap()
                .contains_key("root"),
            "{listed}"
        );
    }

    #[test]
    fn refusals_are_named_and_write_nothing() {
        let f = Fixture::new("ws-root-refuse");
        placed_project(&f);
        let head = journal_len(&f);
        code(
            set(&f, "ws", Some("relative/dir")).unwrap_err(),
            "not_absolute",
        );
        code(
            set(
                &f,
                "ws",
                Some(f.root.join("missing-root").to_str().unwrap()),
            )
            .unwrap_err(),
            "root_not_found",
        );
        let file = Path::new(&f.dir("holder")).join("a-file");
        std::fs::write(&file, b"pj-x").unwrap();
        code(set(&f, "ws", file.to_str()).unwrap_err(), "not_a_directory");
        let root = f.dir("workspace-root");
        code(
            set(&f, "no-such-workspace", Some(&root)).unwrap_err(),
            "not_found",
        );
        assert_eq!(
            journal_len(&f),
            head,
            "a refused call must not reach the journal"
        );
    }

    #[test]
    fn setting_the_same_value_appends_nothing() {
        let f = Fixture::new("ws-root-noop");
        placed_project(&f);
        let root = f.dir("workspace-root");
        set(&f, "ws", Some(&root)).unwrap();
        let head = journal_len(&f);
        set(&f, "ws", Some(&root)).unwrap();
        assert_eq!(journal_len(&f), head);
    }

    /// The tables are a projection of the journal: a root that the live path
    /// sets and replay drops would silently vanish on the next `rebuild`.
    /// Replay must also reproduce the LAST value, and must not re-read disk,
    /// so a root directory removed after it was set still rebuilds to it.
    /// Placement made at registration survives a rebuild. Replay of
    /// `register` used to skip the workspace, so every project placed that way
    /// came back unplaced, with nothing reporting a failure.
    #[test]
    fn rebuild_keeps_a_workspace_placement_made_at_registration() {
        let f = Fixture::new("ws-register-replay");
        let member = placed_project(&f);
        f.store.rebuild().unwrap();
        assert_eq!(
            f.store.resolve(&member).unwrap().workspace_id.as_deref(),
            Some("ws")
        );
    }

    #[test]
    fn rebuild_reproduces_the_last_root_without_rereading_disk() {
        let f = Fixture::new("ws-root-replay");
        let member = placed_project(&f);
        let first = f.dir("first-root");
        let last = f.dir("last-root");
        set(&f, "ws", Some(&first)).unwrap();
        set(&f, "ws", Some(&last)).unwrap();
        std::fs::remove_dir(&last).unwrap();
        f.store.rebuild().unwrap();
        assert_eq!(
            f.store.resolve(&member).unwrap().workspace_root.as_deref(),
            Some(last.as_str())
        );

        set(&f, "ws", None).unwrap();
        f.store.rebuild().unwrap();
        assert_eq!(f.store.resolve(&member).unwrap().workspace_root, None);
    }
}

#[cfg(test)]
mod project_replay_tests {
    use super::{tests::*, *};
    use rusqlite::types::Value as SqlValue;

    fn projection(f: &Fixture) -> BTreeMap<&'static str, Vec<Vec<SqlValue>>> {
        f.store
            .db
            .with_conn(|conn| {
                let mut tables = BTreeMap::new();
                for table in [
                    "project",
                    "project_root",
                    "project_alias",
                    "derived_root_parent",
                    "project_workspace",
                    "workspace_member",
                    "workspace",
                    "agent",
                    "agent_name_claim",
                ] {
                    let columns = conn
                        .prepare(&format!("SELECT * FROM {table}"))?
                        .column_count();
                    let order = (1..=columns)
                        .map(|n| n.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let mut stmt =
                        conn.prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))?;
                    let rows = stmt
                        .query_map([], |row| {
                            (0..columns)
                                .map(|n| row.get(n))
                                .collect::<rusqlite::Result<Vec<SqlValue>>>()
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    tables.insert(table, rows);
                }
                Ok(tables)
            })
            .unwrap()
    }

    fn assert_rebuild_preserves_projection(f: &Fixture) {
        // Read the actual tables, including provenance and timestamps, rather
        // than a resolve reply that could hide an extra project or lost alias.
        let before = projection(f);
        let fleet = f.store.agent_fleet_identity(None, "replay-test").unwrap();
        let generation = f.store.generation().unwrap();
        assert_eq!(f.store.rebuild().unwrap().generation, generation);
        let after = projection(f);
        for (table, rows) in before {
            assert_eq!(rows, after[table], "rebuild changed {table}");
        }
        assert_eq!(
            fleet,
            f.store.agent_fleet_identity(None, "replay-test").unwrap(),
            "rebuild changed fleet identity"
        );
        // A head imported onto an unplaced project is reported as off its
        // placement until a placement carries it or the correction runs; the
        // operations here leave it unplaced, so that is the only mismatch.
        let verified = f.store.verify().unwrap();
        assert!(verified.replay.ok, "{verified:?}");
        assert!(
            verified
                .mismatches
                .iter()
                .all(|m| m.starts_with("agent_claim_off_placement:")),
            "{verified:?}"
        );
    }

    fn bind_live_head(f: &Fixture, project: &str) {
        let placed = f
            .store
            .db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM project_workspace WHERE project_id=?1)",
                    [project],
                    |r| r.get::<_, bool>(0),
                )
            })
            .unwrap();
        let path = f.root.join("core-head.db");
        let source = rusqlite::Connection::open(&path).unwrap();
        for migration in [
            include_str!("../tests/fixtures/core-agent-migrations/076_agent_registry.sql"),
            include_str!("../tests/fixtures/core-agent-migrations/080_agent_github_identity.sql"),
            include_str!("../tests/fixtures/core-agent-migrations/082_wake_delivery.sql"),
            include_str!("../tests/fixtures/core-agent-migrations/109_agent_generation.sql"),
            include_str!("../tests/fixtures/core-agent-migrations/112_agent_avatar.sql"),
            include_str!("../tests/fixtures/core-agent-migrations/126_agent_labels.sql"),
        ] {
            source.execute_batch(migration).unwrap();
        }
        // `agent.create` refuses a head whose project isn't in a workspace, so a
        // head bound to an unplaced project can only exist by being imported from
        // core, where it was created before its project lost its placement. Build
        // one through the real import so these cases cover that state too.
        if !placed {
            source.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES('agent_00001234','Head','test','head',?1,10,10)", [project]).unwrap();
            source.execute_batch("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('agent_00001234','workspace','historical','head','Head',10)").unwrap();
        }
        f.store
            .with_principal("reserved:prefrontal-core")
            .agent_import(
                json!({"snapshot_path":path,"request_key":"import-head"}),
                10,
            )
            .unwrap();
        if placed {
            f.store.with_principal("reserved:prefrontal-core").agent_mutation("agent.create", json!({"role":"head","project_id":project,"name":"Head","tag":"test","request_key":"create-head"}), 20).unwrap();
        }
        let snapshot = f.store.agent_snapshot().unwrap();
        assert_eq!(snapshot.agents.len(), 1);
        assert_eq!(snapshot.agents[0].role, "head");
        assert_eq!(snapshot.agents[0].status, "live");
        assert_eq!(snapshot.agents[0].project_id.as_deref(), Some(project));
        assert_eq!(snapshot.claims.len(), 1);
        let fleet = result(&f.store.agent_fleet_identity(None, "replay-test").unwrap());
        assert_eq!(fleet["agents"][0]["project"]["id"], project);
    }

    fn project_names(f: &Fixture) -> BTreeMap<String, String> {
        f.store
            .db
            .with_conn(|conn| {
                let mut stmt = conn.prepare("SELECT project_id,name FROM project")?;
                let rows = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect();
                rows
            })
            .unwrap()
    }

    fn seed(f: &Fixture, payload: SeedPayload) -> Value {
        result(
            &f.store
                .with_principal("entorhinal")
                .seed_import_at_against(
                    SeedImportRequest {
                        source: "mc".into(),
                        payload,
                        ..Default::default()
                    },
                    10,
                    crate::SeedHomes::default(),
                )
                .unwrap(),
        )
    }

    fn workspace(id: &str, name: &str) -> SeedWorkspace {
        SeedWorkspace {
            workspace_id: id.into(),
            name: name.into(),
        }
    }

    fn pair(root: &str, identity: &str) -> SeedPair {
        SeedPair {
            canonical_root: root.into(),
            mc_identity: identity.into(),
            ..Default::default()
        }
    }

    fn has_report(out: &Value, kind: &str) -> bool {
        out["report"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["kind"] == kind)
    }

    #[test]
    fn rebuild_upgrade_creates_project_with_workspace_placement() {
        let f = Fixture::new("replay-upgrade-workspace");
        let root = f.dir("root");
        f.store
            .upgrade_implicit(UpgradeImplicitRequest {
                implicit_id: implicit_project_id(&root),
                name: "Upgraded".into(),
                workspace_id: Some("w".into()),
                root: Some(root.clone()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            f.store.resolve(&root).unwrap().workspace_id.as_deref(),
            Some("w")
        );
        bind_live_head(&f, &f.store.resolve(&root).unwrap().project_id);
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_upgrade_renames_existing_project_without_changing_placement() {
        let f = Fixture::new("replay-upgrade-rename");
        let root = f.dir("root");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-p".into()),
                name: "Original".into(),
                roots: vec![root.clone()],
                workspace_id: Some("w".into()),
                ..Default::default()
            })
            .unwrap();
        f.store
            .upgrade_implicit(UpgradeImplicitRequest {
                implicit_id: implicit_project_id(&root),
                project_id: Some("pj-p".into()),
                name: "Renamed".into(),
                roots: vec![root.clone()],
                workspace_id: Some("w".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            project_names(&f),
            BTreeMap::from([("pj-p".into(), "Renamed".into())])
        );
        assert_eq!(
            f.store.resolve(&root).unwrap().workspace_id.as_deref(),
            Some("w")
        );
        bind_live_head(&f, "pj-p");
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_upgrade_workspace_only_noop_does_not_create_workspace() {
        let f = Fixture::new("replay-upgrade-noop");
        let root = f.dir("root");
        let req = UpgradeImplicitRequest {
            implicit_id: implicit_project_id(&root),
            project_id: Some("pj-p".into()),
            name: "Project".into(),
            roots: vec![root.clone()],
            ..Default::default()
        };
        f.store.upgrade_implicit(req.clone()).unwrap();
        let out = result(
            &f.store
                .upgrade_implicit(UpgradeImplicitRequest {
                    workspace_id: Some("w".into()),
                    ..req
                })
                .unwrap(),
        );
        assert_eq!(out["noop"], true);
        assert!(projection(&f)["workspace"].is_empty());
        assert!(projection(&f)["project_workspace"].is_empty());
        bind_live_head(&f, "pj-p");
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_register_root_inferred_rename_keeps_project_id() {
        let f = Fixture::new("replay-register-owner");
        let root = f.dir("root");
        let fresh = f.dir("fresh");
        register(&f, "pj-p", root.clone());
        let out = result(
            &f.store
                .register(RegisterRequest {
                    name: "Renamed".into(),
                    roots: vec![root, fresh],
                    ..Default::default()
                })
                .unwrap(),
        );
        assert_eq!(out["projectId"], "pj-p");
        assert_eq!(
            project_names(&f),
            BTreeMap::from([("pj-p".into(), "Renamed".into())])
        );
        bind_live_head(&f, "pj-p");
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_register_derived_parent_inferred_rename_keeps_project_id() {
        let f = Fixture::new("replay-register-parent");
        let parent = f.dir("parent");
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-p".into()),
                name: "Original".into(),
                derived_root_parents: vec![parent.clone()],
                ..Default::default()
            })
            .unwrap();
        let out = result(
            &f.store
                .register(RegisterRequest {
                    name: "Renamed".into(),
                    derived_root_parents: vec![parent],
                    ..Default::default()
                })
                .unwrap(),
        );
        assert_eq!(out["projectId"], "pj-p");
        assert_eq!(
            project_names(&f),
            BTreeMap::from([("pj-p".into(), "Renamed".into())])
        );
        bind_live_head(&f, "pj-p");
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_assign_workspace_uses_journaled_workspace_name() {
        let f = Fixture::new("replay-assign-name");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                workspace_name: Some("Team".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            projection(&f)["workspace"][0][1],
            SqlValue::Text("Team".into())
        );
        bind_live_head(&f, "pj-p");
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_renames_workspace_and_preserves_unchanged_workspace_timestamp() {
        let f = Fixture::new("replay-seed-workspace-name");
        seed(
            &f,
            SeedPayload {
                workspaces: vec![workspace("w", "Original"), workspace("unchanged", "Same")],
                ..Default::default()
            },
        );
        // Distinct journal times make a spurious update observable even when
        // these two seed calls happen within the same clock millisecond.
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("UPDATE registry_journal SET created_at=1", [])?;
                tx.execute("UPDATE workspace SET created_at=1,updated_at=1", [])?;
                Ok(())
            })
            .unwrap();
        seed(
            &f,
            SeedPayload {
                workspaces: vec![workspace("w", "Renamed"), workspace("unchanged", "Same")],
                pairs: vec![pair(&f.dir("seed-root"), "git:workspace-name")],
                members: vec![SeedMember {
                    mc_identity: "git:workspace-name".into(),
                    workspace_id: "w".into(),
                }],
                ..Default::default()
            },
        );
        assert_eq!(
            projection(&f)["workspace"][1][1],
            SqlValue::Text("Renamed".into())
        );
        bind_live_head(&f, &seed_id("git:workspace-name"));
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_project_name_prefers_payload_then_pair_then_root_basename() {
        let f = Fixture::new("replay-seed-project-names");
        let named = f.dir("payload-root");
        let paired = f.dir("pair-root");
        let unnamed = f.dir("basename");
        seed(
            &f,
            SeedPayload {
                pairs: vec![
                    SeedPair {
                        name: Some("Pair loses".into()),
                        ..pair(&named, "git:payload")
                    },
                    SeedPair {
                        name: Some("Pair wins".into()),
                        ..pair(&paired, "git:pair")
                    },
                    pair(&unnamed, "git:basename"),
                ],
                names: BTreeMap::from([("git:payload".into(), "Payload wins".into())]),
                ..Default::default()
            },
        );
        assert_eq!(
            project_names(&f),
            BTreeMap::from([
                (seed_id("git:payload"), "Payload wins".into()),
                (seed_id("git:pair"), "Pair wins".into()),
                (seed_id("git:basename"), "basename".into()),
            ])
        );
        bind_live_head(&f, &seed_id("git:payload"));
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_multi_workspace_preserves_an_imported_live_head() {
        let f = Fixture::new("replay-seed-multi-head");
        let root = f.dir("multi");
        let out = seed(
            &f,
            SeedPayload {
                pairs: vec![pair(&root, "git:multi")],
                workspaces: vec![workspace("w1", "One"), workspace("w2", "Two")],
                members: vec![
                    SeedMember {
                        mc_identity: "git:multi".into(),
                        workspace_id: "w1".into(),
                    },
                    SeedMember {
                        mc_identity: "git:multi".into(),
                        workspace_id: "w2".into(),
                    },
                ],
                ..Default::default()
            },
        );
        assert!(has_report(&out, "multi_workspace"));
        assert_eq!(f.store.resolve(&root).unwrap().workspace_id, None);
        bind_live_head(&f, &seed_id("git:multi"));
        let fleet = result(&f.store.agent_fleet_identity(None, "replay-test").unwrap());
        assert!(fleet["agents"][0].get("workspace").is_none());
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_multi_workspace_stays_unplaced_and_duplicate_claim_is_single() {
        let f = Fixture::new("replay-seed-multi-workspace");
        let multi = f.dir("multi");
        let single = f.dir("single");
        let out = seed(
            &f,
            SeedPayload {
                pairs: vec![pair(&multi, "git:multi"), pair(&single, "git:single")],
                workspaces: vec![workspace("w1", "One"), workspace("w2", "Two")],
                members: vec![
                    SeedMember {
                        mc_identity: "git:multi".into(),
                        workspace_id: "w1".into(),
                    },
                    SeedMember {
                        mc_identity: "git:multi".into(),
                        workspace_id: "w2".into(),
                    },
                    SeedMember {
                        mc_identity: "git:single".into(),
                        workspace_id: "w1".into(),
                    },
                    SeedMember {
                        mc_identity: "git:single".into(),
                        workspace_id: "w1".into(),
                    },
                ],
                ..Default::default()
            },
        );
        assert!(has_report(&out, "multi_workspace"));
        assert_eq!(f.store.resolve(&multi).unwrap().workspace_id, None);
        assert_eq!(
            f.store.resolve(&single).unwrap().workspace_id.as_deref(),
            Some("w1")
        );
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_alias_occupied_does_not_create_project() {
        let f = Fixture::new("replay-seed-alias-occupied");
        let id = seed_id("git:occupied");
        register(&f, &id, f.dir("old"));
        register(&f, "pj-successor", f.dir("pj-successor"));
        f.store
            .remove(RemoveRequest {
                project_id: Some(id),
                successor_project_id: Some("pj-successor".into()),
                ..Default::default()
            })
            .unwrap();
        let out = seed(
            &f,
            SeedPayload {
                pairs: vec![pair(&f.dir("fresh"), "git:occupied")],
                // An effectful workspace write ensures the skipped observation is
                // journaled and reaches replay instead of only testing a live noop.
                workspaces: vec![workspace("w", "Team")],
                ..Default::default()
            },
        );
        assert!(has_report(&out, "alias_occupied"));
        assert_eq!(out["noop"], false);
        assert_eq!(
            project_names(&f),
            BTreeMap::from([("pj-successor".into(), "pj-successor".into())])
        );
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_conflicted_root_is_skipped_per_root_not_per_identity() {
        let f = Fixture::new("replay-seed-conflicted-root");
        let conflict = f.dir("conflict");
        let fresh = f.dir("fresh");
        let out = seed(
            &f,
            SeedPayload {
                pairs: vec![
                    pair(&conflict, "git:a"),
                    pair(&conflict, "git:b"),
                    pair(&fresh, "git:a"),
                ],
                ..Default::default()
            },
        );
        assert!(has_report(&out, "conflicted"));
        assert_eq!(
            project_names(&f),
            BTreeMap::from([(seed_id("git:a"), "fresh".into())])
        );
        assert_eq!(projection(&f)["project_root"].len(), 1);
        assert_eq!(projection(&f)["project_root"][0][0], SqlValue::Text(fresh));
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_minted_id_occupied_does_not_bind_observation() {
        let f = Fixture::new("replay-seed-id-occupied");
        let id = seed_id("git:occupied");
        register(&f, &id, f.dir("owned"));
        let out = seed(
            &f,
            SeedPayload {
                pairs: vec![pair(&f.dir("fresh"), "git:occupied")],
                workspaces: vec![workspace("w", "Team")],
                ..Default::default()
            },
        );
        assert!(has_report(&out, "conflicted"));
        assert_eq!(project_names(&f), BTreeMap::from([(id.clone(), id)]));
        assert_eq!(projection(&f)["project_root"].len(), 1);
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_seed_identity_class_precedence_is_per_root() {
        for (identity, class) in [("git:winner", None), ("opaque-winner", Some("git"))] {
            let f = Fixture::new("replay-seed-precedence");
            let mixed = f.dir("mixed");
            let directory = f.dir("directory");
            let out = seed(
                &f,
                SeedPayload {
                    pairs: vec![
                        SeedPair {
                            identity_class: class.map(String::from),
                            ..pair(&mixed, identity)
                        },
                        SeedPair {
                            identity_class: Some("dir".into()),
                            ..pair(&mixed, "dir:loser")
                        },
                        SeedPair {
                            identity_class: Some("dir".into()),
                            ..pair(&directory, "dir:loser")
                        },
                    ],
                    ..Default::default()
                },
            );
            assert!(has_report(&out, "identity_class_precedence"));
            assert_eq!(
                project_names(&f),
                BTreeMap::from([
                    (seed_id(identity), "mixed".into()),
                    (seed_id("dir:loser"), "directory".into()),
                ])
            );
            assert_rebuild_preserves_projection(&f);
        }
    }

    #[test]
    fn rebuild_seed_rejoined_project_without_new_roots_does_not_place_or_rename() {
        let f = Fixture::new("replay-seed-rejoined");
        let root = f.dir("root");
        seed(
            &f,
            SeedPayload {
                pairs: vec![pair(&root, "git:one")],
                ..Default::default()
            },
        );
        let out = seed(
            &f,
            SeedPayload {
                pairs: vec![SeedPair {
                    name: Some("Not applied".into()),
                    ..pair(&root, "git:one")
                }],
                workspaces: vec![workspace("w", "Team")],
                members: vec![SeedMember {
                    mc_identity: "git:one".into(),
                    workspace_id: "w".into(),
                }],
                ..Default::default()
            },
        );
        assert!(has_report(&out, "rejoined"));
        assert_eq!(out["noop"], false);
        assert_eq!(
            project_names(&f),
            BTreeMap::from([(seed_id("git:one"), "root".into())])
        );
        assert_eq!(f.store.resolve(&root).unwrap().workspace_id, None);
        assert_rebuild_preserves_projection(&f);
    }

    #[test]
    fn rebuild_legacy_request_only_rows_apply_live_rules_without_disk_or_cached_replies() {
        let f = Fixture::new("replay-legacy-requests");
        let root = f.dir("root");
        register(&f, "pj-p", root.clone());
        f.store
            .register(RegisterRequest {
                name: "Inferred rename".into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        f.store
            .upgrade_implicit(UpgradeImplicitRequest {
                implicit_id: implicit_project_id(&root),
                project_id: Some("pj-p".into()),
                name: "Upgraded rename".into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        f.store
            .assign_workspace(AssignWorkspaceRequest {
                project_id: "pj-p".into(),
                workspace_id: "w".into(),
                workspace_name: Some("Team".into()),
                ..Default::default()
            })
            .unwrap();
        let seeded_root = f.dir("seeded");
        seed(
            &f,
            SeedPayload {
                pairs: vec![SeedPair {
                    name: Some("Seeded name".into()),
                    ..pair(&seeded_root, "git:seeded")
                }],
                workspaces: vec![workspace("w", "Renamed team")],
                ..Default::default()
            },
        );
        // Legacy journals contain request bodies, not precomputed projection
        // decisions. Remove envelopes and cached replies to pin that contract.
        f.store.db.with_conn_fenced(|tx| {
            let mut stmt = tx.prepare("SELECT seq,payload_json FROM registry_journal")?;
            let rows = stmt.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            for (seq, payload) in rows {
                let value: Value = serde_json::from_str(&payload).unwrap();
                let request = value.get("request").unwrap_or(&value);
                tx.execute("UPDATE registry_journal SET payload_json=?1,response_json=NULL WHERE seq=?2",
                    params![serde_json::to_string(request).unwrap(), seq])?;
            }
            Ok(())
        }).unwrap();
        std::fs::remove_dir(&root).unwrap();
        std::fs::remove_dir(&seeded_root).unwrap();
        assert_eq!(
            project_names(&f),
            BTreeMap::from([
                ("pj-p".into(), "Upgraded rename".into()),
                (seed_id("git:seeded"), "Seeded name".into()),
            ])
        );
        assert_rebuild_preserves_projection(&f);
    }
}

#[cfg(test)]
pub(crate) mod path_identity_tests {
    use super::tests::{result, Fixture};
    use super::*;
    use std::fs;

    fn homes(home: &str) -> SeedHomes<'_> {
        SeedHomes {
            home: Some(home),
            ..Default::default()
        }
    }

    fn request(roots: &[&str], exclude_home_scoped: bool) -> SeedImportRequest {
        SeedImportRequest {
            source: "mc".into(),
            exclude_home_scoped,
            payload: SeedPayload {
                pairs: roots
                    .iter()
                    .enumerate()
                    .map(|(i, root)| SeedPair {
                        canonical_root: (*root).into(),
                        mc_identity: format!("dir:{i}"),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn check(root: &str, homes: SeedHomes<'_>) -> bool {
        is_home_scoped_against(
            root,
            homes.home,
            homes.userprofile,
            homes.xdg_config,
            homes.xdg_data,
        )
        .unwrap()
    }

    fn reason(f: &Fixture, root: &str, homes: SeedHomes<'_>) -> String {
        let bytes = f
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(request(&[root], true), 10, homes)
            .unwrap();
        result(&bytes)["report"][0]["reason"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[test]
    fn home_matching_is_component_wise_and_keeps_xdg_homes() {
        let f = Fixture::new("home-components");
        let home = f.dir("home");
        let config = f.dir("relocated/config");
        let data = f.dir("other/data");
        let homes = SeedHomes {
            home: Some(&home),
            xdg_config: Some(&config),
            xdg_data: Some(&data),
            ..Default::default()
        };
        for root in [&home, &config, &data, f.root.to_str().unwrap()] {
            assert!(check(root, homes), "ancestor {root}");
        }
        for root in [
            format!("{home}-other"),
            format!("{config}-sibling"),
            format!("{data}-other"),
            Path::new(&home).join("child").to_str().unwrap().into(),
            f.root.join("relocat").to_str().unwrap().to_owned(),
        ] {
            assert!(!check(&root, homes), "not an ancestor {root}");
        }
        assert_eq!(reason(&f, &home, homes), "home_scoped");
        assert!(!check(
            &home,
            SeedHomes {
                home: Some(""),
                ..Default::default()
            }
        ));
        assert!(!check(
            &home,
            SeedHomes {
                home: Some("relative/home"),
                ..Default::default()
            }
        ));
        assert!(
            !check("", SeedHomes::default()),
            "an empty string is not a filesystem root"
        );
    }

    #[test]
    fn lexical_filesystem_roots_are_home_scoped() {
        #[cfg(unix)]
        let roots = ["/"];
        #[cfg(windows)]
        let roots = [r"C:\", r"D:\", r"\\server\share", r"\\?\C:\"];
        for root in roots {
            assert!(check(root, SeedHomes::default()), "lexical root {root}");
            let f = Fixture::new("lexical-root");
            assert_eq!(reason(&f, root, SeedHomes::default()), "home_scoped");
        }
    }

    #[test]
    fn missing_roots_match_only_home_ancestors() {
        let f = Fixture::new("home-missing");
        let ancestor = f.root.join("historical");
        let home = ancestor.join("home");
        let other = f.root.join("no/such/historical");
        let homes = homes(home.to_str().unwrap());
        assert!(check(ancestor.to_str().unwrap(), homes));
        assert!(!check(other.to_str().unwrap(), homes));
        assert_eq!(reason(&f, ancestor.to_str().unwrap(), homes), "home_scoped");
        assert_eq!(reason(&f, other.to_str().unwrap(), homes), "missing");
    }

    /// Reports a skipped test on the real stderr. libtest captures `eprintln!`
    /// for passing tests, so a skip printed that way would read as a plain pass
    /// that asserted nothing; a direct write shows in the suite output.
    pub(crate) fn report_skip(test: &str, reason: &str) {
        use std::io::Write;
        let _ = writeln!(std::io::stderr(), "SKIPPED {test}: {reason}");
    }

    /// Creates a directory symlink, or returns false when this Windows account
    /// lacks the symlink privilege (developer mode off and not elevated), after
    /// reporting the skip. Any other failure fails the test, so a broken setup
    /// never passes as an unsupported environment.
    pub(crate) fn symlink_dir(target: &Path, link: &Path, test: &str) -> bool {
        #[cfg(unix)]
        let outcome = std::os::unix::fs::symlink(target, link);
        #[cfg(windows)]
        let outcome = std::os::windows::fs::symlink_dir(target, link);
        if let Err(error) = outcome {
            // ERROR_PRIVILEGE_NOT_HELD: creating symlinks needs developer mode
            // or an elevated account on Windows.
            const PRIVILEGE_NOT_HELD: i32 = 1314;
            if cfg!(windows) && error.raw_os_error() == Some(PRIVILEGE_NOT_HELD) {
                report_skip(test, &format!("cannot create directory symlinks: {error}"));
                return false;
            }
            panic!("{test}: symlink failed: {error}");
        }
        true
    }

    #[test]
    fn home_guard_reduces_symlink_aliases() {
        let f = Fixture::new("home-symlink");
        let home = f.dir("real/home");
        let alias = f.root.join("alias");
        if !symlink_dir(
            Path::new(&home),
            &alias,
            "home_guard_reduces_symlink_aliases",
        ) {
            return;
        }
        let alias = alias.to_str().unwrap();
        assert!(check(alias, homes(&home)));
        assert!(check(&home, homes(alias)));
        assert_eq!(reason(&f, alias, homes(&home)), "home_scoped");
    }

    // Needs a case-insensitive filesystem. Linux volumes are case-sensitive by
    // default, so the test is ignored there; macOS and Windows default to
    // case-insensitive volumes and run it.
    #[cfg_attr(
        target_os = "linux",
        ignore = "needs a case-insensitive filesystem; Linux volumes are case-sensitive"
    )]
    #[test]
    fn home_guard_reduces_case_aliases_when_supported() {
        let f = Fixture::new("home-case");
        let home = f.dir("A");
        let alias = f.root.join("a");
        match fs::read_dir(&alias) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                report_skip(
                    "home_guard_reduces_case_aliases_when_supported",
                    "this volume is case-sensitive",
                );
                return;
            }
            Err(error) => panic!("reading the case alias failed: {error}"),
        }
        assert!(check(alias.to_str().unwrap(), homes(&home)));
        assert_eq!(
            reason(&f, alias.to_str().unwrap(), homes(&home)),
            "home_scoped"
        );
    }

    #[test]
    fn seed_non_absolute_roots_are_skipped_with_either_flag() {
        let f = Fixture::new("seed-relative");
        let existing = fs::read_dir(".")
            .unwrap()
            .map(Result::unwrap)
            .find(|entry| entry.file_type().unwrap().is_dir())
            .unwrap()
            .file_name()
            .into_string()
            .unwrap();
        assert!(Path::new(&existing).is_dir());
        for exclude in [false, true] {
            let req = request(&["", ".", "..", "C:", &existing], exclude);
            let bytes = f
                .store
                .with_principal("entorhinal")
                .seed_import_at_against(req, 10, SeedHomes::default())
                .unwrap();
            let report = result(&bytes);
            let report = report["report"].as_array().unwrap();
            assert_eq!(report.len(), 5);
            assert!(
                report.iter().all(|entry| entry["kind"] == "skipped"
                    && entry["reason"] == "canonicalization_failed"),
                "{report:?}"
            );
            assert!(f.store.enumerate(None).unwrap().projects.is_empty());
            assert_eq!(f.store.generation().unwrap(), 0);
        }
    }

    #[cfg(unix)]
    #[test]
    fn seed_root_reduction_error_is_canonicalization_failure() {
        let f = Fixture::new("seed-loop");
        let link = f.root.join("loop");
        std::os::unix::fs::symlink(&link, &link).unwrap();
        assert_eq!(
            reason(&f, link.to_str().unwrap(), SeedHomes::default()),
            "canonicalization_failed"
        );
    }

    #[cfg(target_os = "linux")]
    fn unicode_symlink(f: &Fixture, test: &str) -> String {
        use std::os::unix::ffi::OsStringExt;
        let bad = f.root.join(std::ffi::OsString::from_vec(vec![0xff]));
        // Linux filesystems store names as raw bytes, so this only fails when
        // the setup itself is broken; that must fail the test, not skip it.
        fs::create_dir(&bad).unwrap_or_else(|error| {
            panic!("{test}: creating a non-UTF-8 directory failed: {error}")
        });
        let link = f.root.join("unicode-link");
        std::os::unix::fs::symlink(&bad, &link).unwrap();
        link.to_str().unwrap().to_owned()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unreducible_home_refuses_before_any_journal_write() {
        let f = Fixture::new("home-unicode");
        let home = unicode_symlink(&f, "unreducible_home_refuses_before_any_journal_write");
        let root = f.dir("candidate");
        assert_eq!(f.store.generation().unwrap(), 0);
        let req = request(&[f.root.to_str().unwrap()], true);
        let error = f
            .store
            .with_principal("entorhinal")
            .seed_import_at_against(req, 10, homes(&home))
            .unwrap_err();
        assert!(error.to_string().starts_with("home_unreducible"), "{error}");
        assert!(
            error.to_string().contains(&home) && error.to_string().contains("path_not_unicode")
        );
        assert_eq!(f.store.generation().unwrap(), 0);
        assert!(f.store.enumerate(None).unwrap().projects.is_empty());
        f.store
            .with_principal("entorhinal")
            .seed_import_at_against(request(&[&root], false), 10, homes(&home))
            .unwrap();
        assert_eq!(f.store.enumerate(None).unwrap().projects.len(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn canonical_rejects_non_unicode_canonical_form() {
        let f = Fixture::new("canonical-unicode");
        let root = unicode_symlink(&f, "canonical_rejects_non_unicode_canonical_form");
        for error in [
            canonical(&root).unwrap_err(),
            RegistryStore::canonical_mutation_root(&root).unwrap_err(),
            RegistryStore::canonical_query_path(Path::new(&root)).unwrap_err(),
        ] {
            assert!(error.to_string().contains("path_not_unicode"), "{error}");
        }
        assert_eq!(
            reason(&f, &root, SeedHomes::default()),
            "canonicalization_failed"
        );
    }

    #[cfg(windows)]
    #[test]
    fn home_guard_consults_userprofile_and_other_volume_roots() {
        let f = Fixture::new("userprofile");
        let profile = f.dir("profiles/user");
        let homes = SeedHomes {
            userprofile: Some(&profile),
            ..Default::default()
        };
        assert!(check(f.root.to_str().unwrap(), homes));
        assert_eq!(reason(&f, f.root.to_str().unwrap(), homes), "home_scoped");
        for root in [r"C:\", r"D:\", r"\\server\share"] {
            assert!(check(
                root,
                SeedHomes {
                    home: Some(r"C:\Users\user"),
                    ..Default::default()
                }
            ));
        }
    }
}
