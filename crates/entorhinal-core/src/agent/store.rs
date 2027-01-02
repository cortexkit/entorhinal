use std::fmt;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    claims, decode_github_identity, journal, normalize_agent_name, validate_agent_avatar,
    validate_agent_labels, validate_agent_tag, validate_github_identity, validate_project_id,
    validate_workspace_id, AgentAvatar, AgentChangeEntry, AgentNameClaim, AgentRegistryError,
    GithubIdentity, NormalizedAgentName,
};
use crate::{mutations::Action, JournalWriter, RegistryError, RegistryStore};

const VAULT_PRINCIPAL: &str = "reserved:claustrum";

/// A refusal ready for the module's ErrorWithDetail envelope. Store errors are
/// kept distinct from unknown identities and domain refusals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentMutationError {
    pub code: String,
    pub message: String,
    pub detail: Option<Value>,
}

impl AgentMutationError {
    pub(crate) fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            detail: None,
        }
    }

    pub(crate) fn with_detail(mut self, detail: Value) -> Self {
        self.detail = Some(detail);
        self
    }
}

impl fmt::Display for AgentMutationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for AgentMutationError {}
impl From<AgentRegistryError> for AgentMutationError {
    fn from(error: AgentRegistryError) -> Self {
        Self::new(error.code(), error.to_string())
    }
}
impl From<RegistryError> for AgentMutationError {
    fn from(error: RegistryError) -> Self {
        match error {
            error if error.is_damaged() => Self::new(crate::store_damage::CODE, error.to_string()),
            RegistryError::Domain {
                code,
                message,
                detail,
            } => Self {
                code,
                message,
                detail,
            },
            _ => Self::new("storage_error", error.to_string()),
        }
    }
}
// Placement writes return `RegistryError`; a carry refusal keeps its detail
// (for example the holder of a name) so the serving layer can report it.
impl From<AgentMutationError> for RegistryError {
    fn from(error: AgentMutationError) -> Self {
        if error.code == crate::store_damage::CODE {
            return RegistryError::Store(cortexkit_store::StoreError::Damaged(error.message));
        }
        RegistryError::Domain {
            code: error.code,
            message: error.message,
            detail: error.detail,
        }
    }
}
impl From<rusqlite::Error> for AgentMutationError {
    fn from(error: rusqlite::Error) -> Self {
        if cortexkit_store::sqlite_error_is_damaged(&error) {
            Self::new(crate::store_damage::CODE, error.to_string())
        } else {
            Self::new("storage_error", error.to_string())
        }
    }
}

/// Both deployed id lengths are syntactically valid. Lookup still requires a
/// stored row, so a never-imported legacy id does not acquire an identity.
pub fn valid_agent_id(id: &str) -> bool {
    id.strip_prefix("agent_").is_some_and(|hex| {
        matches!(hex.len(), 8 | 16)
            && hex
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredAgentAvatar {
    pub genome: String,
    #[serde(rename = "type")]
    pub avatar_type: String,
    pub version: Option<i64>,
}

/// The identity snapshot/entry row is deliberately separate from core's digest:
/// it includes durable metadata and no runtime residence or persona state.
/// This unversioned journal row denies unknown fields. Future fields must be
/// `Option` with `#[serde(default)]`, or older rows will fail rebuild and feed decoding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRow {
    pub agent_id: String,
    pub name: String,
    pub name_version: i64,
    pub name_normalization_version: i64,
    pub tag: String,
    pub labels: Vec<String>,
    pub role: String,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
    pub avatar: Option<StoredAgentAvatar>,
    pub github_identity: Option<GithubIdentity>,
    pub status: String,
    pub merged_into: Option<String>,
    pub supervisor_agent_id: Option<String>,
    pub request_key: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub terminal_at_ms: Option<i64>,
    pub agent_generation: i64,
}

impl AgentRow {
    /// Stored rows use `retired`, but gone replies use core's `deleted` so
    /// existing clients see the terminal-state words they already decode.
    /// Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:992-1001.
    pub fn gone(&self) -> Option<Value> {
        match self.status.as_str() {
            "retired" => Some(json!({"reason":"deleted", "at":self.terminal_at_ms})),
            "merged" => Some(
                json!({"reason":"merged", "at":self.terminal_at_ms, "into_agent_id":self.merged_into}),
            ),
            _ => None,
        }
    }

    /// Keep core's digest keys `agent_id`, `name`, `name_version`, `tag`,
    /// `labels`, `role`, `created_at`, and optional `project_id`/`workspace_id`,
    /// adding the independent `agent_generation`. Leave out runtime fields
    /// `persona_ref`, `sleep`, `wake_policy_version`, `residence` and
    /// `reachability`: the identity store does not own that state.
    /// Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:950-989.
    pub fn digest(&self) -> Value {
        let mut value = json!({"agent_id":self.agent_id, "name":self.name,
            "name_version":self.name_version, "tag":self.tag, "labels":self.labels,
            "role":self.role, "created_at":self.created_at_ms, "agent_generation":self.agent_generation});
        if let Some(id) = &self.project_id {
            value["project_id"] = json!(id);
        }
        // A head or hiree stores no workspace (its workspace is its project's
        // placement), but it still echoes `workspace_id: null`, so the reply
        // keeps the key set clients already decode for these roles. Assistants
        // have never had the key and still omit it.
        if self.workspace_id.is_some() || matches!(self.role.as_str(), "head" | "hiree") {
            value["workspace_id"] = json!(self.workspace_id);
        }
        value
    }
}

fn decode_json<T: DeserializeOwned>(value: String) -> rusqlite::Result<T> {
    serde_json::from_str(&value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

/// The columns [`decode_row`] reads, in its order.
pub(super) const ROW_COLUMNS: &str = "agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,workspace_id,avatar_genome,avatar_type,avatar_version,github_identity_json,terminal_reason,merged_into,supervisor_agent_id,request_key,created_at_ms,updated_at_ms,terminal_at_ms,agent_generation";

pub(super) fn decode_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRow> {
    let genome: Option<String> = r.get(9)?;
    let avatar = match genome {
        Some(genome) => Some(StoredAgentAvatar {
            genome,
            avatar_type: r.get(10)?,
            version: r.get(11)?,
        }),
        None => None,
    };
    Ok(AgentRow {
        agent_id: r.get(0)?,
        name: r.get(1)?,
        name_version: r.get(2)?,
        name_normalization_version: r.get(3)?,
        tag: r.get(4)?,
        labels: decode_json(r.get(5)?)?,
        role: r.get(6)?,
        project_id: r.get(7)?,
        workspace_id: r.get(8)?,
        avatar,
        github_identity: r
            .get::<_, Option<String>>(12)?
            .map(decode_json)
            .transpose()?,
        status: r
            .get::<_, Option<String>>(13)?
            .unwrap_or_else(|| "live".into()),
        merged_into: r.get(14)?,
        supervisor_agent_id: r.get(15)?,
        request_key: r.get(16)?,
        created_at_ms: r.get(17)?,
        updated_at_ms: r.get(18)?,
        terminal_at_ms: r.get(19)?,
        agent_generation: r.get(20)?,
    })
}

pub(crate) fn load_row(conn: &Connection, id: &str) -> rusqlite::Result<Option<AgentRow>> {
    if !valid_agent_id(id) {
        return Ok(None);
    }
    conn.query_row(
        &format!("SELECT {ROW_COLUMNS} FROM agent WHERE agent_id=?1"),
        [id],
        decode_row,
    )
    .optional()
}

fn encoded<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn write_row(tx: &Transaction<'_>, row: &AgentRow) -> rusqlite::Result<()> {
    tx.execute("INSERT INTO agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,workspace_id,avatar_genome,avatar_type,avatar_version,github_identity_json,terminal_reason,merged_into,supervisor_agent_id,request_key,created_at_ms,updated_at_ms,terminal_at_ms,agent_generation) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21) ON CONFLICT(agent_id) DO UPDATE SET name=excluded.name,name_version=excluded.name_version,name_normalization_version=excluded.name_normalization_version,tag=excluded.tag,labels_json=excluded.labels_json,role=excluded.role,project_id=excluded.project_id,workspace_id=excluded.workspace_id,avatar_genome=excluded.avatar_genome,avatar_type=excluded.avatar_type,avatar_version=excluded.avatar_version,github_identity_json=excluded.github_identity_json,terminal_reason=excluded.terminal_reason,merged_into=excluded.merged_into,supervisor_agent_id=excluded.supervisor_agent_id,request_key=excluded.request_key,created_at_ms=excluded.created_at_ms,updated_at_ms=excluded.updated_at_ms,terminal_at_ms=excluded.terminal_at_ms,agent_generation=excluded.agent_generation",
        params![row.agent_id,row.name,row.name_version,row.name_normalization_version,row.tag,encoded(&row.labels)?,row.role,row.project_id,row.workspace_id,
            row.avatar.as_ref().map(|a| &a.genome),row.avatar.as_ref().map(|a| &a.avatar_type),row.avatar.as_ref().and_then(|a| a.version),
            row.github_identity.as_ref().map(encoded).transpose()?,if row.status == "live" {None} else {Some(&row.status)},
            row.merged_into,row.supervisor_agent_id,row.request_key,row.created_at_ms,row.updated_at_ms,row.terminal_at_ms,row.agent_generation])?;
    Ok(())
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    Assistant,
    WorkspaceHead,
    Head,
    Hiree,
}
impl Role {
    fn as_str(self) -> &'static str {
        match self {
            Self::Assistant => "assistant",
            Self::WorkspaceHead => "workspace_head",
            Self::Head => "head",
            Self::Hiree => "hiree",
        }
    }
}

// Refuse unknown request fields before a cached reply can be returned, so a
// reused request key cannot smuggle in fields that core would refuse.
// Source: prefrontal 873870be8 crates/prefrontal-core-module/src/agent_registry_ops.rs:580-628,631-646,685-693,722-732.
macro_rules! request {
    ($name:ident { $($field:ident : $ty:ty),* $(,)? }) => {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct $name { $($field:$ty,)* request_key:Option<String>, actor:Option<String> }
    };
}
request!(Create { role:Role, name:String, tag:String, project_id:Option<String>, workspace_id:Option<String>, supervisor_agent_id:Option<String>, avatar:Option<StoredAgentAvatar> });
request!(Rename {
    agent_id: String,
    name: String
});
request!(Tag {
    agent_id: String,
    tag: String
});
request!(Labels { agent:Option<String>, agent_id:Option<String>, labels:Vec<String> });
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Github {
    agent_id: String,
    // Value normally treats a missing field as null. Requiring deserialization
    // distinguishes an explicit clear from a malformed request with no edit.
    #[serde(deserialize_with = "required_value")]
    github_identity: Value,
    // Preconditions on the identity being replaced or cleared. They are checked
    // in the write transaction and never journaled.
    replace_app_id: Option<i64>,
    expected_app_id: Option<i64>,
    request_key: Option<String>,
    actor: Option<String>,
}
impl Github {
    /// Refuse a precondition that does not fit the requested identity, for
    /// every caller. `replace_app_id` guards binding an App and
    /// `expected_app_id` guards a clear.
    fn check_preconditions(
        &self,
        identity: Option<&GithubIdentity>,
    ) -> Result<(), AgentMutationError> {
        let invalid = |message| Err(AgentMutationError::new("invalid_request", message));
        if self.replace_app_id.is_some() && self.expected_app_id.is_some() {
            return invalid("replace_app_id and expected_app_id cannot be combined");
        }
        if let Some(app_id) = self.replace_app_id {
            if !matches!(identity, Some(GithubIdentity::App { .. })) {
                return invalid("replace_app_id requires an app github_identity");
            }
            if app_id <= 0 {
                return invalid("replace_app_id must be positive");
            }
        }
        if let Some(app_id) = self.expected_app_id {
            if identity.is_some() {
                return invalid("expected_app_id requires a null github_identity");
            }
            if app_id <= 0 {
                return invalid("expected_app_id must be positive");
            }
        }
        Ok(())
    }
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Supervisor {
    agent_id: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    supervisor_agent_id: Option<String>,
    request_key: Option<String>,
    actor: Option<String>,
}
fn required_value<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Value, D::Error> {
    Value::deserialize(deserializer)
}
request!(Dispose { agent_id: String });
request!(Merge {
    agent_id: String,
    into_agent_id: String
});

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Avatar {
    #[serde(rename = "agentId")]
    agent_id: String,
    genome: String,
    #[serde(rename = "type")]
    avatar_type: Option<String>,
    version: Option<i64>,
    #[serde(rename = "seedOnly", default)]
    seed_only: bool,
    request_key: Option<String>,
    actor: Option<String>,
}

enum Mutation {
    Create(Create),
    Rename(Rename),
    Tag(Tag),
    Labels(Labels),
    Avatar(Avatar),
    Github(Github, Option<GithubIdentity>),
    Supervisor(Supervisor),
    Dispose(Dispose),
    Merge(Merge),
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, AgentMutationError> {
    serde_json::from_value(params)
        .map_err(|error| AgentMutationError::new("invalid_request", error.to_string()))
}

struct RelayedHire {
    digest: String,
    agent_id: Option<String>,
}

fn take_hire_create(
    op: &str,
    params: &mut Value,
    principal: &str,
) -> Result<Option<RelayedHire>, AgentMutationError> {
    if op != "agent.create" || params.get("install").is_none() {
        return Ok(None);
    }
    if principal != "reserved:prefrontal" {
        return Err(AgentMutationError::new(
            "caller_forbidden",
            "create with install requires reserved:prefrontal",
        ));
    }
    let digest = crate::catalog_agent::hire_args_digest(params)?;
    let fields = params.as_object_mut().expect("install is an object member");
    let install = fields.remove("install").unwrap();
    if install.get("persona").is_some() {
        let _: crate::catalog_agent::HireAlready = decode(install)?;
    } else if crate::catalog_agent::CatalogHireReviewInstall::matches_shape(&install) {
        let _: crate::catalog_agent::CatalogHireReviewInstall = decode(install)?;
    } else {
        let install: crate::catalog_agent::CatalogHireInstall = decode(install)?;
        install.ask_id()?;
    }
    let agent_id = fields.remove("agent_id").map(decode).transpose()?;
    Ok(Some(RelayedHire { digest, agent_id }))
}

impl Mutation {
    fn decode(op: &str, params: Value) -> Result<Self, AgentMutationError> {
        Ok(match op {
            "agent.create" => Self::Create(decode(params)?),
            "agent.rename" => Self::Rename(decode(params)?),
            "agent.update_tag" => Self::Tag(decode(params)?),
            "agent.set_labels" => {
                let request: Labels = decode(params)?;
                match (request.agent.as_deref(), request.agent_id.as_deref()) {
                    (Some(id), None) | (None, Some(id)) if !id.is_empty() => (),
                    _ => {
                        return Err(AgentMutationError::new(
                            "invalid_request",
                            "agent.set_labels requires exactly one non-empty agent or agent_id",
                        ))
                    }
                }
                Self::Labels(request)
            }
            "agent.set_avatar" => Self::Avatar(decode(params)?),
            "agent.set_github_identity" => {
                let request: Github = decode(params)?;
                let identity = decode_github_identity(request.github_identity.clone())?;
                request.check_preconditions(identity.as_ref())?;
                Self::Github(request, identity)
            }
            super::SET_SUPERVISOR_OP => Self::Supervisor(decode(params)?),
            "agent.dispose" => Self::Dispose(decode(params)?),
            "agent.merge" => Self::Merge(decode(params)?),
            _ => return Err(AgentMutationError::new("unknown_method", op)),
        })
    }

    fn meta(&self) -> (&Option<String>, &Option<String>) {
        match self {
            Self::Create(r) => (&r.request_key, &r.actor),
            Self::Rename(r) => (&r.request_key, &r.actor),
            Self::Tag(r) => (&r.request_key, &r.actor),
            Self::Labels(r) => (&r.request_key, &r.actor),
            Self::Avatar(r) => (&r.request_key, &r.actor),
            Self::Github(r, _) => (&r.request_key, &r.actor),
            Self::Supervisor(r) => (&r.request_key, &r.actor),
            Self::Dispose(r) => (&r.request_key, &r.actor),
            Self::Merge(r) => (&r.request_key, &r.actor),
        }
    }

    /// The vault manages GitHub App identities only: it may bind an App, or
    /// clear a binding when it names the App it expects to remove.
    fn check_vault_request(&self) -> Result<(), AgentMutationError> {
        match self {
            Self::Github(_, Some(GithubIdentity::App { .. })) => Ok(()),
            Self::Github(request, None) if request.expected_app_id.is_some() => Ok(()),
            Self::Github(..) => Err(AgentMutationError::new(
                "caller_forbidden",
                "the Credential Vault can only set a GitHub App identity",
            )),
            _ => Ok(()),
        }
    }

    fn target(&self) -> Option<&str> {
        match self {
            Self::Create(_) => None,
            Self::Rename(r) => Some(&r.agent_id),
            Self::Tag(r) => Some(&r.agent_id),
            Self::Labels(r) => r.agent.as_deref().or(r.agent_id.as_deref()),
            Self::Avatar(r) => Some(&r.agent_id),
            Self::Github(r, _) => Some(&r.agent_id),
            Self::Supervisor(r) => Some(&r.agent_id),
            Self::Dispose(r) => Some(&r.agent_id),
            Self::Merge(r) => Some(&r.agent_id),
        }
    }
}

/// Apply the vault's request restriction before returning a cached hub reply.
/// The writer checks the live agent and its current binding in the transaction.
pub fn check_vault_github_write(params: Value) -> Result<(), AgentMutationError> {
    Mutation::decode("agent.set_github_identity", params)?.check_vault_request()
}

fn placement(conn: &Connection, project: &str) -> Result<String, AgentMutationError> {
    conn.query_row("SELECT w.workspace_id FROM project_workspace pw JOIN workspace w ON w.workspace_id=pw.workspace_id WHERE pw.project_id=?1", [project], |r| r.get::<_, String>(0))
        .optional().map_err(|error| AgentMutationError::new("activation_gap", error.to_string()))?
        .ok_or_else(|| AgentMutationError::new("unresolved_workspace", "project has no resolved workspace; run 'ck workspaces assign' first"))
}

fn project(conn: &Connection, id: &str) -> Result<String, AgentMutationError> {
    // A current project wins before the registry's single alias hop. The alias
    // target must itself be current before an agent may bind to it.
    if conn
        .query_row(
            "SELECT 1 FROM project WHERE project_id=?1",
            [id],
            |_| Ok(()),
        )
        .optional()?
        .is_some()
    {
        return Ok(id.into());
    }
    let resolved = conn
        .query_row(
            "SELECT project_id FROM project_alias WHERE old_id=?1",
            [id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .unwrap_or_else(|| id.into());
    if conn
        .query_row(
            "SELECT 1 FROM project WHERE project_id=?1",
            [&resolved],
            |_| Ok(()),
        )
        .optional()?
        .is_none()
    {
        return Err(AgentMutationError::new("not_found", id));
    }
    Ok(resolved)
}

fn head_conflict(
    conn: &Connection,
    project: &str,
) -> Result<Option<AgentMutationError>, AgentMutationError> {
    let head = conn.query_row("SELECT agent_id,request_key FROM agent WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL", [project], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))).optional()?;
    Ok(head.map(|(id, key)| {
        AgentMutationError::new("agent_project_taken", "project already has a live head")
            .with_detail(json!({"agent_id":id, "request_key":key}))
    }))
}

pub(crate) fn require_workspace(
    conn: &Connection,
    workspace_id: &str,
) -> Result<(), AgentMutationError> {
    if conn
        .query_row(
            "SELECT 1 FROM workspace WHERE workspace_id=?1",
            [workspace_id],
            |_| Ok(()),
        )
        .optional()?
        .is_none()
    {
        return Err(AgentMutationError::new("not_found", workspace_id));
    }
    Ok(())
}

fn validate_create(
    tx: &Connection,
    r: &Create,
    now: i64,
) -> Result<(AgentRow, NameEdit), AgentMutationError> {
    let detail = |reason| {
        json!({
            "role": r.role.as_str(),
            "project_id": r.project_id.is_some(),
            "workspace_id": r.workspace_id.is_some(),
            "reason": reason,
        })
    };
    let mut project_id = r
        .project_id
        .as_deref()
        .map(validate_project_id)
        .transpose()
        .map_err(|error| {
            AgentMutationError::from(error).with_detail(detail("invalid_project_id"))
        })?;
    let mut workspace_id = r
        .workspace_id
        .as_deref()
        .map(validate_workspace_id)
        .transpose()
        .map_err(|error| {
            AgentMutationError::from(error).with_detail(detail("invalid_workspace_id"))
        })?;
    let shape = match r.role {
        Role::Assistant => project_id.is_none() && workspace_id.is_none(),
        Role::WorkspaceHead => project_id.is_none() && workspace_id.is_some(),
        Role::Head | Role::Hiree => project_id.is_some() && workspace_id.is_none(),
    };
    if !shape {
        return Err(AgentMutationError::new(
            "invalid_role_shape",
            "role does not match project_id and workspace_id",
        )
        .with_detail(detail("shape")));
    }
    let name = normalize_agent_name(&r.name)?;
    let tag = validate_agent_tag(&r.tag)?;
    if let Some(id) = &project_id {
        project_id = Some(project(tx, id)?);
    }
    if matches!(r.role, Role::WorkspaceHead) {
        require_workspace(tx, workspace_id.as_deref().unwrap())?;
    }
    if let Some(id) = &project_id {
        workspace_id = Some(placement(tx, id)?);
    }
    if let Some(id) = &r.supervisor_agent_id {
        if matches!(r.role, Role::Head | Role::WorkspaceHead) {
            super::supervisors::validate_link(tx, None, workspace_id.as_deref(), id)?;
        } else if !matches!(r.role, Role::Hiree)
            || !load_row(tx, id)?.is_some_and(|s| {
                s.role == "head" && s.status == "live" && s.project_id == project_id
            })
        {
            return Err(AgentMutationError::new(
                "invalid_supervisor",
                "supervisor must be this hiree's live project head",
            ));
        }
    }
    let (kind, key) = match r.role {
        Role::Assistant => ("assistant", "global"),
        _ => ("workspace", workspace_id.as_deref().unwrap()),
    };
    claims::check_name(tx, kind, key, &name, None)?;
    // A project has at most one live head (the `uq_live_head` index). Check it
    // with a query, rather than by attempting the INSERT, so validation can run
    // on the query-only connection without attempting an INSERT.
    if matches!(r.role, Role::Head) {
        if let Some(conflict) = head_conflict(tx, project_id.as_deref().unwrap())? {
            return Err(conflict);
        }
    }
    let edit = NameEdit {
        kind: kind.into(),
        key: key.into(),
        name: name.clone(),
    };
    if let Some(avatar) = &r.avatar {
        validate_agent_avatar(&avatar.genome, Some(&avatar.avatar_type), avatar.version)?;
    }
    let row = AgentRow {
        agent_id: String::new(),
        name: name.stored_name.clone(),
        name_version: 1,
        name_normalization_version: 1,
        tag,
        labels: vec![],
        role: r.role.as_str().into(),
        project_id: project_id.clone(),
        // Only a workspace head stores its workspace. A head's or hiree's
        // workspace is always its project's current placement, which the name
        // claim above is keyed on, so storing it here would only go stale
        // when the project moves.
        workspace_id: if matches!(r.role, Role::WorkspaceHead) {
            workspace_id.clone()
        } else {
            None
        },
        avatar: r.avatar.clone(),
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: r.supervisor_agent_id.clone(),
        request_key: r.request_key.clone(),
        created_at_ms: now,
        updated_at_ms: now,
        terminal_at_ms: None,
        agent_generation: 1,
    };
    Ok((row, edit))
}

/// The operator prompt clips longer descriptions. Count the escaped
/// description's Unicode scalars, not bytes or the unescaped request text.
pub const OPERATOR_SUMMARY_LIMIT: usize = 200;

#[derive(Clone, Debug)]
pub struct OperatorApproval {
    summary: String,
    avatar_generation: Option<i64>,
    avatar_manifest_digest: Option<blake3::Hash>,
    placement_fingerprint: Option<String>,
    /// The project's domain when the prompt was prepared. The outer `None`
    /// means this approval was not prepared for a domain write; the inner one
    /// means the project had no domain.
    prior_domain: Option<Option<String>>,
}
impl OperatorApproval {
    pub fn new(summary: String) -> Self {
        Self {
            summary,
            avatar_generation: None,
            avatar_manifest_digest: None,
            placement_fingerprint: None,
            prior_domain: None,
        }
    }

    pub fn for_avatar(summary: String, agent_generation: i64) -> Self {
        Self {
            avatar_generation: Some(agent_generation),
            ..Self::new(summary)
        }
    }

    pub fn for_avatar_manifest(summary: String, digest: blake3::Hash) -> Self {
        Self {
            avatar_manifest_digest: Some(digest),
            ..Self::new(summary)
        }
    }

    pub fn for_placement(plan: super::PlacementPlan) -> Self {
        Self {
            placement_fingerprint: Some(plan.fingerprint),
            ..Self::new(plan.summary)
        }
    }

    pub fn for_domain(summary: String, prior_domain: Option<String>) -> Self {
        Self {
            prior_domain: Some(prior_domain),
            ..Self::new(summary)
        }
    }

    pub(crate) fn approves_domain(&self, summary: &str, current: Option<&str>) -> bool {
        self.approves(summary)
            && self
                .prior_domain
                .as_ref()
                .is_some_and(|prior| prior.as_deref() == current)
    }

    pub(super) fn placement_fingerprint(&self) -> Option<&str> {
        self.placement_fingerprint.as_deref()
    }

    pub fn summary(&self) -> &str {
        &self.summary
    }

    pub(crate) fn approves(&self, summary: &str) -> bool {
        self.summary == summary
    }

    pub(super) fn approves_avatar_manifest(&self, summary: &str, digest: &blake3::Hash) -> bool {
        self.approves(summary) && self.avatar_manifest_digest.as_ref() == Some(digest)
    }
}

/// How a placement write (`register`, `assign_workspace`, `upgrade_implicit`,
/// `seed_import`) or the agent workspace correction was confirmed. It matters
/// when the write removes a placement or moves the workspace where a live
/// head or hiree reserves its name.
#[derive(Clone, Debug, Default)]
pub enum PlacementConfirmation {
    /// The caller needs no operator approval: every principal other than
    /// `Direct`, and in-process store calls.
    #[default]
    NotRequired,
    /// `Direct`, after the operator approved the checked plan.
    Approved(OperatorApproval),
    /// `Direct` without a prompt: the precheck found nothing needing approval,
    /// or the request came through a path that cannot prompt. A change that
    /// needs approval then refuses with `operator_approval_stale`.
    NoPrompt,
}

pub enum AgentPrecheck {
    Cached(Vec<u8>),
    Ready(String),
    Placement(super::PlacementPlan),
    /// An avatar prompt describes the new creature type, not the current avatar.
    /// Pin the target generation separately so the write cannot overwrite an intervening edit.
    Avatar {
        summary: String,
        agent_generation: i64,
    },
    /// A domain prompt describes only the new domain. Carry the current one
    /// separately so the write cannot overwrite an intervening change.
    Domain {
        summary: String,
        prior_domain: Option<String>,
    },
    /// A confirmable placement write that, as things stand, carries no live
    /// agent: it needs no operator prompt.
    NoPrompt,
}

fn required_key(request: &Mutation) -> Result<&str, AgentMutationError> {
    request
        .meta()
        .0
        .as_deref()
        .filter(|key| !key.is_empty())
        .ok_or_else(|| AgentMutationError::new("request_key_required", "request_key is required"))
}

pub(super) fn require_cutover(conn: &Connection) -> Result<(), AgentMutationError> {
    if conn
        .query_row(RegistryStore::AGENT_CUTOVER_SQL, [], |_| Ok(()))
        .optional()?
        .is_none()
    {
        return Err(AgentMutationError::new(
            "authority_not_cut_over",
            "Fonso identity authority is not cut over",
        ));
    }
    Ok(())
}

struct NameEdit {
    kind: String,
    key: String,
    name: NormalizedAgentName,
}

struct Prepared {
    row: AgentRow,
    previous: Option<AgentRow>,
    name: Option<NameEdit>,
    release: bool,
    applied: bool,
    old_name: Option<String>,
}

/// Compare the stored identity with what the caller expects to change. A
/// binding already at its requested result also passes, so a caller that lost
/// the reply can retry with a fresh request key. Without a precondition the
/// vault may only bind an unset identity or update the same App, while the
/// executive may replace anything.
fn check_github_app_update(
    row: &AgentRow,
    request: &Github,
    identity: Option<&GithubIdentity>,
    vault: bool,
) -> Result<(), AgentMutationError> {
    let app_id = |identity: Option<&GithubIdentity>| match identity {
        Some(GithubIdentity::App { app_id, .. }) => Some(*app_id),
        _ => None,
    };
    let stored = row.github_identity.as_ref();
    let current = app_id(stored);
    let already_bound = current.is_some() && current == app_id(identity);
    let allowed = if request.replace_app_id.is_some() {
        already_bound || current == request.replace_app_id
    } else if request.expected_app_id.is_some() {
        stored.is_none() || current == request.expected_app_id
    } else {
        !vault || stored.is_none() || already_bound
    };
    if allowed {
        return Ok(());
    }
    let (message, detail) = match stored {
        None => (
            "Fonso has no GitHub identity to replace",
            json!({"agent_id":row.agent_id,"current_kind":"none"}),
        ),
        Some(GithubIdentity::App { app_id, .. }) => (
            "Fonso already has a different GitHub identity",
            json!({"agent_id":row.agent_id,"current_kind":"app","current_app_id":app_id}),
        ),
        Some(GithubIdentity::UserToken { .. }) => (
            "Fonso already has a different GitHub identity",
            json!({"agent_id":row.agent_id,"current_kind":"user_token"}),
        ),
    };
    Err(AgentMutationError::new("github_identity_conflict", message).with_detail(detail))
}

fn validate(
    conn: &Connection,
    request: &Mutation,
    now: i64,
    avatar_generation: Option<i64>,
) -> Result<Prepared, AgentMutationError> {
    if let Mutation::Create(r) = request {
        let (row, name) = validate_create(conn, r, now)?;
        return Ok(Prepared {
            row,
            previous: None,
            name: Some(name),
            release: false,
            applied: true,
            old_name: None,
        });
    }
    let id = request.target().unwrap();
    let row = load_row(conn, id)?;
    if avatar_generation.is_some_and(|expected| {
        row.as_ref()
            .is_none_or(|row| row.agent_generation != expected)
    }) {
        return Err(AgentMutationError::new(
            "operator_approval_stale",
            "The Fonso changed while the avatar prompt was open. Try again.",
        ));
    }
    let mut row =
        row.ok_or_else(|| AgentMutationError::new("unknown_agent", format!("unknown Fonso {id}")))?;
    let previous = row.clone();
    let idempotent = matches!(request, Mutation::Dispose(_) if row.status == "retired")
        || matches!(request, Mutation::Merge(r) if row.status == "merged" && row.merged_into.as_deref() == Some(r.into_agent_id.as_str()));
    if row.status != "live" && !idempotent {
        return Err(
            AgentMutationError::new("gone", "Fonso is gone").with_detail(row.gone().unwrap())
        );
    }
    let mut name = None;
    let mut release = false;
    let mut old_name = None;
    let mut applied = true;
    if !idempotent {
        match request {
            Mutation::Rename(r) => {
                if matches!(row.role.as_str(), "head" | "hiree") {
                    placement(conn, row.project_id.as_deref().unwrap())?;
                }
                let normalized = normalize_agent_name(&r.name)?;
                // Renames keep the active claim's namespace, including imported
                // historical namespaces, rather than current project placement.
                let active = claims::active_claim(conn, id)?;
                claims::check_name(
                    conn,
                    &active.namespace_kind,
                    &active.namespace_key,
                    &normalized,
                    Some(id),
                )?;
                name = Some(NameEdit {
                    kind: active.namespace_kind,
                    key: active.namespace_key,
                    name: normalized.clone(),
                });
                release = true;
                old_name = Some(row.name.clone());
                row.name = normalized.stored_name;
                row.name_normalization_version = normalized.normalization_version;
                row.name_version = row.name_version.checked_add(1).ok_or_else(|| {
                    AgentMutationError::new("storage_error", "name version overflow")
                })?;
            }
            Mutation::Tag(r) => row.tag = validate_agent_tag(&r.tag)?,
            Mutation::Labels(r) => row.labels = validate_agent_labels(&r.labels)?,
            Mutation::Avatar(r) => {
                validate_agent_avatar(&r.genome, r.avatar_type.as_deref(), r.version)?;
                applied = !r.seed_only || row.avatar.is_none();
                if applied {
                    row.avatar = Some(StoredAgentAvatar {
                        genome: r.genome.clone(),
                        avatar_type: r.avatar_type.clone().unwrap(),
                        version: r.version,
                    });
                }
            }
            Mutation::Github(_, identity) => {
                if let Some(identity) = identity {
                    validate_github_identity(identity)?;
                }
                row.github_identity = identity.clone();
            }
            Mutation::Supervisor(r) => {
                if !matches!(row.role.as_str(), "head" | "workspace_head") {
                    return Err(AgentMutationError::new(
                        "invalid_supervisor",
                        "only a project head or workspace head can change its supervisor",
                    ));
                }
                if let Some(supervisor) = r.supervisor_agent_id.as_deref() {
                    let workspace = if row.role == "head" {
                        row.project_id
                            .as_deref()
                            .map(|id| placement(conn, id))
                            .transpose()?
                    } else {
                        row.workspace_id.clone()
                    };
                    super::supervisors::validate_link(
                        conn,
                        Some(id),
                        workspace.as_deref(),
                        supervisor,
                    )?;
                }
                row.supervisor_agent_id = r.supervisor_agent_id.clone();
            }
            Mutation::Dispose(_) | Mutation::Merge(_) => {
                super::supervisors::ensure_no_live_reports(conn, id)?;
                // Validate the claim that apply will release even on read-only
                // pre-checks; a missing claim must not reach a prompt.
                claims::active_claim(conn, id)?;
                if let Mutation::Merge(r) = request {
                    if id == r.into_agent_id {
                        return Err(AgentMutationError::new(
                            "merge_self",
                            "a Fonso cannot merge into itself",
                        ));
                    }
                    if !load_row(conn, &r.into_agent_id)?
                        .is_some_and(|target| target.status == "live")
                    {
                        return Err(AgentMutationError::new(
                            "merge_target_not_live",
                            "merge target is not live",
                        ));
                    }
                    row.status = "merged".into();
                    row.merged_into = Some(r.into_agent_id.clone());
                } else {
                    row.status = "retired".into();
                }
                row.terminal_at_ms = Some(now);
                release = true;
            }
            Mutation::Create(_) => unreachable!(),
        }
    }
    if row != previous {
        row.agent_generation = previous
            .agent_generation
            .checked_add(1)
            .ok_or_else(|| AgentMutationError::new("storage_error", "Fonso generation overflow"))?;
        row.updated_at_ms = now;
    }
    Ok(Prepared {
        row,
        previous: Some(previous),
        name,
        release,
        applied,
        old_name,
    })
}

type Applied = (AgentRow, Vec<AgentNameClaim>, Value, Option<String>);

impl Prepared {
    fn apply(
        mut self,
        tx: &Transaction<'_>,
        store: &RegistryStore,
        request: &Mutation,
        now: i64,
        agent_id: Option<&str>,
    ) -> Result<Applied, AgentMutationError> {
        if self.previous.is_none() {
            self.row.agent_id = if let Some(id) = agent_id {
                if load_row(tx, id)?.is_some() {
                    return Err(AgentMutationError::new(
                        "identity_log_invariant",
                        "pre-drawn Fonso id is occupied",
                    ));
                }
                id.to_owned()
            } else {
                loop {
                    let id = format!("agent_{}", store.ids.hex(8)?);
                    if load_row(tx, &id)?.is_none() {
                        break id;
                    }
                }
            };
        }
        let mut claims = vec![];
        if self.release {
            claims.push(claims::release(tx, &self.row.agent_id, now)?);
        }
        // Insert a new identity before its claim (the claim has a foreign key).
        if self.previous.as_ref() != Some(&self.row) {
            write_row(tx, &self.row)?;
        }
        if let Some(name) = &self.name {
            claims.push(claims::claim(
                tx,
                &self.row.agent_id,
                &name.kind,
                &name.key,
                &name.name,
                now,
            )?);
        }
        let value = match request {
            Mutation::Avatar(_) => json!({"avatar": self.row.avatar.as_ref().map(|a| AgentAvatar {
                genome: a.genome.clone(), avatar_type: Some(a.avatar_type.clone()), version: a.version,
            }), "applied": self.applied}),
            Mutation::Github(_, _) => json!({"github_identity": self.row.github_identity}),
            Mutation::Supervisor(_) => json!({"supervisor_agent_id": self.row.supervisor_agent_id}),
            Mutation::Dispose(_) | Mutation::Merge(_) => json!({"gone": self.row.gone()}),
            _ => json!({"agent": self.row.digest()}),
        };
        Ok((self.row, claims, value, self.old_name))
    }
}

/// Build the exact text both before prompting and inside each write attempt.
/// Quote names and IDs so their contents cannot alter the prompt; IDs are never abbreviated.
fn summary(
    conn: &Connection,
    request: &Mutation,
    prepared: &Prepared,
) -> Result<String, AgentMutationError> {
    use crate::prompt_text::{escape_untrusted, quote_debug as quote};
    let target = prepared.previous.as_ref().unwrap_or(&prepared.row);
    let target_name = quote(&target.name);
    let target_id = quote(&target.agent_id);
    Ok(match request {
        Mutation::Create(_) => {
            let row = &prepared.row;
            let role = if row.role == "workspace_head" {
                "workspace head"
            } else {
                &row.role
            };
            let mut text = format!("create {role} Fonso {}", quote(&row.name));
            if let Some(project) = &row.project_id {
                text.push_str(&format!(" for project {}", quote(project)));
                // A head or hiree stores no workspace; name the placement its
                // claim is keyed on instead.
                if let Some(name) = &prepared.name {
                    text.push_str(&format!(" in workspace {}", quote(&name.key)));
                }
            } else if let Some(workspace) = &row.workspace_id {
                text.push_str(&format!(" for workspace {}", quote(workspace)));
            }
            if let Some(id) = &row.supervisor_agent_id {
                let supervisor = load_row(conn, id)?.ok_or_else(|| {
                    AgentMutationError::new("invalid_supervisor", "supervisor disappeared")
                })?;
                text.push_str(&format!(
                    " supervised by {} ({})",
                    quote(&supervisor.name),
                    quote(id)
                ));
            }
            text.push_str(&format!(" with tag {}", quote(&row.tag)));
            text
        }
        Mutation::Rename(_) => format!(
            "rename Fonso {target_name} ({target_id}) to {}",
            quote(&prepared.row.name)
        ),
        Mutation::Dispose(_) => format!("retire Fonso {target_name} ({target_id})"),
        Mutation::Supervisor(_) => match &prepared.row.supervisor_agent_id {
            Some(id) => {
                let supervisor = load_row(conn, id)?.ok_or_else(|| {
                    AgentMutationError::new("invalid_supervisor", "supervisor disappeared")
                })?;
                format!(
                    "set supervisor of Fonso {target_name} ({target_id}) to {} ({})",
                    quote(&supervisor.name),
                    quote(id)
                )
            }
            None => format!("clear supervisor of Fonso {target_name} ({target_id})"),
        },
        Mutation::Tag(_) => format!(
            "set tag of Fonso {target_name} ({target_id}) to {}",
            quote(&prepared.row.tag)
        ),
        Mutation::Labels(_) => format!(
            "set labels of Fonso {target_name} ({target_id}) to {}",
            if prepared.row.labels.is_empty() {
                "none".into()
            } else {
                prepared
                    .row
                    .labels
                    .iter()
                    .map(|label| quote(label))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        ),
        Mutation::Avatar(r) => {
            let avatar_type = escape_untrusted(r.avatar_type.as_deref().unwrap());
            let text = format!("Change the avatar of {target_name} to {avatar_type}?");
            if text.chars().count() <= OPERATOR_SUMMARY_LIMIT {
                text
            } else {
                format!("Change the avatar of {target_id} to {avatar_type}?")
            }
        }
        _ => {
            return Err(AgentMutationError::new(
                "direct_identity_write_not_admitted",
                "this identity method cannot be confirmed",
            ))
        }
    })
}

impl RegistryStore {
    /// Validate the normal create fields without borrowing the identity writer
    /// across the catalog checks. The create transaction still checks them again.
    pub fn precheck_catalog_hire_create(
        &self,
        mut params: Value,
        now: i64,
    ) -> Result<(), AgentMutationError> {
        let op = "agent.create";
        take_hire_create(op, &mut params, "reserved:prefrontal")?;
        let request = Mutation::decode(op, params)?;
        let key = required_key(&request)?;
        if self.shared_request_cache(op, Some(key))?.is_some() {
            return Err(AgentMutationError::new(
                "request_key_conflict",
                "request key belongs to a different create",
            ));
        }
        self.read_agent(|conn| {
            require_cutover(conn)?;
            validate(conn, &request, now, None)?;
            Ok(())
        })
    }

    /// Checks a write from a `Direct` caller before the operator is prompted,
    /// on the read connection, writing nothing (no id drawn, no claim, no
    /// pending row). If this request key already landed, its stored reply is
    /// returned first, so a retry never prompts again. Otherwise the write must
    /// be allowed by now (agent identity handed over from core, the
    /// `agent.cutover` marker) and pass every rule the write itself applies;
    /// the result is the one-line description the operator will approve. The
    /// placement writes (`register`, `assign_workspace`, `upgrade_implicit`,
    /// `seed_import`) answer `NoPrompt` when they would carry no live agent,
    /// and `agent.repair_workspaces` always asks.
    pub fn precheck_agent_confirmation(
        &self,
        op: &str,
        params: Value,
        now: i64,
    ) -> Result<AgentPrecheck, AgentMutationError> {
        if op == "project.set_domain" {
            return self
                .precheck_domain_confirmation(params)
                .map_err(Into::into);
        }
        if op == super::avatars::APPLY_METHOD {
            return self.precheck_avatar_manifest(params);
        }
        if op == super::carry::REPAIR_METHOD {
            return self.precheck_repair(params);
        }
        if crate::mutations::PLACEMENT_METHODS.contains(&op) {
            return self.precheck_placement(op, params, now);
        }
        let request = Mutation::decode(op, params)?;
        let key = required_key(&request)?;
        if let Some(body) = self.shared_request_cache(op, Some(key))? {
            return Ok(AgentPrecheck::Cached(body));
        }
        self.read_agent(|conn| {
            require_cutover(conn)?;
            let prepared = validate(conn, &request, now, None)?;
            let text = summary(conn, &request, &prepared)?;
            if text.chars().count() > OPERATOR_SUMMARY_LIMIT {
                return Err(AgentMutationError::new(
                    "operator_summary_too_long",
                    "shorten the tag, name or label set to fit the operator prompt",
                ));
            }
            if matches!(request, Mutation::Avatar(_)) {
                Ok(AgentPrecheck::Avatar {
                    summary: text,
                    agent_generation: prepared.previous.as_ref().unwrap().agent_generation,
                })
            } else {
                Ok(AgentPrecheck::Ready(text))
            }
        })
    }

    /// Run an identity mutation after the module has admitted its route. Store
    /// the supplied timestamp; the serving layer attaches the process
    /// `incarnation` to replies instead of persisting it in the cache. Call
    /// through `with_principal` to record the route's verified caller on the
    /// journal row.
    pub fn agent_mutation(
        &self,
        op: &str,
        params: Value,
        now: i64,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.with_principal("entorhinal")
            .agent_mutation(op, params, now)
    }

    pub fn agent_row(&self, id: &str) -> Result<Option<AgentRow>, RegistryError> {
        self.read(|conn| load_row(conn, id))
    }

    pub fn agent_claims(&self, id: &str) -> Result<Vec<AgentNameClaim>, RegistryError> {
        self.read(|conn| claims::load_claims(conn, id))
    }
}

impl JournalWriter<'_> {
    /// Supply a pre-drawn avatar for creates that do not specify one. Keeping
    /// entropy outside the transaction lets shared-log retries reuse the genome.
    pub fn with_create_avatar(mut self, avatar: Option<StoredAgentAvatar>) -> Self {
        self.create_avatar = avatar;
        self
    }

    /// Decode the request and require its key before looking for a cached reply.
    /// A malformed request must be refused even if that key already has a reply;
    /// returning cached bytes first would accept unknown fields or wrong field types.
    pub fn probe_agent_mutation(
        &self,
        op: &str,
        mut params: Value,
    ) -> Result<Option<Vec<u8>>, AgentMutationError> {
        if op == super::avatars::APPLY_METHOD {
            return self.probe_avatar_manifest(params);
        }
        if op == super::carry::REPAIR_METHOD {
            return self.probe_repair(params);
        }
        take_hire_create(op, &mut params, self.principal)?;
        let request = Mutation::decode(op, params)?;
        if self.principal == VAULT_PRINCIPAL {
            request.check_vault_request()?;
        }
        let key = request
            .meta()
            .0
            .as_deref()
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                AgentMutationError::new("request_key_required", "request_key is required")
            })?;
        self.shared_request_cache(op, Some(key)).map_err(Into::into)
    }

    pub fn agent_mutation(
        &self,
        op: &str,
        params: Value,
        now: i64,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.agent_mutation_with_id(op, params, now, None)
    }

    /// Runs an agent write with no operator approval. Writes relayed by
    /// prefrontal take this path, and their payload and request-key caching
    /// are the same as on the approved path. `agent_id`
    /// is supplied when the shared identity log retries a create, so every
    /// attempt creates the same agent.
    pub fn agent_mutation_with_id(
        &self,
        op: &str,
        params: Value,
        now: i64,
        agent_id: Option<&str>,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.agent_mutation_with_approval(op, params, now, agent_id, None)
    }

    /// The serving path supplies an approval only after operator presence was
    /// confirmed. Rebuild its description inside every mutation transaction,
    /// after domain validation and before writing any row or claim.
    pub fn agent_mutation_with_approval(
        &self,
        op: &str,
        params: Value,
        now: i64,
        agent_id: Option<&str>,
        approval: Option<&OperatorApproval>,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.run_agent_mutation(
            op,
            params,
            now,
            agent_id,
            approval.map(MutationApproval::Single),
        )
    }

    /// Retire one approved agent through the ordinary single-agent write.
    pub fn apply_retirement_entry(
        &self,
        plan: &super::retirement::RetirementPlan,
        index: usize,
        approval: &OperatorApproval,
        now: i64,
    ) -> Result<Vec<u8>, AgentMutationError> {
        self.run_agent_mutation(
            super::retirement::DISPOSE,
            plan.entry_params(index)?,
            now,
            None,
            Some(MutationApproval::Retirement(plan, approval)),
        )
    }

    fn run_agent_mutation(
        &self,
        op: &str,
        mut params: Value,
        now: i64,
        agent_id: Option<&str>,
        approval: Option<MutationApproval<'_>>,
    ) -> Result<Vec<u8>, AgentMutationError> {
        if op == super::carry::REPAIR_METHOD {
            let single = approval.map(|approval| match approval {
                MutationApproval::Single(approval) => approval,
                MutationApproval::Retirement(..) => unreachable!("retirement writes agent.dispose"),
            });
            return self.repair_agent_workspaces(params, now, single);
        }
        let hire = take_hire_create(op, &mut params, self.principal)?;
        let request = Mutation::decode(op, params)?;
        let vault = self.principal == VAULT_PRINCIPAL;
        if vault {
            request.check_vault_request()?;
        }
        let vault_github = vault && matches!(request, Mutation::Github(..));
        let (_, actor) = request.meta();
        let key = required_key(&request)?;
        self.mutation_with_error(op, Some(key), |tx| {
            require_cutover(tx)?;
            if let Some(MutationApproval::Retirement(plan, approval)) = approval {
                plan.check(tx, approval)?;
            }
            let avatar_generation = match approval {
                Some(MutationApproval::Single(approval)) => approval.avatar_generation,
                _ => None,
            };
            let mut prepared = validate(tx, &request, now, avatar_generation)?;
            if let Mutation::Github(github, identity) = &request {
                let previous = prepared
                    .previous
                    .as_ref()
                    .expect("GitHub writes target an agent");
                check_github_app_update(previous, github, identity.as_ref(), vault)?;
                if vault && prepared.row.github_identity == previous.github_identity {
                    return Ok(Action {
                        changed: false,
                        seq: None,
                        value: json!({"github_identity":previous.github_identity,"changed":false}),
                        payload: Value::Null,
                    });
                }
            }
            let hire_agent = if let Some(hire) = &hire {
                let id = crate::catalog_agent::checked_hire_create_id(tx, key, &hire.digest, now)?;
                if hire
                    .agent_id
                    .as_ref()
                    .is_some_and(|requested| *requested != id)
                {
                    return Err(AgentMutationError::new(
                        "invalid_request",
                        "agent_id does not match the hire review",
                    ));
                }
                Some(id)
            } else {
                None
            };
            if prepared.previous.is_none() && prepared.row.avatar.is_none() {
                if let Some(avatar) = &self.create_avatar {
                    validate_agent_avatar(
                        &avatar.genome,
                        Some(&avatar.avatar_type),
                        avatar.version,
                    )?;
                    prepared.row.avatar = Some(avatar.clone());
                }
            }
            if let Some(MutationApproval::Single(approval)) = approval {
                if summary(tx, &request, &prepared)? != approval.summary {
                    return Err(AgentMutationError::new(
                        "operator_approval_stale",
                        "Fonso identity or placement changed after operator approval",
                    ));
                }
            }
            if matches!(approval, Some(MutationApproval::Single(_)))
                && matches!(request, Mutation::Dispose(_))
            {
                crate::mail_assignments::history::retire(tx, &prepared.row.agent_id, now)?;
            }
            let (row, claims, mut value, old_name) =
                prepared.apply(tx, self, &request, now, hire_agent.as_deref().or(agent_id))?;
            if vault_github {
                value["changed"] = json!(true);
            }
            let mut entry = AgentChangeEntry::new(op, row, claims);
            if old_name.is_some() {
                entry.old_display_name = old_name;
                entry.new_display_name = Some(entry.row.name.clone());
            }
            let actor = actor.as_deref().unwrap_or("module");
            let principal = if approval.is_some() {
                "direct"
            } else {
                self.principal
            };
            let handover = if matches!(request, Mutation::Create(_)) && entry.row.role == "head" {
                let project = entry.row.project_id.as_deref().expect("head has a project");
                let reports = super::supervisors::orphaned_reports(tx, project, &entry.agent_id)?;
                Some((entry.agent_id.clone(), reports))
            } else {
                None
            };
            let mut action = journal::record(
                tx,
                entry,
                value,
                actor,
                if self.consent.is_some() {
                    None
                } else {
                    Some(key)
                },
                now,
                principal,
            )?;
            if let Some((head, reports)) = handover {
                super::supervisors::adopt_reports(
                    tx, &head, &reports, actor, None, now, principal,
                )?;
            }
            if approval.is_some() {
                action.payload["operator_confirmed"] = json!(true);
            }
            Ok(action)
        })
    }
}

enum MutationApproval<'a> {
    Single(&'a OperatorApproval),
    Retirement(&'a super::retirement::RetirementPlan, &'a OperatorApproval),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::{result, Fixture};
    use crate::{RegisterRequest, RemoveRequest};

    fn fixture(label: &str) -> Fixture {
        let mut f = Fixture::new(label);
        f.store.use_sequential_ids();
        f.store
            .apply_entry("agent.cutover", "{}", "module", None, |_| Ok(()))
            .unwrap();
        f
    }

    fn call(f: &Fixture, op: &str, params: Value, now: i64) -> Value {
        let reply = result(
            &f.store
                .with_principal("reserved:prefrontal-core")
                .agent_mutation(op, params, now)
                .unwrap(),
        );
        assert!(reply.get("noop").is_none());
        assert!(reply["generation"].is_i64());
        reply
    }

    fn assistant(f: &Fixture, name: &str, key: &str) -> String {
        call(
            f,
            "agent.create",
            json!({"role":"assistant", "name":name,"tag":"assistant","request_key":key}),
            10,
        )["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .into()
    }

    #[test]
    fn prompt_text_agent_create_and_rename_escape_prepared_names() {
        use crate::prompt_text::fixtures::assert_prompt;
        let f = fixture("prompt-agent");
        let id = assistant(&f, "Ada", "ada");
        for (request, plain) in [
            (
                Mutation::decode(
                    "agent.create",
                    json!({"role":"assistant","name":"New","tag":"assistant","request_key":"new"}),
                )
                .unwrap(),
                r#"create assistant Fonso "Sample Name" with tag "assistant""#.to_owned(),
            ),
            (
                Mutation::decode(
                    "agent.rename",
                    json!({"agent_id":id,"name":"New","request_key":"rename"}),
                )
                .unwrap(),
                format!(r#"rename Fonso "Ada" ("{id}") to "Sample Name""#),
            ),
        ] {
            assert_prompt(&plain, |name| {
                f.store
                    .read_agent(|conn| {
                        let mut prepared = validate(conn, &request, 20, None)?;
                        prepared.row.name = name.into();
                        summary(conn, &request, &prepared)
                    })
                    .unwrap()
            });
        }
    }

    fn row(f: &Fixture, id: &str) -> AgentRow {
        f.store.agent_row(id).unwrap().unwrap()
    }

    fn projection(f: &Fixture) -> Value {
        f.store
            .read(|conn| {
                let ids = conn
                    .prepare("SELECT agent_id FROM agent ORDER BY agent_id")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let rows = ids
                    .iter()
                    .map(|id| load_row(conn, id).map(Option::unwrap))
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let claims = ids
                    .iter()
                    .map(|id| claims::load_claims(conn, id))
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(json!({"rows":rows,"claims":claims}))
            })
            .unwrap()
    }

    fn refuse(f: &Fixture, op: &str, params: Value, expected: &str) -> AgentMutationError {
        let before = projection(f);
        let head = f.store.generation().unwrap();
        let error = f.store.agent_mutation(op, params, 99).unwrap_err();
        assert_eq!(error.code, expected, "{error}");
        assert_eq!(projection(f), before, "refusal changed rows or claims");
        assert_eq!(
            f.store.generation().unwrap(),
            head,
            "refusal appended a journal row"
        );
        error
    }

    fn placed(f: &Fixture, project: &str, workspace: &str) {
        f.store
            .register(RegisterRequest {
                project_id: Some(project.into()),
                name: project.into(),
                roots: vec![f.dir(project)],
                workspace_id: Some(workspace.into()),
                ..Default::default()
            })
            .unwrap();
    }

    fn entries(f: &Fixture) -> Vec<AgentChangeEntry> {
        f.store.read(|conn| conn.prepare("SELECT payload_json FROM registry_journal WHERE op!='agent.cutover' AND op LIKE 'agent.%' ORDER BY seq")?
            .query_map([],|r| {
                let value:Value = decode_json(r.get(0)?)?;
                serde_json::from_value(value["entry"].clone()).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
            })?.collect()).unwrap()
    }

    #[test]
    fn creates_mint_from_store_source_and_claim_role_namespaces() {
        let f = fixture("agent-roles");
        placed(&f, "pj-P", "W");
        let a = assistant(&f, "Shared", "a");
        let created = call(
            &f,
            "agent.create",
            json!({"role":"head","project_id":"pj-P","name":"Shared","tag":"head","request_key":"h"}),
            20,
        );
        // The reply echoes the stored row: a head stores no workspace.
        assert_eq!(created["agent"].get("workspace_id"), Some(&Value::Null));
        let h = created["agent"]["agent_id"].as_str().unwrap().to_owned();
        assert_eq!(a, "agent_0000000000000001");
        assert_eq!(h, "agent_0000000000000002");
        assert_ne!(a, h);
        assert!(valid_agent_id(&a) && a.len() == 22);
        for (role, name, key, project_id, workspace_id) in [
            ("hiree", "Hire", "hire", Some("pj-P"), None),
            ("workspace_head", "Team", "team", None, Some("W")),
        ] {
            let id = call(&f,"agent.create",json!({"role":role,"name":name,"tag":role,"project_id":project_id,"workspace_id":workspace_id,"request_key":key}),30)["agent"]["agent_id"].as_str().unwrap().to_owned();
            // Only the workspace head stores its workspace; the hiree's comes
            // from its project's placement, through its claim below.
            assert_eq!(row(&f, &id).workspace_id.as_deref(), workspace_id);
            assert_eq!(row(&f, &id).agent_generation, 1);
            assert_eq!(row(&f, &id).name_version, 1);
            let claims = f.store.agent_claims(&id).unwrap();
            assert_eq!(
                (
                    claims[0].namespace_kind.as_str(),
                    claims[0].namespace_key.as_str()
                ),
                ("workspace", "W")
            );
        }
        let ac = f.store.agent_claims(&a).unwrap();
        assert_eq!(
            (ac[0].namespace_kind.as_str(), ac[0].namespace_key.as_str()),
            ("assistant", "global")
        );
        assert_eq!(row(&f, &h).workspace_id, None);
        let hc = f.store.agent_claims(&h).unwrap();
        assert_eq!(
            (hc[0].namespace_kind.as_str(), hc[0].namespace_key.as_str()),
            ("workspace", "W")
        );
        let before = projection(&f);
        let head = f.store.generation().unwrap();
        assert_eq!(f.store.rebuild().unwrap().generation, head);
        assert_eq!(projection(&f), before);
        assert_eq!(entries(&f).len(), 4);
    }

    // Creating each pair in one namespace must refuse the second name with
    // `name_conflict`: composed/decomposed Café, Straße/STRASSE, and Alice with
    // surrounding Unicode whitespace/alice. The expected collisions are fixed
    // inputs, not values computed by the normalizer under test.
    // Source: prefrontal 873870be8 crates/prefrontal-core-store/src/agent_registry.rs:7582-7616.
    #[test]
    fn nfc_case_fold_and_trim_each_create_claim_collisions() {
        for (namespace, first, contender) in [
            ("nfc", "Café", "Cafe\u{301}"),
            ("fold", "Straße", "STRASSE"),
            ("trim", "\u{3000}Alice\u{00A0}", "alice"),
        ] {
            let f = fixture(namespace);
            assistant(&f, first, "first");
            refuse(
                &f,
                "agent.create",
                json!({"role":"assistant","name":contender,"tag":"assistant","request_key":"second"}),
                "name_conflict",
            );
        }
    }

    // All-whitespace names and names containing 25 characters must be refused
    // with `invalid_name`, rather than shortened and stored as name claims.
    // Source: prefrontal 873870be8 crates/prefrontal-core-store/src/agent_registry.rs:7618-7634.
    #[test]
    fn invalid_names_are_typed_and_never_truncated() {
        let f = fixture("bad-names");
        for name in ["\u{3000}\u{00A0}".to_owned(), "x".repeat(25)] {
            refuse(
                &f,
                "agent.create",
                json!({"role":"assistant","name":name,"tag":"assistant","request_key":"bad"}),
                "invalid_name",
            );
        }
    }

    // Names containing U+200B (zero-width space), U+202E (right-to-left override)
    // or U+2060 (word joiner) must be refused before a claim is written, with
    // the offending codepoint in the error. The Cyrillic name Алиса is accepted
    // and stored unchanged.
    // Source: prefrontal 873870be8 crates/prefrontal-core-store/src/agent_registry.rs:7636-7661.
    #[test]
    fn invisible_and_bidi_characters_are_refused_at_claim_time_with_the_codepoint() {
        let f = fixture("invisible-names");
        for (name, codepoint) in [
            ("ali\u{200B}ce", 0x200B),
            ("alice\u{202E}", 0x202E),
            ("alice\u{2060}", 0x2060),
        ] {
            let error = refuse(
                &f,
                "agent.create",
                json!({"role":"assistant","name":name,"tag":"assistant","request_key":"bad"}),
                "invalid_name",
            );
            assert!(error.message.contains(&format!("U+{codepoint:04X}")));
        }
        let id = assistant(&f, "Алиса", "cyrillic");
        assert_eq!(row(&f, &id).name, "Алиса");
    }

    // Creating a name with surrounding spaces and a decomposed accent stores
    // Café, keeps the tag and empty labels, and preserves the row's name and
    // normalization versions and creation/update timestamps. Its claim keeps
    // the display name, normalized name and normalization version. Uppercase
    // agent ids remain unknown. Persona, wake, residence and
    // machine-binding assertions from core are dropped because those fields
    // describe runtime state, not agent identity.
    // Source: prefrontal 873870be8 crates/prefrontal-core-store/src/agent_registry.rs:7733-7763.
    #[test]
    fn create_and_read_agent_rows_validate_and_preserve_display_name() {
        let f = fixture("display-name");
        let id = assistant(&f, "  Cafe\u{301}  ", "create");
        let created = row(&f, &id);
        assert_eq!(created.name, "Café");
        assert_eq!(created.tag, "assistant");
        assert!(created.labels.is_empty());
        assert_eq!(created.name_normalization_version, 1);
        assert_eq!(created.name_version, 1);
        assert_eq!(created.created_at_ms, 10);
        assert_eq!(created.updated_at_ms, 10);
        assert_eq!(created.status, "live");
        let claim = &f.store.agent_claims(&id).unwrap()[0];
        assert_eq!(claim.display_name, "Café");
        assert_eq!(claim.normalized_name, "café");
        assert_eq!(claim.name_normalization_version, 1);
        assert_eq!(f.store.agent_row(&id).unwrap(), Some(created));
        assert_eq!(
            result(
                &f.store
                    .agent_read("agent.github_identity", json!({"agent_id":id}))
                    .unwrap()
            )["github_identity"],
            Value::Null
        );
        assert_eq!(f.store.agent_row(&id.to_uppercase()).unwrap(), None);
        assert_eq!(
            f.store
                .agent_read(
                    "agent.github_identity",
                    json!({"agent_id":id.to_uppercase()})
                )
                .unwrap_err()
                .code,
            "unknown_agent"
        );
    }

    #[test]
    fn create_check_order_and_every_refusal_leave_rows_claims_and_journal_unchanged() {
        let f = fixture("create-order");
        placed(&f, "pj-P", "W");
        assistant(&f, "Taken", "taken");
        let base = json!({"role":"assistant","name":"Taken","tag":"ok","request_key":"bad"});
        let mut p = base.clone();
        p["project_id"] = json!("");
        p["name"] = json!("");
        assert_eq!(
            refuse(&f, "agent.create", p, "invalid_role_shape").message,
            "invalid project_id"
        );
        let mut p = base.clone();
        p["workspace_id"] = json!("");
        assert_eq!(
            refuse(&f, "agent.create", p, "invalid_role_shape").message,
            "invalid workspace_id"
        );
        for field in ["project_id", "workspace_id"] {
            let mut p = base.clone();
            p[field] = json!("x".repeat(513));
            assert_eq!(
                refuse(&f, "agent.create", p, "invalid_role_shape").message,
                format!("invalid {field}")
            );
        }
        let mut p = base.clone();
        p["project_id"] = json!("pj-P");
        p["name"] = json!("");
        refuse(&f, "agent.create", p, "invalid_role_shape");
        let mut p = base.clone();
        p["name"] = json!("");
        p["tag"] = json!(" ");
        refuse(&f, "agent.create", p, "invalid_name");
        let mut p = base.clone();
        p["tag"] = json!(" ");
        refuse(&f, "agent.create", p, "invalid_tag");
        let mut p = base.clone();
        p["supervisor_agent_id"] = json!("bad");
        refuse(&f, "agent.create", p, "invalid_supervisor");
        refuse(&f, "agent.create", base, "name_conflict");
        for (role, project_id, workspace_id) in [
            ("assistant", Some("pj-P"), None),
            ("assistant", None, Some("W")),
            ("workspace_head", Some("pj-P"), Some("W")),
            ("workspace_head", None, None),
            ("head", None, None),
            ("head", Some("pj-P"), Some("W")),
            ("hiree", None, None),
            ("hiree", Some("pj-P"), Some("W")),
        ] {
            refuse(
                &f,
                "agent.create",
                json!({"role":role,"project_id":project_id,"workspace_id":workspace_id,"name":"Good","tag":"ok","request_key":"shape"}),
                "invalid_role_shape",
            );
        }
        for role in ["head", "hiree"] {
            refuse(
                &f,
                "agent.create",
                json!({"role":role,"project_id":"absent","name":"Good","tag":"ok","request_key":"missing"}),
                "not_found",
            );
        }
        refuse(
            &f,
            "agent.create",
            json!({"role":"workspace_head","workspace_id":"absent","name":"Good","tag":"ok","request_key":"missing"}),
            "not_found",
        );
        let id = call(
            &f,
            "agent.create",
            json!({"role":"head","project_id":"pj-P","name":"Head","tag":"ok","request_key":"head"}),
            20,
        )["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        refuse(
            &f,
            "agent.create",
            json!({"role":"head","project_id":"pj-P","name":"Head","tag":"ok","request_key":"bad"}),
            "name_conflict",
        );
        let error = refuse(
            &f,
            "agent.create",
            json!({"role":"head","project_id":"pj-P","name":"Other","tag":"ok","request_key":"bad"}),
            "agent_project_taken",
        );
        assert_eq!(
            error.detail,
            Some(json!({"agent_id":id,"request_key":"head"}))
        );
    }

    #[test]
    fn alias_resolution_and_missing_or_failed_placement_precede_claiming() {
        let f = fixture("placement");
        placed(&f, "pj-P", "W");
        f.store
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute("INSERT INTO project_alias VALUES('old','pj-P',0)", [])?;
                Ok(())
            })
            .unwrap();
        let id = call(&f,"agent.create",json!({"role":"head","project_id":" old ","name":"Head","tag":"ok","request_key":"head"}),20)["agent"]["agent_id"].as_str().unwrap().to_owned();
        assert_eq!(row(&f, &id).project_id.as_deref(), Some("pj-P"));
        placed(&f, "pj-Q", "V");
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("INSERT INTO project_alias VALUES('pj-P','pj-Q',0)", [])
            })
            .unwrap();
        let current = call(
            &f,
            "agent.create",
            json!({"role":"hiree","project_id":"pj-P","name":"Hire","tag":"ok","request_key":"hire"}),
            25,
        )["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(row(&f, &current).project_id.as_deref(), Some("pj-P"));
        // The current project's placement (W), not the alias target's (V),
        // keys the claim; the row itself stores no workspace.
        assert_eq!(row(&f, &current).workspace_id, None);
        let claim = &f.store.agent_claims(&current).unwrap()[0];
        assert_eq!(
            (claim.namespace_kind.as_str(), claim.namespace_key.as_str()),
            ("workspace", "W")
        );
        f.store
            .register(RegisterRequest {
                project_id: Some("pj-unplaced".into()),
                name: "pj-unplaced".into(),
                roots: vec![f.dir("pj-unplaced")],
                ..Default::default()
            })
            .unwrap();
        for role in ["head", "hiree"] {
            refuse(
                &f,
                "agent.create",
                json!({"role":role,"project_id":"pj-unplaced","name":"Good","tag":"ok","supervisor_agent_id":"bad","request_key":"pj-unplaced"}),
                "unresolved_workspace",
            );
        }
        f.store
            .db
            .with_conn_fenced(|tx| tx.execute_batch("DROP TABLE project_workspace"))
            .unwrap();
        refuse(
            &f,
            "agent.create",
            json!({"role":"hiree","project_id":"pj-P","name":"Good","tag":"ok","request_key":"gap"}),
            "activation_gap",
        );
        refuse(
            &f,
            "agent.rename",
            json!({"agent_id":id,"name":"New","request_key":"gap"}),
            "activation_gap",
        );
    }

    #[test]
    fn supervisors_are_optional_and_only_the_hirees_live_project_head_is_valid() {
        let f = fixture("supervisors");
        placed(&f, "pj-P", "W");
        placed(&f, "pj-Q", "V");
        let make_head = |project, name, key| {
            call(&f,"agent.create",json!({"role":"head","project_id":project,"name":name,"tag":"ok","request_key":key}),20)["agent"]["agent_id"].as_str().unwrap().to_owned()
        };
        let head = make_head("pj-P", "Head", "head");
        let other = make_head("pj-Q", "Other", "other");
        let a = assistant(&f, "Assistant", "assistant");
        for (role, project_id, workspace_id) in [
            ("assistant", None, None),
            ("workspace_head", None, Some("W")),
            ("head", Some("pj-P"), None),
            ("hiree", Some("pj-P"), None),
        ] {
            for supervisor in ["AGENT_0000000000000001", "agent_1", "0000000000000001"] {
                refuse(
                    &f,
                    "agent.create",
                    json!({"role":role,"project_id":project_id,"workspace_id":workspace_id,"name":"Good","tag":"ok","supervisor_agent_id":supervisor,"request_key":"bad"}),
                    "invalid_supervisor",
                );
            }
            if role != "hiree" {
                refuse(
                    &f,
                    "agent.create",
                    json!({"role":role,"project_id":project_id,"workspace_id":workspace_id,"name":"Good","tag":"ok","supervisor_agent_id":head,"request_key":"bad"}),
                    "invalid_supervisor",
                );
            }
        }
        for supervisor in [&other, &a, "agent_ffffffffffffffff"] {
            refuse(
                &f,
                "agent.create",
                json!({"role":"hiree","project_id":"pj-P","name":"Good","tag":"ok","supervisor_agent_id":supervisor,"request_key":"bad"}),
                "invalid_supervisor",
            );
        }
        for (key, supervisor) in [("none", None), ("some", Some(head.as_str()))] {
            let id = call(&f,"agent.create",json!({"role":"hiree","project_id":"pj-P","name":key,"tag":"ok","supervisor_agent_id":supervisor,"request_key":key}),30)["agent"]["agent_id"].as_str().unwrap().to_owned();
            assert_eq!(row(&f, &id).supervisor_agent_id.as_deref(), supervisor);
        }
        let id = call(&f,"agent.create",json!({"role":"hiree","project_id":"pj-P","name":"omitted","tag":"ok","request_key":"omitted"}),30)["agent"]["agent_id"].as_str().unwrap().to_owned();
        assert_eq!(row(&f, &id).supervisor_agent_id, None);
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":head,"request_key":"retire"}),
            40,
        );
        refuse(
            &f,
            "agent.create",
            json!({"role":"hiree","project_id":"pj-P","name":"Good","tag":"ok","supervisor_agent_id":head,"request_key":"bad"}),
            "invalid_supervisor",
        );
    }

    fn workspace_head(
        f: &Fixture,
        name: &str,
        workspace: &str,
        supervisor: Option<&str>,
    ) -> String {
        call(
            f,
            "agent.create",
            json!({
                "role":"workspace_head", "name":name, "tag":"Workspace lead",
                "workspace_id":workspace, "supervisor_agent_id":supervisor, "request_key":name,
            }),
            20,
        )["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .into()
    }

    #[test]
    fn agent_supervisor_cycle_refuses_indirect_link() {
        let f = fixture("supervisor-cycle");
        placed(&f, "pj-P", "W");
        let root = workspace_head(&f, "Root", "W", None);
        let middle = workspace_head(&f, "Middle", "W", Some(&root));
        let leaf = workspace_head(&f, "Leaf", "W", Some(&middle));
        let op = super::super::SET_SUPERVISOR_OP;
        let edit = json!({"agent_id":root,"supervisor_agent_id":leaf,"request_key":"rotate"});
        refuse(&f, op, edit.clone(), "supervisor_cycle");
        refuse(
            &f,
            op,
            json!({"agent_id":root,"supervisor_agent_id":root,"request_key":"self"}),
            "invalid_supervisor",
        );
        call(
            &f,
            op,
            json!({"agent_id":middle,"supervisor_agent_id":null,"request_key":"detach"}),
            30,
        );
        assert_eq!(call(&f, op, edit, 40)["supervisor_agent_id"], leaf);
        let before = projection(&f);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(projection(&f), before);
    }

    #[test]
    fn agent_supervisor_retire_and_merge_refuse_live_reports() {
        let f = fixture("supervisor-reports");
        placed(&f, "pj-P", "W");
        let root = workspace_head(&f, "Root", "W", None);
        let report = workspace_head(&f, "Report", "W", Some(&root));
        let retire = json!({"agent_id":root,"request_key":"retire-root"});
        let merge = json!({"agent_id":root,"into_agent_id":report,"request_key":"merge-root"});
        for (op, params) in [("agent.dispose", retire.clone()), ("agent.merge", merge)] {
            let error = refuse(&f, op, params, "has_reports");
            assert_eq!(error.detail, Some(json!({"reports":[report]})));
        }
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":report,"request_key":"retire-report"}),
            30,
        );
        assert_eq!(
            call(&f, "agent.dispose", retire, 40)["gone"]["reason"],
            "deleted"
        );
    }

    #[test]
    fn agent_supervisor_rejects_another_projects_head_in_the_same_workspace() {
        let f = fixture("project-head-as-supervisor");
        placed(&f, "pj-P", "W");
        placed(&f, "pj-Q", "W");
        let head = |project, name| {
            call(&f, "agent.create", json!({
                "role":"head", "name":name, "tag":"Lead", "project_id":project, "request_key":name,
            }), 20)["agent"]["agent_id"].clone()
        };
        let cedar = head("pj-P", "Cedar");
        let juniper = head("pj-Q", "Juniper");
        refuse(
            &f,
            super::super::SET_SUPERVISOR_OP,
            json!({"agent_id":juniper,"supervisor_agent_id":cedar,"request_key":"link"}),
            "invalid_supervisor",
        );
    }

    #[test]
    fn agent_supervisor_project_placement_checks_the_current_workspace() {
        let f = fixture("supervisor-placement");
        placed(&f, "pj-P", "W");
        placed(&f, "pj-Q", "Other");
        let manager = workspace_head(&f, "Manager", "W", None);
        let other = workspace_head(&f, "Other manager", "Other", None);
        let head = call(
            &f,
            "agent.create",
            json!({
                "role":"head", "name":"Project head", "tag":"Project lead", "project_id":"pj-P",
                "supervisor_agent_id":manager, "request_key":"head",
            }),
            20,
        )["agent"]["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let op = super::super::SET_SUPERVISOR_OP;
        let set = json!({"agent_id":head,"supervisor_agent_id":other,"request_key":"set-new"});
        refuse(&f, op, set.clone(), "invalid_supervisor");
        refuse(
            &f,
            op,
            json!({"agent_id":head,"request_key":"missing"}),
            "invalid_request",
        );
        let place = |workspace: &str, key: &str| {
            f.store.assign_workspace(
                serde_json::from_value(json!({
                    "projectId":"pj-P", "workspaceId":workspace, "requestKey":key,
                }))
                .unwrap(),
            )
        };
        place("W", "same-workspace").unwrap();
        let check_refusal = |key, values| {
            let RegistryError::Domain {
                code,
                message,
                detail,
            } = place("Other", key).unwrap_err()
            else {
                panic!("expected a domain refusal");
            };
            assert_eq!(code, "invalid_supervisor");
            assert_eq!(
                message,
                "project move would leave a supervisor in another workspace"
            );
            assert_eq!(
                detail,
                Some(json!({
                    "reason":"supervisor_link_crosses_workspace","links":[head],
                    "causes":[{"module":"entorhinal","code":"reports_across_workspaces","group":"settings","values":values}],
                }))
            );
        };
        check_refusal(
            "move",
            json!({"fonso":"Project head","supervisor":"Manager","workspace":"W"}),
        );

        // A legacy link can point at a supervisor that has no workspace.
        let assistant = assistant(&f, "Floating", "no-workspace");
        f.store
            .apply_entry("fixture.supervisor", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE agent SET supervisor_agent_id=?1 WHERE agent_id=?2",
                    [&assistant, &head],
                )?;
                Ok(())
            })
            .unwrap();
        check_refusal(
            "move-legacy",
            json!({"fonso":"Project head","supervisor":"Floating"}),
        );
        call(
            &f,
            op,
            json!({"agent_id":head,"supervisor_agent_id":null,"request_key":"clear"}),
            30,
        );
        place("Other", "move").unwrap();
        assert_eq!(call(&f, op, set, 40)["supervisor_agent_id"], other);
    }

    #[test]
    fn rename_is_atomic_and_claims_in_the_existing_namespace() {
        let f = fixture("rename");
        let a = assistant(&f, "Alpha", "a");
        let b = assistant(&f, "Beta", "b");
        refuse(
            &f,
            "agent.rename",
            json!({"agent_id":a,"name":"Beta","request_key":"collision"}),
            "name_conflict",
        );
        let v = call(
            &f,
            "agent.rename",
            json!({"agent_id":a,"name":"New","request_key":"rename"}),
            50,
        );
        assert_eq!(v["agent"]["name_version"], 2);
        assert_eq!(row(&f, &a).agent_generation, 2);
        assert_eq!(row(&f, &b).agent_generation, 1);
        let claims = f.store.agent_claims(&a).unwrap();
        assert_eq!(claims.len(), 2);
        assert_eq!(claims[0].released_at_ms, Some(50));
        assert_eq!(claims[1].released_at_ms, None);
        assistant(&f, "Alpha", "reuse-old");
        let entry = entries(&f)
            .into_iter()
            .find(|e| e.op == "agent.rename")
            .unwrap();
        assert_eq!(entry.old_display_name.as_deref(), Some("Alpha"));
        assert_eq!(entry.new_display_name.as_deref(), Some("New"));
        assert_eq!(entry.claims, claims);
        let before = projection(&f);
        f.store.rebuild().unwrap();
        assert_eq!(projection(&f), before);
    }

    fn import_fixture(f: &Fixture, mut row: AgentRow, workspace: &str) {
        row.request_key = None;
        let name = normalize_agent_name(&row.name).unwrap();
        f.store.apply_entry("agent.import", "{}", "test", None, |tx| {
            write_row(tx,&row)?;
            let claim = claims::claim(tx,&row.agent_id,"workspace",workspace,&name,10).unwrap();
            let mut entry = AgentChangeEntry::new("agent.import",row.clone(),vec![claim]);
            entry.seq = tx.query_row("SELECT MAX(seq) FROM registry_journal", [], |r| r.get(0))?;
            tx.execute("UPDATE registry_journal SET payload_json=?1 WHERE seq=(SELECT MAX(seq) FROM registry_journal)", [json!({"entry":entry}).to_string()])?;
            Ok(())
        }).unwrap();
    }

    #[test]
    fn imported_head_keeps_w1_claim_after_w1_removal_and_rebuild_and_uses_its_generation() {
        let f = fixture("imported-rename");
        placed(&f, "pj-P", "W2");
        placed(&f, "pj-spare", "W1");
        let template = assistant(&f, "Template", "template");
        let mut imported = row(&f, &template);
        imported.agent_id = "agent_00001234".into();
        imported.name = "Imported".into();
        imported.role = "head".into();
        imported.project_id = Some("pj-P".into());
        imported.workspace_id = Some("W1".into());
        imported.agent_generation = 1_000_000;
        import_fixture(&f, imported, "W1");
        f.store
            .remove(RemoveRequest {
                workspace_id: Some("W1".into()),
                ..Default::default()
            })
            .unwrap();
        let error = refuse(
            &f,
            "agent.create",
            json!({"role":"head","project_id":"pj-P","name":"Other","tag":"ok","request_key":"second-head"}),
            "agent_project_taken",
        );
        assert_eq!(
            error.detail,
            Some(json!({"agent_id":"agent_00001234","request_key":null}))
        );
        let rename = json!({"agent_id":"agent_00001234","name":"Renamed","request_key":"rename"});
        call(&f, "agent.rename", rename, 60);
        let claims = f.store.agent_claims("agent_00001234").unwrap();
        assert_eq!(claims.len(), 2);
        assert!(claims
            .iter()
            .all(|c| c.namespace_kind == "workspace" && c.namespace_key == "W1"));
        assert_eq!(claims[0].released_at_ms, Some(60));
        assert_eq!(claims[1].released_at_ms, None);
        assert_eq!(
            row(&f, "agent_00001234").workspace_id.as_deref(),
            Some("W1")
        );
        assert_eq!(row(&f, "agent_00001234").agent_generation, 1_000_001);
        assert_eq!(entries(&f).last().unwrap().agent_generation, 1_000_001);
        let before = projection(&f);
        f.store.rebuild().unwrap();
        assert_eq!(projection(&f), before);
        call(
            &f,
            "agent.rename",
            json!({"agent_id":"agent_00001234","name":"Again","request_key":"rename-again"}),
            70,
        );
        assert_eq!(row(&f, "agent_00001234").agent_generation, 1_000_002);
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute("DELETE FROM project_workspace WHERE project_id='pj-P'", [])
            })
            .unwrap();
        refuse(
            &f,
            "agent.rename",
            json!({"agent_id":"agent_00001234","name":"Blocked","request_key":"pj-unplaced"}),
            "unresolved_workspace",
        );
    }

    #[test]
    fn updates_pin_validation_no_change_successes_and_name_version() {
        let f = fixture("updates");
        let id = assistant(&f, "Agent", "create");
        for (op, fields, code) in [
            ("agent.update_tag", json!({"tag":" "}), "invalid_tag"),
            (
                "agent.update_tag",
                json!({"tag":"x".repeat(257)}),
                "invalid_tag",
            ),
            (
                "agent.set_labels",
                json!({"labels":vec!["a";17]}),
                "invalid_labels",
            ),
            (
                "agent.set_labels",
                json!({"labels":["x".repeat(33)]}),
                "invalid_labels",
            ),
            (
                "agent.set_labels",
                json!({"labels":[" "]}),
                "invalid_labels",
            ),
            (
                "agent.set_labels",
                json!({"labels":["Straße","STRASSE"]}),
                "invalid_labels",
            ),
            (
                "agent.set_avatar",
                json!({"genome":"a".repeat(2047),"type":"creature.classic"}),
                "invalid_request",
            ),
            (
                "agent.set_avatar",
                json!({"genome":"a".repeat(2049),"type":"creature.classic"}),
                "invalid_request",
            ),
            (
                "agent.set_avatar",
                json!({"genome":"a".repeat(2048)}),
                "invalid_request",
            ),
            (
                "agent.set_avatar",
                json!({"genome":"a".repeat(2048),"type":"creature.classic"}),
                "invalid_request",
            ),
            (
                "agent.set_avatar",
                json!({"genome":"a".repeat(2048),"type":"creature.classic","version":null}),
                "invalid_request",
            ),
            (
                "agent.set_avatar",
                json!({"genome":"a".repeat(2048),"type":"unknown","version":2}),
                "invalid_request",
            ),
            (
                "agent.set_github_identity",
                json!({"github_identity":{"kind":"user_token","login":"","credential_ref":"ref"}}),
                "invalid_github_identity",
            ),
        ] {
            let mut params = fields;
            params[if op == "agent.set_avatar" {
                "agentId"
            } else {
                "agent_id"
            }] = json!(id);
            params["request_key"] = json!("bad");
            refuse(&f, op, params, code);
        }
        let labels = (0..16).map(|i| format!(" {i:032} ")).collect::<Vec<_>>();
        let cases = [
            (
                "agent.update_tag",
                json!({"agent_id":id,"tag":"x".repeat(256)}),
            ),
            ("agent.set_labels", json!({"agent":id,"labels":labels})),
            (
                "agent.set_avatar",
                json!({"agentId":id,"genome":format!("{}z","a".repeat(2047)),"type":"creature.classic","version":2,"seedOnly":true}),
            ),
            (
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":{"kind":"user_token","login":"alice","credential_ref":"ref","coauthor_line":"line"}}),
            ),
        ];
        for (i, (op, mut params)) in cases.into_iter().enumerate() {
            let before = row(&f, &id);
            params["request_key"] = json!(format!("update-{i}"));
            let reply = call(&f, op, params.clone(), 30 + i as i64);
            let changed = row(&f, &id);
            assert_eq!(changed.agent_generation, before.agent_generation + 1);
            assert_eq!(changed.name_version, 1);
            assert_eq!(changed.updated_at_ms, 30 + i as i64);
            if op == "agent.set_avatar" {
                assert_eq!(reply["applied"], true);
                assert_eq!(reply["avatar"]["version"], 2);
            }
            params["request_key"] = json!(format!("same-{i}"));
            let head = f.store.generation().unwrap();
            let reply = call(&f, op, params, 80);
            assert_eq!(f.store.generation().unwrap(), head + 1);
            assert_eq!(row(&f, &id), changed);
            if op == "agent.set_avatar" {
                assert_eq!(reply["applied"], false);
            }
            assert_eq!(entries(&f).last().unwrap().row, changed);
        }
        assert_eq!(
            row(&f, &id).labels,
            (0..16).map(|i| format!("{i:032}")).collect::<Vec<_>>()
        );
        let before = projection(&f);
        f.store.rebuild().unwrap();
        assert_eq!(projection(&f), before);
    }

    // A fresh set_avatar without a version (missing or null) refuses
    // invalid_request and names the version field, instead of storing a
    // version-less avatar that apps cannot draw.
    #[test]
    fn set_avatar_without_version_refuses_invalid_request_naming_version() {
        let f = fixture("avatar-version-gate");
        let id = assistant(&f, "Agent", "create");
        for (case, mut params) in [
            (
                "missing",
                json!({"agentId":id,"genome":"a".repeat(2048),"type":"creature.classic"}),
            ),
            (
                "null",
                json!({"agentId":id,"genome":"a".repeat(2048),"type":"creature.classic","version":null}),
            ),
        ] {
            params["request_key"] = json!(format!("avatar-{case}"));
            let error = refuse(&f, "agent.set_avatar", params, "invalid_request");
            assert!(
                error.message.contains("version"),
                "refusal must name the version field: {error}"
            );
        }
        assert!(row(&f, &id).avatar.is_none());
    }

    // A fresh create carrying an avatar without a version refuses the same
    // way. The create-with-install request shares this validation, so it is
    // gated the same way without a separate check.
    #[test]
    fn create_with_avatar_without_version_refuses_invalid_request_naming_version() {
        let f = fixture("avatar-create-version-gate");
        for (case, avatar) in [
            (
                "missing",
                json!({"genome":"a".repeat(2048),"type":"creature.classic"}),
            ),
            (
                "null",
                json!({"genome":"a".repeat(2048),"type":"creature.classic","version":null}),
            ),
        ] {
            let error = refuse(
                &f,
                "agent.create",
                json!({"role":"assistant","name":format!("Agent-{case}"),"tag":"ok","avatar":avatar,"request_key":format!("create-{case}")}),
                "invalid_request",
            );
            assert!(
                error.message.contains("version"),
                "refusal must name the version field: {error}"
            );
        }
    }

    // A create carrying a versioned avatar still stores it, pinning the
    // accepted shape next to the refusals above.
    #[test]
    fn create_with_versioned_avatar_stores_it() {
        let f = fixture("avatar-create-versioned");
        let reply = call(
            &f,
            "agent.create",
            json!({"role":"assistant","name":"Agent","tag":"ok","avatar":{"genome":"a".repeat(2048),"type":"creature.classic","version":2},"request_key":"create"}),
            10,
        );
        let id = reply["agent"]["agent_id"].as_str().unwrap();
        let avatar = row(&f, id).avatar.unwrap();
        assert_eq!(avatar.avatar_type, "creature.classic");
        assert_eq!(avatar.version, Some(2));
    }

    // Rows recorded before avatars had versions still replay: the journal and
    // the shared log restore them as written, and reads omit the version.
    #[test]
    fn recorded_avatar_without_version_still_replays_and_reads_without_version() {
        let f = fixture("avatar-version-replay");
        let id = assistant(&f, "Agent", "create");
        // Record a version-less avatar the way an old journal row holds it,
        // bypassing fresh-write validation exactly as replay does.
        let mut recorded = row(&f, &id);
        recorded.avatar = Some(StoredAgentAvatar {
            genome: "a".repeat(2048),
            avatar_type: "creature.classic".into(),
            version: None,
        });
        recorded.agent_generation += 1;
        recorded.updated_at_ms = 50;
        f.store
            .apply_entry(
                "agent.set_avatar",
                "{}",
                "test",
                Some("avatar-replay"),
                |tx| {
                    write_row(tx, &recorded)?;
                    let mut entry =
                        AgentChangeEntry::new("agent.set_avatar", recorded.clone(), vec![]);
                    entry.seq = tx.query_row("SELECT MAX(seq) FROM registry_journal", [], |r| {
                        r.get::<_, i64>(0)
                    })?;
                    tx.execute(
                        "UPDATE registry_journal SET payload_json=?1 WHERE seq=?2",
                        rusqlite::params![
                            serde_json::json!({"entry": entry}).to_string(),
                            entry.seq
                        ],
                    )?;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(row(&f, &id).avatar.unwrap().version, None);
        let before = projection(&f);
        assert!(f.store.rebuild().unwrap().replay.ok);
        assert_eq!(projection(&f), before);
        let reply: Value = serde_json::from_slice(
            &f.store
                .agent_read("agent.avatar_read", json!({"agentIds": [id]}))
                .unwrap(),
        )
        .unwrap();
        let avatars = reply["result"]["avatars"].as_array().unwrap();
        assert_eq!(avatars.len(), 1);
        assert!(avatars[0].get("version").is_none());
    }

    #[test]
    fn merge_and_dispose_release_claims_but_refusals_and_idempotent_calls_do_not() {
        let f = fixture("lifecycle");
        let a = assistant(&f, "Source", "a");
        let b = assistant(&f, "Target", "b");
        let c = assistant(&f, "Retire", "c");
        let d = assistant(&f, "Other target", "d");
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":c,"request_key":"retire"}),
            40,
        );
        for target in [
            &c,
            "agent_ffffffffffffffff",
            "AGENT_0000000000000001",
            "bad",
        ] {
            refuse(
                &f,
                "agent.merge",
                json!({"agent_id":a,"into_agent_id":target,"request_key":"bad"}),
                "merge_target_not_live",
            );
        }
        refuse(
            &f,
            "agent.merge",
            json!({"agent_id":a,"into_agent_id":a,"request_key":"bad"}),
            "merge_self",
        );
        assert_eq!(
            call(
                &f,
                "agent.merge",
                json!({"agent_id":a,"into_agent_id":b,"request_key":"merge"}),
                50
            )["gone"],
            json!({"reason":"merged","at":50,"into_agent_id":b})
        );
        let merged = row(&f, &a);
        let retired = row(&f, &c);
        assert_eq!(merged.agent_generation, 2);
        assert_eq!(merged.name_version, 1);
        assert_eq!(retired.agent_generation, 2);
        assert_eq!(retired.name_version, 1);
        assert_eq!(
            f.store.agent_claims(&a).unwrap()[0].released_at_ms,
            Some(50)
        );
        assert_eq!(
            f.store.agent_claims(&c).unwrap()[0].released_at_ms,
            Some(40)
        );
        let head = f.store.generation().unwrap();
        assert_eq!(
            call(
                &f,
                "agent.merge",
                json!({"agent_id":a,"into_agent_id":b,"request_key":"merge-again"}),
                60
            )["gone"],
            merged.gone().unwrap()
        );
        assert_eq!(
            call(
                &f,
                "agent.dispose",
                json!({"agent_id":c,"request_key":"retire-again"}),
                60
            )["gone"],
            json!({"reason":"deleted","at":40})
        );
        assert_eq!(f.store.generation().unwrap(), head + 2);
        assert_eq!(row(&f, &a), merged);
        assert_eq!(row(&f, &c), retired);
        assert!(entries(&f).last().unwrap().claims.is_empty());
        for (op, params) in [
            ("agent.dispose", json!({"agent_id":a})),
            ("agent.merge", json!({"agent_id":c,"into_agent_id":b})),
            ("agent.merge", json!({"agent_id":a,"into_agent_id":d})),
            ("agent.rename", json!({"agent_id":a,"name":"Target"})),
            ("agent.update_tag", json!({"agent_id":a,"tag":" "})),
        ] {
            let mut params = params;
            params["request_key"] = json!("gone");
            let err = refuse(&f, op, params, "gone");
            assert!(err.detail.is_some());
        }
        assistant(&f, "Source", "reuse-source");
        assistant(&f, "Retire", "reuse-retire");
        let before = projection(&f);
        f.store.rebuild().unwrap();
        assert_eq!(projection(&f), before);
    }

    #[test]
    fn unknown_and_terminal_source_checks_precede_mutation_checks() {
        let f = fixture("source-order");
        let live = assistant(&f, "Taken", "taken");
        let gone = assistant(&f, "Gone", "gone");
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":gone,"request_key":"dispose"}),
            40,
        );
        for (id, code) in [
            ("bad", "unknown_agent"),
            ("agent_abcdef12", "unknown_agent"),
            ("agent_ffffffffffffffff", "unknown_agent"),
            (gone.as_str(), "gone"),
        ] {
            for (op, mut params) in [
                ("agent.rename", json!({"agent_id":id,"name":"Taken"})),
                ("agent.merge", json!({"agent_id":id,"into_agent_id":"bad"})),
                ("agent.update_tag", json!({"agent_id":id,"tag":" "})),
                ("agent.set_labels", json!({"agent_id":id,"labels":[" "]})),
                ("agent.set_avatar", json!({"agentId":id,"genome":"bad"})),
                (
                    "agent.set_github_identity",
                    json!({"agent_id":id,"github_identity":{"kind":"user_token","login":"","credential_ref":"ref"}}),
                ),
            ] {
                params["request_key"] = json!("bad");
                refuse(&f, op, params, code);
            }
        }
        refuse(
            &f,
            "agent.update_tag",
            json!({"agent_id":live.to_uppercase(),"tag":"ok","request_key":"upper"}),
            "unknown_agent",
        );
    }

    #[test]
    fn project_and_agent_request_keys_share_one_namespace_without_writes_on_refusal() {
        for project_first in [true, false] {
            let f = fixture("shared-project-agent-key");
            let request = crate::RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "Project".into(),
                request_key: Some("shared-key".into()),
                ..Default::default()
            };
            let agent =
                json!({"role":"assistant","name":"Agent","tag":"test","request_key":"shared-key"});
            if project_first {
                f.store.register(request.clone()).unwrap();
            } else {
                f.store
                    .agent_mutation("agent.create", agent.clone(), 10)
                    .unwrap();
            }
            let before = projection(&f);
            let persisted = || {
                f.store
                    .read(|conn| {
                        let mut tables = Vec::new();
                        for table in [
                            "project",
                            "project_alias",
                            "project_root",
                            "derived_root_parent",
                            "project_workspace",
                            "workspace",
                            "workspace_member",
                            "registry_journal",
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
                                .query_map([], |r| {
                                    (0..columns)
                                        .map(|n| r.get(n))
                                        .collect::<rusqlite::Result<Vec<rusqlite::types::Value>>>()
                                })?
                                .collect::<rusqlite::Result<Vec<_>>>()?;
                            tables.push(rows);
                        }
                        Ok(tables)
                    })
                    .unwrap()
            };
            let persisted_before = persisted();
            if project_first {
                assert_eq!(
                    f.store
                        .agent_mutation("agent.create", agent, 20)
                        .unwrap_err()
                        .code,
                    "request_key_reused_across_ops"
                );
            } else {
                match f.store.register(request).unwrap_err() {
                    RegistryError::Domain { code, .. } => {
                        assert_eq!(code, "request_key_reused_across_ops")
                    }
                    error => panic!("expected typed cross-op refusal, got {error}"),
                }
            }
            assert_eq!(projection(&f), before);
            assert_eq!(
                persisted(),
                persisted_before,
                "cross-op refusal changed project tables or journal"
            );
            assert_eq!(
                f.store
                    .agent_row("agent_0000000000000001")
                    .unwrap()
                    .is_some(),
                !project_first
            );
        }
    }

    #[test]
    fn request_keys_cache_original_reply_across_restart_and_reject_cross_op_reuse() {
        let mut f = fixture("agent-cache");
        let create = json!({"role":"assistant","name":"Original","tag":"ok","request_key":"create","actor":"operator"});
        let original = call(&f, "agent.create", create, 10);
        let id = original["agent"]["agent_id"].as_str().unwrap().to_owned();
        let head = f.store.generation().unwrap();
        assert_eq!(
            call(
                &f,
                "agent.create",
                json!({"role":"assistant","name":"Changed","tag":"new","request_key":"create"}),
                20
            ),
            original
        );
        assert_eq!(f.store.generation().unwrap(), head);
        let avatar = json!({"agentId":id,"genome":"a".repeat(2048),"type":"creature.classic","version":2,"request_key":"seed"});
        call(&f, "agent.set_avatar", avatar.clone(), 30);
        let mut seed = avatar.clone();
        seed["seedOnly"] = json!(true);
        seed["request_key"] = json!("skip");
        let skipped = call(&f, "agent.set_avatar", seed.clone(), 40);
        assert_eq!(skipped["applied"], false);
        let mut reroll = avatar;
        reroll["genome"] = json!("b".repeat(2048));
        reroll["request_key"] = json!("reroll");
        call(&f, "agent.set_avatar", reroll, 50);
        let descriptor = f.store.descriptor.clone();
        drop(f.store);
        f.store = RegistryStore::open(&descriptor).unwrap();
        seed["genome"] = json!("c".repeat(2048));
        let head = f.store.generation().unwrap();
        let before = projection(&f);
        assert_eq!(call(&f, "agent.set_avatar", seed, 60), skipped);
        assert_eq!(
            call(
                &f,
                "agent.create",
                json!({"role":"assistant","name":"Another","tag":"ok","request_key":"create"}),
                60
            ),
            original
        );
        assert_eq!(f.store.generation().unwrap(), head);
        assert_eq!(projection(&f), before);
        refuse(
            &f,
            "agent.update_tag",
            json!({"agent_id":id,"tag":"ok","request_key":"skip"}),
            "request_key_reused_across_ops",
        );
        refuse(
            &f,
            "agent.create",
            json!({"role":"assistant","name":"Good","tag":"ok","request_key":"create","persona_ref":"removed"}),
            "invalid_request",
        );
        let attribution = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT principal,actor FROM registry_journal WHERE request_key='create'",
                    [],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
            })
            .unwrap();
        assert_eq!(
            attribution,
            ("reserved:prefrontal-core".into(), "operator".into())
        );
        assert_eq!(
            f.store
                .read(|conn| conn.query_row(
                    "SELECT actor FROM registry_journal WHERE request_key='skip'",
                    [],
                    |r| r.get::<_, String>(0)
                ))
                .unwrap(),
            "module"
        );
    }

    #[test]
    fn decode_and_key_checks_precede_marker_and_cached_reply() {
        let f = Fixture::new("agent-precutover");
        refuse(
            &f,
            "agent.create",
            json!({"role":"assistant","name":"Good","tag":"ok"}),
            "request_key_required",
        );
        refuse(
            &f,
            "agent.create",
            json!({"role":"assistant","name":"Good","tag":"ok","request_key":""}),
            "request_key_required",
        );
        refuse(
            &f,
            "agent.create",
            json!({"role":"assistant","name":"Good","tag":"ok","request_key":"new"}),
            "authority_not_cut_over",
        );
        let f = fixture("closed-bodies");
        let id = assistant(&f, "Agent", "create");
        for extra in [
            "persona_ref",
            "residence",
            "wake_policy",
            "sleep",
            "callerHarness",
            "callerSession",
        ] {
            let mut params =
                json!({"role":"assistant","name":"Good","tag":"ok","request_key":"create"});
            params[extra] = Value::Null;
            refuse(&f, "agent.create", params, "invalid_request");
        }
        for fields in [
            json!({"agent":id,"agent_id":id,"labels":[]}),
            json!({"labels":[]}),
            json!({"agent":"","labels":[]}),
        ] {
            let mut params = fields;
            params["request_key"] = json!("labels");
            refuse(&f, "agent.set_labels", params, "invalid_request");
        }
        refuse(
            &f,
            "agent.set_github_identity",
            json!({"agent_id":id,"request_key":"github"}),
            "invalid_request",
        );
        for identity in [
            json!({"kind":"unknown"}),
            json!({"kind":"user_token","login":"alice","credential_ref":"ref","secret":"no"}),
        ] {
            refuse(
                &f,
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":identity,"request_key":"github"}),
                "invalid_request",
            );
        }
        refuse(
            &f,
            "agent.set_avatar",
            json!({"agent_id":id,"genome":"a".repeat(2048),"type":"creature.classic","request_key":"avatar"}),
            "invalid_request",
        );
    }

    #[test]
    fn transaction_faults_after_claim_and_row_writes_roll_back_all_projections() {
        let f = fixture("agent-rollback");
        let a = assistant(&f, "Alpha", "a");
        f.store.db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER fail_journal BEFORE INSERT ON registry_journal WHEN NEW.op LIKE 'agent.%' BEGIN SELECT RAISE(ABORT,'journal fault'); END;")).unwrap();
        refuse(
            &f,
            "agent.rename",
            json!({"agent_id":a,"name":"New","request_key":"rename"}),
            "storage_error",
        );
        refuse(
            &f,
            "agent.dispose",
            json!({"agent_id":a,"request_key":"dispose"}),
            "storage_error",
        );
        refuse(
            &f,
            "agent.create",
            json!({"role":"assistant","name":"Other","tag":"ok","request_key":"other"}),
            "storage_error",
        );
        f.store
            .db
            .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER fail_journal"))
            .unwrap();
        call(
            &f,
            "agent.rename",
            json!({"agent_id":a,"name":"New","request_key":"rename"}),
            60,
        );
        assert_eq!(row(&f, &a).name, "New");
    }

    #[test]
    fn github_identity_vault_previews_only_changed_hub_entries() {
        use crate::remote_apply::RemoteEntry;
        use std::{cell::RefCell, rc::Rc};

        let f = fixture("github-vault-hub");
        let id = assistant(&f, "Agent", "create");
        let author = "ab".repeat(16);
        f.store
            .apply_entry("identity_log.enable", "{}", "operator", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                    [],
                )?;
                tx.execute("INSERT INTO self_identity VALUES(1,?1,1)", [&author])?;
                Ok(())
            })
            .unwrap();
        let writer = f.store.with_principal(VAULT_PRINCIPAL);
        let op = "agent.set_github_identity";
        let app = json!({"kind":"app","app_id":1,"app_slug":"app","credential_ref":"ref","coauthor_line":"line"});
        let mut params = json!({"agent_id":id,"github_identity":app,"request_key":"set"});
        let captured = Rc::new(RefCell::new(None));
        let slot = captured.clone();
        let error = f.store.preview_hub_write(
            "vault-set".into(),
            move |entry, reply| *slot.borrow_mut() = Some((entry, reply)),
            || writer.agent_mutation(op, params.clone(), 30),
        );
        assert_eq!(error.unwrap_err().code, "hub_write_preview");
        let (entry, reply) = captured.take().unwrap();
        assert_eq!(reply["result"]["changed"], true);
        assert!(row(&f, &id).github_identity.is_none());
        let remote = RemoteEntry {
            position: f.store.identity_log_status().unwrap().last_applied_position + 1,
            entry_id: "vault-set".into(),
            author,
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: "change".into(),
            entry,
        };
        f.store
            .apply_hub_remote_entry(&remote, 0, b"fixture")
            .unwrap();
        assert_eq!(
            serde_json::to_value(row(&f, &id).github_identity).unwrap(),
            app
        );

        let head = f.store.generation().unwrap();
        params["request_key"] = json!("repeat");
        let noop = f
            .store
            .preview_hub_write(
                "vault-repeat".into(),
                |_, _| panic!("a vault no-op must not produce a hub entry"),
                || writer.agent_mutation(op, params, 31),
            )
            .unwrap();
        assert_eq!(result(&noop)["changed"], false);
        assert_eq!(f.store.generation().unwrap(), head);
    }

    fn github_app(app_id: i64) -> Value {
        json!({"kind":"app","app_id":app_id,"app_slug":"app","credential_ref":"ref","coauthor_line":"line"})
    }

    #[test]
    fn github_identity_preconditions_compare_the_stored_app_for_vault_and_executive() {
        let op = "agent.set_github_identity";
        for principal in [VAULT_PRINCIPAL, "reserved:prefrontal"] {
            let f = fixture("github-preconditions");
            let id = assistant(&f, "Agent", "create");
            let step = std::cell::Cell::new(0);
            let write = |identity: Value, guard: Option<(&str, i64)>| {
                step.set(step.get() + 1);
                let mut params = json!({"agent_id":id,"github_identity":identity,"request_key":format!("write-{}", step.get())});
                if let Some((field, app_id)) = guard {
                    params[field] = json!(app_id);
                }
                f.store
                    .with_principal(principal)
                    .agent_mutation(op, params, 30)
                    .map(|body| result(&body))
            };
            let conflict = |identity: Value, guard: (&str, i64), detail: Value| {
                let before = (projection(&f), f.store.generation().unwrap());
                let error = write(identity, Some(guard)).unwrap_err();
                assert_eq!(error.code, "github_identity_conflict", "{principal}");
                let mut expected = json!({"agent_id":id});
                for (key, value) in detail.as_object().unwrap() {
                    expected[key] = value.clone();
                }
                assert_eq!(error.detail, Some(expected));
                assert_eq!((projection(&f), f.store.generation().unwrap()), before);
            };
            let stored = || serde_json::to_value(row(&f, &id).github_identity).unwrap();

            // An unset identity has no App to replace, but is already cleared.
            conflict(
                github_app(2),
                ("replace_app_id", 1),
                json!({"current_kind":"none"}),
            );
            write(Value::Null, Some(("expected_app_id", 1))).unwrap();
            assert_eq!(stored(), Value::Null);

            write(github_app(1), None).unwrap();
            conflict(
                github_app(3),
                ("replace_app_id", 2),
                json!({"current_kind":"app","current_app_id":1}),
            );
            conflict(
                Value::Null,
                ("expected_app_id", 2),
                json!({"current_kind":"app","current_app_id":1}),
            );

            // The second write is a retry whose first reply was lost.
            for changed in [true, false] {
                let reply = write(github_app(2), Some(("replace_app_id", 1))).unwrap();
                assert_eq!(stored(), github_app(2));
                if principal == VAULT_PRINCIPAL {
                    assert_eq!(reply["changed"], changed);
                }
            }
            for changed in [true, false] {
                let reply = write(Value::Null, Some(("expected_app_id", 2))).unwrap();
                assert_eq!(stored(), Value::Null);
                if principal == VAULT_PRINCIPAL {
                    assert_eq!(reply["changed"], changed);
                }
            }

            let token = json!({"kind":"user_token","login":"alice","credential_ref":"ref","coauthor_line":null});
            call(
                &f,
                op,
                json!({"agent_id":id,"github_identity":token,"request_key":"token"}),
                40,
            );
            for (identity, field) in [
                (github_app(2), "replace_app_id"),
                (Value::Null, "expected_app_id"),
            ] {
                conflict(identity, (field, 1), json!({"current_kind":"user_token"}));
            }

            // Preconditions belong to the request, not to the recorded change.
            let feed = serde_json::to_string(&f.store.agent_changes(0, None).unwrap()).unwrap();
            let journal: String = f
                .store
                .read(|conn| {
                    conn.query_row(
                        "SELECT group_concat(payload_json) FROM registry_journal WHERE op=?1",
                        [op],
                        |r| r.get(0),
                    )
                })
                .unwrap();
            for text in [&feed, &journal] {
                assert!(text.contains("github_identity"));
                assert!(!text.contains("replace_app_id") && !text.contains("expected_app_id"));
            }

            call(
                &f,
                "agent.dispose",
                json!({"agent_id":id,"request_key":"dispose"}),
                50,
            );
            assert_eq!(
                write(Value::Null, Some(("expected_app_id", 1)))
                    .unwrap_err()
                    .code,
                "gone"
            );
        }
    }

    #[test]
    fn github_identity_preconditions_refuse_mismatched_requests_and_unguarded_vault_clears() {
        let f = fixture("github-precondition-shapes");
        let id = assistant(&f, "Agent", "create");
        let token = json!({"kind":"user_token","login":"alice","credential_ref":"ref"});
        let invalid = "invalid_request";
        for (identity, guards, vault_code) in [
            (Value::Null, json!({"replace_app_id":1}), invalid),
            (token.clone(), json!({"replace_app_id":1}), invalid),
            (github_app(2), json!({"replace_app_id":0}), invalid),
            (github_app(2), json!({"replace_app_id":-1}), invalid),
            (github_app(2), json!({"expected_app_id":1}), invalid),
            (token.clone(), json!({"expected_app_id":1}), invalid),
            (Value::Null, json!({"expected_app_id":0}), invalid),
            (
                github_app(2),
                json!({"replace_app_id":1,"expected_app_id":1}),
                invalid,
            ),
            (
                Value::Null,
                json!({"replace_app_id":1,"expected_app_id":1}),
                invalid,
            ),
            (Value::Null, json!({}), "caller_forbidden"),
            (token, json!({}), "caller_forbidden"),
        ] {
            let mut params =
                json!({"agent_id":id,"github_identity":identity,"request_key":"shape"});
            for (key, value) in guards.as_object().unwrap() {
                params[key] = value.clone();
            }
            assert_eq!(
                check_vault_github_write(params.clone()).unwrap_err().code,
                vault_code,
                "{params}"
            );
            let writer = f.store.with_principal(VAULT_PRINCIPAL);
            assert_eq!(
                writer
                    .probe_agent_mutation("agent.set_github_identity", params.clone())
                    .unwrap_err()
                    .code,
                vault_code
            );
            assert_eq!(
                writer
                    .agent_mutation("agent.set_github_identity", params.clone(), 30)
                    .unwrap_err()
                    .code,
                vault_code
            );
            if vault_code == invalid {
                refuse(&f, "agent.set_github_identity", params, invalid);
            }
        }
    }

    #[test]
    fn github_constraints_clearing_and_equal_avatar_values_use_live_agent_generations() {
        let f = fixture("github-bounds");
        let id = assistant(&f, "Agent", "create");
        let app = json!({"kind":"app","app_id":1,"app_slug":"app","installation_id":2,"credential_ref":"ref","coauthor_line":"line"});
        for (field, value) in [
            ("app_id", json!(0)),
            ("installation_id", json!(0)),
            ("app_slug", json!("")),
            ("credential_ref", json!("")),
            ("coauthor_line", json!("")),
            ("client_id", json!("")),
        ] {
            let mut invalid = app.clone();
            invalid[field] = value;
            refuse(
                &f,
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":invalid,"request_key":"bad"}),
                "invalid_github_identity",
            );
        }
        let user = json!({"kind":"user_token","login":"alice","credential_ref":"ref","coauthor_line":"line"});
        for field in ["login", "credential_ref", "coauthor_line"] {
            let mut invalid = user.clone();
            invalid[field] = json!("");
            refuse(
                &f,
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":invalid,"request_key":"bad"}),
                "invalid_github_identity",
            );
        }
        for (i, identity) in [app, user, Value::Null].into_iter().enumerate() {
            call(
                &f,
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":identity,"request_key":format!("github-{i}")}),
                30 + i as i64,
            );
            let changed = row(&f, &id);
            let reply = result(
                &f.store
                    .agent_read("agent.github_identity", json!({"agent_id":id}))
                    .unwrap(),
            );
            assert_eq!(reply["github_identity"], identity);
            assert_eq!(reply["agent_generation"], changed.agent_generation);
            assert_ne!(reply["generation"], reply["agent_generation"]);
            call(
                &f,
                "agent.set_github_identity",
                json!({"agent_id":id,"github_identity":identity,"request_key":format!("same-github-{i}")}),
                80,
            );
            assert_eq!(row(&f, &id), changed);
        }
        let avatar = json!({"agentId":id,"genome":"a".repeat(2048),"type":"creature.classic","version":2,"request_key":"avatar"});
        assert_eq!(
            call(&f, "agent.set_avatar", avatar.clone(), 50)["avatar"]["version"],
            2
        );
        let before = row(&f, &id);
        let mut same = avatar;
        same["request_key"] = json!("same-avatar");
        assert_eq!(call(&f, "agent.set_avatar", same, 80)["applied"], true);
        assert_eq!(row(&f, &id), before);
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":id,"request_key":"dispose"}),
            90,
        );
        assert_eq!(
            f.store
                .agent_read("agent.github_identity", json!({"agent_id":id}))
                .unwrap_err()
                .detail,
            Some(json!({"reason":"deleted","at":90}))
        );
    }

    #[test]
    fn journal_entries_pin_closed_wire_keys_and_rebuild_replaces_corrupt_projections() {
        let f = fixture("entry-shape");
        let id = assistant(&f, "Agent", "create");
        let keys = |value: Value| {
            value
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>()
        };
        let expected = |names: &[&str]| {
            names
                .iter()
                .map(|s| s.to_string())
                .collect::<std::collections::BTreeSet<_>>()
        };
        let entry = serde_json::to_value(entries(&f).pop().unwrap()).unwrap();
        assert_eq!(
            keys(entry.clone()),
            expected(&[
                "seq",
                "op",
                "agent_id",
                "agent_generation",
                "row",
                "claims",
                "old_display_name",
                "new_display_name",
                "status",
                "merged_into"
            ])
        );
        assert_eq!(
            keys(entry["row"].clone()),
            expected(&[
                "agent_id",
                "name",
                "name_version",
                "name_normalization_version",
                "tag",
                "labels",
                "role",
                "project_id",
                "workspace_id",
                "avatar",
                "github_identity",
                "status",
                "merged_into",
                "supervisor_agent_id",
                "request_key",
                "created_at_ms",
                "updated_at_ms",
                "terminal_at_ms",
                "agent_generation"
            ])
        );
        assert_eq!(
            keys(entry["claims"][0].clone()),
            expected(&[
                "claim_id",
                "agent_id",
                "namespace_kind",
                "namespace_key",
                "normalized_name",
                "name_normalization_version",
                "display_name",
                "claimed_at_ms",
                "released_at_ms"
            ])
        );
        assert_eq!(entry["seq"], 2);
        assert_eq!(entry["agent_generation"], 1);
        for field in [
            "old_display_name",
            "new_display_name",
            "status",
            "merged_into",
        ] {
            assert!(entry[field].is_null());
        }
        let before = projection(&f);
        f.store.db.with_conn_fenced(|tx| {
            tx.execute("UPDATE agent SET agent_generation=700,name='Corrupt' WHERE agent_id=?1",[&id])?;
            tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_ffffffffffffffff','Stray','tag','assistant',0,0)",[])?;
            tx.execute("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES('agent_ffffffffffffffff','assistant','global','stray','Stray',0)",[])?;
            Ok(())
        }).unwrap();
        f.store.rebuild().unwrap();
        assert_eq!(projection(&f), before);
        assert!(f
            .store
            .agent_row("agent_ffffffffffffffff")
            .unwrap()
            .is_none());
    }

    // Switching between wild and any of the newer wild-family types keeps the
    // same genome and changes only the type; set_avatar accepts each switch.
    #[test]
    fn set_avatar_keeps_genome_across_wild_family_types() {
        let f = fixture("avatar-wild-family");
        let id = assistant(&f, "Agent", "create");
        let genome = "a".repeat(32_768);
        call(
            &f,
            "agent.set_avatar",
            json!({"agentId":id,"genome":genome,"type":"creature.wild","version":1,"request_key":"wild"}),
            20,
        );
        for (index, avatar_type) in [
            "creature.wild-plus",
            "creature.sprouts",
            "creature.pixel-critters",
            "creature.knitted-toys",
            "creature.small-robots",
            "creature.drawn-heads",
        ]
        .iter()
        .enumerate()
        {
            let reply = call(
                &f,
                "agent.set_avatar",
                json!({"agentId":id,"genome":genome,"type":avatar_type,"version":1,"request_key":format!("switch-{index}")}),
                30 + index as i64,
            );
            assert_eq!(reply["applied"], true, "{avatar_type}");
            let stored = row(&f, &id).avatar.unwrap();
            assert_eq!(stored.genome, genome, "{avatar_type}");
            assert_eq!(stored.avatar_type, *avatar_type, "{avatar_type}");
        }
    }

    #[test]
    fn create_never_reuses_a_tombstone_when_the_id_source_restarts() {
        let mut f = fixture("agent-tombstone");
        let retired = assistant(&f, "Agent", "create");
        call(
            &f,
            "agent.dispose",
            json!({"agent_id":retired,"request_key":"dispose"}),
            30,
        );
        f.store.use_sequential_ids();
        let live = assistant(&f, "Agent", "create-again");
        assert_ne!(retired, live);
        assert_eq!(live, "agent_0000000000000002");
        assert_eq!(row(&f, &retired).status, "retired");
    }
}
