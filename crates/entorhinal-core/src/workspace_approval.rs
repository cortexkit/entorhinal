//! Operator-confirmed workspace roots. Unlike project checkouts, these folders
//! need not contain git metadata, so approval is tied to their filesystem id.

use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::folder_approval::folder_summary;
use crate::mutations::{append, canonical_now, validate_workspace_id, Action};
use crate::{
    domain, Approval, JournalWriter, RegistryError, RegistryStore, SetWorkspaceRootRequest,
};

pub(crate) const V29_WORKSPACE_ROOT_APPROVAL: &str = r#"
CREATE TABLE workspace_root_approval (
    workspace_id TEXT PRIMARY KEY NOT NULL REFERENCES workspace_root(workspace_id) ON DELETE CASCADE,
    root TEXT NOT NULL,
    file_id TEXT NOT NULL,
    journal_seq INTEGER NOT NULL REFERENCES registry_journal(seq),
    actor TEXT NOT NULL,
    approved_at INTEGER NOT NULL
);
CREATE TRIGGER clear_workspace_root_approval AFTER UPDATE OF root ON workspace_root
WHEN OLD.root IS NOT NEW.root
BEGIN
    DELETE FROM workspace_root_approval WHERE workspace_id=NEW.workspace_id;
END;
"#;

pub(crate) const V37_WORKSPACE_VOLUME_UUID: &str =
    "ALTER TABLE workspace_root_approval ADD COLUMN volume_uuid TEXT NULL;";

pub const APPROVE: &str = "approve_workspace_root";
pub const APPROVE_CONFIRMED: &str = "approve_workspace_root_confirmed";
pub const UNAPPROVE: &str = "unapprove_workspace_root";
pub(crate) const UPDATE_IDENTITY: &str = "update_workspace_root_approval_identity";
const SET: &str = "set_workspace_root";
const FILE_ID_UNAVAILABLE: &str = "file_id_unavailable";

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceApprovalRequest {
    pub workspace_id: String,
}

#[derive(Clone)]
pub enum WorkspaceRootWrite {
    Set(SetWorkspaceRootRequest),
    Approve(WorkspaceApprovalRequest),
    ApproveChecked {
        workspace_id: String,
        expected_file_id: String,
        expected_root: Option<String>,
    },
}

pub enum WorkspaceRootPrecheck {
    Cached(Vec<u8>),
    Ready(Box<WorkspaceRootPlan>),
}

#[derive(Clone, PartialEq, Eq)]
struct Workspace {
    name: String,
    created_at: i64,
    root: Option<String>,
    updated_at: Option<i64>,
    approved_seq: Option<i64>,
    approved_file: Option<String>,
    approved_volume: Option<String>,
}

fn workspace(conn: &Connection, id: &str) -> rusqlite::Result<Option<Workspace>> {
    conn.query_row(
        "SELECT w.name, w.created_at, r.root, r.updated_at, a.journal_seq, a.file_id, a.volume_uuid
         FROM workspace w LEFT JOIN workspace_root r USING(workspace_id)
         LEFT JOIN workspace_root_approval a ON a.workspace_id=w.workspace_id AND a.root=r.root
         WHERE w.workspace_id=?1",
        [id],
        |r| {
            Ok(Workspace {
                name: r.get(0)?,
                created_at: r.get(1)?,
                root: r.get(2)?,
                updated_at: r.get(3)?,
                approved_seq: r.get(4)?,
                approved_file: r.get(5)?,
                approved_volume: r.get(6)?,
            })
        },
    )
    .optional()
}

pub(crate) fn project_folder_parent(
    conn: &Connection,
    id: &str,
) -> Result<(String, String, i64), RegistryError> {
    let workspace = workspace(conn, id)?.ok_or_else(|| domain("not_found", id))?;
    let root = workspace.root.ok_or_else(|| {
        domain(
            "workspace_folder_missing",
            "set a folder for this workspace on this computer",
        )
    })?;
    let identity = FolderIdentity::read(&root).ok_or_else(|| {
        domain(
            "workspace_folder_missing",
            "the workspace folder is not available on this computer",
        )
    })?;
    let approved = workspace
        .approved_seq
        .filter(|_| {
            workspace
                .approved_file
                .as_deref()
                .is_some_and(|file| identity.matches(file, workspace.approved_volume.as_deref()))
        })
        .ok_or_else(|| {
            domain(
                "workspace_root_not_approved",
                "approve the current workspace folder first",
            )
        })?;
    Ok((root, identity.file_id, approved))
}

#[derive(Clone)]
pub struct WorkspaceRootPlan {
    summary: String,
    workspace: Workspace,
    root: Option<String>,
    identity: Option<FolderIdentity>,
}

impl WorkspaceRootPlan {
    pub fn summary(&self) -> &str {
        &self.summary
    }
}

pub(crate) fn validate_root(root: &str) -> Result<(), RegistryError> {
    crate::binding::read_root(root, validate_root_now).map_err(|failure| failure.refusal(root))?
}

fn validate_root_now(root: &str) -> Result<(), RegistryError> {
    let path = Path::new(root);
    if !path.is_absolute() {
        return Err(domain(
            "not_absolute",
            format!("workspace root must be an absolute path: {root}"),
        ));
    }
    canonical_now(root)?;
    if !path.is_dir() {
        return Err(domain(
            "not_a_directory",
            format!("workspace root is not a directory: {root}"),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FolderIdentity {
    pub(crate) file_id: String,
    pub(crate) volume_uuid: Option<String>,
}

impl FolderIdentity {
    pub(crate) fn read(root: &str) -> Option<Self> {
        crate::binding::read_shared_root(
            root,
            crate::binding::RootReadKind::FolderIdentity,
            Self::read_now,
        )
        .ok()
        .flatten()
    }

    pub(crate) fn read_now(root: &str) -> Option<Self> {
        let path = Path::new(root);
        let metadata = path.metadata().ok()?;
        if !metadata.is_dir() {
            return None;
        }
        #[cfg(unix)]
        let file_id = crate::unix_file_id(&metadata);
        #[cfg(not(unix))]
        let file_id = crate::file_id(path)?;
        Some(Self {
            file_id,
            volume_uuid: crate::volume_uuid::read(path, &metadata),
        })
    }

    // Callers only compare identities for the same stored root path.
    pub(crate) fn matches(&self, stored_file: &str, stored_volume: Option<&str>) -> bool {
        let volumes = self.volume_uuid.as_deref().zip(stored_volume);
        if self.file_id == stored_file {
            return volumes.is_none_or(|(current, stored)| current == stored);
        }
        volumes.is_some_and(|(current, stored)| current == stored)
            && unix_parts(&self.file_id)
                .zip(unix_parts(stored_file))
                .is_some_and(|((dev, ino), (stored_dev, stored_ino))| {
                    dev != stored_dev && ino == stored_ino
                })
    }

    pub(crate) fn refreshed_volume(&self, stored: &Self) -> Option<&str> {
        // An exact file ID can learn its UUID; a renumbered device already
        // needs a matching UUID before it can refresh its file ID.
        if self.matches(&stored.file_id, stored.volume_uuid.as_deref())
            && (self.file_id != stored.file_id || stored.volume_uuid.is_none())
        {
            self.volume_uuid.as_deref()
        } else {
            None
        }
    }
}

fn unix_parts(file_id: &str) -> Option<(u64, u64)> {
    let (dev, ino) = file_id.strip_prefix("unix:")?.split_once(':')?;
    Some((dev.parse().ok()?, ino.parse().ok()?))
}

pub(crate) fn approval(journal_seq: Option<i64>) -> Approval {
    Approval {
        state: if journal_seq.is_some() {
            "approved"
        } else {
            "unapproved"
        },
        journal_seq,
    }
}

impl WorkspaceRootWrite {
    fn op(&self) -> &'static str {
        match self {
            Self::Set(_) => SET,
            // Same journal write as `approve_workspace_root`.
            Self::Approve(_) | Self::ApproveChecked { .. } => APPROVE,
        }
    }

    fn workspace_id(&self) -> Result<String, RegistryError> {
        validate_workspace_id(match self {
            Self::Set(req) => &req.workspace_id,
            Self::Approve(req) => &req.workspace_id,
            Self::ApproveChecked { workspace_id, .. } => workspace_id,
        })
    }

    /// Read the stored path without probing it; precheck still validates the request.
    pub fn folder_access_path(
        &self,
        store: &RegistryStore,
    ) -> Result<Option<String>, RegistryError> {
        if let Self::Set(req) = self {
            return Ok(req.root.clone());
        }
        let Ok(id) = self.workspace_id() else {
            return Ok(None);
        };
        store.read(|conn| Ok(workspace(conn, &id)?.and_then(|workspace| workspace.root)))
    }

    pub fn request_key(&self) -> Option<&str> {
        match self {
            Self::Set(req) => req.request_key.as_deref(),
            Self::Approve(_) | Self::ApproveChecked { .. } => None,
        }
    }

    fn target<'a>(&'a self, before: &'a Workspace) -> Result<Option<&'a str>, RegistryError> {
        let root = match self {
            Self::Set(req) => req.root.as_deref(),
            Self::Approve(_) | Self::ApproveChecked { .. } => {
                Some(before.root.as_deref().ok_or_else(|| {
                    domain(
                        "workspace_root_not_set",
                        "the workspace has no root to approve",
                    )
                })?)
            }
        };
        if let Some(root) = root {
            validate_root(root)?;
        }
        Ok(root)
    }

    pub fn precheck(&self, store: &RegistryStore) -> Result<WorkspaceRootPrecheck, RegistryError> {
        self.precheck_with_suffix(store, "")
    }

    pub fn precheck_with_suffix(
        &self,
        store: &RegistryStore,
        suffix: &str,
    ) -> Result<WorkspaceRootPrecheck, RegistryError> {
        if let Some(body) = store.shared_request_cache(self.op(), self.request_key())? {
            return Ok(WorkspaceRootPrecheck::Cached(body));
        }
        let id = self.workspace_id()?;
        let before = store
            .read(|conn| workspace(conn, &id))?
            .ok_or_else(|| domain("not_found", &id))?;
        if let Self::ApproveChecked {
            expected_root: Some(expected),
            ..
        } = self
        {
            let root = &before.root;
            if root.as_deref() != Some(expected.as_str()) {
                return Err(RegistryError::Domain {
                    code: "operator_approval_stale".to_string(),
                    message: "the workspace root path does not match the request".into(),
                    detail: Some(json!({ "expected": expected, "current": root })),
                });
            }
        }
        let root = self.target(&before)?.map(str::to_owned);
        let identity = root.as_deref().and_then(FolderIdentity::read);
        if let Self::ApproveChecked {
            expected_file_id, ..
        } = self
        {
            let current = identity.as_ref().map(|id| id.file_id.clone());
            if current.as_deref() != Some(expected_file_id.as_str()) {
                return Err(crate::RegistryError::Domain {
                    code: "operator_approval_stale".to_string(),
                    message: "the workspace root's file identity does not match the request".into(),
                    detail: Some(serde_json::json!({
                        "expected": expected_file_id,
                        "current": current,
                    })),
                });
            }
        }
        let action = match (self, &identity) {
            (Self::Set(_), Some(_)) => "Set and approve the root of",
            (Self::Set(_), None) => "Set the root (without approval) of",
            (Self::Approve(_) | Self::ApproveChecked { .. }, Some(_)) => "Approve the root of",
            (Self::Approve(_) | Self::ApproveChecked { .. }, None) => {
                return Err(domain(
                    FILE_ID_UNAVAILABLE,
                    "the workspace root's file identity could not be read",
                ))
            }
        };
        let name = crate::prompt_text::quote_debug(&before.name);
        let summary = match (root.as_deref(), before.root.as_deref()) {
            (Some(root), _) => {
                folder_summary(&format!("{action} workspace {name}: "), root, suffix)
            }
            (None, Some(root)) => folder_summary(
                &format!("Clear the root of workspace {name}: "),
                root,
                suffix,
            ),
            (None, None) => {
                let summary = format!("Clear the root of workspace {name}{suffix}");
                (summary.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT).then_some(summary)
            }
        }
        .ok_or_else(|| {
            domain(
                "operator_summary_too_long",
                "workspace and folder do not fit in one presence prompt",
            )
        })?;
        Ok(WorkspaceRootPrecheck::Ready(Box::new(WorkspaceRootPlan {
            summary,
            workspace: before,
            root,
            identity,
        })))
    }

    pub fn commit(
        &self,
        writer: &JournalWriter<'_>,
        plan: &WorkspaceRootPlan,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let id = self.workspace_id()?;
        let key = self.request_key();
        let actor = match self {
            Self::Set(req) => req.actor.as_deref().unwrap_or("operator"),
            Self::Approve(_) | Self::ApproveChecked { .. } => "operator",
        };
        writer.mutation(self.op(), key, |tx| {
            let stale = || {
                domain(
                    "operator_approval_stale",
                    "the workspace or folder changed after operator confirmation",
                )
            };
            let current = workspace(tx, &id)?.ok_or_else(stale)?;
            if current != plan.workspace
                || self.target(&current).map_err(|_| stale())? != plan.root.as_deref()
                || plan.root.as_deref().and_then(FolderIdentity::read) != plan.identity
            {
                return Err(stale());
            }
            let Some(root) = plan.root.as_deref() else {
                let Self::Set(req) = self else {
                    return Err(stale());
                };
                let req = SetWorkspaceRootRequest {
                    workspace_id: id,
                    ..req.clone()
                };
                return writer.set_workspace_root_in(tx, &req, current.root, now);
            };
            let root_changed = current.root.as_deref() != Some(root);
            let mut approved_seq = current.approved_seq.filter(|_| {
                !root_changed
                    && plan
                        .identity
                        .as_ref()
                        .zip(current.approved_file.as_deref())
                        .is_some_and(|(identity, stored)| {
                            identity.matches(stored, current.approved_volume.as_deref())
                        })
            });
            let needs_approval = plan.identity.is_some() && approved_seq.is_none();
            // A path change already clears the old approval through the root projection.
            let needs_revocation =
                !root_changed && plan.identity.is_none() && current.approved_seq.is_some();
            let changed = root_changed || needs_approval || needs_revocation;
            let mut written = match self {
                // Keep the set reply and its request key on the root operation,
                // even when setting the same path only changes its approval.
                Self::Set(req) if changed => {
                    let req = SetWorkspaceRootRequest {
                        workspace_id: id.clone(),
                        ..req.clone()
                    };
                    Some(writer.write_workspace_root(tx, &req, now)?)
                }
                _ => None,
            };
            if needs_approval || needs_revocation {
                let row = writer.write_workspace_approval(
                    tx,
                    ApprovalChange {
                        workspace_id: id.clone(),
                        root: root.to_owned(),
                        file_id: plan
                            .identity
                            .as_ref()
                            .map(|identity| identity.file_id.clone()),
                        volume_uuid: plan
                            .identity
                            .as_ref()
                            .and_then(|identity| identity.volume_uuid.clone()),
                        actor: actor.into(),
                    },
                    now,
                )?;
                if needs_approval {
                    approved_seq = Some(row.0);
                }
                if written.is_none() {
                    written = Some(row);
                }
            }
            let (seq, payload) =
                written.map_or((None, Value::Null), |(seq, payload)| (Some(seq), payload));
            let mut value = json!({
                "workspaceId": id, "root": plan.root,
                "approval": approval(approved_seq),
            });
            if plan.identity.is_none() {
                value["unapprovedReason"] = json!(FILE_ID_UNAVAILABLE);
            }
            Ok(Action {
                changed,
                seq,
                value,
                payload,
            })
        })
    }
}

impl JournalWriter<'_> {
    fn write_workspace_approval(
        &self,
        tx: &Transaction<'_>,
        change: ApprovalChange,
        now: i64,
    ) -> Result<(i64, Value), RegistryError> {
        let op = if change.file_id.is_some() {
            APPROVE
        } else {
            UNAPPROVE
        };
        let payload =
            serde_json::to_value(&change).map_err(|e| domain("encode_failed", e.to_string()))?;
        let seq = append(tx, op, &payload, &change.actor, None, now, self.principal)?;
        change.apply(tx, seq, now)?;
        Ok((seq, payload))
    }

    pub fn unapprove_workspace_root_at(
        &self,
        req: WorkspaceApprovalRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let id = validate_workspace_id(&req.workspace_id)?;
        self.mutation(UNAPPROVE, None, |tx| {
            let current = workspace(tx, &id)?.ok_or_else(|| domain("not_found", &id))?;
            let (seq, payload) = if let Some(root) = current
                .root
                .as_ref()
                .filter(|_| current.approved_seq.is_some())
            {
                let (seq, payload) = self.write_workspace_approval(
                    tx,
                    ApprovalChange {
                        workspace_id: id.clone(),
                        root: root.clone(),
                        file_id: None,
                        volume_uuid: None,
                        actor: "operator".into(),
                    },
                    now,
                )?;
                (Some(seq), payload)
            } else {
                (None, Value::Null)
            };
            let mut value = json!({"workspaceId":id, "root":current.root});
            if current.root.is_some() {
                value["approval"] = json!(approval(None));
            }
            Ok(Action {
                changed: seq.is_some(),
                seq,
                value,
                payload,
            })
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalChange {
    workspace_id: String,
    root: String,
    file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    volume_uuid: Option<String>,
    actor: String,
}

impl ApprovalChange {
    fn apply(&self, tx: &Transaction<'_>, seq: i64, now: i64) -> rusqlite::Result<()> {
        if let Some(file_id) = &self.file_id {
            tx.execute(
             "INSERT INTO workspace_root_approval(workspace_id,root,file_id,journal_seq,actor,approved_at,volume_uuid)
              VALUES(?1,?2,?3,?4,?5,?6,?7)
              ON CONFLICT(workspace_id) DO UPDATE SET root=excluded.root,file_id=excluded.file_id,
                 journal_seq=excluded.journal_seq,actor=excluded.actor,approved_at=excluded.approved_at,
                 volume_uuid=excluded.volume_uuid",
                 params![self.workspace_id, self.root, file_id, seq, self.actor, now, self.volume_uuid],
            )?;
        } else {
            tx.execute(
                "DELETE FROM workspace_root_approval WHERE workspace_id=?1",
                [&self.workspace_id],
            )?;
        }
        Ok(())
    }
}

pub(crate) fn replay(
    tx: &Transaction<'_>,
    seq: i64,
    payload: Value,
    now: i64,
) -> rusqlite::Result<()> {
    let change: ApprovalChange =
        serde_json::from_value(payload).map_err(crate::shared_entry::decode_error)?;
    change.apply(tx, seq, now)
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct IdentityUpdate {
    workspace_id: String,
    root: String,
    approval_seq: i64,
    file_id: String,
    volume_uuid: String,
}

impl IdentityUpdate {
    fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        // Updating the evidence does not grant a new approval or change who
        // gave it. Replay targets the approval that startup actually checked.
        tx.execute(
            "UPDATE workspace_root_approval SET file_id=?1, volume_uuid=?2
             WHERE workspace_id=?3 AND root=?4 AND journal_seq=?5",
            params![
                self.file_id,
                self.volume_uuid,
                self.workspace_id,
                self.root,
                self.approval_seq
            ],
        )?;
        Ok(())
    }
}

pub(crate) fn replay_identity_update(tx: &Transaction<'_>, payload: Value) -> rusqlite::Result<()> {
    let update: IdentityUpdate =
        serde_json::from_value(payload).map_err(crate::shared_entry::decode_error)?;
    update.apply(tx)
}

pub(crate) struct IdentityCandidate {
    workspace_id: String,
    root: String,
    approval_seq: i64,
    stored: FolderIdentity,
}

pub(crate) fn identity_candidates(conn: &Connection) -> rusqlite::Result<Vec<IdentityCandidate>> {
    let mut stmt = conn.prepare(
        "SELECT a.workspace_id, a.root, a.journal_seq, a.file_id, a.volume_uuid
             FROM workspace_root_approval a JOIN workspace_root r
             ON a.workspace_id=r.workspace_id AND a.root=r.root ORDER BY a.workspace_id",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok(IdentityCandidate {
                workspace_id: row.get(0)?,
                root: row.get(1)?,
                approval_seq: row.get(2)?,
                stored: FolderIdentity {
                    file_id: row.get(3)?,
                    volume_uuid: row.get(4)?,
                },
            })
        })?
        .collect();
    rows
}

impl IdentityCandidate {
    pub(crate) fn observe(&self) -> Option<FolderIdentity> {
        FolderIdentity::read(&self.root)
            .filter(|live| live.refreshed_volume(&self.stored).is_some())
    }

    pub(crate) fn apply(
        &self,
        tx: &Transaction<'_>,
        current: FolderIdentity,
        now: i64,
    ) -> rusqlite::Result<()> {
        let Some(volume_uuid) = current.refreshed_volume(&self.stored).map(str::to_owned) else {
            return Ok(());
        };
        if !workspace(tx, &self.workspace_id)?.is_some_and(|workspace| {
            workspace.root.as_ref() == Some(&self.root)
                && workspace.approved_seq == Some(self.approval_seq)
                && workspace.approved_file.as_ref() == Some(&self.stored.file_id)
                && workspace.approved_volume == self.stored.volume_uuid
        }) {
            return Ok(());
        }
        let update = IdentityUpdate {
            workspace_id: self.workspace_id.clone(),
            root: self.root.clone(),
            approval_seq: self.approval_seq,
            file_id: current.file_id,
            volume_uuid,
        };
        append(
            tx,
            UPDATE_IDENTITY,
            &json!(update),
            "entorhinal",
            None,
            now,
            "entorhinal",
        )?;
        update.apply(tx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::{result, Fixture};
    use crate::CreateWorkspaceRequest;

    fn fixture() -> Fixture {
        let f = Fixture::new("ws-approval");
        f.store
            .with_principal("direct")
            .create_workspace_at(
                CreateWorkspaceRequest {
                    workspace_id: "studio".into(),
                    name: "Studio".into(),
                },
                1,
            )
            .unwrap();
        f
    }

    fn set_request(root: Option<String>) -> SetWorkspaceRootRequest {
        SetWorkspaceRootRequest {
            workspace_id: "studio".into(),
            root,
            ..Default::default()
        }
    }

    fn confirmed(store: &RegistryStore, write: WorkspaceRootWrite) -> Value {
        let WorkspaceRootPrecheck::Ready(plan) = write.precheck(store).unwrap() else {
            panic!("new request must be eligible for a prompt");
        };
        result(
            &write
                .commit(&store.with_principal("direct"), &plan, 42)
                .unwrap(),
        )
    }

    #[test]
    fn workspace_approval_checked_expected_root_rejects_a_cleared_root() {
        let f = fixture();
        let root = f.dir("folder");
        let expected_file_id = FolderIdentity::read(&root).unwrap().file_id;
        let write = WorkspaceRootWrite::ApproveChecked {
            workspace_id: "studio".into(),
            expected_file_id: expected_file_id.clone(),
            expected_root: Some(root.clone()),
        };
        f.store
            .set_workspace_root(set_request(Some(root.clone())))
            .unwrap();
        f.store.set_workspace_root(set_request(None)).unwrap();

        assert!(matches!(
            write.precheck(&f.store),
            Err(RegistryError::Domain { code, detail: Some(detail), .. })
                if code == "operator_approval_stale"
                    && detail == json!({ "expected": root, "current": null })
        ));
        let legacy = WorkspaceRootWrite::ApproveChecked {
            workspace_id: "studio".into(),
            expected_file_id,
            expected_root: None,
        };
        assert!(matches!(
            legacy.precheck(&f.store),
            Err(RegistryError::Domain { code, .. }) if code == "workspace_root_not_set"
        ));
    }

    #[test]
    fn workspace_approval_checked_commit_rechecks_path_and_file_identity() {
        for move_root in [true, false] {
            let f = fixture();
            let root = f.dir("folder");
            f.store
                .set_workspace_root(set_request(Some(root.clone())))
                .unwrap();
            let expected_file_id = FolderIdentity::read(&root).unwrap().file_id;
            let write = WorkspaceRootWrite::ApproveChecked {
                workspace_id: "studio".into(),
                expected_file_id: expected_file_id.clone(),
                expected_root: Some(root.clone()),
            };
            let WorkspaceRootPrecheck::Ready(plan) = write.precheck(&f.store).unwrap() else {
                panic!("matching root and file identity must allow a prompt");
            };

            let moved = f.root.join("moved-folder");
            std::fs::rename(&root, &moved).unwrap();
            if move_root {
                let moved =
                    RegistryStore::canonical_mutation_root(moved.to_str().unwrap()).unwrap();
                assert_eq!(
                    FolderIdentity::read(&moved).unwrap().file_id,
                    expected_file_id
                );
                f.store
                    .set_workspace_root(set_request(Some(moved)))
                    .unwrap();
            } else {
                std::fs::create_dir(&root).unwrap();
                assert_ne!(
                    FolderIdentity::read(&root).unwrap().file_id,
                    expected_file_id
                );
            }
            assert!(matches!(
                write.commit(&f.store.with_principal("direct"), &plan, 42),
                Err(RegistryError::Domain { code, detail: None, .. })
                    if code == "operator_approval_stale"
            ));
            assert_eq!(
                f.store.enumerate(None).unwrap().workspaces[0].approval,
                Some(approval(None))
            );
        }
    }

    #[cfg(unix)]
    fn refresh_with(store: &RegistryStore, now: i64, observe: impl Fn(&str) -> FolderIdentity) {
        for row in store.read(identity_candidates).unwrap() {
            let current = observe(&row.root);
            store
                .db
                .with_conn_fenced(|tx| row.apply(tx, current, now))
                .unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn workspace_approval_survives_device_renumbering() {
        let f = fixture();
        f.store
            .check_store_origin(Some("first-machine"), 40)
            .unwrap();
        let root = f.dir("folder");
        f.store
            .set_workspace_root(set_request(Some(root.clone())))
            .unwrap();
        let mut current = FolderIdentity::read(&root).unwrap();
        let live_volume_available = current.volume_uuid.is_some();
        let volume_uuid = current
            .volume_uuid
            .get_or_insert_with(|| "same-volume".into())
            .clone();
        let (dev, inode) = unix_parts(&current.file_id).unwrap();
        let stored_file = format!("unix:{}:{inode}", dev ^ 1);
        let payload = json!({"workspace_root_approval":[{
            "workspace_id":"studio", "root":root, "file_id":stored_file, "volume_uuid":volume_uuid,
            "journal_seq":0, "actor":"operator", "approved_at":42,
        }]});
        let seq = f
            .store
            .db
            .with_conn_fenced(|tx| {
                let seq = append(
                    tx,
                    crate::hub_join::LOCAL_ROOTS,
                    &payload,
                    "operator",
                    None,
                    42,
                    "direct",
                )?;
                crate::hub_join::replay_roots(tx, payload, seq)?;
                Ok(seq)
            })
            .unwrap();

        assert!(current.matches(&stored_file, Some(&volume_uuid)));
        let journal = f.store.journal_tail(seq - 1, 1).unwrap();
        let public: Value = serde_json::from_str(&journal.entries[0].payload_json).unwrap();
        let published_approval = &public["workspace_root_approval"][0];
        assert_eq!(published_approval["file_id"], stored_file);
        assert!(published_approval.get("volume_uuid").is_none());
        assert!(!current.matches(&stored_file, None));
        assert!(!current.matches(&stored_file, Some("another-volume")));
        assert!(!current.matches(&current.file_id, Some("another-volume")));
        assert!(!current.matches(
            &format!("unix:{}:{}", dev ^ 1, inode ^ 1),
            Some(&volume_uuid)
        ));
        if live_volume_available {
            let listed = f.store.enumerate(Some("studio")).unwrap();
            assert_eq!(listed.workspaces[0].approval, Some(approval(Some(seq))));
            assert_eq!(
                listed.workspaces[0].file_id.as_deref(),
                Some(current.file_id.as_str())
            );
            assert_eq!(listed.generation, seq, "reads do not journal a refresh");
            f.store
                .check_store_origin(Some("second-machine"), 43)
                .unwrap();
            assert!(f.store.is_foreign());
            let listed = f.store.enumerate(None).unwrap();
            assert_eq!(
                listed.workspaces[0].approval,
                Some(approval(None)),
                "foreign reads only use exact IDs"
            );
            assert_eq!(listed.generation, seq, "foreign startup does not refresh");
            f.store.adopt_store("second-machine", true, 44).unwrap();
        } else {
            refresh_with(&f.store, 44, |path| {
                assert_eq!(path, root);
                current.clone()
            });
        }
        assert_eq!(f.store.generation().unwrap(), seq + 1);
        assert!(f.store.journal_tail(seq, 1).unwrap().entries.is_empty());
        assert!(f.store.verify().unwrap().ok);
        refresh_with(&f.store, 44, |_| current.clone());
        assert_eq!(
            f.store.generation().unwrap(),
            seq + 1,
            "nothing to refresh again"
        );

        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE workspace_root_approval SET volume_uuid=NULL, file_id=?1",
                    [&stored_file],
                )
            })
            .unwrap();
        let drift = f.store.verify().unwrap();
        assert!(!drift.ok);
        assert_eq!(f.store.rebuild().unwrap().replay, drift.replay);
        assert!(f.store.verify().unwrap().ok);
        let restored = f
            .store
            .read(|conn| workspace(conn, "studio"))
            .unwrap()
            .unwrap();
        assert_eq!(
            restored.approved_volume.as_deref(),
            Some(volume_uuid.as_str())
        );
        assert_eq!(
            restored.approved_file.as_deref(),
            Some(current.file_id.as_str())
        );
        assert_eq!(restored.approved_seq, Some(seq));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn workspace_approval_macos_reads_volume_uuid_for_subdirectory() {
        let f = fixture();
        let root = f.dir("folder");
        let child = f.dir("folder/nested");
        let volume = FolderIdentity::read(&root)
            .unwrap()
            .volume_uuid
            .expect("test volume UUID");
        assert_eq!(volume.len(), 32);
        assert_eq!(
            FolderIdentity::read(&child).unwrap().volume_uuid,
            Some(volume)
        );
    }

    #[cfg(unix)]
    #[test]
    fn workspace_approval_migrates_v36_copy_without_adopting_stale_approval() {
        use cortexkit_store_types::StorageBackend;
        use std::time::Instant;

        let f = Fixture::new("ws-approval-migration");
        let descriptor_for = |name| {
            let mut descriptor = f.store.descriptor.as_ref().clone();
            descriptor.module_id.push_str("-copy");
            descriptor.backend = StorageBackend::Sqlite {
                path: f.root.join(name).into_os_string().into_string().unwrap(),
            };
            descriptor
        };
        let old_descriptor = descriptor_for("v36.db");
        let old =
            RegistryStore::open_with_migrations(&old_descriptor, &crate::MIGRATIONS[..36]).unwrap();
        old.db
            .with_conn_fenced(|tx| {
                tx.execute("INSERT INTO store_origin VALUES('this-machine', 1)", [])
            })
            .unwrap();
        let current_root = f.dir("current");
        let stale_root = f.dir("stale");
        for (workspace, root) in [("current", &current_root), ("stale", &stale_root)] {
            old.with_principal("direct")
                .create_workspace_at(
                    CreateWorkspaceRequest {
                        workspace_id: workspace.into(),
                        name: workspace.into(),
                    },
                    1,
                )
                .unwrap();
            old.set_workspace_root(SetWorkspaceRootRequest {
                workspace_id: workspace.into(),
                root: Some(root.clone()),
                ..Default::default()
            })
            .unwrap();
        }
        let mut current = FolderIdentity::read(&current_root).unwrap();
        let stale_file = FolderIdentity::read(&stale_root).unwrap().file_id;

        let seed_approval = |op, payload: Value, workspace, root, file: &str| {
            old.db.with_conn_fenced(|tx| {
                let seq = append(tx, op, &payload, "operator", None, 42, "direct")?;
                tx.execute(
                    "INSERT INTO workspace_root_approval(workspace_id,root,file_id,journal_seq,actor,approved_at)
                     VALUES(?1,?2,?3,?4,'operator',42)",
                    params![workspace, root, file, seq],
                )?;
                Ok(seq)
            }).unwrap()
        };
        let current_seq = seed_approval(
            APPROVE,
            json!({
                "workspaceId":"current", "root":current_root, "fileId":current.file_id, "actor":"operator",
            }),
            "current",
            &current_root,
            &current.file_id,
        );
        // A pre-migration local hub-join snapshot also lacks the UUID column.
        let stale_seq = seed_approval(
            crate::hub_join::LOCAL_ROOTS,
            json!({
                "workspace_root_approval":[{
                    "workspace_id":"stale", "root":stale_root, "file_id":stale_file,
                    "journal_seq":0, "actor":"operator", "approved_at":42,
                }],
            }),
            "stale",
            &stale_root,
            &stale_file,
        );
        std::fs::rename(&stale_root, f.root.join("original")).unwrap();
        std::fs::create_dir(&stale_root).unwrap();
        let mut replacement = FolderIdentity::read(&stale_root).unwrap();
        assert_ne!(replacement.file_id, stale_file);

        let copy = descriptor_for("copy.db");
        old.db
            .with_conn(|conn| {
                conn.execute("VACUUM INTO ?1", [f.root.join("copy.db").to_str().unwrap()])
            })
            .unwrap();
        drop(old);
        let start = Instant::now();
        let migrated = RegistryStore::open(&copy).unwrap();
        let open = start.elapsed();
        assert_eq!(migrated.generation().unwrap(), stale_seq);
        migrated
            .check_store_origin(Some("other-machine"), 43)
            .unwrap();
        assert!(migrated.is_foreign());
        assert_eq!(
            migrated.generation().unwrap(),
            stale_seq,
            "no refresh for a foreign store"
        );
        migrated.check_store_origin(None, 44).unwrap();
        assert_eq!(
            migrated.generation().unwrap(),
            stale_seq,
            "no refresh for an unverified origin"
        );

        let start = Instant::now();
        migrated
            .check_store_origin(Some("this-machine"), 45)
            .unwrap();
        assert!(!migrated.is_foreign());
        assert_eq!(
            migrated.generation().unwrap(),
            stale_seq,
            "the origin check does not refresh"
        );
        migrated
            .refresh_folder_identities(
                "this-machine",
                45,
                start + std::time::Duration::from_secs(30),
            )
            .unwrap();
        eprintln!(
            "v36 fixture copy (2 approvals) to v{}: open {open:?}, origin check and upkeep {:?}; live volume UUID available: {}",
            crate::SCHEMA_VERSION,
            start.elapsed(),
            current.volume_uuid.is_some()
        );

        // CI on Linux often uses an overlay with no block-device UUID link.
        // In that case supply volume evidence to exercise the same upkeep.
        if current.volume_uuid.is_none() {
            assert_eq!(migrated.generation().unwrap(), stale_seq);
            current.volume_uuid = Some("test-volume".into());
            replacement.volume_uuid.clone_from(&current.volume_uuid);
            refresh_with(&migrated, 46, |path| match path {
                path if path == current_root => current.clone(),
                path if path == stale_root => replacement.clone(),
                _ => panic!("unexpected root {path}"),
            });
        }
        assert_eq!(migrated.generation().unwrap(), stale_seq + 1);
        let (valid, stale) = migrated
            .read(|conn| {
                Ok((
                    workspace(conn, "current")?.unwrap(),
                    workspace(conn, "stale")?.unwrap(),
                ))
            })
            .unwrap();
        assert_eq!(valid.approved_seq, Some(current_seq));
        assert_eq!(valid.approved_volume, current.volume_uuid);
        assert_eq!(stale.approved_file.as_deref(), Some(stale_file.as_str()));
        assert_eq!(stale.approved_volume, None);
        assert_eq!(
            migrated.enumerate(Some("stale")).unwrap().workspaces[0].approval,
            Some(approval(None))
        );
        assert!(migrated.verify().unwrap().ok);
        assert!(migrated.rebuild().unwrap().replay.ok);
    }

    #[test]
    fn prompt_text_workspace_root_escapes_workspace_name() {
        let f = fixture();
        crate::prompt_text::fixtures::assert_prompt(
            r#"Clear the root of workspace "Sample Name""#,
            |name| {
                f.store
                    .apply_entry("fixture", "{}", "test", None, |tx| {
                        tx.execute(
                            "UPDATE workspace SET name=?1 WHERE workspace_id='studio'",
                            [name],
                        )
                    })
                    .unwrap();
                let WorkspaceRootPrecheck::Ready(plan) = WorkspaceRootWrite::Set(set_request(None))
                    .precheck(&f.store)
                    .unwrap()
                else {
                    panic!("expected a prompt")
                };
                plan.summary().to_owned()
            },
        );
    }

    #[test]
    fn prompt_text_workspace_root_keeps_native_path_separators() {
        let f = fixture();
        let root = f.dir("workspace-root");
        let write = WorkspaceRootWrite::Set(set_request(Some(root.clone())));
        let WorkspaceRootPrecheck::Ready(plan) = write.precheck(&f.store).unwrap() else {
            panic!("expected a prompt");
        };
        assert_eq!(
            plan.summary(),
            format!(r#"Set and approve the root of workspace "Studio": "{root}""#),
        );
    }

    #[test]
    fn workspace_approval_shortens_only_the_prompt_for_a_long_root() {
        let f = fixture();
        let base = f.dir("folders");
        let tail = "Projects/workspace-root";
        let padding = 175_usize
            .saturating_sub(base.chars().count() + 2 + tail.len())
            .max(1);
        let root = f.dir(&format!("folders/{}/{tail}", "d".repeat(padding)));
        let write = WorkspaceRootWrite::Set(set_request(Some(root.clone())));
        let WorkspaceRootPrecheck::Ready(plan) = write.precheck(&f.store).unwrap() else {
            panic!("expected a prompt");
        };
        let summary = plan.summary();
        assert!(summary.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT);
        assert!(summary.starts_with(r#"Set and approve the root of workspace "Studio": "#));
        assert!(
            summary.contains('…') || summary.contains("\"~"),
            "{summary}"
        );
        // A path that isn't shown whole is followed by its code.
        let shown = summary
            .rsplit_once(" (path ")
            .map_or(&*summary, |(shown, _)| shown);
        assert!(shown.ends_with("workspace-root\""), "{summary}");
        let reply = write
            .commit(&f.store.with_principal("direct"), &plan, 42)
            .unwrap();
        assert_eq!(result(&reply)["root"], root);
        assert_eq!(
            f.store.enumerate(Some("studio")).unwrap().workspaces[0].root,
            Some(root)
        );
    }

    #[test]
    fn workspace_approval_verify_and_rebuild_restore_exact_record_even_after_replacement() {
        let f = fixture();
        let root = f.dir("folder");
        let original = FolderIdentity::read(&root).unwrap().file_id;
        let mut req = set_request(Some(root.clone()));
        req.workspace_id = " \u{2003}studio\t".into();
        req.actor = Some("Named operator".into());
        let reply = confirmed(&f.store, WorkspaceRootWrite::Set(req));
        assert_eq!(reply["workspaceId"], "studio");
        let seq = reply["approval"]["journalSeq"].as_i64().unwrap();
        assert!(f.store.verify().unwrap().ok);

        std::fs::rename(&root, f.root.join("original-folder")).unwrap();
        std::fs::create_dir(&root).unwrap();
        assert_ne!(FolderIdentity::read(&root).unwrap().file_id, original);
        assert_eq!(
            f.store.enumerate(None).unwrap().workspaces[0].approval,
            Some(approval(None))
        );
        f.store
            .db
            .with_conn_fenced(|tx| tx.execute("DELETE FROM workspace_root_approval", []))
            .unwrap();
        let drift = f.store.verify().unwrap();
        assert!(!drift.ok);
        assert_eq!(drift.replay.tables[0].table, "workspace_root_approval");
        assert_eq!(f.store.rebuild().unwrap().replay, drift.replay);
        let actual = f.store.read(|conn| conn.query_row(
            "SELECT root,file_id,journal_seq,actor,approved_at FROM workspace_root_approval WHERE workspace_id='studio'",
            [], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?, row.get::<_, String>(3)?, row.get::<_, i64>(4)?)),
        )).unwrap();
        assert_eq!(actual, (root, original, seq, "Named operator".into(), 42));
        assert!(f.store.verify().unwrap().ok);
        assert_eq!(
            f.store.enumerate(Some("studio")).unwrap().workspaces[0].approval,
            Some(approval(None))
        );
    }

    #[test]
    fn workspace_approval_path_changes_clear_the_record_before_it_can_be_reused() {
        let f = fixture();
        let initial = f.dir("first");
        let other = f.dir("second");
        for root in [Some(other), None] {
            confirmed(
                &f.store,
                WorkspaceRootWrite::Set(set_request(Some(initial.clone()))),
            );
            f.store
                .set_workspace_root(set_request(root.clone()))
                .unwrap();
            let before = f
                .store
                .read(|conn| workspace(conn, "studio"))
                .unwrap()
                .unwrap();
            assert_eq!(before.root, root);
            let records: i64 = f
                .store
                .read(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM workspace_root_approval", [], |row| {
                        row.get(0)
                    })
                })
                .unwrap();
            assert_eq!(
                records, 0,
                "a path change must delete the record, not just hide it"
            );
            f.store
                .set_workspace_root(set_request(Some(initial.clone())))
                .unwrap();
            assert_eq!(
                f.store.enumerate(None).unwrap().workspaces[0].approval,
                Some(approval(None))
            );
            assert!(f.store.verify().unwrap().ok);
        }
    }

    #[test]
    fn workspace_approval_set_preserves_the_legacy_journal_tail_entry() {
        let unapproved = fixture();
        let approved = fixture();
        let req = SetWorkspaceRootRequest {
            request_key: Some("set-root".into()),
            ..set_request(Some(unapproved.dir("folder")))
        };
        let before = approved.store.generation().unwrap();
        unapproved
            .store
            .with_principal("direct")
            .set_workspace_root_at(req.clone(), 41)
            .unwrap();
        let reply = confirmed(&approved.store, WorkspaceRootWrite::Set(req));

        let legacy = unapproved.store.journal_tail(before, 100).unwrap();
        let mut tail = approved.store.journal_tail(before, 100).unwrap();
        assert_eq!(
            tail.entries.len(),
            1,
            "the visible row must be the root change, not approval"
        );
        assert_eq!(tail.entries[0].op, SET);
        tail.entries[0].seq = legacy.entries[0].seq;
        tail.entries[0].created_at = legacy.entries[0].created_at;
        assert_eq!(
            serde_json::to_vec(&tail.entries).unwrap(),
            serde_json::to_vec(&legacy.entries).unwrap()
        );
        assert_eq!(
            reply["approval"],
            json!({"journalSeq":before+2,"state":"approved"})
        );
        assert_eq!(tail.generation, before + 2);
    }

    #[test]
    fn workspace_approval_never_enters_shared_log_or_agent_feeds() {
        let f = fixture();
        f.store
            .apply_entry("identity_log.enable", "{}", "fixture", None, |tx| {
                tx.execute("UPDATE identity_log_state SET state='enabled'", [])?;
                Ok(())
            })
            .unwrap();
        let before = f.store.generation().unwrap();
        let root = f.dir("folder");
        confirmed(&f.store, WorkspaceRootWrite::Set(set_request(Some(root))));
        let req = WorkspaceApprovalRequest {
            workspace_id: "studio".into(),
        };
        f.store
            .with_principal("direct")
            .unapprove_workspace_root_at(req.clone(), 43)
            .unwrap();
        confirmed(&f.store, WorkspaceRootWrite::Approve(req));

        let rows = f.store.read(|conn| {
            let mut stmt = conn.prepare("SELECT op, stream, entry IS NULL FROM registry_journal WHERE seq>?1 ORDER BY seq")?;
            let rows = stmt.query_map([before], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        }).unwrap();
        assert_eq!(
            rows,
            [SET, APPROVE, UNAPPROVE, APPROVE].map(|op| (op.into(), "local".into(), true))
        );
        let tail = f.store.journal_tail(before, 100).unwrap();
        assert_eq!(tail.entries.len(), 1);
        assert_eq!(tail.entries[0].op, SET);
        assert_eq!(tail.generation, before + 4);
        let changes = f.store.agent_changes(before, Some(100)).unwrap();
        assert!(changes.entries.is_empty());
        assert_eq!(changes.cursor, before + 4);
        assert!(f.store.verify().unwrap().ok);
    }
}
