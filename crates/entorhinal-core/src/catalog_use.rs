//! Journaled package-use rows. The writer plans against the installed lock;
//! replicas apply only the row changes recorded in the entry.

use rusqlite::{params, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::shared_entry::decode_error;

pub const ENTRY_OP: &str = "catalog.use";

mod report;
pub(crate) use report::counted_uses;
pub(crate) use report::summarize_uses;
pub use report::{Membership, UseSummary, WriteContext};
#[cfg(test)]
mod tests;

pub(crate) const V49_CATALOG_USE_LIFETIME: &str = r#"
CREATE TRIGGER catalog_use_terminal_agent AFTER UPDATE OF terminal_reason ON agent
WHEN NEW.terminal_reason IS NOT NULL AND OLD.terminal_reason IS NULL
BEGIN DELETE FROM catalog_use WHERE user_kind='agent' AND user_id=NEW.agent_id; END;
CREATE TRIGGER catalog_use_remove_project AFTER DELETE ON project
BEGIN DELETE FROM catalog_use WHERE user_kind='project' AND user_id=OLD.project_id; END;
"#;

// Declaration order is wire order for refusal and inventory lists.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserKind {
    Agent,
    Computer,
    Kind,
    Project,
}

impl UserKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Computer => "computer",
            Self::Kind => "kind",
            Self::Project => "project",
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct User {
    pub kind: UserKind,
    pub id: String,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stamp {
    pub package: String,
    pub incarnation: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportedUse {
    pub package: String,
    pub incarnation: String,
    pub user: User,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Set {
        owner: String,
        package: String,
        incarnation: String,
        user: User,
    },
    Clear {
        owner: String,
        package: String,
        incarnation: String,
        user: User,
    },
    Sync {
        owner: String,
        users: Vec<User>,
        uses: Vec<ReportedUse>,
        seen: Vec<Stamp>,
    },
}

impl Request {
    pub fn owner(&self) -> &str {
        match self {
            Self::Set { owner, .. } | Self::Clear { owner, .. } | Self::Sync { owner, .. } => owner,
        }
    }

    /// Only these owners carry their per-agent use state across a move.
    pub fn follows_agent(&self) -> bool {
        matches!(self.owner(), "basal" | "prefrontal")
    }

    pub fn users(&self) -> impl Iterator<Item = &User> {
        let (listed, used) = match self {
            Self::Set { user, .. } | Self::Clear { user, .. } => {
                (std::slice::from_ref(user), [].as_slice())
            }
            Self::Sync { users, uses, .. } => (users.as_slice(), uses.as_slice()),
        };
        listed.iter().chain(used.iter().map(|row| &row.user))
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowKey {
    pub package: String,
    pub user: User,
    pub owner: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Detach {
    Auto,
    Refuse,
}

impl Detach {
    fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Refuse => "refuse",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub key: RowKey,
    pub incarnation: String,
    pub detach: Detach,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Changes {
    pub delete: Vec<RowKey>,
    pub write: Vec<Row>,
}

impl Changes {
    pub fn is_empty(&self) -> bool {
        self.delete.is_empty() && self.write.is_empty()
    }

    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        for key in &self.delete {
            tx.execute(
                "DELETE FROM catalog_use WHERE package=?1 AND user_kind=?2 AND user_id=?3 AND owner=?4",
                params![key.package, key.user.kind.as_str(), key.user.id, key.owner],
            )?;
        }
        for row in &self.write {
            let key = &row.key;
            tx.execute(
                "INSERT INTO catalog_use(package,user_kind,user_id,owner,detach,incarnation) \
                 VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(package,user_kind,user_id,owner) DO UPDATE \
                 SET incarnation=excluded.incarnation,detach=excluded.detach",
                params![
                    key.package,
                    key.user.kind.as_str(),
                    key.user.id,
                    key.owner,
                    row.detach.as_str(),
                    row.incarnation
                ],
            )?;
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub op: String,
    pub request: Request,
    pub changes: Changes,
}

pub(crate) fn apply_entry(tx: &Transaction<'_>, body: Value) -> rusqlite::Result<()> {
    let entry: Entry =
        serde_json::from_value(body.get("entry").cloned().unwrap_or(body)).map_err(decode_error)?;
    entry.apply(tx)
}

impl Entry {
    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        self.changes.apply(tx)
    }
}
