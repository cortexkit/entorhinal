//! Durable evidence of the owner reviews and groups selected during a removal.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{mutations::domain, shared_entry, RegistryError, RegistryStore};

pub const SHARED_OP: &str = "project.removal";
pub const TABLE: &str = "project_removal_receipt";
/// Leave space for the registry removal in the same hub entry as the owners.
pub const OWNERS_BYTE_LIMIT: usize = 64 * 1024;
pub(crate) const V66_PROJECT_REMOVAL_RECEIPT: &str = "
    CREATE TABLE project_removal_receipt (
        removal_id TEXT PRIMARY KEY NOT NULL,
        project_id TEXT NOT NULL,
        removed_at_ms INTEGER NOT NULL,
        owners TEXT NOT NULL
    );
    CREATE INDEX project_removal_receipt_project ON project_removal_receipt(project_id);
";

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    AllComputers,
    ThisComputer,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub computer: String,
    pub module: String,
    pub scope: Scope,
    pub review_digest: String,
    pub selected: Vec<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub shared_with: Option<Vec<String>>,
}

/// A missing member is optional, but a present member must have its declared type.
pub fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn valid_id(value: &str) -> bool {
    lower_hex(value, 32)
}

pub(crate) fn invalid_field(field: &str, reason: &str) -> RegistryError {
    RegistryError::Domain {
        code: "invalid_params".into(),
        message: format!("{field}: {reason}"),
        detail: Some(json!({"field":field})),
    }
}

pub fn validate_owners(owners: &[Owner]) -> Result<(), RegistryError> {
    if owners.len() > 32 {
        return Err(invalid_field("owners", "at most 32 entries are allowed"));
    }
    fn key(owner: &Owner) -> (&str, &str, Scope) {
        (&owner.computer, &owner.module, owner.scope)
    }
    let mut shared = BTreeSet::new();
    let mut previous = None;
    for (i, owner) in owners.iter().enumerate() {
        let error =
            |field: &str, reason: &str| invalid_field(&format!("owners[{i}].{field}"), reason);
        if !valid_id(&owner.computer) {
            return Err(error(
                "computer",
                "expected a 32-character lowercase hex id",
            ));
        }
        if owner.module.is_empty()
            || !owner
                .module
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
        {
            return Err(error("module", "expected a module id"));
        }
        if !lower_hex(&owner.review_digest, 64) {
            return Err(error(
                "review_digest",
                "expected 64 lowercase hex characters",
            ));
        }
        if owner.selected.len() > 64
            || owner
                .selected
                .iter()
                .any(|id| !(1..=128).contains(&id.len()))
            || owner.selected.iter().collect::<BTreeSet<_>>().len() != owner.selected.len()
        {
            return Err(error(
                "selected",
                "expected at most 64 unique group ids of 1–128 bytes",
            ));
        }
        match (owner.scope, &owner.shared_with) {
            (Scope::AllComputers, Some(ids))
                if ids.len() <= 32
                    && ids.iter().all(|id| valid_id(id))
                    && ids.windows(2).all(|pair| pair[0] < pair[1])
                    && !ids.is_empty() =>
            {
                if ids.first() != Some(&owner.computer) {
                    return Err(error("computer", "must be the first id in shared_with"));
                }
            }
            (Scope::ThisComputer, None) => (),
            (Scope::ThisComputer, Some(_)) => {
                return Err(error("shared_with", "not allowed for this_computer"))
            }
            (Scope::AllComputers, _) => {
                return Err(error(
                    "shared_with",
                    "expected 1–32 sorted, unique machine ids",
                ))
            }
        }
        if (owner.scope == Scope::AllComputers && !shared.insert(&owner.module))
            || previous.is_some_and(|prev| prev >= key(owner))
        {
            return Err(invalid_field("owners", "entries must be unique and sorted by computer, module, and scope; shared reviews appear once per module"));
        }
        previous = Some(key(owner));
    }
    let actual_bytes = shared_entry::canonical_bytes(&owners).len();
    if actual_bytes > OWNERS_BYTE_LIMIT {
        return Err(RegistryError::Domain {
            code: "invalid_params".into(),
            message: "owners: the canonical JSON exceeds the removal receipt size limit".into(),
            detail: Some(json!({"limit_bytes":OWNERS_BYTE_LIMIT,"actual_bytes":actual_bytes})),
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub removal_id: String,
    pub project_id: String,
    pub removed_at_ms: i64,
    pub owners: Vec<Owner>,
}

impl Receipt {
    pub(crate) fn insert(&self, conn: &Connection) -> rusqlite::Result<()> {
        conn.execute(
            "INSERT INTO project_removal_receipt(removal_id,project_id,removed_at_ms,owners)
             VALUES(?1,?2,?3,?4)",
            params![
                self.removal_id,
                self.project_id,
                self.removed_at_ms,
                serde_json::to_string(&self.owners).map_err(shared_entry::decode_error)?
            ],
        )?;
        Ok(())
    }

    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            removal_id: row.get(0)?,
            project_id: row.get(1)?,
            removed_at_ms: row.get(2)?,
            owners: serde_json::from_str(&row.get::<_, String>(3)?)
                .map_err(shared_entry::decode_error)?,
        })
    }

    fn retain_module(&mut self, module: Option<&str>) {
        if let Some(module) = module {
            self.owners.retain(|owner| owner.module == module);
        }
    }
}

pub(crate) fn validate_shared_row(row: &shared_entry::SharedRow) -> rusqlite::Result<()> {
    let invalid =
        || rusqlite::Error::ToSqlConversionFailure("invalid project removal receipt".into());
    if !row["removal_id"].as_str().is_some_and(valid_id)
        || row["project_id"].as_str().is_none_or(str::is_empty)
        || row["removed_at_ms"].as_i64().is_none()
    {
        return Err(invalid());
    }
    let owners: Vec<Owner> = serde_json::from_str(row["owners"].as_str().ok_or_else(invalid)?)
        .map_err(shared_entry::decode_error)?;
    validate_owners(&owners)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn replay(conn: &Connection, value: &Value) -> rusqlite::Result<()> {
    if let Some(record) = value.get("removal_receipt") {
        let receipt: Receipt =
            serde_json::from_value(record.clone()).map_err(shared_entry::decode_error)?;
        receipt.insert(conn)?;
    }
    Ok(())
}

impl RegistryStore {
    pub fn project_removal_receipt(
        &self,
        id: &str,
        module: Option<&str>,
    ) -> Result<Receipt, RegistryError> {
        let mut receipt = self.read(|conn| {
            conn.query_row(
                "SELECT removal_id,project_id,removed_at_ms,owners FROM project_removal_receipt WHERE removal_id=?1",
                [id], Receipt::read,
            ).optional()
        })?.ok_or_else(|| domain("not_found", id))?;
        receipt.retain_module(module);
        Ok(receipt)
    }

    pub fn project_removal_receipts(
        &self,
        project: Option<&str>,
        module: Option<&str>,
    ) -> Result<Vec<Receipt>, RegistryError> {
        let mut receipts = self.read(|conn| {
            let mut query = conn.prepare(
                "SELECT removal_id,project_id,removed_at_ms,owners FROM project_removal_receipt
                 WHERE (?1 IS NULL OR project_id=?1) ORDER BY removed_at_ms,removal_id",
            )?;
            let rows = query
                .query_map([project], Receipt::read)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        for receipt in &mut receipts {
            receipt.retain_module(module);
        }
        Ok(receipts)
    }

    pub fn project_removal_receipt_head(&self) -> Result<i64, RegistryError> {
        // The table is append-only. Each local or remote receipt advances the marker.
        self.read(|conn| {
            conn.query_row("SELECT count(*) FROM project_removal_receipt", [], |row| {
                row.get(0)
            })
        })
    }
}
