//! Convert historical project-pack assignments without changing their identities.

use std::collections::{BTreeMap, BTreeSet};

use entorhinal_catalog::{record::MemoryRole, Kind};
use rusqlite::{Connection, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    catalog_install_target::{self as install, InstallPinSet, InstallSelection},
    mutations::{append, domain, Action},
    project_pack::{self, defaults::apply, PackIdentity},
    shared_entry::decode_error,
    JournalWriter, RegistryError, RegistryStore,
};

pub const OP: &str = install::CUTOVER;

#[cfg(test)]
mod tests;

pub(crate) const V51_RETIRE_AGENT_PINS: &str = r#"
DROP TABLE catalog_pin;
DROP TABLE catalog_pin_set;
-- Preserve exact publisher evidence a legacy memory pack could read from an agent generation.
INSERT OR IGNORE INTO project_pack_certification
SELECT p.value->>'name', p.value->>'version', 'memory-profile', p.value->>'manifest_sha256',
       p.value->>'archive_sha256', f.value->>'fingerprint'
FROM catalog_generation g,
     json_each(CASE WHEN json_valid(g.closure) THEN g.closure ELSE '[]' END) p,
     json_each(CASE WHEN json_valid(g.publisher_facts) THEN g.publisher_facts ELSE '[]' END) f
WHERE g.target='agent' AND p.type='object' AND f.type='object' AND p.value->>'kind'='memory-profile'
  AND json_type(f.value,'$.first_party')='true'
  AND f.value->>'name'=p.value->>'name' AND f.value->>'fingerprint'=p.value->>'publisher_fingerprint';
DELETE FROM catalog_generation WHERE target='agent';
UPDATE consent_request
SET state='refused', outcome_json='{"error":{"code":"operation_retired","message":"per-Fonso catalog installs are retired","detail":{"replacement":"catalog.install_target_set"}}}'
WHERE state='awaiting' AND (tool='catalog.app_install'
    OR (tool='catalog_install' AND request_key NOT LIKE 'propose:%'));
ALTER TABLE project_pack RENAME COLUMN version TO legacy_version;
ALTER TABLE project_pack RENAME COLUMN manifest_sha256 TO legacy_manifest_sha256;
ALTER TABLE project_pack RENAME COLUMN archive_sha256 TO legacy_archive_sha256;
ALTER TABLE project_pack RENAME COLUMN publisher_fingerprint TO legacy_publisher_fingerprint;
"#;

#[derive(PartialEq, Eq)]
pub struct Inputs {
    pub selection: InstallSelection,
    pub legacy: BTreeMap<String, PackIdentity>,
}

impl Inputs {
    pub fn candidates(&self) -> impl Iterator<Item = &PackIdentity> {
        let mut identities = BTreeMap::<_, BTreeSet<_>>::new();
        for pack in self.legacy.values() {
            identities.entry(&pack.name).or_default().insert(pack);
        }
        identities
            .into_values()
            .filter_map(|packs| (packs.len() == 1).then(|| *packs.first().expect("one identity")))
    }
}

fn inputs(conn: &Connection) -> rusqlite::Result<Inputs> {
    let legacy = conn.prepare(
        "SELECT name,legacy_version,legacy_manifest_sha256,legacy_archive_sha256,
                legacy_publisher_fingerprint,project_id FROM project_pack WHERE legacy_version IS NOT NULL",
    )?.query_map([], |row| Ok((row.get(5)?, project_pack::identity_at(row)?)))?
      .collect::<rusqlite::Result<_>>()?;
    Ok(Inputs {
        selection: install::read(conn)?,
        legacy,
    })
}

impl RegistryStore {
    pub fn catalog_cutover_inputs(&self) -> Result<Inputs, RegistryError> {
        self.read(inputs)
    }

    pub fn catalog_legacy_pack_count(&self) -> Result<u64, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM project_pack WHERE legacy_version IS NOT NULL",
                [],
                |row| row.get::<_, i64>(0).map(|count| count as u64),
            )
        })
    }
}

fn contains_root(selection: &InstallSelection, pack: &PackIdentity) -> bool {
    selection.closure.iter().any(|pin| {
        pin.root
            && pin.kind == Kind::MemoryProfile
            && pin.role == Some(MemoryRole::Project)
            && PackIdentity::from_pin(pin) == *pack
    })
}

fn invalid(message: &str) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(message.into())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    op: String,
    selection: InstallSelection,
    packs: BTreeMap<String, PackIdentity>,
    statement: Option<apply::Statement>,
}

impl Entry {
    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != OP || self.packs.is_empty() {
            return Err(invalid("invalid catalog cutover entry"));
        }
        let before = inputs(tx)?;
        let names = self
            .packs
            .values()
            .map(|pack| &pack.name)
            .collect::<BTreeSet<_>>();
        let eligible = before
            .candidates()
            .map(|pack| (&pack.name, pack))
            .collect::<BTreeMap<_, _>>();
        if self.packs.iter().any(|(project, pack)| {
            before.legacy.get(project) != Some(pack)
                || eligible.get(&pack.name) != Some(&pack)
                || !contains_root(&self.selection, pack)
        }) || before
            .legacy
            .iter()
            .any(|(project, pack)| names.contains(&pack.name) && !self.packs.contains_key(project))
        {
            return Err(invalid(
                "catalog cutover does not match all legacy rows of a converted pack",
            ));
        }
        for pin in &before.selection.closure {
            let Some(next) = self
                .selection
                .closure
                .iter()
                .find(|next| next.name == pin.name)
            else {
                return Err(invalid("catalog cutover cannot remove a held package"));
            };
            if next.version != pin.version
                || next.source != pin.source
                || next.kind != pin.kind
                || next.role != pin.role
                || before.selection.incarnation(&pin.name) != self.selection.incarnation(&pin.name)
            {
                return Err(invalid("catalog cutover cannot change a held package"));
            }
        }
        if before
            .selection
            .pins
            .iter()
            .any(|pin| !self.selection.pins.contains(pin))
        {
            return Err(invalid("catalog cutover cannot change a held root"));
        }
        if self.selection.pins.iter().any(|pin| {
            !before.selection.pins.contains(pin)
                && (!names.contains(&pin.name)
                    || pin.installed_by != install::InstalledBy::Person
                    || pin.card_id.is_some())
        }) {
            return Err(invalid(
                "catalog cutover can only add the converted legacy packs as roots",
            ));
        }
        if let Some(statement) = &self.statement {
            apply::write_statement(tx, statement)?;
            tx.execute(
                "DELETE FROM catalog_use WHERE owner='entorhinal' AND user_kind='kind'",
                [],
            )?;
        }
        InstallPinSet {
            default_install: None,
            automatic_audit: vec![],
            automatic_tried: vec![],
            op: install::SET_OP.into(),
            selection: self.selection.clone(),
            edit: None,
            base_pin_digest: None,
        }
        .apply(tx)?;
        for (project, pack) in &self.packs {
            tx.execute("UPDATE project_pack SET legacy_version=NULL,legacy_manifest_sha256=NULL,
                        legacy_archive_sha256=NULL,legacy_publisher_fingerprint=NULL WHERE project_id=?1", [project])?;
            project_pack::replace_project_use(tx, project, Some(&pack.name))?;
        }
        Ok(())
    }
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: Entry = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(decode_error)?;
    entry.apply(tx)
}

impl JournalWriter<'_> {
    pub fn write_catalog_cutover(
        &self,
        planned: &Inputs,
        mut selection: InstallSelection,
        converted: &BTreeSet<String>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.mutation(OP, None, |tx| {
            let current = inputs(tx)?;
            if current != *planned {
                return Err(domain(
                    "head_moved",
                    "legacy project packs or the install selection changed during cutover",
                ));
            }
            let packs: BTreeMap<_, _> = current
                .legacy
                .into_iter()
                .filter(|(_, pack)| converted.contains(&pack.name))
                .collect();
            if packs.is_empty() {
                return Ok(Action {
                    changed: false,
                    seq: None,
                    value: json!({"noop":true}),
                    payload: json!({}),
                });
            }
            let op_id = install::stamp_install(&mut selection, &current.selection)?;
            let value = json!({"converted":packs.len()});
            let entry = Entry {
                op: OP.into(),
                selection,
                packs,
                statement: apply::newer_statement(tx)?,
            };
            entry.apply(tx)?;
            let payload = json!({"entry":entry,"op_id":op_id});
            let seq = append(tx, OP, &payload, "entorhinal", None, now, self.principal)?;
            Ok(Action {
                changed: true,
                seq: Some(seq),
                value,
                payload,
            })
        })
    }
}
