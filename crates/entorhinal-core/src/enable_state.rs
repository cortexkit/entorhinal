//! Durable enable plans and transitions. The module holds its writer lock while
//! capturing a plan; retries use the saved image even if registry rows change.

use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    mutations::{append, domain},
    remote_apply::RemoteEntry,
    shared_entry::{
        decode_error, ProjectEntry, SharedRow, SharedState, TableChanges, AGENT_SHARED_TABLES,
        PROJECT_SHARED_TABLES,
    },
    RegistryError, RegistryStore,
};

pub(crate) const HUB_SNAPSHOT: &str = "hub.snapshot";

fn registry_is_empty(conn: &Connection) -> rusqlite::Result<bool> {
    // Joining an existing log replaces its install set as well as its projects
    // and Fonsos, so a computer with a package somebody chose still needs a
    // review. Starter packages arrive by themselves on every new computer. If
    // they counted, no new computer could be set up or join unattended.
    conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM project) AND NOT EXISTS(SELECT 1 FROM workspace)
             AND NOT EXISTS(SELECT 1 FROM agent)
             AND NOT EXISTS(SELECT 1 FROM catalog_install_pin WHERE installed_by<>'default')",
        [],
        |r| r.get(0),
    )
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubSnapshot {
    pub engram_through: i64,
    pub excluded: Vec<String>,
    pub image: HubImage,
    pub migration_id: String,
    pub tables: BTreeMap<String, Vec<SharedRow>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubImage {
    pub claims: Vec<HubClaim>,
    pub roles: Vec<HubRole>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubClaim {
    pub agent_id: String,
    pub generation: i64,
    pub holder: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubRole {
    pub generation: i64,
    pub holder: Option<String>,
    pub role: String,
}

impl HubSnapshot {
    pub fn preimage(&self) -> Result<String, RegistryError> {
        let value = serde_json::to_value(self).map_err(decode_error)?;
        entorhinal_catalog::jcs::to_string(&value)
            .map_err(|error| domain("hub_migration_mismatch", error.to_string()))
    }
}

#[derive(PartialEq, Eq)]
pub struct HubEnablePlan {
    pub enable_id: String,
    pub snapshot_digest: String,
    pub preimage: String,
}

impl RegistryStore {
    pub fn hub_enable_plan(&self) -> Result<Option<HubEnablePlan>, RegistryError> {
        self.read(read_hub_plan)
    }

    /// Capture the local registry once and save that capture before any
    /// network write. A resumed enable after a crash publishes exactly these
    /// saved bytes; it never captures the registry again, so the snapshot
    /// other computers receive can't change between attempts.
    pub fn begin_hub_enable(&self, enable_id: &str, box_id: &str) -> Result<(), RegistryError> {
        self.with_where_changes(|tx| begin_hub_enable_tx(tx, enable_id, box_id))
            .map_err(RegistryError::Store)
    }
}

pub(crate) fn begin_hub_enable_tx(
    tx: &Transaction<'_>,
    enable_id: &str,
    box_id: &str,
) -> rusqlite::Result<()> {
    crate::computer_replacement::clear_kept_history_for_empty_seed(tx)?;
    let mut tables = hub_tables(tx)?;
    let names = tables.get_mut("member_name").expect("shared table");
    let own: Option<String> = tx
        .query_row(
            "SELECT self_author FROM self_identity WHERE id=1",
            [],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let name = names
        .iter()
        .find(|row| row["author"] == box_id)
        .or_else(|| {
            names
                .iter()
                .find(|row| row["author"].as_str() == own.as_deref())
        })
        .cloned();
    let other_computers = crate::first_list_place::other_computers(tx)?;
    names.retain(|row| {
        row["author"].as_str().is_some_and(|author| {
            author != box_id
                && other_computers
                    .binary_search_by(|id| id.as_str().cmp(author))
                    .is_ok()
        })
    });
    names.extend(name.map(|mut row| {
        row.insert("author".into(), box_id.into());
        row
    }));
    names.sort_by(|first, second| first["author"].as_str().cmp(&second["author"].as_str()));
    let claims = tables["agent"]
        .iter()
        .map(|row| {
            let agent_id = row["agent_id"].as_str().ok_or_else(invalid_hub_snapshot)?;
            crate::first_list_place::claim(tx, agent_id.into(), box_id)
        })
        .collect::<rusqlite::Result<_>>()?;
    let snapshot = HubSnapshot {
        engram_through: 0,
        excluded: vec![],
        image: HubImage {
            claims,
            roles: vec![],
        },
        migration_id: enable_id.into(),
        tables,
    };
    let preimage = snapshot
        .preimage()
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let digest = entorhinal_catalog::sha256_hex(preimage.as_bytes());
    if tx.execute(
                "UPDATE identity_log_state SET state='enabling',enable_id=?1,enable_snapshot_digest=?2,enable_parts=?3
                 WHERE id=1 AND state='disabled' AND hub_log_base IS NULL AND enable_id IS NULL",
                params![enable_id, digest, preimage],
            )? != 1 {
                return Err(invalid_hub_snapshot());
            }
    Ok(())
}

impl RegistryStore {
    pub fn installed_hub_snapshot(&self) -> Result<HubSnapshot, RegistryError> {
        self.read(|conn| {
            let bytes: Vec<u8> = conn.query_row(
                "SELECT entry FROM registry_journal WHERE op=?1 AND entry IS NOT NULL ORDER BY seq DESC LIMIT 1",
                [HUB_SNAPSHOT],
                |r| r.get(0),
            )?;
            serde_json::from_slice(&bytes).map_err(decode_error)
        })
    }

    pub fn install_hub_snapshot(
        &self,
        snapshot: &HubSnapshot,
        parts: &[(RemoteEntry, u64)],
        own_box: &str,
    ) -> Result<(), RegistryError> {
        let preimage = snapshot.preimage()?;
        if let Some(rows) = snapshot.tables.get("project_pack") {
            for row in rows {
                crate::project_pack::validate_snapshot_row(row, Some(self.store_folder()))?;
            }
        }
        let digest = entorhinal_catalog::sha256_hex(preimage.as_bytes());
        let base = snapshot.engram_through;
        let final_position = i64::try_from(parts.len())
            .ok()
            .filter(|n| *n != 0)
            .and_then(|n| base.checked_add(n))
            .ok_or_else(invalid_hub_snapshot)?;
        self.with_where_changes(|tx| {
            let (state, cursor, old_base): (String, i64, Option<i64>) = tx.query_row(
                "SELECT state,last_applied_position,hub_log_base FROM identity_log_state WHERE id=1",
                [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            let allowed = match (state.as_str(), read_hub_plan(tx)?) {
                ("enabling", Some(plan)) => base == 0 && cursor == 0
                    && plan.enable_id == snapshot.migration_id && plan.snapshot_digest == digest
                    && plan.preimage == preimage,
                ("disabled", None) => cursor == 0 && registry_is_empty(tx)?,
                _ => false,
            };
            if old_base.is_some() || !allowed {
                return Err(invalid_hub_snapshot());
            }
            tx.execute("INSERT INTO self_identity(id,self_author,learned_at_ms) VALUES(1,?1,?2)
                ON CONFLICT(id) DO UPDATE SET self_author=excluded.self_author,learned_at_ms=excluded.learned_at_ms",
                params![own_box, crate::now_unix_millis()])?;
            ensure_cutover(tx, 0, "entorhinal")?;
            if state != "enabled" {
                append(tx, "identity_log.enable", &json!({}), "log", None, 0, "entorhinal")?;
            }
            for (index, (part, episode)) in parts.iter().enumerate() {
                if part.position != base + index as i64 + 1 {
                    return Err(invalid_hub_snapshot());
                }
                let seq = append(tx, HUB_SNAPSHOT, &json!({"snapshot_digest":digest}), "log", None, 0, "entorhinal")?;
                let complete = part.position == final_position;
                tx.execute(
                    "UPDATE registry_journal SET stream=?1, origin='log', entry_id=?2, log_position=?3, entry=?4 WHERE seq=?5",
                    params![if complete { "shared" } else { "local" }, part.entry_id, part.position, complete.then_some(preimage.as_bytes()), seq],
                )?;
                crate::hub_store::record_log_writer(tx, part, *episode)?;
                if complete {
                    restore_hub_snapshot(tx, snapshot, seq)?;
                }
            }
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=?1,last_applied_position=?2,last_seen_head=?2,
                    hub_ready=0,enable_id=NULL,enable_snapshot_digest=NULL,enable_parts=NULL WHERE id=1",
                params![base, final_position],
            )?;
            // Archived residences must be published separately. Only the computer
            // publishing this image has saved archive bodies to resume.
            tx.execute(
                "DELETE FROM first_list_place WHERE ?1<>'enabling' OR archive_body IS NULL
                    OR NOT EXISTS(SELECT 1 FROM agent WHERE agent.agent_id=first_list_place.agent_id AND terminal_reason IS NULL)",
                [state],
            )?;
            crate::hub_own_start::finish(tx)?;
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn enable_registry_is_empty(&self) -> Result<bool, RegistryError> {
        self.read(registry_is_empty)
    }
    /// Check the existing agent.cutover journal row and registry counts without
    /// writing. A refusal must leave the journal, saved identity-log state and
    /// saved log positions unchanged, so local writes remain available.
    pub fn check_enable_preconditions(&self, head: u64) -> Result<(), RegistryError> {
        self.read(|conn| {
            let counts: (i64, i64, i64) = conn.query_row(
                "SELECT (SELECT COUNT(*) FROM project),(SELECT COUNT(*) FROM workspace),(SELECT COUNT(*) FROM agent)", [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            let marker: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM registry_journal WHERE op='agent.cutover')", [], |r| r.get(0))?;
            Ok(if counts.2 > 0 && !marker {
                Err(domain("authority_not_cut_over", "Fonsos exist without agent.cutover"))
            } else if head > 0 && counts != (0, 0, 0) {
                Err(domain("join_requires_empty_registry", format!("projects={}, workspaces={}, agents={}", counts.0, counts.1, counts.2)))
            } else if head > 0 && !registry_is_empty(conn)? {
                Err(domain("join_requires_empty_registry", "This computer has installed packages. Syncing without a review could remove them."))
            } else { Ok(()) })
        })?
    }

    /// Refuses to start an enable that would silently close the agent import.
    ///
    /// Finishing an enable writes the `agent.cutover` marker, and once that
    /// marker exists `agent.import` refuses forever. So a machine that writes
    /// a snapshot of its own state to the log, with no agents and no
    /// marker, must either import its agents first or say explicitly, with
    /// `without_agents`, that there are none to import. The flag is refused
    /// whenever agents or a marker already exist, so it can never hide a real
    /// import.
    ///
    /// Call it only before saving a new enable plan. A machine joining an
    /// existing log gets its marker from the snapshot it applies, and resuming
    /// a saved plan was already checked when the plan was saved, so neither
    /// path calls this.
    pub fn check_agent_import_preconditions(
        &self,
        without_agents: bool,
    ) -> Result<(), RegistryError> {
        self.read(|conn| {
            let agents: i64 = conn.query_row("SELECT COUNT(*) FROM agent", [], |r| r.get(0))?;
            let marker: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE op='agent.cutover')",
                [],
                |r| r.get(0),
            )?;
            if without_agents && (agents > 0 || marker) {
                return Ok(Err(domain(
                    "invalid_request",
                    "--without-agents requires no Fonsos and no agent.cutover marker",
                )));
            }
            if agents == 0 && !marker && !without_agents {
                return Ok(Err(domain(
                    "agents_not_imported",
                    "run the Fonso import before enabling the log, or pass \
                     --without-agents when the fleet has no Fonsos to import",
                )));
            }
            Ok(Ok(()))
        })?
    }
}

fn invalid_hub_snapshot() -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName("invalid hub snapshot or local bootstrap state".into())
}

fn read_hub_plan(conn: &rusqlite::Connection) -> rusqlite::Result<Option<HubEnablePlan>> {
    conn.query_row(
        "SELECT enable_id,enable_snapshot_digest,enable_parts FROM identity_log_state
         WHERE id=1 AND enable_id IS NOT NULL AND hub_log_base IS NULL",
        [],
        |r| {
            Ok(HubEnablePlan {
                enable_id: r.get(0)?,
                snapshot_digest: r.get(1)?,
                preimage: r.get(2)?,
            })
        },
    )
    .optional()
}

fn hub_tables(conn: &rusqlite::Connection) -> rusqlite::Result<BTreeMap<String, Vec<SharedRow>>> {
    let bytes = SharedState::capture(conn)?
        .canonical_bytes()
        .map_err(decode_error)?;
    let mut tables: BTreeMap<String, Vec<SharedRow>> =
        serde_json::from_slice(&bytes).map_err(decode_error)?;
    tables.remove("member_box");
    for table in crate::shared_entry::SELF_ATTESTED_SHARED_TABLES {
        tables.remove(*table);
    }
    tables.retain(|name, rows| {
        !crate::shared_entry::optional_snapshot_table(name) || !rows.is_empty()
    });
    Ok(tables)
}

pub(crate) fn restore_hub_snapshot(
    tx: &Transaction<'_>,
    snapshot: &HubSnapshot,
    seq: i64,
) -> rusqlite::Result<()> {
    restore_hub_snapshot_projection(tx, snapshot, seq, true)
}

pub(crate) fn replay_hub_snapshot(
    tx: &Transaction<'_>,
    snapshot: &HubSnapshot,
    seq: i64,
) -> rusqlite::Result<()> {
    restore_hub_snapshot_projection(tx, snapshot, seq, false)
}

fn restore_hub_snapshot_projection(
    tx: &Transaction<'_>,
    snapshot: &HubSnapshot,
    seq: i64,
    prune_local_proof: bool,
) -> rusqlite::Result<()> {
    let tables = &snapshot.tables;
    let before = SharedState::capture(tx)?;
    let expected = PROJECT_SHARED_TABLES
        .iter()
        .chain(AGENT_SHARED_TABLES)
        .copied()
        .chain(["member_name"])
        .filter(|name| {
            !crate::shared_entry::optional_snapshot_table(name) || tables.contains_key(*name)
        });
    // Keep the bytes of a saved sharing-bootstrap snapshot: its digest is
    // in the enable plan. Retired tables in older snapshots do not contribute
    // to either projection check.
    let restored_tables = || {
        tables
            .iter()
            .filter(|(name, _)| !crate::shared_entry::retired_snapshot_table(name))
    };
    if restored_tables().count() != expected.clone().count()
        || !expected.into_iter().all(|name| tables.contains_key(name))
    {
        return Err(invalid_hub_snapshot());
    }
    let mut project = ProjectEntry {
        op: "shared.snapshot".into(),
        tables: PROJECT_SHARED_TABLES
            .iter()
            .map(|&name| {
                (
                    name.into(),
                    TableChanges {
                        upsert: tables.get(name).cloned().unwrap_or_default(),
                        delete: vec![],
                    },
                )
            })
            .collect(),
        agents: vec![],
        member_name: None,
        member_box: None,
        requesting_agent_id: None,
        authorization: None,
    };
    project.validate(tx)?;
    project.delete_absent(tx, &before)?;
    // The bootstrap signer cannot re-attest other computers' folders. Each
    // computer will publish its own after-images into the new log.
    tx.execute("DELETE FROM folder_presence", [])?;
    tx.execute_batch("PRAGMA defer_foreign_keys=ON; DELETE FROM agent_name_claim; DELETE FROM agent; DELETE FROM member_name;")?;
    for name in ["agent", "agent_name_claim", "member_name"] {
        let columns = tx
            .prepare(&format!("PRAGMA table_info({name})"))?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let sql = format!(
            "INSERT INTO {name}({}) VALUES({})",
            columns.join(","),
            vec!["?"; columns.len()].join(",")
        );
        let mut insert = tx.prepare(&sql)?;
        for row in &tables[name] {
            if row.len() != columns.len() {
                return Err(invalid_hub_snapshot());
            }
            let values = columns
                .iter()
                .map(|key| match row.get(key) {
                    Some(serde_json::Value::Null) => Ok(rusqlite::types::Value::Null),
                    Some(serde_json::Value::String(value)) => Ok(value.clone().into()),
                    Some(value) if value.is_i64() => Ok(value.as_i64().unwrap().into()),
                    _ => Err(invalid_hub_snapshot()),
                })
                .collect::<rusqlite::Result<Vec<_>>>()?;
            insert.execute(rusqlite::params_from_iter(values))?;
        }
    }
    project.restore(tx, seq, false)?;
    // A rebuild can replay an older snapshot from before the local review's
    // package was pinned. Only a live restore changes the pending proof.
    if prune_local_proof {
        crate::catalog_install_target::approval::prune_missing_proof(tx)?;
    }
    if !hub_tables(tx)?.iter().eq(restored_tables()) {
        return Err(invalid_hub_snapshot());
    }
    if tables.contains_key(crate::catalog_auto_updates::SWITCH_TABLE) {
        // Keep the signed snapshot bytes, but a standalone journal position
        // is not a fleet position. During rebuild, the journal row still has
        // the identity-log position where the computer accepted the snapshot.
        tx.execute(
            "UPDATE catalog_auto_updates SET log_position=(SELECT log_position FROM registry_journal WHERE seq=?1)",
            [seq],
        )?;
    }
    Ok(())
}

fn ensure_cutover(tx: &Transaction<'_>, now: i64, principal: &str) -> rusqlite::Result<()> {
    let marked: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE op='agent.cutover')",
        [],
        |r| r.get(0),
    )?;
    if !marked {
        append(
            tx,
            "agent.cutover",
            &json!({}),
            "operator",
            None,
            now,
            principal,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_apply::RemoteEntry;

    #[test]
    fn hub_snapshot_restore_prunes_only_missing_pending_install_proof() {
        use crate::catalog_install_target::{
            tests::{pin, replace, selection},
            InstalledBy,
        };
        use crate::mutations::tests::Fixture;

        const KEPT: &str = "@example/kept";
        const MISSING: &str = "@example/missing";
        let source = Fixture::new("snapshot-proof-source");
        replace(&source.store, selection(vec![pin(KEPT)]), "source-pin");
        let snapshot = HubSnapshot {
            engram_through: 0,
            excluded: Vec::new(),
            image: HubImage::default(),
            migration_id: "ef".repeat(16),
            tables: source.store.read(hub_tables).unwrap(),
        };
        let machine = "ab".repeat(16);
        let entries = [(
            RemoteEntry {
                position: 1,
                entry_id: "11".repeat(16),
                author: machine.clone(),
                signer: "test".into(),
                key_id: "test".into(),
                envelope_version: 1,
                kind: "snapshot".into(),
                entry: vec![],
            },
            0,
        )];

        // The pending-proof table has one slot, so use one target per case.
        for (package, expected) in [(MISSING, None), (KEPT, Some("card"))] {
            let target = Fixture::new("snapshot-proof-target");
            let store = &target.store;
            // A package somebody chose would stop the snapshot, a starter doesn't.
            let mut starter = selection(vec![pin(package)]);
            starter.pins[0].installed_by = InstalledBy::Default;
            starter.pins[0].card_id = None;
            replace(store, starter, "target-pin");
            store
                .db
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "INSERT INTO catalog_install_pending_proof VALUES(1,?1,'1.0.0','card')",
                        [package],
                    )?;
                    Ok(())
                })
                .unwrap();
            store
                .install_hub_snapshot(&snapshot, &entries, &machine)
                .unwrap();
            let card: Option<String> = store
                .read(|conn| {
                    conn.query_row(
                        "SELECT card_id FROM catalog_install_pending_proof",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                })
                .unwrap();
            assert_eq!(card.as_deref(), expected, "pending proof for {package}");
        }
    }

    #[test]
    fn catalog_auto_updates_join_rebases_the_switch_and_rebuilds() {
        use crate::catalog_auto_updates::SetRequest;
        let source = crate::mutations::tests::Fixture::new("auto-updates-snapshot-source");
        let target = crate::mutations::tests::Fixture::new("auto-updates-snapshot-target");
        let holder = "ab".repeat(16);
        let joiner = "cd".repeat(16);
        let request = SetRequest {
            on: true,
            expect_log_position: 0,
            expect_fleet: None,
            request_key: "on".into(),
        };
        let writer = source.store.with_principal("direct");
        writer
            .set_catalog_auto_updates(&request, &holder, 1)
            .unwrap();
        let standalone = source.store.catalog_auto_updates().unwrap();
        let again = SetRequest {
            request_key: "on-again".into(),
            expect_log_position: standalone.log_position,
            ..request
        };
        writer.set_catalog_auto_updates(&again, &holder, 2).unwrap();
        let before = source.store.catalog_auto_updates().unwrap();
        source
            .store
            .begin_hub_enable(&"ef".repeat(16), &holder)
            .unwrap();
        let plan = source.store.hub_enable_plan().unwrap().unwrap();
        let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
        let entries = [(
            RemoteEntry {
                position: 1,
                entry_id: "11".repeat(16),
                author: holder.clone(),
                signer: "test".into(),
                key_id: "test".into(),
                envelope_version: 1,
                kind: "snapshot".into(),
                entry: vec![],
            },
            0,
        )];
        for (f, machine) in [(&source, &holder), (&target, &joiner)] {
            f.store
                .install_hub_snapshot(&snapshot, &entries, machine)
                .unwrap();
            let setting = f.store.catalog_auto_updates().unwrap();
            assert_ne!(before.log_position, setting.log_position);
            assert_eq!(setting.log_position, 1);
            assert_eq!(
                setting.fleet.as_deref(),
                Some(entries[0].0.entry_id.as_str())
            );
            assert_eq!(setting.changed_on.as_deref(), Some(holder.as_str()));
            assert!(setting.on);
            assert!(SetRequest {
                expect_log_position: before.log_position,
                ..again.clone()
            }
            .check(setting.clone())
            .is_err());
            f.store.rebuild().unwrap();
            assert_eq!(f.store.catalog_auto_updates().unwrap(), setting);
            assert!(f.store.verify().unwrap().ok);
        }
    }

    #[test]
    fn catalog_auto_updates_refuses_a_press_from_a_previous_fleet() {
        use crate::catalog_auto_updates::SetRequest;
        let source = crate::mutations::tests::Fixture::new("auto-updates-new-fleet");
        let target = crate::mutations::tests::Fixture::new("auto-updates-old-fleet");
        let machine = "ba".repeat(16);
        source
            .store
            .begin_hub_enable(&"ef".repeat(16), &machine)
            .unwrap();
        let plan = source.store.hub_enable_plan().unwrap().unwrap();
        let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
        let first = |entry_id: String| {
            [(
                RemoteEntry {
                    position: 1,
                    entry_id,
                    author: machine.clone(),
                    signer: "test".into(),
                    key_id: "test".into(),
                    envelope_version: 1,
                    kind: "snapshot".into(),
                    entry: vec![],
                },
                0,
            )]
        };
        let old_fleet = "11".repeat(16);
        let new_fleet = "22".repeat(16);
        let store = &target.store;
        store
            .install_hub_snapshot(&snapshot, &first(old_fleet.clone()), &machine)
            .unwrap();
        let old = store.catalog_current_auto_updates(true).unwrap().unwrap();
        assert_eq!(old.fleet.as_ref(), Some(&old_fleet));
        assert_eq!(old.log_position, 0);
        let press = SetRequest {
            on: true,
            expect_log_position: old.log_position,
            expect_fleet: old.fleet,
            request_key: "held-press".into(),
        };

        assert!(store
            .begin_hub_join("new-hub", &new_fleet, &old_fleet, &json!({}))
            .unwrap());
        store.reset_for_hub_join(0, 1).unwrap();
        store
            .install_hub_snapshot(&snapshot, &first(new_fleet.clone()), &machine)
            .unwrap();
        store.finish_hub_join(1, &json!({}), &json!([]), 1).unwrap();
        let current = store.catalog_current_auto_updates(true).unwrap().unwrap();
        assert_eq!(current.fleet.as_ref(), Some(&new_fleet));
        assert_eq!(current.log_position, press.expect_log_position);
        let writer = store.with_principal("direct");
        let error = writer
            .set_catalog_auto_updates(&press, &machine, 2)
            .unwrap_err();
        assert!(
            matches!(error, RegistryError::Domain {code, detail: Some(detail), ..}
            if code == "setting_changed" && detail == json!(current))
        );
        assert!(!store.catalog_auto_updates().unwrap().on);
        writer
            .set_catalog_auto_updates(
                &SetRequest {
                    expect_fleet: Some(new_fleet),
                    ..press
                },
                &machine,
                2,
            )
            .unwrap();
    }

    #[test]
    fn hub_snapshot_replay_reproduces_existing_agents_and_filters_both_feeds() {
        let f = crate::mutations::tests::Fixture::new("hub-snapshot-replay");
        let store = &f.store;
        let holder = "ab".repeat(16);
        let id = "cd".repeat(16);
        store.apply_entry("fixture.rows", "{}", "test", None, |tx| {
            tx.execute_batch("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
              VALUES('agent_0000000000000001','Ada','helper','assistant',1,1);
              INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms)
              VALUES('agent_0000000000000001','assistant','global','ada','Ada',1);")?;
            tx.execute("INSERT INTO member_name(author,display_name) VALUES(?1,'Here')", [&holder])?;
            Ok(())
        }).unwrap();
        store.begin_hub_enable(&id, &holder).unwrap();
        let plan = store.hub_enable_plan().unwrap().unwrap();
        let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
        assert_eq!(
            snapshot.image.claims[0].holder.as_deref(),
            Some(holder.as_str())
        );
        let entry = RemoteEntry {
            position: 1,
            entry_id: "11".repeat(16),
            author: holder.clone(),
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: "snapshot".into(),
            entry: vec![],
        };
        let before = store.generation().unwrap();
        store
            .install_hub_snapshot(&snapshot, &[(entry, 0)], &holder)
            .unwrap();
        assert_eq!(store.hub_log_base().unwrap(), Some(0));
        assert!(store.hub_snapshot_applied(0).unwrap());
        assert!(store
            .agent_changes(before, None)
            .unwrap()
            .entries
            .is_empty());
        assert!(store
            .journal_tail(before, 30)
            .unwrap()
            .entries
            .iter()
            .all(|row| row.op != HUB_SNAPSHOT));
        assert!(store.verify().unwrap().ok);
        store.rebuild().unwrap();
        assert_eq!(store.read(hub_tables).unwrap(), snapshot.tables);
        assert!(store.verify().unwrap().ok);
    }

    #[test]
    fn without_agents_refuses_existing_agents_even_without_a_cutover_marker() {
        let f = crate::mutations::tests::Fixture::new("without-agents-unmarked");
        // Legacy agents may exist before the cutover marker. Test this helper
        // directly so an earlier enable precondition cannot mask its refusal.
        f.store.apply_entry("fixture.legacy_agent", "{}", "test", None, |tx| {
            tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_0000000000000001','Ada','helper','assistant',1,1)", [])?;
            Ok(())
        }).unwrap();
        let marked: bool = f
            .store
            .read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE op='agent.cutover')",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert!(!marked);
        let before = serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap();
        assert_eq!(before["agents"].as_array().unwrap().len(), 1);
        let generation = f.store.generation().unwrap();
        let error = f.store.check_agent_import_preconditions(true).unwrap_err();
        assert!(matches!(&error, RegistryError::Domain { code, .. } if code == "invalid_request"));
        assert!(error.to_string().contains("--without-agents"));
        assert_eq!(
            serde_json::to_value(f.store.agent_snapshot().unwrap()).unwrap(),
            before
        );
        assert_eq!(f.store.generation().unwrap(), generation);
    }

    #[test]
    fn hub_snapshot_carries_root_keys_for_attach_and_rebuild_without_git_config() {
        use crate::mutations::tests::Fixture;

        let source = Fixture::new("hub-root-source");
        let target = Fixture::new("hub-root-target");
        let a = &source.store;
        let b = &target.store;
        let root = source.dir("root");
        let checkout = target.dir("checkout");
        for path in [&root, &checkout] {
            std::fs::create_dir_all(std::path::Path::new(path).join(".git")).unwrap();
            std::fs::write(
                std::path::Path::new(path).join(".git/config"),
                "[remote \"origin\"]\nurl = https://github.com/owner/repo.git\n",
            )
            .unwrap();
        }
        // Start from a project with a durable key and a local mapping, as on
        // a restored store. Enabling the hub captures durable keys; it does not
        // inspect the checkout to create replacements.
        a.db.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0",
                [],
            )?;
            Ok(())
        })
        .unwrap();
        a.register(crate::RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "Project".into(),
            roots: vec![root.clone()],
            ..Default::default()
        })
        .unwrap();
        a.db.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='disabled',hub_log_base=NULL",
                [],
            )?;
            Ok(())
        })
        .unwrap();
        let own = "01".repeat(16);
        a.begin_hub_enable(&"cd".repeat(16), &own).unwrap();
        let plan = a.hub_enable_plan().unwrap().unwrap();
        let image: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
        let entry = RemoteEntry {
            position: 1,
            entry_id: "10".repeat(16),
            author: own.clone(),
            signer: "test".into(),
            key_id: "test".into(),
            envelope_version: 1,
            kind: "snapshot".into(),
            entry: plan.preimage.into_bytes(),
        };
        let parts = [(entry, 0)];
        a.install_hub_snapshot(&image, &parts, &own).unwrap();
        let received = serde_json::from_slice(&parts[0].0.entry).unwrap();
        b.install_hub_snapshot(&received, &parts, &"02".repeat(16))
            .unwrap();
        b.attach_root(crate::AttachRootRequest {
            path: checkout.clone(),
            ..Default::default()
        })
        .unwrap();
        for (store, path) in [(a, root), (b, checkout)] {
            std::fs::remove_file(std::path::Path::new(&path).join(".git/config")).unwrap();
            let resolve = || {
                store
                    .resolve_root_key(crate::ResolveRootKeyRequest {
                        project_id: "pj-P".into(),
                        kind: "remote".into(),
                        root_key: "owner/repo".into(),
                    })
                    .unwrap()
                    .roots
            };
            assert_eq!(resolve(), vec![path.clone()]);
            let before = store.read(hub_tables).unwrap();
            assert!(store.verify().unwrap().replay.ok);
            assert!(store.rebuild().unwrap().replay.ok);
            assert_eq!(store.read(hub_tables).unwrap(), before);
            assert_eq!(resolve(), vec![path]);
        }
    }
}
