//! Prevent a replaced computer from claiming that its Fonsos still work here.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

use crate::{RegistryError, RegistryStore};

mod rejoin;

pub(crate) const V76_COMPUTER_REPLACEMENT: &str = "
CREATE TABLE computer_replacement (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    replacement_id TEXT NOT NULL,
    replaced_by TEXT,
    at_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('replaced', 'kept')),
    kept_handled INTEGER NOT NULL DEFAULT 0 CHECK (kept_handled IN (0, 1))
);";

pub(crate) const V79_COMPUTER_REPLACEMENT_SAME_KEY: &str = "
ALTER TABLE computer_replacement ADD COLUMN same_key INTEGER CHECK (same_key IN (0, 1));
ALTER TABLE computer_replacement ADD COLUMN rejoin_pending INTEGER NOT NULL DEFAULT 0 CHECK (rejoin_pending IN (0, 1));
ALTER TABLE computer_replacement ADD COLUMN kept_journal_seq INTEGER;
ALTER TABLE computer_replacement ADD COLUMN rejoin_roots TEXT;";

pub(crate) const KEPT_CLEAR_TABLES: &[&str] = &[
    "hub_attempt_send",
    "hub_attempt",
    "hub_local_reply",
    "hub_log_writer",
    "hub_log_entry",
    "hub_anchor",
    "hub_held_epoch",
    "hub_committed_epoch",
    "hub_epoch_status",
    "hub_kv_cache",
    "hub_seed_epoch_marker",
    "hub_move_admission",
    "hub_epoch_requeue",
    "hub_membership_scan",
    "pending_entry",
    "pending_join",
    "hub_join_result",
    "role_gen_high_water",
    "agent_move",
    "agent_waiting",
    "agent_waiting_discard",
    "session_binding",
    "session_network",
    "agent_data_ref",
    "self_identity",
    "member_name_sync",
    "relocate_root_receipt",
    "catalog_default_install_genesis",
    "catalog_default_install_failure",
    "catalog_install_pending_proof",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplacementState {
    Replaced,
    Kept,
}

impl ReplacementState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Replaced => "replaced",
            Self::Kept => "kept",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct IncomingReplacement {
    pub id: String,
    pub by: Option<String>,
    pub at_ms: i64,
    pub state: ReplacementState,
    #[serde(default)]
    pub same_key: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputerReplacement {
    pub id: String,
    pub by: Option<String>,
    pub at_ms: i64,
    pub state: ReplacementState,
    pub kept_handled: bool,
    pub same_key: Option<bool>,
}

impl ComputerReplacement {
    pub fn is_fence_active(&self) -> bool {
        self.state == ReplacementState::Replaced || !self.kept_handled
    }

    pub fn refusal(&self) -> RegistryError {
        let mut detail = json!({"id": self.id, "at_ms": self.at_ms});
        if let Some(by) = &self.by {
            detail["by"] = Value::String(by.clone());
        }
        RegistryError::Domain {
            code: "computer_replaced".into(),
            message: "Another computer took over these Fonsos. To use this computer as new, run ck callosum keep-as-new.".into(),
            detail: Some(detail),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReplacementTransition {
    Unchanged,
    Changed(ComputerReplacement),
    NeedsKeptRelease(ComputerReplacement),
    NeedsSameKeyLift(ComputerReplacement),
}

impl ReplacementTransition {
    fn for_row(row: ComputerReplacement, changed: bool) -> Self {
        if row.state == ReplacementState::Kept && !row.kept_handled {
            match row.same_key {
                Some(true) => return Self::NeedsSameKeyLift(row),
                Some(false) => return Self::NeedsKeptRelease(row),
                None => {}
            }
        }
        if changed {
            Self::Changed(row)
        } else {
            Self::Unchanged
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct KeptReleaseReport {
    pub applied: bool,
    pub disposed_agents: usize,
}

pub(crate) fn read_replacement(conn: &Connection) -> rusqlite::Result<Option<ComputerReplacement>> {
    conn.query_row(
        "SELECT replacement_id, replaced_by, at_ms, state, kept_handled, same_key
         FROM computer_replacement WHERE id = 1",
        [],
        |row| {
            let state = match row.get_ref(3)?.as_str()? {
                "replaced" => ReplacementState::Replaced,
                "kept" => ReplacementState::Kept,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(ComputerReplacement {
                id: row.get(0)?,
                by: row.get(1)?,
                at_ms: row.get(2)?,
                state,
                kept_handled: row.get(4)?,
                same_key: row.get(5)?,
            })
        },
    )
    .optional()
}

impl RegistryStore {
    /// Latest committed notice, including a handled keep for ordering future notices.
    pub fn active_replacement(&self) -> Option<ComputerReplacement> {
        self.replacement.read().expect("replacement lock").clone()
    }

    pub fn record_replacement_notice(
        &self,
        notice: Option<IncomingReplacement>,
    ) -> Result<ReplacementTransition, RegistryError> {
        let Some(incoming) = notice else {
            return Ok(ReplacementTransition::Unchanged);
        };
        if incoming.id.is_empty() || incoming.at_ms < 0 {
            return Err(RegistryError::Domain {
                code: "invalid_request".into(),
                message: "A replacement needs a non-empty ID and a non-negative time.".into(),
                detail: None,
            });
        }
        // Keep cache reads blocked from the start of the write until the committed
        // row is visible in memory, including across simultaneous adopt or restore.
        let mut cached = self.replacement.write().expect("replacement lock");
        let transition = self
            .db
            .with_conn_fenced(|tx| {
                if let Some(mut stored) = read_replacement(tx)? {
                    if stored.at_ms > incoming.at_ms
                        || (stored.at_ms == incoming.at_ms && stored.id != incoming.id)
                    {
                        return Ok(ReplacementTransition::Unchanged);
                    }
                    if stored.at_ms == incoming.at_ms {
                        let before = stored.clone();
                        if stored.same_key.is_none() {
                            stored.same_key = Some(incoming.same_key);
                        }
                        if stored.state == ReplacementState::Replaced
                            && incoming.state == ReplacementState::Kept
                        {
                            stored.state = ReplacementState::Kept;
                            stored.kept_handled = false;
                            stored.same_key = Some(stored.same_key == Some(true) || incoming.same_key);
                        }
                        let changed = before != stored;
                        if changed {
                            tx.execute(
                                "UPDATE computer_replacement SET state = ?1, same_key = ?2,
                                     kept_handled = ?3 WHERE id = 1",
                                params![stored.state.as_str(), stored.same_key, stored.kept_handled],
                            )?;
                        }
                        return Ok(ReplacementTransition::for_row(stored, changed));
                    }
                }
                let row = ComputerReplacement {
                    id: incoming.id,
                    by: incoming.by,
                    at_ms: incoming.at_ms,
                    state: incoming.state,
                    kept_handled: false,
                    same_key: Some(incoming.same_key),
                };
                tx.execute(
                    "INSERT INTO computer_replacement (id, replacement_id, replaced_by, at_ms, state, same_key)
                     VALUES (1, ?1, ?2, ?3, ?4, ?5) ON CONFLICT(id) DO UPDATE SET
                         replacement_id = excluded.replacement_id, replaced_by = excluded.replaced_by,
                         at_ms = excluded.at_ms, state = excluded.state, same_key = excluded.same_key,
                         kept_handled = 0, rejoin_pending = 0, kept_journal_seq = NULL, rejoin_roots = NULL",
                    params![row.id, row.by, row.at_ms, row.state.as_str(), row.same_key],
                )?;
                Ok(ReplacementTransition::for_row(row, true))
            })
            .map_err(RegistryError::Store)?;
        if let ReplacementTransition::Changed(row)
        | ReplacementTransition::NeedsKeptRelease(row)
        | ReplacementTransition::NeedsSameKeyLift(row) = &transition
        {
            *cached = Some(row.clone());
        }
        Ok(transition)
    }

    pub fn apply_replacement_same_key_lift(
        &self,
        replacement_id: &str,
        at_ms: i64,
    ) -> Result<KeptReleaseReport, RegistryError> {
        let mut cached = self.replacement.write().expect("replacement lock");
        let row = self
            .db
            .with_conn_fenced(|tx| {
                let Some(mut row) = pending_kept(tx, replacement_id, at_ms, true)? else {
                    return Ok(None);
                };
                tx.execute(
                    "UPDATE computer_replacement SET kept_handled = 1, rejoin_pending = 0,
                     kept_journal_seq = NULL, rejoin_roots = NULL WHERE id = 1",
                    [],
                )?;
                row.kept_handled = true;
                Ok(Some(row))
            })
            .map_err(RegistryError::Store)?;
        let Some(row) = row else {
            return Ok(KeptReleaseReport::default());
        };
        *cached = Some(row);
        Ok(KeptReleaseReport {
            applied: true,
            disposed_agents: 0,
        })
    }

    pub fn apply_replacement_kept(
        &self,
        replacement_id: &str,
        at_ms: i64,
        now_ms: i64,
    ) -> Result<KeptReleaseReport, RegistryError> {
        let mut cached = self.replacement.write().expect("replacement lock");
        let mut disposal_error = None;
        let outcome = self.db.with_conn_fenced(|tx| {
            let Some(mut row) = pending_kept(tx, replacement_id, at_ms, false)? else {
                return Ok(None);
            };

            crate::store_restore::reset_identity_log(tx)?;
            for table in KEPT_CLEAR_TABLES {
                tx.execute(&format!("DELETE FROM {table}"), [])?;
            }
            crate::mutations::append(
                tx,
                "store.adopt",
                &json!({"restoreMode": "same_computer"}),
                "replacement",
                None,
                now_ms,
                "entorhinal",
            )?;
            crate::store_restore::clear_restore_projections(tx, true)?;

            let agents = live_agents_leaves_first(tx)?;
            for id in &agents {
                if let Err(error) = crate::agent::dispose_for_replacement(tx, self, id, now_ms) {
                    disposal_error = Some(RegistryError::from(error));
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            tx.execute(
                "UPDATE computer_replacement SET kept_handled = 1, rejoin_pending = 1,
                     kept_journal_seq = (SELECT COALESCE(MAX(seq), 0) FROM registry_journal),
                     rejoin_roots = NULL WHERE id = 1",
                [],
            )?;
            row.kept_handled = true;
            Ok(Some((row, agents.len())))
        });
        let Some((row, disposed_agents)) =
            outcome.map_err(|error| disposal_error.unwrap_or(RegistryError::Store(error)))?
        else {
            return Ok(KeptReleaseReport::default());
        };
        *cached = Some(row);
        Ok(KeptReleaseReport {
            applied: true,
            disposed_agents,
        })
    }
}

fn pending_kept(
    tx: &Transaction<'_>,
    replacement_id: &str,
    at_ms: i64,
    same_key: bool,
) -> rusqlite::Result<Option<ComputerReplacement>> {
    Ok(read_replacement(tx)?.filter(|row| {
        row.id == replacement_id
            && row.at_ms == at_ms
            && row.state == ReplacementState::Kept
            && row.same_key == Some(same_key)
            && !row.kept_handled
    }))
}

fn live_agents_leaves_first(tx: &Transaction<'_>) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx
        .prepare("SELECT agent_id, supervisor_agent_id FROM agent WHERE terminal_reason IS NULL")?;
    let parents = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    let mut counts: BTreeMap<_, usize> = parents.keys().map(|id| (id, 0)).collect();
    for parent in parents.values().flatten() {
        if let Some(count) = counts.get_mut(parent) {
            *count += 1;
        }
    }
    let mut leaves: BTreeSet<_> = counts
        .iter()
        .filter_map(|(&id, &count)| (count == 0).then_some(id))
        .collect();
    let mut order = Vec::with_capacity(parents.len());
    while let Some(id) = leaves.pop_first() {
        order.push(id.clone());
        if let Some(parent) = parents[id].as_ref() {
            if let Some(count) = counts.get_mut(parent) {
                *count -= 1;
                if *count == 0 {
                    leaves.insert(parent);
                }
            }
        }
    }
    if order.len() != parents.len() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(order)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::Fixture;

    fn notice(id: &str, at_ms: i64, state: ReplacementState) -> Option<IncomingReplacement> {
        Some(IncomingReplacement {
            id: id.into(),
            by: Some("Studio".into()),
            at_ms,
            state,
            same_key: false,
        })
    }

    #[test]
    fn computer_replacement_clear_inventory_covers_every_fleet_table() {
        for &table in crate::store_origin::LOCAL_TABLES {
            if table.starts_with("hub_")
                || table.starts_with("pending_")
                || table == "role_gen_high_water"
            {
                assert!(
                    KEPT_CLEAR_TABLES.contains(&table),
                    "keep does not clear {table}"
                );
            }
        }
    }

    #[test]
    fn computer_replacement_records_legacy_replaced_key_and_never_downgrades_true_on_keep() {
        use ReplacementState::{Kept, Replaced};
        use ReplacementTransition::{Changed, NeedsSameKeyLift};

        let f = Fixture::new("replacement-legacy-replaced");
        f.store.db.with_conn_fenced(|tx| tx.execute(
            "INSERT INTO computer_replacement(id,replacement_id,at_ms,state) VALUES(1,'existing',10,'replaced')", [],
        )).unwrap();
        let mut verified = notice("existing", 10, Replaced).unwrap();
        verified.same_key = true;
        let Changed(row) = f.store.record_replacement_notice(Some(verified)).unwrap() else {
            panic!("a verified key should update the persisted replacement");
        };
        assert_eq!(row.same_key, Some(true));
        let NeedsSameKeyLift(row) = f
            .store
            .record_replacement_notice(notice("existing", 10, Kept))
            .unwrap()
        else {
            panic!("an omitted key cannot downgrade a previously verified same-key replacement");
        };
        assert_eq!(row.same_key, Some(true));
    }

    #[test]
    fn computer_replacement_kept_clears_all_old_fleet_checkpoints() {
        let f = Fixture::new("replacement-fleet-checkpoints");
        let store = &f.store;
        store.db.with_conn_fenced(|tx| tx.execute_batch(
            "INSERT INTO hub_attempt(request_key,params_digest,key,expected,value,step) VALUES('request','digest','key',0,x'00','step');
             INSERT INTO hub_attempt_send VALUES('request','op',0,'process');
             INSERT INTO hub_log_writer VALUES(1,'entry','box',0);
             INSERT INTO hub_log_entry VALUES(1,x'00');
             INSERT INTO hub_anchor VALUES('box','key',x'00',0);
             INSERT INTO hub_held_epoch VALUES(1,'mint','mint');
             INSERT INTO hub_committed_epoch VALUES(1,x'00','{}');
             INSERT INTO hub_epoch_status VALUES(1,1,'committed','mint',1);
             INSERT INTO pending_entry VALUES('entry',0);
             INSERT INTO hub_join_result(hub_id,report,id_changes,done_at_ms) VALUES('hub','{}','[]',0);"
        )).unwrap();
        let tables = [
            "hub_log_writer",
            "hub_log_entry",
            "hub_anchor",
            "hub_held_epoch",
            "hub_committed_epoch",
            "hub_epoch_status",
            "hub_attempt_send",
            "pending_entry",
            "hub_join_result",
        ];
        let count = |table| {
            store
                .read(|conn| {
                    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                        row.get::<_, i64>(0)
                    })
                })
                .unwrap()
        };
        for table in tables {
            assert_eq!(count(table), 1, "fixture did not populate {table}");
        }
        store
            .record_replacement_notice(notice("keep", 20, ReplacementState::Kept))
            .unwrap();
        assert!(
            store
                .apply_replacement_kept("keep", 20, 33)
                .unwrap()
                .applied
        );
        for table in tables {
            assert_eq!(count(table), 0, "keep left rows in {table}");
        }
    }

    #[test]
    fn computer_replacement_null_and_account_time_never_remove_or_regress_a_notice() {
        use ReplacementState::{Kept, Replaced};
        use ReplacementTransition::{Changed, NeedsKeptRelease, Unchanged};
        let f = Fixture::new("replacement-order");
        let store = &f.store;
        assert!(store
            .record_replacement_notice(notice("", 10, Replaced))
            .is_err());
        assert!(store
            .record_replacement_notice(notice("bad", -1, Replaced))
            .is_err());
        assert!(store.active_replacement().is_none());
        let Changed(original) = store
            .record_replacement_notice(notice("first", 10, Replaced))
            .unwrap()
        else {
            panic!("expected replacement")
        };
        for incoming in [
            None,
            notice("stale", 9, Kept),
            notice("same-time", 10, Replaced),
            notice("different-id", 10, Kept),
        ] {
            assert_eq!(
                store.record_replacement_notice(incoming).unwrap(),
                Unchanged
            );
            assert_eq!(store.active_replacement().unwrap(), original);
        }
        let NeedsKeptRelease(kept) = store
            .record_replacement_notice(notice("first", 10, Kept))
            .unwrap()
        else {
            panic!("expected pending keep")
        };
        assert_eq!(kept.id, "first");
        assert!(kept.is_fence_active());
        assert!(
            store
                .apply_replacement_kept("first", 10, 30)
                .unwrap()
                .applied
        );
        for incoming in [
            None,
            notice("first", 10, Kept),
            notice("first", 10, Replaced),
        ] {
            assert_eq!(
                store.record_replacement_notice(incoming).unwrap(),
                Unchanged
            );
            let current = store.active_replacement().unwrap();
            assert_eq!(current.state, Kept);
            assert!(!current.is_fence_active());
        }
        assert!(matches!(
            store
                .record_replacement_notice(notice("second", 11, Replaced))
                .unwrap(),
            Changed(_)
        ));
        assert!(matches!(
            store
                .record_replacement_notice(notice("third", 12, Kept))
                .unwrap(),
            NeedsKeptRelease(_)
        ));
        assert!(
            !store
                .apply_replacement_kept("first", 10, 30)
                .unwrap()
                .applied
        );
        assert!(store.active_replacement().unwrap().is_fence_active());
        assert!(
            store
                .apply_replacement_kept("third", 12, 30)
                .unwrap()
                .applied
        );
    }

    #[test]
    fn computer_replacement_kept_disposes_hierarchy_leaves_first_in_the_agent_feed() {
        let f = Fixture::new("replacement-hierarchy");
        let store = &f.store;
        store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        store
            .register(crate::mutations::RegisterRequest {
                project_id: Some("pj-P".into()),
                name: "Project".into(),
                workspace_id: Some("W".into()),
                ..Default::default()
            })
            .unwrap();
        let create = |role: &str,
                      name: &str,
                      project: Option<&str>,
                      workspace: Option<&str>,
                      parent: Option<&str>| {
            let reply = store.agent_mutation("agent.create", json!({
                "role": role, "name": name, "tag": "Work", "project_id": project, "workspace_id": workspace,
                "supervisor_agent_id": parent, "request_key": format!("{name}-{parent:?}-{role}"),
            }), 10).unwrap();
            serde_json::from_slice::<Value>(&reply).unwrap()["result"]["agent"]["agent_id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let workspace = create("workspace_head", "Workspace", None, Some("W"), None);
        let project = create("head", "Project", Some("pj-P"), None, Some(&workspace));
        let hiree = create("hiree", "Hiree", Some("pj-P"), None, Some(&project));
        let cursor = store.generation().unwrap();

        let kept = notice("opaque", 20, ReplacementState::Kept);
        store.record_replacement_notice(kept.clone()).unwrap();
        assert_eq!(
            store.apply_replacement_kept("opaque", 20, 33).unwrap(),
            KeptReleaseReport {
                applied: true,
                disposed_agents: 3
            }
        );
        let disposed = store.agent_changes(cursor, None).unwrap().entries;
        assert_eq!(
            disposed.iter().map(|e| &e.agent_id).collect::<Vec<_>>(),
            [&hiree, &project, &workspace]
        );
        for entry in &disposed {
            assert_eq!(entry.op, "agent.dispose");
            assert_eq!(entry.row.status, "retired");
            assert_eq!(entry.row.terminal_at_ms, Some(33));
            assert_eq!(entry.agent_generation, 2);
        }
        // A Fonso created after the keep must survive a replay of the notice.
        let next = create("workspace_head", "Fresh", None, Some("W"), None);
        assert_eq!(
            store.record_replacement_notice(kept).unwrap(),
            ReplacementTransition::Unchanged
        );
        assert_eq!(
            store.apply_replacement_kept("opaque", 20, 34).unwrap(),
            KeptReleaseReport::default()
        );
        assert_eq!(
            store
                .agent_snapshot()
                .unwrap()
                .agents
                .into_iter()
                .find(|r| r.agent_id == next)
                .unwrap()
                .status,
            "live"
        );
        assert!(!store.prepare_kept_hub_rejoin().unwrap());
        assert!(store.verify().unwrap().ok);
        assert!(store.rebuild().unwrap().replay.ok);
    }
}
