//! Prevent a replaced computer from claiming that its Fonsos still work here.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

use crate::{RegistryError, RegistryStore};

pub(crate) const V76_COMPUTER_REPLACEMENT: &str = "
CREATE TABLE computer_replacement (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    replacement_id TEXT NOT NULL,
    replaced_by TEXT,
    at_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('replaced', 'kept')),
    kept_handled INTEGER NOT NULL DEFAULT 0 CHECK (kept_handled IN (0, 1))
);";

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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputerReplacement {
    pub id: String,
    pub by: Option<String>,
    pub at_ms: i64,
    pub state: ReplacementState,
    pub kept_handled: bool,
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
    BecameReplaced(ComputerReplacement),
    NeedsKeptRelease(ComputerReplacement),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct KeptReleaseReport {
    pub applied: bool,
    pub disposed_agents: usize,
}

pub(crate) fn read_replacement(conn: &Connection) -> rusqlite::Result<Option<ComputerReplacement>> {
    conn.query_row(
        "SELECT replacement_id, replaced_by, at_ms, state, kept_handled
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
                let row = match read_replacement(tx)? {
                    Some(stored) if stored.at_ms > incoming.at_ms => {
                        return Ok(ReplacementTransition::Unchanged);
                    }
                    Some(mut stored) if stored.at_ms == incoming.at_ms => {
                        if stored.state == ReplacementState::Kept
                            || incoming.state == ReplacementState::Replaced
                        {
                            return Ok(ReplacementTransition::Unchanged);
                        }
                        stored.state = ReplacementState::Kept;
                        stored.kept_handled = false;
                        stored
                    }
                    _ => ComputerReplacement {
                        id: incoming.id,
                        by: incoming.by,
                        at_ms: incoming.at_ms,
                        state: incoming.state,
                        kept_handled: false,
                    },
                };
                tx.execute(
                "INSERT INTO computer_replacement (id, replacement_id, replaced_by, at_ms, state)
                 VALUES (1, ?1, ?2, ?3, ?4) ON CONFLICT(id) DO UPDATE SET
                     replacement_id = excluded.replacement_id, replaced_by = excluded.replaced_by,
                     at_ms = excluded.at_ms, state = excluded.state, kept_handled = 0",
                params![row.id, row.by, row.at_ms, row.state.as_str()],
            )?;
                Ok(match row.state {
                    ReplacementState::Replaced => ReplacementTransition::BecameReplaced(row),
                    ReplacementState::Kept => ReplacementTransition::NeedsKeptRelease(row),
                })
            })
            .map_err(RegistryError::Store)?;
        if let ReplacementTransition::BecameReplaced(row)
        | ReplacementTransition::NeedsKeptRelease(row) = &transition
        {
            *cached = Some(row.clone());
        }
        Ok(transition)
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
            let Some(mut row) = read_replacement(tx)?.filter(|row| {
                row.id == replacement_id
                    && row.at_ms == at_ms
                    && row.state == ReplacementState::Kept
                    && !row.kept_handled
            }) else {
                return Ok(None);
            };

            crate::store_restore::reset_identity_log(tx)?;
            tx.execute_batch(
                "DELETE FROM hub_kv_cache;
                 DELETE FROM hub_attempt;
                 DELETE FROM hub_local_reply;
                 DELETE FROM hub_seed_epoch_marker;
                 DELETE FROM hub_move_admission;
                 DELETE FROM hub_epoch_requeue;
                 DELETE FROM hub_membership_scan;
                 DELETE FROM role_gen_high_water;
                 DELETE FROM agent_move;
                 DELETE FROM agent_waiting;
                 DELETE FROM agent_waiting_discard;
                 DELETE FROM session_binding;
                 DELETE FROM session_network;
                 DELETE FROM agent_data_ref;
                 DELETE FROM self_identity;
                 DELETE FROM member_name_sync;
                 DELETE FROM pending_join;
                 DELETE FROM catalog_default_install_genesis;",
            )?;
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
                "UPDATE computer_replacement SET kept_handled = 1 WHERE id = 1",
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
        })
    }

    #[test]
    fn computer_replacement_null_and_account_time_never_remove_or_regress_a_notice() {
        use ReplacementState::{Kept, Replaced};
        use ReplacementTransition::{BecameReplaced, NeedsKeptRelease, Unchanged};
        let f = Fixture::new("replacement-order");
        let store = &f.store;
        assert!(store
            .record_replacement_notice(notice("", 10, Replaced))
            .is_err());
        assert!(store
            .record_replacement_notice(notice("bad", -1, Replaced))
            .is_err());
        assert!(store.active_replacement().is_none());
        let BecameReplaced(original) = store
            .record_replacement_notice(notice("first", 10, Replaced))
            .unwrap()
        else {
            panic!("expected replacement")
        };
        for incoming in [
            None,
            notice("stale", 9, Kept),
            notice("same-time", 10, Replaced),
        ] {
            assert_eq!(
                store.record_replacement_notice(incoming).unwrap(),
                Unchanged
            );
            assert_eq!(store.active_replacement().unwrap(), original);
        }
        let NeedsKeptRelease(kept) = store
            .record_replacement_notice(notice("same-time", 10, Kept))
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
            BecameReplaced(_)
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
        assert!(store.verify().unwrap().ok);
        assert!(store.rebuild().unwrap().replay.ok);
    }
}
