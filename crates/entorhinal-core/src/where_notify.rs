//! Post-commit invalidation for whereabouts fields derived outside claim_cache.

use std::sync::{Arc, Mutex};

use cortexkit_store::StoreError;
use rusqlite::{Connection, OptionalExtension, Transaction};

use crate::RegistryStore;

pub(crate) type Listener = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct WhereNotifications(Arc<Mutex<Option<Listener>>>);

#[derive(PartialEq)]
struct AgentLiveness {
    id: String,
    terminal: Option<String>,
    terminal_at: Option<i64>,
    merged_into: Option<String>,
}

#[derive(PartialEq)]
struct Dependencies {
    self_author: Option<String>,
    names: Vec<(String, String)>,
    boxes: Vec<(String, String)>,
    sharing_off: bool,
    agents: Vec<AgentLiveness>,
}

fn exists(conn: &Connection, table: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |row| row.get(0),
    )
}

impl Dependencies {
    fn read(conn: &Connection) -> rusqlite::Result<Self> {
        // Older-schema recovery fixtures can legitimately omit these tables.
        let self_author = if exists(conn, "self_identity")? {
            crate::claim_cache::self_author(conn)?
        } else {
            None
        };
        let names = if exists(conn, "member_name")? {
            let mut statement =
                conn.prepare("SELECT author,display_name FROM member_name ORDER BY author")?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        } else {
            Vec::new()
        };
        let boxes = if exists(conn, "member_box")? {
            let mut statement =
                conn.prepare("SELECT author,box_id FROM member_box ORDER BY author")?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        } else {
            Vec::new()
        };
        let sharing_off = if exists(conn, "identity_log_state")? {
            conn.query_row(
                "SELECT state='disabled' FROM identity_log_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(true)
        } else {
            true
        };
        let agents = if exists(conn, "agent")? {
            let mut statement = conn.prepare("SELECT agent_id,terminal_reason,terminal_at_ms,merged_into FROM agent ORDER BY agent_id")?;
            let rows = statement
                .query_map([], |row| {
                    Ok(AgentLiveness {
                        id: row.get(0)?,
                        terminal: row.get(1)?,
                        terminal_at: row.get(2)?,
                        merged_into: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        } else {
            Vec::new()
        };
        Ok(Self {
            self_author,
            names,
            boxes,
            sharing_off,
            agents,
        })
    }
}

impl RegistryStore {
    /// Wake the restore facts publisher after a commit that may change the
    /// fleet. The listener only signals; reads and file writes run elsewhere.
    pub fn set_restore_fleet_listener(&self, listener: Listener) {
        *self.restore_fleet_listener.lock().unwrap() = Some(listener);
    }

    pub(crate) fn notify_restore_fleet(&self) {
        let listener = self.restore_fleet_listener.lock().unwrap().clone();
        if let Some(listener) = listener {
            listener();
        }
    }

    /// Install a process-local, nonblocking invalidator shared by store clones.
    /// It runs only after a successful commit and after the writer lock is
    /// released. The listener must not retain a strong reference to this store.
    pub fn set_where_change_listener(&self, listener: Arc<dyn Fn() + Send + Sync>) {
        *self.where_notifications.0.lock().unwrap() = Some(listener);
    }

    pub(crate) fn with_where_changes<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.where_write(Writes::Registry, action)
    }

    /// For checkpoints of moves and of the data they carry. Every such change
    /// can change whereabouts, and none is read by the catalog workers.
    pub(crate) fn with_where_move_changes<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.where_write(Writes::Moves, action)
    }

    /// For copies of hub records, which the catalog workers don't read either.
    pub(crate) fn with_where_hub_changes<T>(
        &self,
        key: &str,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.where_write(
            Writes::HubRecords {
                residence: key.starts_with("residence."),
            },
            action,
        )
    }

    fn where_write<T>(
        &self,
        writes: Writes,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        let observing =
            writes != Writes::Moves && self.where_notifications.0.lock().unwrap().is_some();
        let mut changed = false;
        let mut catalog_changed = false;
        let mut current_sessions_changed = false;
        let mut registry_changed = false;
        let result = self.db.with_conn_fenced(|tx| {
            // Compare only the small dependency tables, not every whereabouts
            // entry. Reading before and after inside the transaction prevents a
            // rollback or another writer from inventing or hiding a change.
            let before = observing.then(|| Dependencies::read(tx)).transpose()?;
            let head = match writes {
                Writes::Registry => Some(crate::mutations::journal_generation(tx)?),
                Writes::Moves | Writes::HubRecords { .. } => None,
            };
            let before_writes = tx.total_changes();
            let value = action(tx)?;
            let wrote = tx.total_changes() != before_writes;
            registry_changed = wrote && writes == Writes::Registry;
            current_sessions_changed =
                wrote && !matches!(writes, Writes::HubRecords { residence: false });
            changed = match before {
                Some(before) => wrote && before != Dependencies::read(tx)?,
                None if writes == Writes::Moves => wrote,
                // A listener can attach while this write is in flight. Force
                // resync then, rather than losing the first observed commit.
                None => true,
            };
            catalog_changed = match head {
                Some(head) => wrote && may_change_catalog(tx, head)?,
                None => false,
            };
            Ok(value)
        });
        if result.is_ok() && changed {
            let listener = self.where_notifications.0.lock().unwrap().clone();
            if let Some(listener) = listener {
                listener();
            }
        }
        if result.is_ok() && catalog_changed {
            self.notify_catalog_change();
        }
        if result.is_ok() && current_sessions_changed {
            self.notify_current_sessions();
        }
        if result.is_ok() && registry_changed {
            self.notify_restore_fleet();
        }
        result
    }
}

/// Which tables a write can touch.
#[derive(Clone, Copy, PartialEq)]
enum Writes {
    /// Any table of the registry.
    Registry,
    /// Only this computer's move checkpoints and the data moves carry.
    Moves,
    /// Only the copies of records read from the hub.
    HubRecords { residence: bool },
}

/// Whether a journal operation is known to leave alone everything the catalog
/// workers read: package tables, project packs, each project's domain and
/// whether sharing is on.
fn leaves_catalog_alone(op: &str) -> bool {
    // A namespace correction can carry whole project rows.
    (op.starts_with("agent.") && op != "agent.set_namespace")
        || crate::hub_store::MEMBERSHIP_OPS.contains(&op)
        || matches!(
            op,
            crate::folder_presence::OP
                | crate::pending::HUB_LOCAL
                | crate::user_profile::SET_OP
                | "create_workspace"
                | "member.set_box"
                | "member.set_name"
                | "set_owned_remotes"
                | "set_workspace_root"
        )
}

/// Judges a write by the journal rows it added after `head`. An operation this
/// list doesn't know, or a write without any row such as a rebuild or a reset,
/// may have changed the catalog.
fn may_change_catalog(conn: &Connection, head: i64) -> rusqlite::Result<bool> {
    let mut statement =
        conn.prepare_cached("SELECT DISTINCT op FROM registry_journal WHERE seq>?1")?;
    let ops = statement
        .query_map([head], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(ops.is_empty() || !ops.iter().all(|op| leaves_catalog_alone(op)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::Fixture;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn counter() -> (Arc<AtomicUsize>, Listener) {
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let listener: Listener = Arc::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
        });
        (count, listener)
    }

    #[test]
    fn only_writes_that_may_change_the_catalog_wake_its_workers() {
        let f = Fixture::new("catalog-wakes");
        let (count, listener) = counter();
        f.store.set_catalog_change_listener(listener);
        let woke = || count.swap(0, Ordering::SeqCst);
        let journal = |op: &str| {
            f.store
                .apply_entry(op, "{}", "test", None, |_| Ok(()))
                .unwrap();
        };

        for op in [
            "agent.update",
            "folder_presence.set",
            "hub.local_write",
            "member.key",
            "set_owned_remotes",
            "user.set",
        ] {
            journal(op);
            assert_eq!(woke(), 0, "{op}");
        }
        // An operation nobody listed may matter, and so may a carried project.
        for op in [
            "agent.set_namespace",
            "catalog.install_target_set",
            "project.set_domain",
            "some.future_operation",
        ] {
            journal(op);
            assert_eq!(woke(), 1, "{op}");
        }

        f.store
            .record_hub_kv("node.a", 1, Some((b"value".as_slice(), None)), 1)
            .unwrap();
        f.store.hold_hub_kv("node.a", 2).unwrap();
        assert_eq!(woke(), 0, "hub records aren't catalog inputs");

        let write = "UPDATE identity_log_state SET state='enabled' WHERE id=1";
        f.store
            .with_where_move_changes(|tx| tx.execute(write, []))
            .unwrap();
        assert_eq!(woke(), 0, "moves don't write catalog inputs");
        f.store
            .with_where_changes(|tx| tx.execute(write, []))
            .unwrap();
        assert_eq!(woke(), 1, "a write without a journal row may matter");
        f.store.with_where_changes(|_| Ok(())).unwrap();
        assert_eq!(woke(), 0, "nothing was written");
    }

    #[test]
    fn move_checkpoints_wake_the_where_watch_without_comparing_its_inputs() {
        let f = Fixture::new("move-wakes");
        let (count, listener) = counter();
        f.store.set_where_change_listener(listener);
        let woke = || count.swap(0, Ordering::SeqCst);
        // Reading the compared tables now fails, so any comparison would too.
        f.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "ALTER TABLE member_name RENAME COLUMN display_name TO x",
                    [],
                )
            })
            .unwrap();
        f.store
            .with_where_changes(|_| Ok(()))
            .expect_err("other writes compare the inputs");

        f.store
            .with_where_move_changes(|tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled' WHERE id=1",
                    [],
                )
            })
            .unwrap();
        assert_eq!(woke(), 1);
        f.store.with_where_move_changes(|_| Ok(())).unwrap();
        assert_eq!(woke(), 0, "nothing was written");
    }
}
