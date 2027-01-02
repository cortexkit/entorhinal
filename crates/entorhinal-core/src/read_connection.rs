//! A small pool of WAL readers independent of the leased writer. Every
//! query closure runs on one reader inside one transaction, so it observes one
//! committed snapshot, including its journal generation. One slow read holds
//! only its own reader; the others keep answering.

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use rusqlite::{ffi, params_from_iter, types::Value, Connection, OpenFlags};

use crate::{RegistryError, RegistryStore};

/// A burst of more reads than this waits for a reader to become free.
pub(crate) const READERS: usize = 4;
const READER_IDLE_LIMIT: Duration = Duration::from_secs(60);

/// A test seam run inside every read snapshot while the read holds its reader.
pub(crate) type ReadHook = Arc<dyn Fn() + Send + Sync>;

thread_local! {
    /// After this time, reads on this thread fail instead of taking a reader.
    static READ_DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
}

impl RegistryStore {
    /// Run `work` and refuse any store read it starts on this thread after
    /// `deadline`, including one still waiting for a free reader then. Use it
    /// when the caller stops waiting at `deadline`, so an answer nobody reads
    /// doesn't take a reader from a current request. A read that already has its
    /// reader runs to the end.
    pub fn with_read_deadline<R>(deadline: Instant, work: impl FnOnce() -> R) -> R {
        struct Restore(Option<Instant>);
        impl Drop for Restore {
            fn drop(&mut self) {
                READ_DEADLINE.set(self.0);
            }
        }
        let _restore = Restore(READ_DEADLINE.replace(Some(deadline)));
        work()
    }
}

pub(crate) struct ReadConnection {
    path: String,
    readers: Mutex<Readers>,
    returned: Condvar,
    hook: Mutex<Option<ReadHook>>,
    damage: crate::store_damage::Damage,
}

struct Readers {
    idle: Vec<(Instant, Connection)>,
    open: usize,
    opening: usize,
}

impl Readers {
    fn expire(&mut self, now: Instant) {
        // Idle readers are ordered by return time. Keep at least one open
        // connection even if the remaining reservations are still opening.
        while self.open > 1
            && self
                .idle
                .first()
                .is_some_and(|(at, _)| now.duration_since(*at) >= READER_IDLE_LIMIT)
        {
            self.idle.remove(0);
            self.open -= 1;
        }
    }
}

impl ReadConnection {
    pub(crate) fn open(
        descriptor: &StorageDescriptor,
        damage: crate::store_damage::Damage,
    ) -> Result<Self, RegistryError> {
        let StorageBackend::Sqlite { path } = &descriptor.backend else {
            return Err(RegistryError::Database(
                "registry requires SQLite storage".into(),
            ));
        };
        let reader = open_reader(path, None)?
            .ok_or_else(|| RegistryError::Database("registry reads require SQLite WAL".into()))?;
        Ok(Self {
            path: path.clone(),
            readers: Mutex::new(Readers {
                idle: vec![(Instant::now(), reader)],
                open: 1,
                opening: 0,
            }),
            returned: Condvar::new(),
            hook: Mutex::new(None),
            damage,
        })
    }

    pub(crate) fn read<T>(
        &self,
        query: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        if self.damage.detected() {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::SQLITE_CORRUPT),
                None,
            ));
        }
        let result = self.read_snapshot(query);
        if result
            .as_ref()
            .is_err_and(cortexkit_store::sqlite_error_is_damaged)
        {
            self.damage.mark();
        }
        result
    }

    fn read_snapshot<T>(
        &self,
        query: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let mut reader = self.checkout()?;
        let tx = reader.connection().transaction()?;
        let hook = self
            .hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(hook) = hook {
            hook();
        }
        let result = query(&tx);
        if crate::store_damage::reported_by(&tx) {
            self.damage.mark();
        }
        let result = result?;
        tx.commit()?;
        Ok(result)
    }

    pub(crate) fn set_hook(&self, hook: Option<ReadHook>) {
        *self
            .hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = hook;
    }

    fn readers(&self) -> MutexGuard<'_, Readers> {
        self.readers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take a free reader, open one if there is room, or wait. The guard puts
    /// it back when the read ends, including after a panic and rollback.
    /// Fails once the deadline set by `with_read_deadline` has passed.
    fn checkout(&self) -> rusqlite::Result<Reader<'_>> {
        let deadline = READ_DEADLINE.get();
        let mut readers = self.readers();
        let mut tried_open = false;
        loop {
            readers.expire(Instant::now());
            let remaining = deadline.map(|at| at.saturating_duration_since(Instant::now()));
            if remaining.is_some_and(|left| left.is_zero()) {
                // The wakeup that ended this wait may have announced a free
                // reader. Pass it on so another waiting read takes it.
                if !readers.idle.is_empty() {
                    self.returned.notify_one();
                }
                return Err(read_deadline_passed());
            }
            if let Some((_, connection)) = readers.idle.pop() {
                return Ok(Reader {
                    pool: self,
                    connection: Some(connection),
                });
            }
            if !tried_open && readers.open + readers.opening < READERS {
                tried_open = true;
                readers.opening += 1;
                drop(readers);
                let opened = open_reader(&self.path, deadline);
                readers = self.readers();
                readers.opening -= 1;
                match opened {
                    Ok(Some(connection)) => {
                        readers.open += 1;
                        readers.idle.push((Instant::now(), connection));
                        self.returned.notify_one();
                    }
                    Err(error) if cortexkit_store::sqlite_error_is_damaged(&error) => {
                        return Err(error);
                    }
                    // This store already has a working reader. Fall back to
                    // waiting for one instead of retrying an open that failed.
                    _ => {}
                }
                continue;
            }
            readers = match remaining {
                Some(left) => {
                    self.returned
                        .wait_timeout(readers, left)
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .0
                }
                None => self
                    .returned
                    .wait(readers)
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            };
        }
    }
}

fn read_deadline_passed() -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(
        ffi::Error::new(ffi::SQLITE_BUSY),
        Some("the read deadline passed before a reader was free".into()),
    )
}

fn open_reader(path: &str, deadline: Option<Instant>) -> rusqlite::Result<Option<Connection>> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    // SQLite cannot interrupt the filesystem open itself. Bound its lock
    // wait while configuring the new reader, then restore the query timeout.
    let timeout = if let Some(at) = deadline {
        let timeout: u32 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
        let timeout = Duration::from_millis(timeout.into());
        let remaining = at.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(read_deadline_passed());
        }
        conn.busy_timeout(timeout.min(remaining))?;
        Some(timeout)
    } else {
        None
    };
    let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Ok(None);
    }
    conn.execute_batch("PRAGMA query_only=ON; PRAGMA foreign_keys=ON; PRAGMA cache_size=-512;")?;
    if let Some(timeout) = timeout {
        conn.busy_timeout(timeout)?;
    }
    Ok(Some(conn))
}

struct Reader<'a> {
    pool: &'a ReadConnection,
    connection: Option<Connection>,
}

#[cfg(feature = "test-fixtures")]
impl ReadConnection {
    pub(crate) fn benchmark_readers(&self) -> rusqlite::Result<Vec<[i32; 3]>> {
        self.readers()
            .idle
            .iter()
            .map(|(_, conn)| crate::memory_benchmark::sqlite_memory(conn))
            .collect()
    }
}

impl Reader<'_> {
    fn connection(&mut self) -> &mut Connection {
        self.connection.as_mut().expect("reader is checked out")
    }
}

impl Drop for Reader<'_> {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            let mut readers = self.pool.readers();
            let now = Instant::now();
            readers.idle.push((now, connection));
            readers.expire(now);
            self.pool.returned.notify_one();
        }
    }
}

/// The tables a dry-run write reads or writes before its prompt: projects and
/// their roots, root keys and aliases, workspaces and their roots, root
/// bindings and approvals, the agents a placement carries and their name
/// claims, the consent records an agent's write is admitted against,
/// placement facts, the journal and the identity log state. The folder
/// precheck and the placement and consent prechecks copy only these, plus the
/// tables they depend on (see `copy_snapshot_of`), because copying a large
/// store's session and catalog tables row by row outlasts the request's
/// deadline.
///
/// A dry run that reaches a table missing here fails with "no such table",
/// so a write path that starts using a new table must add it to this list.
pub(crate) const WRITE_PRECHECK_TABLES: &[&str] = &[
    "registry_journal",
    "identity_log_state",
    "self_identity",
    "store_origin",
    "pending_entry",
    "workspace",
    "workspace_member",
    "workspace_root",
    "workspace_root_approval",
    "project",
    "project_workspace",
    "project_alias",
    "unmanaged_project",
    "removed_project",
    "project_root",
    "project_root_replaced",
    "project_root_key",
    "derived_root_parent",
    "root_owned_remotes",
    "root_binding",
    "root_approval",
    "retired_binding",
    "agent",
    "agent_name_claim",
    "consent_request",
    "consent_grant",
    "consent_write_plan",
    "placement_fact",
    "placement_fact_published",
    "placement_state",
    "project_folder_job",
];

/// Copy schema and cells without JSON conversion or a live write transaction.
/// The caller holds the read snapshot throughout the copy. Foreign keys are
/// enabled only after loading so cycles and existing drift can be inspected.
pub(crate) fn copy_snapshot(source: &Connection) -> rusqlite::Result<Connection> {
    copy_tables(source, |_| true)
}

/// Copy only `seed` and the tables it depends on: the parents its foreign
/// keys name, and the tables written by triggers on a copied table. Every
/// other table is left out of the copy entirely, schema included, so a query
/// that reaches one fails with "no such table" instead of reading an empty
/// table. Copying every table row by row takes seconds on a store with many
/// sessions; a dry run that only touches a few small tables needs none of them.
///
/// Tables that merely reference a copied table are not copied. Deleting a
/// copied row therefore cannot be refused by such a child in the copy, so a
/// dry run may accept a write that the real commit, which sees every table,
/// then refuses.
pub(crate) fn copy_snapshot_of(source: &Connection, seed: &[&str]) -> rusqlite::Result<Connection> {
    let keep = dependent_tables(source, seed)?;
    copy_tables(source, |name| keep.contains(name))
}

fn dependent_tables(source: &Connection, seed: &[&str]) -> rusqlite::Result<BTreeSet<String>> {
    let tables = source
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|name| name.map(|name| (name.to_ascii_lowercase(), name)))
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    let triggers = source
        .prepare("SELECT tbl_name,sql FROM sqlite_schema WHERE type='trigger' AND sql IS NOT NULL")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut keep = BTreeSet::new();
    let mut pending: Vec<String> = seed
        .iter()
        .filter_map(|name| tables.get(&name.to_ascii_lowercase()).cloned())
        .collect();
    while let Some(table) = pending.pop() {
        if !keep.insert(table.clone()) {
            continue;
        }
        let parents = source
            .prepare("SELECT \"table\" FROM pragma_foreign_key_list(?1)")?
            .query_map([&table], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        pending.extend(
            parents
                .iter()
                .filter_map(|parent| tables.get(&parent.to_ascii_lowercase()).cloned()),
        );
        // A trigger body is compiled into every statement that fires it, so a
        // write to a copied table fails if the trigger names a missing table.
        // Any word of the trigger's SQL that names a table is copied too;
        // matching a word that is only a column name copies a table needlessly.
        for (_, sql) in triggers
            .iter()
            .filter(|(on, _)| on.eq_ignore_ascii_case(&table))
        {
            pending.extend(
                sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .filter_map(|word| tables.get(&word.to_ascii_lowercase()).cloned()),
            );
        }
    }
    Ok(keep)
}

fn copy_tables(source: &Connection, keep: impl Fn(&str) -> bool) -> rusqlite::Result<Connection> {
    let mut copy = Connection::open_in_memory()?;
    copy.execute_batch("PRAGMA foreign_keys=OFF; PRAGMA temp_store=MEMORY;")?;
    let schema = source
        .prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END,name")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let schema: Vec<_> = schema
        .into_iter()
        .filter(|(_, name, table, _)| name == "sqlite_sequence" || keep(table))
        .collect();
    let tx = copy.transaction()?;
    for (_, name, _, sql) in schema.iter().filter(|(kind, ..)| kind == "table") {
        // AUTOINCREMENT creates sqlite_sequence itself; its cells are copied
        // below along with the user tables, rather than recreating its schema.
        if name != "sqlite_sequence" {
            tx.execute_batch(sql)?;
        }
    }
    for (_, name, _, _) in schema.iter().filter(|(kind, ..)| kind == "table") {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let is_sequence = name == "sqlite_sequence";
        if is_sequence {
            // When no copied table uses AUTOINCREMENT, the copy has no sequence table.
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='sqlite_sequence')",
                [],
                |r| r.get::<_, bool>(0),
            )? {
                continue;
            }
            tx.execute("DELETE FROM sqlite_sequence", [])?;
        }
        let mut rows = source.prepare(&format!("SELECT * FROM {quoted}"))?;
        let columns = rows.column_count();
        let placeholders = vec!["?"; columns].join(",");
        let mut insert = tx.prepare(&format!("INSERT INTO {quoted} VALUES ({placeholders})"))?;
        let mut copied = 0;
        for row in rows.query_map([], |r| {
            (0..columns)
                .map(|i| r.get::<_, Value>(i))
                .collect::<rusqlite::Result<Vec<_>>>()
        })? {
            let row = row?;
            // Sequence rows of tables left out of the copy are dropped with them.
            if is_sequence && !matches!(&row[0], Value::Text(table) if keep(table)) {
                continue;
            }
            insert.execute(params_from_iter(row))?;
            copied += 1;
        }
        #[cfg(test)]
        COPIED_ROWS.with(|log| log.borrow_mut().push((name.clone(), copied)));
        #[cfg(not(test))]
        let _ = copied;
    }
    // Install indexes, views and triggers after copying, so loading a committed
    // row cannot fire a trigger and alter the state being verified.
    for (_, _, _, sql) in schema.iter().filter(|(kind, ..)| kind != "table") {
        tx.execute_batch(sql)?;
    }
    tx.commit()?;
    copy.execute_batch("PRAGMA foreign_keys=ON;")?;
    Ok(copy)
}

#[cfg(test)]
thread_local! {
    /// Each table a snapshot copy on this thread loaded, with its row count.
    pub(crate) static COPIED_ROWS: std::cell::RefCell<Vec<(String, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        sync::{
            atomic::{AtomicU64, Ordering},
            mpsc, Arc, Barrier,
        },
        thread,
    };

    use super::*;
    use crate::{RegisterRequest, RegistryStore};
    use cortexkit_store_types::Isolation;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    struct Fixture {
        store: RegistryStore,
        path: std::path::PathBuf,
        checkout: String,
        _cleanup: crate::scratch_cleanup::ScratchCleanup,
    }

    impl Fixture {
        fn new() -> Self {
            let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../target/read-connection")
                .join(format!(
                    "{}-{}",
                    std::process::id(),
                    COUNTER.fetch_add(1, Ordering::Relaxed)
                ));
            fs::create_dir_all(root.join("checkout")).unwrap();
            let path = root.join("store.db");
            let store = RegistryStore::open(&StorageDescriptor {
                module_id: "entorhinal".into(),
                storage_namespace: "test".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.to_string_lossy().into_owned(),
                },
            })
            .unwrap();
            let checkout =
                RegistryStore::canonical_mutation_root(root.join("checkout").to_str().unwrap())
                    .unwrap();
            Self {
                _cleanup: crate::scratch_cleanup::ScratchCleanup(root.clone()),
                store,
                path,
                checkout,
            }
        }

        fn register(&self, name: &str) {
            self.store.register(self.request(name)).unwrap();
        }

        fn request(&self, name: &str) -> RegisterRequest {
            RegisterRequest {
                project_id: Some("pj-P".into()),
                name: name.into(),
                roots: vec![self.checkout.clone()],
                workspace_id: Some("W".into()),
                ..Default::default()
            }
        }
    }

    #[test]
    fn read_connection_grows_only_when_busy_and_expires_oldest_first() {
        let f = Fixture::new();
        let pool = &f.store.reader;
        assert_eq!(pool.readers().open, 1);
        let first = pool.checkout().unwrap();
        let mut second = pool.checkout().unwrap();
        assert_eq!(pool.readers().open, 2);
        assert_eq!(
            second
                .connection()
                .pragma_query_value(None, "cache_size", |r| r.get::<_, i64>(0))
                .unwrap(),
            -512
        );
        second
            .connection()
            .pragma_update(None, "cache_size", -511)
            .unwrap();
        drop(first);
        drop(second);

        let mut latest = pool.checkout().unwrap();
        let cache_size = |conn: &Connection| {
            conn.pragma_query_value(None, "cache_size", |r| r.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!(cache_size(latest.connection()), -511);
        {
            let mut state = pool.readers();
            state.idle[0].0 -= READER_IDLE_LIMIT;
            assert_eq!(cache_size(&state.idle[0].1), -512);
        }
        drop(latest);
        assert_eq!(pool.readers().open, 1);

        let mut state = pool.readers();
        let expired = state.idle[0].0 + READER_IDLE_LIMIT;
        state.expire(expired);
        assert_eq!(state.open, 1, "the last reader stays open");
        assert_eq!(cache_size(&state.idle[0].1), -511);
    }

    #[test]
    fn read_connection_is_read_only_and_snapshot_replies_track_committed_generations() {
        let f = Fixture::new();
        f.register("version-1");
        f.store
            .read(|conn| {
                assert!(conn
                    .execute("UPDATE project SET name='not-allowed'", [])
                    .is_err());
                Ok(())
            })
            .unwrap();

        // Force a commit between two statements, rather than hoping scheduling
        // happens to expose an untransactional reader during the stress loop.
        let (start_tx, start_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        thread::scope(|scope| {
            let f = &f;
            scope.spawn(move || {
                start_rx
                    .recv_timeout(std::time::Duration::from_secs(3))
                    .unwrap();
                f.register("version-2");
                done_tx.send(()).unwrap();
            });
            let (name, generation) = f
                .store
                .read(|conn| {
                    let name: String = conn.query_row(
                        "SELECT name FROM project WHERE project_id='pj-P'",
                        [],
                        |r| r.get(0),
                    )?;
                    start_tx.send(()).unwrap();
                    done_rx
                        .recv_timeout(std::time::Duration::from_secs(3))
                        .unwrap();
                    Ok((name, f.store.generation_from_connection(conn)?))
                })
                .unwrap();
            assert_eq!((name.as_str(), generation), ("version-1", 1));
        });

        let start = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for generation in 3..=252 {
                    f.register(&format!("version-{generation}"));
                }
            });
            start.wait();
            for _ in 0..500 {
                let enumerated = f.store.enumerate(None).unwrap();
                assert_eq!(enumerated.projects.len(), 1);
                assert_eq!(enumerated.workspaces.len(), 1);
                assert_eq!(
                    enumerated.projects[0].name,
                    format!("version-{}", enumerated.generation)
                );
                assert_eq!(enumerated.projects[0].roots, vec![f.checkout.clone()]);
                assert_eq!(enumerated.projects[0].workspace_id.as_deref(), Some("W"));
                let resolved = f.store.resolve(&f.checkout).unwrap();
                assert_eq!(
                    resolved.project_name,
                    Some(format!("version-{}", resolved.generation))
                );
                assert_eq!(resolved.workspace_id.as_deref(), Some("W"));
            }
        });
        assert_eq!(f.store.generation().unwrap(), 252);
    }

    #[test]
    fn a_read_parked_inside_its_snapshot_leaves_the_other_readers_answering() {
        let f = Fixture::new();
        f.register("parked");
        // Park the first read inside its snapshot, holding its reader.
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (parked_tx, parked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = std::sync::Mutex::new(release_rx);
        let hook_armed = armed.clone();
        f.store.set_read_hook(Some(Arc::new(move || {
            if hook_armed.swap(false, Ordering::SeqCst) {
                parked_tx.send(()).unwrap();
                let _ = release_rx.lock().unwrap().recv();
            }
        })));
        thread::scope(|scope| {
            let f = &f;
            let parked = scope.spawn(move || f.store.generation().unwrap());
            parked_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            // Every other kind of read still answers while it is parked.
            let (done_tx, done_rx) = mpsc::channel();
            scope.spawn(move || {
                let resolved = f.store.resolve(&f.checkout).unwrap();
                let enumerated = f.store.enumerate(None).unwrap();
                let generation = f.store.generation().unwrap();
                done_tx
                    .send((resolved.project_name, enumerated.projects.len(), generation))
                    .unwrap();
            });
            let answered = done_rx.recv_timeout(std::time::Duration::from_secs(10));
            release_tx.send(()).unwrap();
            assert_eq!(
                answered.expect("reads answer while another read is parked"),
                (Some("parked".to_string()), 1, 1)
            );
            assert_eq!(parked.join().unwrap(), 1);
        });
        f.store.set_read_hook(None);
    }

    #[test]
    fn a_burst_of_reads_waits_for_a_free_reader_instead_of_opening_more() {
        let f = Fixture::new();
        // Park every read that enters a snapshot until the gate opens.
        let entered = Arc::new(AtomicU64::new(0));
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let (hook_entered, hook_gate) = (entered.clone(), gate.clone());
        f.store.set_read_hook(Some(Arc::new(move || {
            hook_entered.fetch_add(1, Ordering::SeqCst);
            let (open, opened) = &*hook_gate;
            let mut open = open.lock().unwrap();
            while !*open {
                open = opened.wait(open).unwrap();
            }
        })));
        thread::scope(|scope| {
            let reads = (0..READERS + 1)
                .map(|_| scope.spawn(|| f.store.generation().unwrap()))
                .collect::<Vec<_>>();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while entered.load(Ordering::SeqCst) < READERS as u64 {
                assert!(std::time::Instant::now() < deadline, "readers never filled");
                thread::yield_now();
            }
            // The extra read has no reader to enter a snapshot on.
            thread::sleep(std::time::Duration::from_millis(200));
            assert_eq!(entered.load(Ordering::SeqCst), READERS as u64);
            let (open, opened) = &*gate;
            *open.lock().unwrap() = true;
            opened.notify_all();
            for read in reads {
                assert_eq!(read.join().unwrap(), 0);
            }
        });
        assert_eq!(entered.load(Ordering::SeqCst), READERS as u64 + 1);
        f.store.set_read_hook(None);
    }

    #[test]
    fn a_read_still_waiting_at_its_deadline_fails_without_entering_a_snapshot() {
        let f = Fixture::new();
        // Park every read that enters a snapshot until the gate opens.
        let entered = Arc::new(AtomicU64::new(0));
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let (hook_entered, hook_gate) = (entered.clone(), gate.clone());
        f.store.set_read_hook(Some(Arc::new(move || {
            hook_entered.fetch_add(1, Ordering::SeqCst);
            let (open, opened) = &*hook_gate;
            let mut open = open.lock().unwrap();
            while !*open {
                open = opened.wait(open).unwrap();
            }
        })));
        thread::scope(|scope| {
            let f = &f;
            let reads = (0..READERS)
                .map(|_| scope.spawn(move || f.store.generation().unwrap()))
                .collect::<Vec<_>>();
            let limit = Instant::now() + std::time::Duration::from_secs(10);
            while entered.load(Ordering::SeqCst) < READERS as u64 {
                assert!(Instant::now() < limit, "readers never filled");
                thread::yield_now();
            }
            let (done_tx, done_rx) = mpsc::channel();
            scope.spawn(move || {
                let deadline = Instant::now() + std::time::Duration::from_millis(50);
                let read =
                    RegistryStore::with_read_deadline(deadline, || f.store.generation().is_err());
                done_tx.send(read).unwrap();
            });
            // It must fail while every reader is still parked.
            let refused = done_rx.recv_timeout(std::time::Duration::from_secs(10));
            let started = entered.load(Ordering::SeqCst);
            let (open, opened) = &*gate;
            *open.lock().unwrap() = true;
            opened.notify_all();
            assert_eq!(refused, Ok(true));
            assert_eq!(started, READERS as u64);
            for read in reads {
                assert_eq!(read.join().unwrap(), 0);
            }
        });
        f.store.set_read_hook(None);
        // The limit applies only to the work it was set for.
        RegistryStore::with_read_deadline(Instant::now(), || {
            assert!(f.store.generation().is_err());
        });
        assert_eq!(f.store.generation().unwrap(), 0);
    }

    #[test]
    fn verify_reports_drift_without_changing_live_database_bytes_or_mtimes() {
        let f = Fixture::new();
        f.register("original");
        f.store
            .db
            .with_conn_fenced(|tx| tx.execute("UPDATE project SET name='drift'", []))
            .unwrap();
        let paths = [
            f.path.clone(),
            std::path::PathBuf::from(format!("{}-wal", f.path.display())),
        ];
        let before = paths
            .iter()
            .map(|path| {
                (
                    fs::read(path).unwrap(),
                    fs::metadata(path).unwrap().modified().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let report = f.store.verify().unwrap();
        assert!(!report.ok);
        assert_eq!(report.generation, 1);
        assert_eq!(report.replay.tables.len(), 1);
        assert_eq!(report.replay.tables[0].table, "project");
        assert_eq!(report.replay.tables[0].missing, 1);
        assert_eq!(report.replay.tables[0].unexpected, 1);
        assert_eq!(
            f.store
                .resolve(&f.checkout)
                .unwrap()
                .project_name
                .as_deref(),
            Some("drift")
        );
        let after = paths
            .iter()
            .map(|path| {
                (
                    fs::read(path).unwrap(),
                    fs::metadata(path).unwrap().modified().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            before, after,
            "verify must not write the live database or WAL"
        );
    }

    #[test]
    fn cloned_handles_serialize_mutations_and_preserve_request_key_idempotence() {
        let f = Fixture::new();
        let start = Arc::new(Barrier::new(2));
        let handles = (0..2)
            .map(|index| {
                let store = f.store.clone();
                let start = start.clone();
                let request = RegisterRequest {
                    project_id: Some(format!("pj-P{index}")),
                    name: format!("Project {index}"),
                    request_key: Some("one-request".into()),
                    ..Default::default()
                };
                thread::spawn(move || {
                    start.wait();
                    store.register(request).unwrap()
                })
            })
            .collect::<Vec<_>>();
        let replies = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            replies[0], replies[1],
            "same-key register replays the first cached reply"
        );
        assert_eq!(f.store.generation().unwrap(), 1);
        assert_eq!(f.store.enumerate(None).unwrap().projects.len(), 1);

        // Register names are not unique. A shared root is the existing conflict
        // contract: exactly one owner commits, the other gets root_conflict.
        let start = Arc::new(Barrier::new(2));
        let handles = (0..2)
            .map(|index| {
                let store = f.store.clone();
                let start = start.clone();
                let request = RegisterRequest {
                    project_id: Some(format!("pj-R{index}")),
                    name: "same-name".into(),
                    roots: vec![f.checkout.clone()],
                    ..Default::default()
                };
                thread::spawn(move || {
                    start.wait();
                    store.register(request)
                })
            })
            .collect::<Vec<_>>();
        let results = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert!(results.iter().any(|result| matches!(result, Err(RegistryError::Domain { code, .. }) if code == "root_conflict")));
        assert_eq!(f.store.generation().unwrap(), 2);
    }
}
