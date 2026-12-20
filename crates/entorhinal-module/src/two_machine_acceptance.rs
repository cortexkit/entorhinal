//! Serves local registry workloads through admitted routes and checks the journal directly.

use super::*;
use rusqlite::{types::Value as Cell, Connection, OpenFlags};
use std::{future::Future, path::Path};

const DIRECT: RouteKey = (90, 1);
const CORE: RouteKey = (91, 1);
const SHARED: &[&str] = &[
    "placement_fact",
    "placement_state",
    "project",
    "workspace",
    "project_workspace",
    "project_alias",
    "agent",
    "agent_name_claim",
    "project_root_key",
    "member_name",
    "member_box",
    "catalog_install_pin",
    "catalog_install_lock",
    "catalog_use",
    "catalog_kind_default",
    "catalog_kind_default_statement",
];
const LOCAL: &[&str] = &[
    "project_root",
    "derived_root_parent",
    "root_binding",
    "retired_binding",
    "root_approval",
    "root_owned_remotes",
    "workspace_root",
    "catalog_install_ack",
    "catalog_install_approval",
    "catalog_install_pending_proof",
];

// A paused Tokio clock must not jump to network deadlines while SQLite is on
// its worker thread. Keep this task runnable, with no real-time measurements.
pub(super) async fn drive<F: Future>(future: F) -> F::Output {
    let now = tokio::time::Instant::now();
    tokio::pin!(future);
    let result = loop {
        tokio::select! {
            result = &mut future => break result,
            () = tokio::task::yield_now() => {},
        }
    };
    assert_eq!(tokio::time::Instant::now(), now);
    result
}

struct Machine {
    dir: PathBuf,
    descriptor: StorageDescriptor,
    handler: ProjectsHandler,
    requires_close: bool,
}

impl Machine {
    fn new(label: &str) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor(label);
        let handler = Self::open(&descriptor);
        Self {
            dir: crate::tests::canonical_test_path(dir),
            descriptor,
            handler,
            requires_close: false,
        }
    }

    fn open(descriptor: &StorageDescriptor) -> ProjectsHandler {
        let handler = ProjectsHandler::with_runtime("acceptance".into(), || 700)
            .with_operator_confirmer(std::sync::Arc::new(crate::agent_ops::tests::Yes));
        let store = RegistryStore::open(descriptor).unwrap();
        install_store(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(store),
        );
        for (key, principal) in [
            (DIRECT, Principal::Direct),
            (
                CORE,
                Principal::Reserved {
                    module_id: WRITER_MODULE.into(),
                },
            ),
        ] {
            handler
                .route_admissions()
                .insert(key, RouteAdmission::from_bind(Some(principal), None));
        }
        handler
    }

    fn hub_handler(&mut self) -> &mut ProjectsHandler {
        // Keep the close requirement even if a test stops or restarts a watch.
        self.requires_close = true;
        &mut self.handler
    }

    fn has_hub_tasks(&self) -> bool {
        self.handler.catch_up_task.lock().unwrap().is_some()
            || self.handler.hub_tail_task.lock().unwrap().is_some()
            || self.handler.hub_residence.lock().unwrap().is_some()
            || (self.handler.hub_backend_selected()
                && self.handler.move_driver_task.lock().unwrap().is_some())
    }

    async fn restart(&mut self) {
        self.requires_close |= self.has_hub_tasks();
        crate::tests::stop_store_tasks(&self.handler).await;
        self.handler.store.lock().unwrap().take();
        self.handler = Self::open(&self.descriptor);
    }

    async fn close(mut self) {
        crate::tests::stop_store_tasks(&self.handler).await;
        self.handler.store.lock().unwrap().take();
        // Unix can unlink open files, so probe the lease before Drop removes
        // the folder to catch live store handles on every platform.
        drop(RegistryStore::open(&self.descriptor).expect("machine still holds its store lease"));
        self.requires_close = false;
    }

    fn store(&self) -> RegistryStore {
        self.handler.with_store(|s| Ok(s.clone())).unwrap()
    }

    fn conn(&self) -> Connection {
        let StorageBackend::Sqlite { path } = &self.descriptor.backend else {
            unreachable!()
        };
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }

    fn query(&self, sql: &str) -> Vec<Vec<Cell>> {
        let conn = self.conn();
        let mut stmt = conn.prepare(sql).unwrap();
        let columns = stmt.column_count();
        let mut rows = stmt
            .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())
            .unwrap()
            .collect::<rusqlite::Result<Vec<Vec<Cell>>>>()
            .unwrap();
        // All columns participate in sorting, including composite primary keys.
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    }

    fn rows(&self, table: &str) -> Vec<Vec<Cell>> {
        self.query(&format!("SELECT * FROM {table}"))
    }

    fn shared(&self) -> BTreeMap<String, Vec<Vec<Cell>>> {
        SHARED
            .iter()
            .map(|table| {
                let sql = if *table == "project_alias" {
                    "SELECT * FROM project_alias WHERE substr(old_id,1,13) <> 'pj-implicit1-'"
                        .into()
                } else {
                    format!("SELECT * FROM {table}")
                };
                ((*table).into(), self.query(&sql))
            })
            .collect()
    }

    fn local(&self) -> BTreeMap<String, Vec<Vec<Cell>>> {
        LOCAL
            .iter()
            .map(|table| ((*table).into(), self.rows(table)))
            .chain(std::iter::once((
                "implicit_aliases".into(),
                self.query(
                    "SELECT * FROM project_alias WHERE substr(old_id,1,13) = 'pj-implicit1-'",
                ),
            )))
            .collect()
    }

    async fn bytes_on(
        &self,
        route: RouteKey,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, String> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        match drive(self.handler.handle_served_request(&body, route)).await {
            HandlerOutcome::Response(bytes) => Ok(bytes),
            HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => {
                Err(code)
            }
            HandlerOutcome::Streamed => panic!("unexpected streamed reply"),
        }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let route = if method.starts_with("agent.") {
            CORE
        } else {
            DIRECT
        };
        self.bytes_on(route, method, params)
            .await
            .map(|bytes| serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone())
    }

    async fn register(&self, id: &str, root: &str, workspace: Option<&str>) -> Value {
        self.call(
            "register",
            json!({"projectId":id,"name":id,"roots":[root],"workspaceId":workspace}),
        )
        .await
        .unwrap()
    }

    fn repo(&self, name: &str, remotes: &[(&str, &str)]) -> String {
        let path = self.dir.join(name);
        repo(&path, remotes);
        crate::tests::canonical_test_path(path)
            .to_string_lossy()
            .into_owned()
    }

    async fn approve(&self, root: &str) -> Value {
        self.call("approve_root", json!({"root":root}))
            .await
            .unwrap();
        let reply = self
            .call("resolve", json!({"canonicalRoot":root}))
            .await
            .unwrap();
        let record = &reply["rootRecords"][0];
        assert_eq!(record["approval"]["state"], "approved");
        json!({"root":root,"incarnation":record["incarnation"]["value"],"registrationEpoch":record["registrationEpoch"]})
    }

    async fn clean_rebuild(&self) {
        let shared = self.shared();
        let local = self.local();
        let members = self.rows("workspace_member");
        let journal = self.rows("registry_journal");
        let report = self.call("verify", json!({})).await.unwrap();
        assert_eq!(report["replay"]["ok"], true, "{report}");
        let report = self.call("rebuild", json!({})).await.unwrap();
        assert_eq!(report["replay"]["ok"], true, "{report}");
        assert_eq!(self.shared(), shared);
        assert_eq!(self.local(), local);
        assert_eq!(self.rows("workspace_member"), members);
        assert_eq!(self.rows("registry_journal"), journal);
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        let missed_close = !panicking && (self.requires_close || self.has_hub_tasks());
        self.handler.store.lock().unwrap().take();
        let removed = std::fs::remove_dir_all(&self.dir);
        // A second panic while a test is already failing aborts the whole test
        // binary (on Windows, 0xc0000409), hiding every later result. So while
        // unwinding, only report the leftover folder; otherwise fail loudly,
        // since a folder Windows can't delete means a store handle outlived
        // the store.
        if panicking || missed_close {
            if let Err(error) = removed {
                eprintln!("scratch folder {} not removed: {error}", self.dir.display());
            }
        } else {
            removed.unwrap();
        }
        assert!(
            !missed_close,
            "call close().await before dropping a hub-connected Machine ({})",
            self.dir.display()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn machine_close_drains_in_flight_hub_sql_before_removing_store_dir() {
    drive(check_machine_close_drains_hub_sql()).await;
}

async fn check_machine_close_drains_hub_sql() {
    let machine = Machine::new("hub-sql-close");
    machine.handler.catalog_sql.wait().await;
    let dir = machine.dir.clone();
    let sql =
        crate::hub_write::HubSql::new(&machine.handler.store, machine.handler.hub_sql.clone());
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let operation = tokio::spawn(async move {
        sql.run(
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            "held_move_watch_read",
            move |store| {
                entered.send(()).unwrap();
                let _ = released.recv();
                Ok(store.list_open_agent_moves()?)
            },
        )
        .await
    });
    waiting.await.unwrap();
    operation.abort();
    assert!(operation.await.unwrap_err().is_cancelled());

    let close = machine.close();
    tokio::pin!(close);
    assert!(futures_util::poll!(&mut close).is_pending());
    assert!(dir.is_dir());
    release.send(()).unwrap();
    close.await;
    assert!(!dir.exists());
}

fn git(path: &Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .current_dir(path)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn repo(path: &Path, remotes: &[(&str, &str)]) {
    std::fs::create_dir_all(path).unwrap();
    git(path, &["init", "-q"]);
    for (name, key) in remotes {
        git(
            path,
            &[
                "remote",
                "add",
                name,
                &format!("https://github.com/{key}.git"),
            ],
        );
    }
}

#[tokio::test(start_paused = true)]
async fn hub_cutover_restart_never_calls_engram() {
    let mut m = Machine::new("hub-cutover-restart");
    m.store().apply_entry("fixture.cutover", "{}", "test", None, |tx| {
        tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=17,hub_ready=1,last_applied_position=17,last_seen_head=17", [])?;
        tx.execute("INSERT INTO self_identity VALUES(1,?1,1)", ["ab".repeat(16)])?;
        Ok(())
    }).unwrap();
    m.restart().await;
    assert!(m.handler.hub_backend_selected());
    let handler = m.hub_handler();
    handler.start_catch_up();
    handler.start_move_driver();
    handler.move_wake.notify_one();
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(30)).await;
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
    }
    m.close().await;
}

#[tokio::test(start_paused = true)]
async fn disabled_workload_keeps_local_journal_and_never_connects() {
    let m = Machine::new("disabled-acceptance");
    let root = m.repo("remote", &[("origin", "disabled/one")]);
    let second = m.repo("second", &[("origin", "disabled/two")]);
    let label = m.repo("label", &[]);
    m.register("pj-P", &root, Some("W")).await;
    m.call(
        "register",
        json!({"projectId":"pj-L","name":"Label","roots":[label],"label":"local"}),
    )
    .await
    .unwrap();
    m.call("add_root", json!({"projectId":"pj-P","root":second}))
        .await
        .unwrap();
    let binding = m.approve(&root).await;
    let container = m.dir.join("workers");
    std::fs::create_dir_all(&container).unwrap();
    m.call("attach_derived_parent", json!({"projectId":"pj-P","root":root,"incarnation":binding["incarnation"],"registrationEpoch":binding["registrationEpoch"],"container":container})).await.unwrap();
    m.call(
        "set_owned_remotes",
        json!({"root":root,"remotes":["origin"],"request_key":"owned"}),
    )
    .await
    .unwrap();
    m.call("unapprove_root", json!({"root":root}))
        .await
        .unwrap();
    m.call(
        "assign_workspace",
        json!({"projectId":"pj-L","workspaceId":"W"}),
    )
    .await
    .unwrap();
    m.call(
        "set_workspace_root",
        json!({"workspaceId":"W","root":m.dir}),
    )
    .await
    .unwrap();
    m.call("remove_root", json!({"projectId":"pj-P","root":second}))
        .await
        .unwrap();
    assert_eq!(
        m.call("remove_root", json!({"projectId":"pj-P","root":root}))
            .await
            .unwrap_err(),
        "last_root"
    );
    let before = m.rows("registry_journal");
    for (path, kind, key) in [
        (&root, "remote", "disabled/one"),
        (&label, "label", "local"),
        (&root, "remote", "missing/key"),
    ] {
        assert_eq!(
            m.call(
                "attach_root",
                json!({"path":path,"projectId":"pj-P","label":key})
            )
            .await
            .unwrap_err(),
            "identity_log_disabled"
        );
        assert_eq!(
            m.call(
                "resolve_root_key",
                json!({"projectId":"pj-P","kind":kind,"rootKey":key})
            )
            .await
            .unwrap_err(),
            "identity_log_disabled"
        );
    }
    assert_eq!(m.rows("registry_journal"), before);
    let preview = m
        .call("project.remove_preview", json!({"project_id":"pj-L"}))
        .await
        .unwrap();
    m.call("project.remove", json!({"project_id":"pj-L","plan_digest":preview["plan_digest"],"request_key":"disabled-remove-project"})).await.unwrap();
    let preview = m
        .call("workspace.remove_preview", json!({"workspace_id":"W"}))
        .await
        .unwrap();
    m.call("workspace.remove", json!({"workspace_id":"W","plan_digest":preview["plan_digest"],"request_key":"disabled-remove-workspace"})).await.unwrap();
    let implicit_root = m.repo("implicit", &[("origin", "disabled/implicit")]);
    m.call("upgrade_implicit", json!({"implicitId":entorhinal_core::implicit_project_id(&implicit_root),"projectId":"pj-U","name":"Upgraded","roots":[implicit_root]})).await.unwrap();
    let seeded = m.repo("seeded", &[("origin", "disabled/seeded")]);
    m.call("seed_import", json!({"source":"mc","exclude_home_scoped":false,"payload":{"pairs":[{"canonicalRoot":seeded,"mcIdentity":"Seed","name":"Seed"}]}})).await.unwrap();
    let snapshot = m.dir.join("empty-agents.db");
    Connection::open(&snapshot)
        .unwrap()
        .execute_batch("CREATE TABLE empty_snapshot(id INTEGER)")
        .unwrap();
    m.call(
        "agent.import",
        json!({"snapshot_path":snapshot,"request_key":"disabled-import"}),
    )
    .await
    .unwrap();
    let created = m.call("agent.create", json!({"role":"assistant","name":"Legacy","tag":"helper","request_key":"disabled-create"})).await.unwrap();
    let id = &created["agent"]["agent_id"];
    m.call(
        "agent.rename",
        json!({"agent_id":id,"name":"Legacy Renamed","request_key":"disabled-rename"}),
    )
    .await
    .unwrap();
    m.call(
        "agent.update_tag",
        json!({"agent_id":id,"tag":"changed","request_key":"disabled-tag"}),
    )
    .await
    .unwrap();
    m.call(
        "agent.set_labels",
        json!({"agent":id,"labels":["local"],"request_key":"disabled-labels"}),
    )
    .await
    .unwrap();
    m.call(
        "agent.dispose",
        json!({"agent_id":id,"request_key":"disabled-dispose"}),
    )
    .await
    .unwrap();
    assert!(m.rows("project_root_key").is_empty());
    assert!(m.query("SELECT seq FROM registry_journal WHERE op LIKE 'root_key.%' OR stream <> 'local' OR origin <> 'here' OR entry_id IS NOT NULL OR log_position IS NOT NULL OR entry IS NOT NULL").is_empty());
    let ops = m.query("SELECT op FROM registry_journal");
    for op in [
        "register",
        "bind_root",
        "add_root",
        "approve_root",
        "attach_derived_parent",
        "set_owned_remotes",
        "unapprove_root",
        "assign_workspace",
        "set_workspace_root",
        "remove_root",
        "remove",
        "upgrade_implicit",
        "seed_import",
        "agent.cutover",
        "agent.create",
        "agent.rename",
        "agent.update_tag",
        "agent.set_labels",
        "agent.dispose",
    ] {
        assert!(
            ops.contains(&vec![Cell::Text(op.into())]),
            "missing legacy op {op}"
        );
    }
    assert_eq!(m.store().identity_log_status().unwrap().state, "disabled");
    m.clean_rebuild().await;
}

// Future layouts vary by target; the disabled workload above exercises the
// actual stack on each platform.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn ordinary_request_futures_keep_stack_budget() {
    let m = Machine::new("request-stack-budget");
    let request = WireRequest {
        method: "register".into(),
        params: Value::Null,
    };
    let write = m
        .handler
        .write_wait(request, DIRECT, tokio::time::Instant::now());
    let body = br#"{"method":"register","params":null}"#;
    let sizes = [
        ("write_wait", std::mem::size_of_val(&write), 4_000),
        (
            "handle_served_request",
            std::mem::size_of_val(&m.handler.handle_served_request(body, DIRECT)),
            10_700,
        ),
        (
            "Machine::call",
            std::mem::size_of_val(&m.call("register", Value::Null)),
            21_600,
        ),
    ];
    println!("ordinary request future sizes (future, bytes, budget): {sizes:?}");
    assert!(
        sizes.iter().all(|(_, bytes, budget)| bytes <= budget),
        "ordinary request exceeded its future-size budget (future, bytes, budget): {sizes:?}"
    );
}

mod moves {
    mod agent_data_request_vectors;
    mod basal_archive_samples;
    pub(super) mod basal_samples;
    pub(crate) mod claustrum_samples;
    mod move_refs;
    mod occipital_carried;
    pub(crate) mod occipital_samples;
}

pub(crate) use moves::{claustrum_samples, occipital_samples};

mod archives;
pub(crate) use archives::{
    fleet_project_computers, fleet_switch_samples, rootless_fleet_outcomes,
    unplace_project_fleet_outcome,
};
