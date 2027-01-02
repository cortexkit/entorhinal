//! Frozen sharing stores and byte comparisons across the schema upgrade.

use super::*;
use rusqlite::{types::ValueRef, Connection, OpenFlags};
use std::{collections::BTreeMap, fs, path::Path};

#[path = "sharing_baselines/acceptance.rs"]
mod acceptance;
#[path = "sharing_baselines/record.rs"]
pub(crate) mod record;
#[path = "sharing_baselines/reply_exceptions.rs"]
mod reply_exceptions;
pub(crate) use reply_exceptions::{add_held_elsewhere, name_former_holder};

pub(crate) const NOW: i64 = 700;
pub(crate) const BOX_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const DIRECT: RouteKey = (73, 1);
const SESSIONS: RouteKey = (73, 2);
const WRITER: RouteKey = (73, 3);
pub(crate) const BASELINE_AGENT: &str = "agent_0000000000000001";
const STORES: &[(&str, &str, Option<i64>)] = &[
    ("legacy-zero", "enabled", Some(3)),
    ("legacy-supersede", "enabled", Some(8)),
    ("legacy-catch-up", "enabled", Some(8)),
    ("native-installed", "enabled", Some(0)),
    ("native-enabling", "enabling", None),
    ("disabled", "disabled", None),
];
const SNAPSHOT_OPS: &str = "'root_key.backfill','shared.snapshot','hub.snapshot'";
// Keep the manifest explicit: a missing derived table must not silently
// disappear from the comparisons when the replay implementation changes.
const DERIVED: &[&str] = &[
    "hub_membership",
    "placement_fact",
    "placement_state",
    "user_expertise",
    "user_profile",
    "catalog_install_pin",
    "catalog_install_lock",
    "catalog_use",
    "catalog_kind_default",
    "catalog_kind_default_statement",
    "project_pack",
    "member_name",
    "member_box",
    "agent_name_claim",
    "agent",
    "workspace_member",
    "project_workspace",
    "project_alias",
    "derived_root_parent",
    "root_owned_remotes",
    "project_root_key",
    "project_root_replaced",
    "project_root",
    "project",
    "workspace_root_approval",
    "workspace_root",
    "workspace",
    "root_binding",
    "retired_binding",
    "root_approval",
];
const RETIRED_SHARED_TABLES: &[&str] = &["catalog_pin", "catalog_pin_set", "workspace_document"];
const ROOT_BINDING_EVIDENCE_COLUMNS: [&str; 2] = ["file_id", "volume_uuid"];

pub(crate) fn artifacts() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sharing-baselines")
}

pub(crate) struct StoreFile {
    dir: PathBuf,
    descriptor: StorageDescriptor,
}

impl StoreFile {
    pub(crate) fn new(label: &str) -> Self {
        let (dir, descriptor) = tests::scratch_descriptor(label);
        Self { dir, descriptor }
    }

    pub(crate) fn copy(source: &Path) -> Self {
        for suffix in ["-wal", "-shm"] {
            assert!(
                !source.with_extension(format!("db{suffix}")).exists(),
                "sidecar for {}",
                source.display()
            );
        }
        let file = Self::new("sharing-baseline-copy");
        fs::copy(source, file.path()).unwrap();
        file
    }

    pub(crate) fn path(&self) -> &str {
        let StorageBackend::Sqlite { path } = &self.descriptor.backend else {
            unreachable!()
        };
        path
    }

    pub(crate) fn open(&self) -> RegistryStore {
        RegistryStore::open(&self.descriptor).unwrap()
    }

    pub(crate) fn read(&self) -> Connection {
        Connection::open_with_flags(self.path(), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }
}

impl Drop for StoreFile {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub(crate) fn admit(handler: &ProjectsHandler) {
    for (route, principal) in [
        (DIRECT, Principal::Direct),
        (
            SESSIONS,
            Principal::Reserved {
                module_id: "phone".into(),
            },
        ),
        (
            WRITER,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
        ),
    ] {
        handler.route_admissions().insert(
            route,
            RouteAdmission {
                principal: Some(principal),
                ..Default::default()
            },
        );
    }
}

fn open_handler(file: &StoreFile, own: &str) -> ProjectsHandler {
    let handler = ProjectsHandler::with_runtime(own.into(), || NOW);
    install_handler(&handler, file.open());
    handler
}

pub(crate) fn install_handler(handler: &ProjectsHandler, store: RegistryStore) {
    admit(handler);
    let tick = Instant::now();
    install_store_with_time(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store),
        tick,
        || tick,
    );
    assert!(handler.health.store_ready.load(Ordering::Acquire));
}

pub(crate) async fn call(handler: &ProjectsHandler, method: &str, params: Value) -> String {
    let route = match method {
        "agent.session_residence" => SESSIONS,
        "agent.create" | "agent.import" => WRITER,
        _ => DIRECT,
    };
    let request = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    match handler.handle_served_request(&request, route).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        HandlerOutcome::Error { code, message } => {
            json!({"error":{"code":code,"message":message}}).to_string()
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => json!({"error":{"code":code,"message":message,"detail":detail}}).to_string(),
        outcome => panic!("{method}: unexpected outcome {outcome:?}"),
    }
}

pub(crate) fn rows(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(sql).unwrap();
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        (0..n)
            .map(|i| {
                Ok(match row.get_ref(i)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(a) => json!(a),
                    ValueRef::Real(a) => json!(a),
                    ValueRef::Text(a) => json!(std::str::from_utf8(a).unwrap()),
                    ValueRef::Blob(a) => json!({"hex": log_client::encode_hex(a)}),
                })
            })
            .collect::<rusqlite::Result<Vec<_>>>()
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn rebuild_prefixes(source: &Path) -> String {
    let file = StoreFile::copy(source);
    let snapshots = rows(
        &file.read(),
        &format!("SELECT seq,op FROM registry_journal WHERE op IN ({SNAPSHOT_OPS}) ORDER BY seq"),
    );
    let mut prefixes = Vec::new();
    for snapshot in snapshots {
        let before = snapshot[0].as_i64().unwrap();
        let file = StoreFile::copy(source);
        Connection::open(file.path())
            .unwrap()
            .execute("DELETE FROM registry_journal WHERE seq>=?1", [before])
            .unwrap();
        file.open().rebuild().unwrap();
        let conn = file.read();
        // Check the new projections separately to keep the recorded prefix bytes.
        let newer_tables = [
            "workspace_root_approval",
            "project_root_replaced",
            "project_pack",
            "catalog_install_pin",
            "catalog_install_lock",
            "catalog_use",
            "catalog_kind_default",
            "catalog_kind_default_statement",
        ];
        for table in newer_tables {
            assert!(rows(&conn, &format!("SELECT * FROM {table}")).is_empty());
        }
        let tables: serde_json::Map<String, Value> = DERIVED
            .iter()
            .filter(|table| !newer_tables.contains(table))
            .map(|table| {
                let mut data = rows(&conn, &format!("SELECT * FROM {table}"));
                if *table == "project" {
                    // The marker is the last column added to these historical
                    // rows. Pin its value without changing the saved prefixes.
                    for row in &mut data {
                        assert_eq!(
                            row.pop(),
                            Some(json!(0)),
                            "prefix {before}: historical project marked rootless"
                        );
                    }
                }
                if *table == "root_binding" {
                    // Recorded bindings predate filesystem evidence. Verify it
                    // remains absent before comparing the historical row bytes.
                    for row in &mut data {
                        for column in ROOT_BINDING_EVIDENCE_COLUMNS.into_iter().rev() {
                            assert_eq!(row.pop(), Some(Value::Null), "prefix {before}: {column}");
                        }
                    }
                }
                data.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
                ((*table).into(), json!(data))
            })
            .collect();
        prefixes.push(json!({"before_seq":before,"snapshot_op":snapshot[1],"tables":tables}));
    }
    format!("{}\n", serde_json::to_string_pretty(&prefixes).unwrap())
}

pub(crate) async fn served_reads(
    handler: &ProjectsHandler,
    file: &StoreFile,
    roles: &[String],
) -> String {
    let conn = file.read();
    let agents = rows(&conn, "SELECT agent_id FROM agent ORDER BY agent_id")
        .into_iter()
        .map(|row| row[0].clone())
        .collect::<Vec<_>>();
    let sessions = rows(
        &conn,
        "SELECT DISTINCT runner,session_id FROM session_binding ORDER BY runner,session_id",
    );
    drop(conn);
    let mut requests = Vec::new();
    if !agents.is_empty() {
        requests.push(("agent.where_many", json!({"agentIds":agents})));
    }
    for role in roles {
        for method in ["role.read", "role.fence"] {
            requests.push((method, json!({"role":role})));
        }
    }
    for session in sessions {
        requests.push((
            "agent.session_residence",
            json!({"runner":session[0],"session":session[1]}),
        ));
    }
    let mut out = String::new();
    for (method, params) in requests {
        let reply = call(handler, method, params.clone()).await;
        out.push_str(&format!(
            "{{\"method\":\"{method}\",\"params\":{params},\"reply\":{reply}}}\n"
        ));
    }
    out
}

pub(crate) fn force_membership(handler: &ProjectsHandler, selected: bool) {
    handler
        .health
        .hub_membership
        .store(u64::from(selected), Ordering::Release);
    assert_eq!(handler.hub_backend_selected(), selected);
    assert_eq!(
        handler.health.hub_membership.load(Ordering::Acquire),
        u64::from(selected)
    );
    assert!(handler.hub_residence.lock().unwrap().is_none());
}

async fn store_replies(source: &Path, installed: bool, forced: bool) -> String {
    let file = StoreFile::copy(source);
    // Keep probing the recorded roles even after migration erases those rows.
    let roles = rows(&file.read(), "SELECT role FROM role_cache ORDER BY role")
        .into_iter()
        .map(|row| row[0].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let handler = open_handler(&file, BOX_A);
    assert_eq!(handler.hub_backend_selected(), installed);
    assert!(handler.hub_residence.lock().unwrap().is_none());
    if forced {
        force_membership(&handler, false);
    }
    let mut replies = served_reads(&handler, &file, &roles).await;
    let refresh = call(&handler, "agent.refresh_claims", json!({})).await;
    replies.push_str(&format!(
        "{{\"method\":\"agent.refresh_claims\",\"params\":{{}},\"reply\":{refresh}}}\n"
    ));
    replies
}

async fn refresh_replies(source: &Path) -> String {
    let mut out = String::new();
    for selected in [false, true] {
        let file = StoreFile::copy(source);
        let handler = open_handler(&file, BOX_A);
        force_membership(&handler, selected);
        let reply = call(&handler, "agent.refresh_claims", json!({})).await;
        out.push_str(&format!("{{\"selected\":{selected},\"reply\":{reply}}}\n"));
    }
    out
}

async fn status_replies(source: &Path) -> (String, String) {
    let file = StoreFile::copy(source);
    let handler = open_handler(&file, BOX_A);
    let reply = call(&handler, "identity_log.status", json!({})).await;
    let value: Value = serde_json::from_str(&reply).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cli::sharing_baseline_cli_render_child",
            "--ignored",
            "--nocapture",
        ])
        .env("ENTORHINAL_BASELINE_STATUS", value["result"].to_string())
        .output()
        .unwrap();
    assert!(child.status.success(), "{child:?}");
    let output = String::from_utf8(child.stdout).unwrap();
    let output = output
        .split_once("running 1 test\n")
        .unwrap()
        .1
        .split_once("test cli::sharing_baseline_cli_render_child ... ok\n")
        .unwrap()
        .0;
    (format!("{reply}\n"), output.to_owned())
}

async fn history_outputs(dir: &Path, name: &str, base: Option<i64>) -> Vec<(String, String)> {
    let source = dir.join(format!("{name}.db"));
    let mut outputs = vec![("prefixes.json".into(), rebuild_prefixes(&source))];
    for (mode, force) in [("default", false), ("unselected", true)] {
        outputs.push((
            format!("{mode}.jsonl"),
            store_replies(&source, base.is_some(), force).await,
        ));
    }
    if matches!(name, "disabled" | "native-enabling" | "native-installed") {
        outputs.push(("refresh.jsonl".into(), refresh_replies(&source).await));
        let (rpc, cli) = status_replies(&source).await;
        outputs.push(("status.json".into(), rpc));
        outputs.push(("status.txt".into(), cli));
    }
    outputs
}

pub(crate) fn check_store(file: &StoreFile, store: &RegistryStore, state: &str, base: Option<i64>) {
    assert_eq!(store.identity_log_status().unwrap().state, state);
    assert_eq!(store.hub_log_base().unwrap(), base);
    let verify = store.verify().unwrap();
    assert!(verify.ok, "{verify:?}");
    let conn = file.read();
    assert_schema_version(&conn, i64::from(entorhinal_core::SCHEMA_VERSION));
    assert_eq!(
        rows(&conn, "SELECT COUNT(*) FROM identity_log_state"),
        vec![vec![json!(1)]]
    );
    assert!(rows(
        &conn,
        "SELECT name FROM sqlite_schema WHERE name IN ('role_cache','role_take_request','catalog_pin','catalog_pin_set')"
    )
    .is_empty());
    assert_eq!(store.role_gen_high_water("connector_home").unwrap(), 13);
}

fn assert_schema_version(conn: &Connection, version: i64) {
    assert_eq!(
        rows(
            conn,
            "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace='projects'"
        ),
        vec![vec![json!(version)]]
    );
}

fn check_legacy_rows(conn: &Connection, name: &str) {
    assert_schema_version(conn, 27);
    assert_eq!(
        rows(
            conn,
            "SELECT role,source,epoch,version FROM role_cache WHERE role='connector_home'"
        ),
        vec![vec![
            json!("connector_home"),
            json!("cloud"),
            json!(3),
            json!(5)
        ]]
    );
    assert_eq!(
        rows(conn, "SELECT agent_id,epoch,version FROM claim_cache"),
        vec![vec![json!(BASELINE_AGENT), json!(3), json!(5)]]
    );
    if name == "disabled" {
        assert_eq!(
            rows(
                conn,
                "SELECT source,epoch FROM role_cache WHERE role='local_role'"
            ),
            vec![vec![json!("local"), json!(1)]]
        );
        assert_eq!(
            rows(
                conn,
                "SELECT source,epoch FROM role_cache WHERE role='enrolled'"
            ),
            vec![vec![Value::Null, json!(0)]]
        );
        assert_eq!(
            rows(conn, "SELECT epoch FROM role_take_request"),
            vec![vec![json!(1)]]
        );
    }
    if name == "native-enabling" {
        assert_eq!(
            rows(conn, "SELECT enable_backfill FROM identity_log_state"),
            vec![vec![Value::Null]]
        );
    }
    if name == "native-installed" || name == "switch-observer" {
        let pending = rows(conn, "SELECT continuation FROM pending_entry");
        let [row] = pending.as_slice() else {
            panic!("expected one pending write, got {pending:?}");
        };
        let continuation: Value = serde_json::from_str(row[0].as_str().unwrap()).unwrap();
        assert_eq!(continuation["request_key"], "unanswered");
        assert_eq!(continuation["params_digest"], "d0".repeat(32));
        assert!(
            serde_json::from_str::<Value>(continuation["reply"].as_str().unwrap())
                .unwrap()
                .get("result")
                .is_some()
        );
    }
}

pub(crate) fn check_pending(file: &StoreFile, store: &RegistryStore) {
    let status = store.identity_log_status().unwrap();
    assert_eq!(status.pending_write_count, 1);
    let found = rows(
        &file.read(),
        "SELECT entry_id,expected_head FROM pending_entry",
    );
    let [row] = found.as_slice() else {
        panic!("expected one pending write, got {found:?}");
    };
    assert_eq!(row[0], "51".repeat(16));
    assert_eq!(row[1], status.last_applied_position);
}

fn projection(conn: &Connection, table: &str, columns: &[Vec<Value>]) -> Vec<Vec<Value>> {
    let names = columns
        .iter()
        .map(|col| format!("\"{}\"", col[1].as_str().unwrap()))
        .collect::<Vec<_>>()
        .join(",");
    let mut cells = rows(conn, &format!("SELECT {names} FROM \"{table}\""));
    cells.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
    cells
}

fn table_info(conn: &Connection, table: &str) -> Vec<Vec<Value>> {
    rows(conn, &format!("PRAGMA table_info(\"{table}\")"))
}

fn schema(conn: &Connection) -> Vec<Vec<Value>> {
    rows(
        conn,
        "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name",
    )
}

fn add_v38_session_and_seed_schema(expected: &mut Vec<Vec<Value>>) {
    let binding = expected
        .iter_mut()
        .find(|item| item[0] == "table" && item[1] == "session_binding")
        .unwrap();
    // SQLite inserts appended columns before the retained table-level primary key.
    let primary_key = ",\n    PRIMARY KEY (ref_kind, ref)\n)";
    let old_columns = binding[3]
        .as_str()
        .unwrap()
        .strip_suffix(primary_key)
        .unwrap();
    binding[3] = json!(format!(
        "{old_columns}, registered_here INTEGER NOT NULL DEFAULT 1\n    CHECK(registered_here IN (0,1)), registration_revision INTEGER NOT NULL DEFAULT 0{primary_key}"
    ));

    let objects = [
        ("index", "session_binding_ended_delegated", "session_binding", Some(
            "CREATE INDEX session_binding_ended_delegated ON session_binding(ended_at_ms)\n    WHERE ended_at_ms IS NOT NULL AND role='delegated'",
        )),
        ("index", "sqlite_autoindex_pack_seed_attempt_1", "pack_seed_attempt", None),
        ("index", "sqlite_autoindex_pack_seed_progress_1", "pack_seed_progress", None),
        ("table", "session_registration_clock", "session_registration_clock", Some(
            "CREATE TABLE session_registration_clock (\n    id INTEGER PRIMARY KEY CHECK(id=1),\n    revision INTEGER NOT NULL\n)",
        )),
        ("table", "pack_seed_attempt", "pack_seed_attempt", Some(
            r#"CREATE TABLE pack_seed_attempt (
    request_key TEXT NOT NULL,
    plan_digest TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    PRIMARY KEY (request_key, plan_digest)
)"#,
        )),
        ("table", "pack_seed_progress", "pack_seed_progress", Some(
            r#"CREATE TABLE pack_seed_progress (
    request_key TEXT NOT NULL,
    plan_digest TEXT NOT NULL,
    row_index INTEGER NOT NULL,
    generation INTEGER,
    PRIMARY KEY (request_key, plan_digest, row_index),
    FOREIGN KEY (request_key, plan_digest) REFERENCES pack_seed_attempt(request_key, plan_digest)
)"#,
        )),
    ];
    expected.extend(
        objects.map(|(kind, name, table, sql)| {
            vec![json!(kind), json!(name), json!(table), json!(sql)]
        }),
    );
}

fn add_catalog_install_proof_indexes(expected: &mut Vec<Vec<Value>>) {
    expected.push(vec![
        json!("index"),
        json!("catalog_install_card_id"),
        json!("consent_request"),
        json!("CREATE INDEX catalog_install_card_id ON consent_request(elicitation_id) WHERE tool='catalog_install'"),
    ]);
    expected.push(vec![
        json!("index"),
        json!("catalog_review_id"),
        json!("consent_request"),
        json!("CREATE UNIQUE INDEX catalog_review_id ON consent_request(request_key) WHERE tool='catalog_review'"),
    ]);
    expected.push(vec![
        json!("index"),
        json!("catalog_hire_request"),
        json!("consent_request"),
        json!("CREATE UNIQUE INDEX catalog_hire_request ON consent_request(tool, request_key)\n    WHERE tool IN ('catalog.hire_prepare','catalog.hire_install')"),
    ]);
}

fn add_v59_default_install_tables(expected: &mut Vec<Vec<Value>>) {
    let table = |name: &str, sql: &str| vec![json!("table"), json!(name), json!(name), json!(sql)];
    expected.extend([
        table(
            "catalog_default_install_fleet",
            "CREATE TABLE catalog_default_install_fleet (id INTEGER PRIMARY KEY CHECK(id=1))",
        ),
        table(
            "catalog_default_install_record",
            concat!(
                "CREATE TABLE catalog_default_install_record (\n",
                "        name TEXT PRIMARY KEY NOT NULL,\n",
                "        state TEXT NOT NULL CHECK(state IN ('applied', 'removed'))\n",
                "    )"
            ),
        ),
        vec![
            json!("index"),
            json!("sqlite_autoindex_catalog_default_install_record_1"),
            json!("catalog_default_install_record"),
            Value::Null,
        ],
        table(
            "catalog_default_install_genesis",
            "CREATE TABLE catalog_default_install_genesis (id INTEGER PRIMARY KEY CHECK(id=1))",
        ),
        table(
            "catalog_default_install_failure",
            concat!(
                "CREATE TABLE catalog_default_install_failure (\n",
                "        id INTEGER PRIMARY KEY CHECK(id=1), errors TEXT NOT NULL\n",
                "    )"
            ),
        ),
    ]);
}

fn add_v67_auto_update_tables(expected: &mut Vec<Vec<Value>>) {
    let tables = [
        (
            "catalog_auto_updates",
            r#"CREATE TABLE catalog_auto_updates (
    id INTEGER PRIMARY KEY CHECK(id=1), on_value INTEGER NOT NULL CHECK(on_value IN (0,1)),
    changed_at_ms INTEGER NOT NULL CHECK(changed_at_ms>=0),
    changed_on TEXT NOT NULL CHECK(length(changed_on)=32 AND changed_on NOT GLOB '*[^0-9a-f]*'),
    log_position INTEGER NOT NULL CHECK(log_position>0)
)"#,
        ),
        (
            "catalog_auto_update_audit",
            r#"CREATE TABLE catalog_auto_update_audit (
    package TEXT NOT NULL, from_version TEXT, to_version TEXT NOT NULL,
    review_digest TEXT NOT NULL CHECK(length(review_digest)=64 AND review_digest NOT GLOB '*[^0-9a-f]*'),
    computer TEXT NOT NULL CHECK(length(computer)=32 AND computer NOT GLOB '*[^0-9a-f]*'),
    at_ms INTEGER NOT NULL CHECK(at_ms>=0),
    incarnation TEXT NOT NULL,
    offer TEXT NOT NULL, offer_version TEXT NOT NULL,
    pin_digest TEXT NOT NULL, incarnation_digest TEXT NOT NULL,
    PRIMARY KEY(package,review_digest)
) WITHOUT ROWID"#,
        ),
        (
            "catalog_auto_update_provenance",
            r#"CREATE TABLE catalog_auto_update_provenance (
    package TEXT PRIMARY KEY, review_digest TEXT NOT NULL,
    FOREIGN KEY(package,review_digest) REFERENCES catalog_auto_update_audit(package,review_digest)
) WITHOUT ROWID"#,
        ),
        (
            "catalog_auto_update_tried",
            r#"CREATE TABLE catalog_auto_update_tried (
    package TEXT NOT NULL, version TEXT NOT NULL,
    reason TEXT NOT NULL CHECK(reason IN ('activation_failed','removed','rolled_back')),
    computer TEXT CHECK(length(computer)=32 AND computer NOT GLOB '*[^0-9a-f]*'),
    at_ms INTEGER NOT NULL CHECK(at_ms>=0),
    CHECK(reason <> 'activation_failed' OR computer IS NOT NULL),
    PRIMARY KEY(package,version)
) WITHOUT ROWID"#,
        ),
        (
            "catalog_auto_update_offer",
            r#"CREATE TABLE catalog_auto_update_offer (
    package TEXT PRIMARY KEY, version TEXT NOT NULL, archive TEXT NOT NULL,
    base TEXT NOT NULL, verdict TEXT NOT NULL
) WITHOUT ROWID"#,
        ),
    ];
    expected.extend(
        tables.map(|(name, sql)| vec![json!("table"), json!(name), json!(name), json!(sql)]),
    );
}

fn add_v56_registry_root_state(expected: &mut [Vec<Value>]) {
    let signer = expected
        .iter_mut()
        .find(|item| item[0] == "table" && item[1] == "catalog_registry_key")
        .unwrap();
    // SQLite puts the new column before the retained table-level constraints.
    let primary_key = ", PRIMARY KEY(registry_url,chain_index)";
    let (columns, rest) = signer[3].as_str().unwrap().split_once(primary_key).unwrap();
    signer[3] = json!(format!(
        "{columns}, root_state INTEGER NOT NULL DEFAULT 0\n        CHECK(root_state IN (0,1,2)){primary_key}{rest}"
    ));
}

/// Migration 58 adds the machine-local install review v2 tables.
fn add_v58_review_tables(expected: &mut Vec<Vec<Value>>) {
    let table = |name: &str, sql: &str| vec![json!("table"), json!(name), json!(name), json!(sql)];
    let index = |name: &str, table: &str, sql: Option<&str>| {
        vec![json!("index"), json!(name), json!(table), json!(sql)]
    };
    expected.extend([
        table(
            "catalog_review_v2",
            concat!(
                "CREATE TABLE catalog_review_v2 (\n",
                "    review_id TEXT PRIMARY KEY,\n",
                "    digest TEXT NOT NULL,\n",
                "    change_digest TEXT NOT NULL,\n",
                "    requested_by TEXT,\n",
                "    hire_key TEXT,\n",
                "    args_digest TEXT,\n",
                "    body_json TEXT NOT NULL,\n",
                "    internal_json TEXT NOT NULL,\n",
                "    created_at_ms INTEGER NOT NULL,\n",
                "    expires_at_ms INTEGER NOT NULL,\n",
                "    replaced_by TEXT\n",
                ")"
            ),
        ),
        index("sqlite_autoindex_catalog_review_v2_1", "catalog_review_v2", None),
        index(
            "catalog_review_v2_hire",
            "catalog_review_v2",
            Some(concat!(
                "CREATE INDEX catalog_review_v2_hire ON catalog_review_v2(hire_key, created_at_ms)\n",
                "    WHERE hire_key IS NOT NULL"
            )),
        ),
        table(
            "catalog_review_v2_attempt",
            concat!(
                "CREATE TABLE catalog_review_v2_attempt (\n",
                "    request_key TEXT PRIMARY KEY,\n",
                "    review_id TEXT NOT NULL,\n",
                "    review_digest TEXT NOT NULL,\n",
                "    binding_digest TEXT NOT NULL,\n",
                "    state TEXT NOT NULL CHECK(state IN ('pending', 'applied', 'refused')),\n",
                "    code TEXT,\n",
                "    reply_json TEXT,\n",
                "    created_at_ms INTEGER NOT NULL,\n",
                "    updated_at_ms INTEGER NOT NULL\n",
                ")"
            ),
        ),
        index(
            "sqlite_autoindex_catalog_review_v2_attempt_1",
            "catalog_review_v2_attempt",
            None,
        ),
        index(
            "catalog_review_v2_attempt_review",
            "catalog_review_v2_attempt",
            Some(concat!(
                "CREATE INDEX catalog_review_v2_attempt_review\n",
                "    ON catalog_review_v2_attempt(review_id, updated_at_ms)"
            )),
        ),
    ]);
}

fn add_theme_schema(expected_schema: &mut Vec<Vec<Value>>) {
    expected_schema.extend([
        vec![
            json!("table"),
            json!("theme_install"),
            json!("theme_install"),
            json!(concat!(
                "CREATE TABLE theme_install (\n",
                "    name TEXT PRIMARY KEY NOT NULL,\n",
                "    version TEXT NOT NULL,\n",
                "    archive_sha256 TEXT NOT NULL,\n",
                "    publisher TEXT NOT NULL,\n",
                "    listed INTEGER CHECK (listed IN (0,1)),\n",
                "    installed_at_ms INTEGER NOT NULL,\n",
                "    metadata TEXT NOT NULL,\n",
                "    registry_url TEXT NOT NULL,\n",
                "    registry_incarnation TEXT NOT NULL,\n",
                "    state TEXT NOT NULL CHECK (state IN ('ok','withdrawn','removed')),\n",
                "    update_version TEXT\n",
                ")"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_theme_install_1"),
            json!("theme_install"),
            Value::Null,
        ],
        vec![
            json!("table"),
            json!("theme_status"),
            json!("theme_status"),
            json!(concat!(
                "CREATE TABLE theme_status (\n",
                "    name TEXT NOT NULL,\n",
                "    version TEXT NOT NULL,\n",
                "    sequence INTEGER NOT NULL,\n",
                "    digest TEXT NOT NULL,\n",
                "    state TEXT NOT NULL,\n",
                "    proof TEXT NOT NULL,\n",
                "    PRIMARY KEY (name,version)\n",
                ")"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_theme_status_1"),
            json!("theme_status"),
            Value::Null,
        ],
    ]);
}

fn migrate_history(file: &StoreFile, name: &str) -> RegistryStore {
    let conn = file.read();
    check_legacy_rows(&conn, name);
    let before_schema = schema(&conn);
    let committed_epoch = rows(
        &conn,
        "SELECT 1,value,body FROM hub_kv_cache
        WHERE key='epoch' AND value IS NOT NULL AND json_extract(body,'$.state')='committed'",
    );
    let mut expected_schema = before_schema.clone();
    expected_schema.retain(|item| {
        !matches!(
            item[2].as_str(),
            Some("role_cache" | "role_take_request" | "claim_cache" | "project_hire_cap")
        )
    });
    for item in &mut expected_schema {
        if item[0] == "table" && item[1] == "consent_grant" {
            let sql = item[3].as_str().unwrap();
            item[3] = json!(sql
                .replace(
                    "CREATE TABLE consent_grant",
                    "CREATE TABLE \"consent_grant\""
                )
                .replace(
                    "class IN ('register_project','create_head','hire')",
                    "class = 'register_project'"
                ));
        }
        if item[0] == "table" && item[1] == "project" {
            let fields = item[3].as_str().unwrap().strip_suffix(')').unwrap();
            let declarations = fields.trim_end();
            let trailing = &fields[declarations.len()..];
            item[3] = json!(format!("{declarations}, rootless INTEGER NOT NULL DEFAULT 0 CHECK(rootless IN (0,1)){trailing})"));
        }
        if item[0] == "table" && item[1] == "root_binding" {
            // SQLite leaves the original newline before the appended columns.
            let fields = item[3].as_str().unwrap().strip_suffix(')').unwrap();
            let added = ROOT_BINDING_EVIDENCE_COLUMNS
                .map(|column| format!("{column} TEXT NULL"))
                .join(", ");
            item[3] = json!(format!("{fields}, {added})"));
        }
    }
    let mut before = BTreeMap::new();
    for item in &expected_schema {
        if item[0] != "table" {
            continue;
        }
        let table = item[1].as_str().unwrap();
        let mut columns = table_info(&conn, table);
        let old_count = columns.len();
        let removed: &[&str] = match table {
            "identity_log_state" => &["enable_backfill", "engram_frozen", "hub_quieting"],
            "pending_entry" => &["continuation"],
            _ => &[],
        };
        columns.retain(|col| !removed.contains(&col[1].as_str().unwrap()));
        assert_eq!(
            old_count - columns.len(),
            removed.len(),
            "{name}: V27 {table}"
        );
        for (index, col) in columns.iter_mut().enumerate() {
            col[0] = json!(index);
        }
        let data = match table {
            // Opening a writer advances the lease fence independently of migrations.
            "cortexkit_fence" => Vec::new(),
            _ => projection(&conn, table, &columns),
        };
        before.insert(table.to_owned(), (columns, data));
    }
    drop(conn);

    let store = file.open();
    let conn = file.read();
    let mut after_schema = schema(&conn);
    // A writer claims the copy's owner before running application migrations.
    // Check that metadata separately so the captured schema stays unchanged.
    let count = after_schema.len();
    after_schema.retain(|item| item[2] != "cortexkit_owner");
    assert_eq!(count - after_schema.len(), 1, "{name}: owner schema");
    assert_eq!(
        rows(
            &conn,
            "SELECT module_id, storage_namespace FROM cortexkit_owner"
        ),
        vec![vec![
            json!(file.descriptor.module_id),
            json!(file.descriptor.storage_namespace)
        ]],
        "{name}: owner"
    );
    // Workspace approvals add these three objects without modifying any old
    // table or approving roots from the captured store.
    let count = after_schema.len();
    after_schema.retain(|item| {
        !matches!(
            item[1].as_str(),
            Some(
                "workspace_root_approval"
                    | "sqlite_autoindex_workspace_root_approval_1"
                    | "clear_workspace_root_approval"
            )
        )
    });
    assert_eq!(
        count - after_schema.len(),
        3,
        "{name}: workspace approval schema"
    );
    assert!(rows(&conn, "SELECT * FROM workspace_root_approval").is_empty());
    assert_eq!(
        table_info(&conn, "workspace_root_approval").last().unwrap(),
        &vec![
            json!(6),
            json!("volume_uuid"),
            json!("TEXT"),
            json!(0),
            Value::Null,
            json!(0)
        ],
        "{name}: workspace approval volume column"
    );
    // Joining retains the captured projections and starts with no join history.
    let count = after_schema.len();
    after_schema
        .retain(|item| !matches!(item[2].as_str(), Some("pending_join" | "hub_join_result")));
    assert_eq!(count - after_schema.len(), 2, "{name}: hub join schema");
    for table in ["pending_join", "hub_join_result"] {
        assert!(
            rows(&conn, &format!("SELECT * FROM {table}")).is_empty(),
            "{name}: {table}"
        );
    }
    // Upgrading does not manufacture a split-history incident or apply checkpoint.
    let count = after_schema.len();
    let reconcile = [
        "hub_reconcile_incident",
        "pending_reconcile",
        "hub_reconcile_status",
    ];
    after_schema.retain(|item| {
        !item[2]
            .as_str()
            .is_some_and(|table| reconcile.contains(&table))
    });
    assert_eq!(
        count - after_schema.len(),
        3,
        "{name}: hub reconciliation schema"
    );
    for table in reconcile {
        assert!(
            rows(&conn, &format!("SELECT * FROM {table}")).is_empty(),
            "{name}: {table}"
        );
    }
    // Mail assignments start empty and leave every captured row alone.
    let count = after_schema.len();
    let mail = [
        "mail_assignment",
        "mail_assignment_history",
        "mail_assignment_tombstone",
        "mail_restriction",
        "mail_computer_ack",
        "mail_review",
        "mail_commit_receipt",
        "mail_history_outbox",
        "mail_local_provider_ack",
    ];
    after_schema.retain(|item| {
        item[1] != "mail_retire_assignments"
            && !item[2].as_str().is_some_and(|table| mail.contains(&table))
    });
    assert_eq!(count - after_schema.len(), 22, "{name}: mail schema");
    for table in mail {
        assert!(
            rows(&conn, &format!("SELECT * FROM {table}")).is_empty(),
            "{name}: {table}"
        );
    }
    // Replacing a hub has no effect on captured journal or projection bytes.
    // Check the new local tables separately before comparing the old schema.
    let count = after_schema.len();
    let local = [
        "hub_log_entry",
        "hub_move_admission",
        "hub_move_committed_hold",
        "hub_move_receipt",
        "hub_leave_reservation",
        "hub_leave_receipt",
        "hub_recovery_record",
        "hub_recovery_incident",
        "hub_committed_epoch",
        "hub_seed_epoch_marker",
        "hub_epoch_requeue",
    ];
    after_schema.retain(|item| !item[2].as_str().is_some_and(|table| local.contains(&table)));
    assert_eq!(
        count - after_schema.len(),
        20,
        "{name}: hub move, leave and recovery schema"
    );
    for table in local
        .into_iter()
        .filter(|table| *table != "hub_committed_epoch")
    {
        assert!(
            rows(&conn, &format!("SELECT * FROM {table}")).is_empty(),
            "{name}: {table}"
        );
    }
    assert_eq!(
        rows(&conn, "SELECT * FROM hub_committed_epoch"),
        committed_epoch,
        "{name}: retained epoch"
    );
    let count = after_schema.len();
    after_schema.retain(|item| item[2] != "project_pack");
    assert_eq!(count - after_schema.len(), 2, "{name}: project pack schema");
    assert!(rows(&conn, "SELECT * FROM project_pack").is_empty());
    assert_eq!(
        table_info(&conn, "project_pack")
            .iter()
            .map(|col| col[1].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "project_id",
            "name",
            "legacy_version",
            "legacy_manifest_sha256",
            "legacy_archive_sha256",
            "legacy_publisher_fingerprint",
            "set_at_ms",
            "set_by"
        ],
        "{name}: project pack columns"
    );
    // Resolution and certification are local evidence, not part of shared snapshots.
    let local = ["project_pack_resolution", "project_pack_certification"];
    let count = after_schema.len();
    after_schema.retain(|item| !item[2].as_str().is_some_and(|table| local.contains(&table)));
    assert_eq!(count - after_schema.len(), 4, "{name}: local pack schema");
    for table in local {
        assert!(rows(&conn, &format!("SELECT * FROM {table}")).is_empty());
    }
    // Defaults are machine-local and start empty when an old store opens.
    let count = after_schema.len();
    after_schema.retain(|item| item[2] != "catalog_defaults");
    assert_eq!(
        count - after_schema.len(),
        2,
        "{name}: catalog defaults schema"
    );
    assert!(rows(&conn, "SELECT * FROM catalog_defaults").is_empty());
    assert_eq!(
        table_info(&conn, "catalog_defaults")
            .iter()
            .map(|col| col[1].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["registry_url", "seq", "canonical", "signature", "etag"],
        "{name}: catalog defaults columns"
    );
    // Finding other holders of a session id adds one index and changes no
    // table or row of the captured store.
    let count = after_schema.len();
    after_schema.retain(|item| item[1] != "session_binding_session_id");
    assert_eq!(
        count - after_schema.len(),
        1,
        "{name}: session id index schema"
    );
    add_v38_session_and_seed_schema(&mut expected_schema);
    add_catalog_install_proof_indexes(&mut expected_schema);
    let identity_index = expected_schema
        .iter_mut()
        .find(|item| item[1] == "registry_journal_identity")
        .unwrap();
    identity_index[3] = json!(concat!(
        "CREATE INDEX registry_journal_identity ON registry_journal(seq)\n",
        "    WHERE op IN ('agent.create','agent.rename','agent.update_tag','agent.set_labels',\n",
        "                 'agent.set_avatar','agent.set_github_identity','agent.set_supervisor',\n",
        "                 'agent.dispose','agent.merge','agent.import','agent.set_namespace')"
    ));
    expected_schema.push(vec![
        json!("index"),
        json!("agent_live_head_reports"),
        json!("agent"),
        json!("CREATE INDEX agent_live_head_reports ON agent(supervisor_agent_id, agent_id)\n    WHERE terminal_reason IS NULL AND role IN ('head','workspace_head')"),
    ]);
    let plan = expected_schema
        .iter_mut()
        .find(|item| item[1] == "catalog_plan")
        .unwrap();
    plan[3] = json!(plan[3]
        .as_str()
        .unwrap()
        .replace("'install','upgrade'", "'install','upgrade','remove'"));
    let mut install_objects = Vec::new();
    let mut install_set_objects = Vec::new();
    after_schema.retain(|item| {
        let object = item[1].as_str().unwrap();
        let install_set = object.starts_with("catalog_use")
            || object.starts_with("catalog_kind_default")
            || object == "sqlite_autoindex_catalog_use_1"
            || object == "sqlite_autoindex_catalog_kind_default_1";
        if install_set {
            install_set_objects.push(object.to_owned());
            return false;
        }
        let install = item[1].as_str().unwrap().starts_with("catalog_install_")
            && item[1] != "catalog_install_card_id"
            || item[1]
                .as_str()
                .unwrap()
                .starts_with("sqlite_autoindex_catalog_install_");
        if install {
            install_objects.push(item[1].as_str().unwrap().to_owned());
        }
        !install
    });
    install_set_objects.sort_unstable();
    assert_eq!(
        install_set_objects,
        [
            "catalog_kind_default",
            "catalog_kind_default_statement",
            "catalog_kind_default_statement_one",
            "catalog_use",
            "catalog_use_by_user",
            "catalog_use_remove_project",
            "catalog_use_terminal_agent",
            "sqlite_autoindex_catalog_kind_default_1",
            "sqlite_autoindex_catalog_use_1",
        ]
    );
    install_objects.sort_unstable();
    assert_eq!(
        install_objects,
        [
            "catalog_install_ack",
            "catalog_install_approval",
            "catalog_install_generation_delete",
            "catalog_install_generation_insert",
            "catalog_install_generation_update",
            "catalog_install_lock",
            "catalog_install_marker",
            "catalog_install_one_active",
            "catalog_install_one_ready",
            "catalog_install_pending_proof",
            "catalog_install_pin",
            "catalog_install_source_failure",
            "sqlite_autoindex_catalog_install_ack_1",
            "sqlite_autoindex_catalog_install_approval_1",
            "sqlite_autoindex_catalog_install_lock_1",
            "sqlite_autoindex_catalog_install_pin_1"
        ]
    );
    assert_eq!(
        rows(&conn, "SELECT * FROM catalog_install_marker"),
        vec![vec![json!(1), json!(0), Value::Null]]
    );
    for table in [
        "catalog_install_ack",
        "catalog_install_approval",
        "catalog_install_lock",
        "catalog_install_pending_proof",
        "catalog_install_pin",
        "catalog_install_source_failure",
        "catalog_kind_default",
        "catalog_kind_default_statement",
        "catalog_use",
        "catalog_publisher_revocation",
    ] {
        assert!(rows(&conn, &format!("SELECT * FROM {table}")).is_empty());
    }
    expected_schema.extend([
        vec![
            json!("table"),
            json!("catalog_publisher_revocation"),
            json!("catalog_publisher_revocation"),
            json!(concat!(
                "CREATE TABLE catalog_publisher_revocation (\n",
                "    scope TEXT NOT NULL, fingerprint TEXT NOT NULL,\n",
                "    compromise_from TEXT NOT NULL, reason TEXT NOT NULL,\n",
                "    PRIMARY KEY (scope, fingerprint)\n",
                ")"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_catalog_publisher_revocation_1"),
            json!("catalog_publisher_revocation"),
            Value::Null,
        ],
        vec![
            json!("table"),
            json!("folder_presence"),
            json!("folder_presence"),
            json!(concat!(
                "CREATE TABLE folder_presence (\n",
                "    machine TEXT NOT NULL,\n",
                "    subject_kind TEXT NOT NULL CHECK(subject_kind IN ('project', 'workspace')),\n",
                "    subject_id TEXT NOT NULL,\n",
                "    root_key TEXT CHECK(subject_kind='project' OR root_key IS NULL),\n",
                "    PRIMARY KEY (machine, subject_kind, subject_id, root_key)\n",
                ")"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_folder_presence_1"),
            json!("folder_presence"),
            Value::Null,
        ],
        vec![
            json!("index"),
            json!("folder_presence_unkeyed"),
            json!("folder_presence"),
            json!(concat!(
                "CREATE UNIQUE INDEX folder_presence_unkeyed ON folder_presence(machine, subject_kind, subject_id)\n",
                "    WHERE root_key IS NULL"
            )),
        ],
        vec![
            json!("table"),
            json!("project_folder_job"),
            json!("project_folder_job"),
            json!(concat!(
                "CREATE TABLE project_folder_job (\n",
                "      job_id TEXT PRIMARY KEY NOT NULL,\n",
                "      request_key TEXT UNIQUE NOT NULL,\n",
                "      request_digest TEXT NOT NULL,\n",
                "      parent TEXT NOT NULL,\n",
                "      parent_file_id TEXT NOT NULL,\n",
                "      name TEXT NOT NULL,\n",
                "      checkout_file_id TEXT,\n",
                "      awaiting_hub INTEGER NOT NULL DEFAULT 0,\n",
                "      status TEXT NOT NULL\n",
                "    , target_workspace_id TEXT, target_project_id TEXT)"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_project_folder_job_1"),
            json!("project_folder_job"),
            Value::Null,
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_project_folder_job_2"),
            json!("project_folder_job"),
            Value::Null,
        ],
    ]);
    add_v56_registry_root_state(&mut expected_schema);
    add_v58_review_tables(&mut expected_schema);
    add_v59_default_install_tables(&mut expected_schema);
    expected_schema.push(vec![
        json!("table"),
        json!("catalog_update_poll"),
        json!("catalog_update_poll"),
        json!(
            "CREATE TABLE catalog_update_poll (\n    id INTEGER PRIMARY KEY CHECK(id=1), snapshot TEXT NOT NULL\n)"
        ),
    ]);
    expected_schema.extend([
        vec![
            json!("table"),
            json!("agent_waiting"),
            json!("agent_waiting"),
            json!(concat!(
                "CREATE TABLE agent_waiting (\n",
                "    agent_id TEXT NOT NULL,\n",
                "    module TEXT NOT NULL CHECK(module <> 'entorhinal'),\n",
                "    cut_id TEXT NOT NULL,\n",
                "    since_ms INTEGER NOT NULL,\n",
                "    streams_json TEXT NOT NULL, reason TEXT NOT NULL DEFAULT 'not_installed'\n",
                "    CHECK(reason IN ('not_installed', 'format_unreadable', 'import_failed')), refusal_code TEXT, refusal_message TEXT\n",
                "    CHECK((reason = 'import_failed' AND refusal_code IS NOT NULL)\n",
                "       OR (reason <> 'import_failed' AND refusal_code IS NULL AND refusal_message IS NULL)), refs_json TEXT NOT NULL DEFAULT '[]', importing INTEGER NOT NULL DEFAULT 0\n",
                "    CHECK(importing IN (0,1)),\n",
                "    PRIMARY KEY (agent_id, module)\n)",
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_agent_waiting_1"),
            json!("agent_waiting"),
            Value::Null,
        ],
        vec![
            json!("table"),
            json!("agent_waiting_marker"),
            json!("agent_waiting_marker"),
            json!("CREATE TABLE agent_waiting_marker (\n    id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL\n)"),
        ],
        vec![
            json!("table"),
            json!("agent_waiting_discard"),
            json!("agent_waiting_discard"),
            json!(concat!(
                "CREATE TABLE agent_waiting_discard (\n",
                "    agent_id TEXT NOT NULL,\n",
                "    module TEXT NOT NULL,\n",
                "    session_ref TEXT NOT NULL,\n",
                "    queued_ms INTEGER NOT NULL,\n",
                "    PRIMARY KEY (agent_id, module, session_ref)\n)",
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_agent_waiting_discard_1"),
            json!("agent_waiting_discard"),
            Value::Null,
        ],
    ]);
    for (name, action) in [("added", "INSERT"), ("removed", "DELETE")] {
        let name = format!("agent_waiting_{name}");
        expected_schema.push(vec![
            json!("trigger"),
            json!(name),
            json!("agent_waiting"),
            json!(format!("CREATE TRIGGER {name} AFTER {action} ON agent_waiting BEGIN\n    UPDATE agent_waiting_marker SET revision=revision+1 WHERE id=1;\nEND")),
        ]);
    }
    expected_schema.push(vec![
        json!("trigger"),
        json!("agent_waiting_reason_changed"),
        json!("agent_waiting"),
        json!(concat!(
            "CREATE TRIGGER agent_waiting_reason_changed\n",
            "AFTER UPDATE OF reason, refusal_code, refusal_message ON agent_waiting\n",
            "WHEN OLD.reason IS NOT NEW.reason OR OLD.refusal_code IS NOT NEW.refusal_code\n",
            "    OR OLD.refusal_message IS NOT NEW.refusal_message\n",
            "BEGIN\n",
            "    UPDATE agent_waiting_marker SET revision=revision+1 WHERE id=1;\n",
            "END",
        )),
    ]);
    expected_schema.extend([
        vec![
            json!("table"),
            json!("project_removal_receipt"),
            json!("project_removal_receipt"),
            json!("CREATE TABLE project_removal_receipt (\n        removal_id TEXT PRIMARY KEY NOT NULL,\n        project_id TEXT NOT NULL,\n        removed_at_ms INTEGER NOT NULL,\n        owners TEXT NOT NULL\n    )"),
        ],
        vec![
            json!("index"),
            json!("project_removal_receipt_project"),
            json!("project_removal_receipt"),
            json!("CREATE INDEX project_removal_receipt_project ON project_removal_receipt(project_id)"),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_project_removal_receipt_1"),
            json!("project_removal_receipt"),
            Value::Null,
        ],
    ]);
    add_v67_auto_update_tables(&mut expected_schema);
    expected_schema.extend([
        vec![
            json!("table"),
            json!("register_many_receipt"),
            json!("register_many_receipt"),
            json!("CREATE TABLE register_many_receipt (\n        request_key TEXT PRIMARY KEY,\n        request_digest TEXT NOT NULL,\n        response_json TEXT NOT NULL,\n        created_at INTEGER NOT NULL\n    )"),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_register_many_receipt_1"),
            json!("register_many_receipt"),
            Value::Null,
        ],
        vec![
            json!("table"),
            json!("catalog_review_grant_id"),
            json!("catalog_review_grant_id"),
            json!("CREATE TABLE catalog_review_grant_id (\n    grant_id TEXT PRIMARY KEY,\n    review_id TEXT NOT NULL,\n    consumed_at_ms INTEGER NULL,\n    recorded_at_ms INTEGER NOT NULL\n)"),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_catalog_review_grant_id_1"),
            json!("catalog_review_grant_id"),
            Value::Null,
        ],
        vec![
            json!("index"),
            json!("catalog_review_grant_id_review"),
            json!("catalog_review_grant_id"),
            json!("CREATE INDEX catalog_review_grant_id_review ON catalog_review_grant_id(review_id)"),
        ],
        vec![
            json!("table"),
            json!("member_name_sync"),
            json!("member_name_sync"),
            json!("CREATE TABLE member_name_sync (\n    id INTEGER PRIMARY KEY CHECK(id=1),\n    last_seen_callosum_name TEXT NOT NULL\n)"),
        ],
        vec![
            json!("table"),
            json!("agent_data_ref"),
            json!("agent_data_ref"),
            json!("CREATE TABLE agent_data_ref (\n    agent_id TEXT NOT NULL,\n    ref_kind TEXT NOT NULL,\n    ref      TEXT NOT NULL,\n    PRIMARY KEY (agent_id, ref_kind, ref)\n)"),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_agent_data_ref_1"),
            json!("agent_data_ref"),
            Value::Null,
        ],
        vec![
            json!("table"),
            json!("removed_project"),
            json!("removed_project"),
            json!("CREATE TABLE removed_project (\n    project_id TEXT PRIMARY KEY NOT NULL,\n    name TEXT NOT NULL,\n    removed_at_ms INTEGER NOT NULL\n)"),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_removed_project_1"),
            json!("removed_project"),
            Value::Null,
        ],
    ]);
    // Migration 75 caches the unsigned public browse index locally.
    expected_schema.extend([
        vec![
            json!("table"),
            json!("catalog_browse_state"),
            json!("catalog_browse_state"),
            json!("CREATE TABLE catalog_browse_state (\n    id INTEGER PRIMARY KEY CHECK (id = 1),\n    registry_url TEXT NOT NULL,\n    read_at_ms INTEGER NOT NULL,\n    content_digest TEXT NOT NULL\n)"),
        ],
        vec![
            json!("table"),
            json!("catalog_browse_page"),
            json!("catalog_browse_page"),
            json!("CREATE TABLE catalog_browse_page (\n    page_index INTEGER PRIMARY KEY CHECK (page_index >= 0),\n    cursor TEXT NOT NULL,\n    etag TEXT,\n    raw_json TEXT NOT NULL\n)"),
        ],
        vec![
            json!("table"),
            json!("catalog_browse_package"),
            json!("catalog_browse_package"),
            json!(concat!(
                "CREATE TABLE catalog_browse_package (\n",
                "    name TEXT PRIMARY KEY NOT NULL,\n",
                "    kind TEXT NOT NULL,\n",
                "    version TEXT NOT NULL,\n",
                "    title TEXT,\n",
                "    summary TEXT NOT NULL,\n",
                "    publisher TEXT NOT NULL,\n",
                "    first_party INTEGER NOT NULL CHECK (first_party IN (0, 1)),\n",
                "    published_at TEXT,\n",
                "    memory_role TEXT,\n",
                "    platforms_json TEXT\n",
                ")"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_catalog_browse_package_1"),
            json!("catalog_browse_package"),
            Value::Null,
        ],
    ]);
    expected_schema.extend([
        vec![
            json!("table"),
            json!("first_list_place"),
            json!("first_list_place"),
            json!(concat!(
                "CREATE TABLE first_list_place (\n",
                "    agent_id TEXT PRIMARY KEY NOT NULL,\n",
                "    holder TEXT,\n",
                "    gen INTEGER NOT NULL,\n",
                "    archive_body TEXT\n",
                ")"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_first_list_place_1"),
            json!("first_list_place"),
            Value::Null,
        ],
    ]);
    expected_schema.push(vec![
        json!("table"),
        json!("hub_own_start"),
        json!("hub_own_start"),
        json!(concat!(
            "CREATE TABLE hub_own_start (\n",
            "    id INTEGER PRIMARY KEY CHECK(id=1),\n",
            "    request_key TEXT NOT NULL,\n",
            "    step INTEGER NOT NULL CHECK(step BETWEEN 0 AND 3),\n",
            "    old_hub_id TEXT,\n",
            "    old_fleet_id TEXT,\n",
            "    renewing_hub_id TEXT,\n",
            "    new_hub_id TEXT\n",
            ")"
        )),
    ]);
    expected_schema.push(vec![
        json!("table"),
        json!("computer_removal"),
        json!("computer_removal"),
        json!(concat!(
            "CREATE TABLE computer_removal (\n",
            "    id INTEGER PRIMARY KEY CHECK (id = 1),\n",
            "    at_ms INTEGER NOT NULL,\n",
            "    in_force INTEGER NOT NULL CHECK (in_force IN (0, 1)),\n",
            "    confirmed_at_ms INTEGER,\n",
            "    confirmed_request_key TEXT,\n",
            "    local_box TEXT\n",
            ")"
        )),
    ]);
    expected_schema.push(vec![
        json!("table"),
        json!("computer_replacement"),
        json!("computer_replacement"),
        json!(concat!(
            "CREATE TABLE computer_replacement (\n",
            "    id INTEGER PRIMARY KEY CHECK (id = 1),\n",
            "    replacement_id TEXT NOT NULL,\n",
            "    replaced_by TEXT,\n",
            "    at_ms INTEGER NOT NULL,\n",
            "    state TEXT NOT NULL CHECK (state IN ('replaced', 'kept')),\n",
            "    kept_handled INTEGER NOT NULL DEFAULT 0 CHECK (kept_handled IN (0, 1))\n",
            ", same_key INTEGER CHECK (same_key IN (0, 1))",
            ", rejoin_pending INTEGER NOT NULL DEFAULT 0 CHECK (rejoin_pending IN (0, 1))",
            ", kept_journal_seq INTEGER, rejoin_roots TEXT",
            ", rejoin_target_position INTEGER",
            ")"
        )),
    ]);
    expected_schema.extend([
        vec![
            json!("table"),
            json!("cortexkit_schema_needed"),
            json!("cortexkit_schema_needed"),
            json!(
                "CREATE TABLE cortexkit_schema_needed (namespace TEXT PRIMARY KEY, version INTEGER NOT NULL)"
            ),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_cortexkit_schema_needed_1"),
            json!("cortexkit_schema_needed"),
            Value::Null,
        ],
    ]);
    expected_schema.extend([
        vec![json!("table"), json!("project_root_replaced"), json!("project_root_replaced"), json!(concat!(
            "CREATE TABLE project_root_replaced (\n",
            "        canonical_root TEXT NOT NULL REFERENCES project_root(canonical_root) ON DELETE CASCADE,\n",
            "        ordinal INTEGER NOT NULL,\n",
            "        replaced_root TEXT NOT NULL,\n",
            "        PRIMARY KEY (canonical_root, ordinal),\n",
            "        UNIQUE (canonical_root, replaced_root)\n",
            "    )"
        ))],
        vec![json!("index"), json!("sqlite_autoindex_project_root_replaced_1"), json!("project_root_replaced"), Value::Null],
        vec![json!("index"), json!("sqlite_autoindex_project_root_replaced_2"), json!("project_root_replaced"), Value::Null],
        vec![json!("table"), json!("relocate_root_receipt"), json!("relocate_root_receipt"), json!(concat!(
            "CREATE TABLE relocate_root_receipt (\n",
            "        request_key TEXT PRIMARY KEY,\n",
            "        request_digest TEXT NOT NULL,\n",
            "        response_json TEXT NOT NULL,\n",
            "        created_at INTEGER NOT NULL\n",
            "    )"
        ))],
        vec![json!("index"), json!("sqlite_autoindex_relocate_root_receipt_1"), json!("relocate_root_receipt"), Value::Null],
    ]);
    expected_schema.extend([
        vec![
            json!("table"),
            json!("unmanaged_project"),
            json!("unmanaged_project"),
            json!(concat!(
                "CREATE TABLE unmanaged_project (\n",
                "        project_id TEXT PRIMARY KEY,\n",
                "        root TEXT NOT NULL UNIQUE,\n",
                "        created_at_ms INTEGER NOT NULL,\n",
                "        opened_at_ms INTEGER\n",
                "    )"
            )),
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_unmanaged_project_1"),
            json!("unmanaged_project"),
            Value::Null,
        ],
        vec![
            json!("index"),
            json!("sqlite_autoindex_unmanaged_project_2"),
            json!("unmanaged_project"),
            Value::Null,
        ],
    ]);
    // Migration 69 indexes the journal columns hub entries are looked up by.
    expected_schema.extend(
        [
            (
                "registry_journal_entry_id",
                "CREATE INDEX registry_journal_entry_id ON registry_journal(entry_id)\n    WHERE entry_id IS NOT NULL",
            ),
            (
                "registry_journal_log_position",
                "CREATE INDEX registry_journal_log_position ON registry_journal(log_position)\n    WHERE log_position IS NOT NULL",
            ),
            (
                "registry_journal_adopt",
                "CREATE INDEX registry_journal_adopt ON registry_journal(op) WHERE op='store.adopt'",
            ),
        ]
        .map(|(name, sql)| {
            vec![
                json!("index"),
                json!(name),
                json!("registry_journal"),
                json!(sql),
            ]
        }),
    );
    expected_schema.retain(|item| {
        !item[2]
            .as_str()
            .is_some_and(|table| RETIRED_SHARED_TABLES.contains(&table))
    });
    add_theme_schema(&mut expected_schema);
    expected_schema.sort_unstable_by(|a, b| {
        (a[0].as_str(), a[1].as_str()).cmp(&(b[0].as_str(), b[1].as_str()))
    });
    assert_eq!(
        rows(
            &conn,
            "SELECT namespace, version FROM cortexkit_schema_needed"
        ),
        vec![vec![
            json!("projects"),
            json!(entorhinal_core::MIGRATION_CHAIN.needed())
        ]],
        "{name}: marked chain needed version"
    );
    assert_eq!(
        rows(&conn, "SELECT * FROM session_registration_clock"),
        vec![vec![json!(1), json!(0)]],
        "{name}: initial session registration revision"
    );
    for table in [
        "pack_seed_attempt",
        "pack_seed_progress",
        "folder_presence",
        "project_folder_job",
        "catalog_default_install_fleet",
        "catalog_default_install_record",
        "catalog_default_install_genesis",
        "catalog_default_install_failure",
        "catalog_update_poll",
        "catalog_browse_state",
        "theme_install",
        "theme_status",
        "catalog_browse_page",
        "catalog_browse_package",
        "agent_waiting",
        "agent_waiting_discard",
        "project_removal_receipt",
        "register_many_receipt",
        "unmanaged_project",
        "catalog_review_grant_id",
        "member_name_sync",
        "agent_data_ref",
        "catalog_auto_updates",
        "catalog_auto_update_audit",
        "catalog_auto_update_provenance",
        "catalog_auto_update_tried",
        "catalog_auto_update_offer",
        "removed_project",
    ] {
        assert!(rows(&conn, &format!("SELECT * FROM {table}")).is_empty());
    }
    assert_eq!(
        rows(&conn, "SELECT * FROM agent_waiting_marker"),
        vec![vec![json!(1), json!(0)]],
        "{name}: initial waiting revision"
    );
    // SQLite rewrites these CREATE TABLE texts. Compare their retained
    // columns below, but compare every other schema object byte-for-byte.
    for items in [&mut expected_schema, &mut after_schema] {
        for item in items {
            if item[0] == "table"
                && matches!(
                    item[1].as_str(),
                    Some(
                        "identity_log_state"
                            | "pending_entry"
                            | "agent_move"
                            | "catalog_generation"
                    )
                )
            {
                item[3] = Value::Null;
            }
            if item[1] == "catalog_one_active" {
                item[3] = Value::Null;
            }
        }
    }
    assert_eq!(after_schema, expected_schema, "{name}: migrated schema");
    for (table, (columns, mut data)) in before {
        let mut actual_columns = table_info(&conn, &table);
        if RETIRED_SHARED_TABLES.contains(&table.as_str()) {
            assert!(actual_columns.is_empty(), "{name}: retired {table} table");
            continue;
        }
        if table == "identity_log_state" {
            let names = actual_columns.split_off(columns.len());
            assert_eq!(
                names
                    .iter()
                    .map(|col| col[1].as_str().unwrap())
                    .collect::<Vec<_>>(),
                [
                    "installed_hub_id",
                    "hub_move_hold_until_ms",
                    "hub_move_hold_key",
                    "hub_move_persistent",
                    "recovery_revision"
                ]
            );
            assert_eq!(
                rows(
                    &conn,
                    "SELECT installed_hub_id, hub_move_hold_until_ms, hub_move_hold_key, hub_move_persistent,
                            recovery_revision FROM identity_log_state"
                ),
                vec![vec![Value::Null, Value::Null, Value::Null, json!(0), json!(0)]]
            );
            // V74 marks already-settled hub-enabled stores (with hub_log_base set
            // and no pending join) as hub_ready = 1 so catalog.install_generation
            // continues serving offline after upgrade.
            let state_col = columns.iter().position(|col| col[1] == "state").unwrap();
            let base_col = columns
                .iter()
                .position(|col| col[1] == "hub_log_base")
                .unwrap();
            let ready_col = columns
                .iter()
                .position(|col| col[1] == "hub_ready")
                .unwrap();
            let pending_join = !rows(&conn, "SELECT 1 FROM pending_join").is_empty();
            for row in &mut data {
                if row[state_col] == "enabled" && !row[base_col].is_null() && !pending_join {
                    row[ready_col] = json!(1);
                }
            }
        }
        if table == "project" {
            assert_eq!(
                actual_columns.split_off(columns.len()),
                vec![vec![
                    json!(columns.len()),
                    json!("rootless"),
                    json!("INTEGER"),
                    json!(1),
                    json!("0"),
                    json!(0)
                ]],
                "{name}: rootless project marker column"
            );
            assert!(
                rows(
                    &conn,
                    "SELECT project_id FROM project WHERE rootless IS NOT 0"
                )
                .is_empty(),
                "{name}: migration must not classify historical projects as rootless"
            );
        }
        if table == "root_binding" {
            let expected = ROOT_BINDING_EVIDENCE_COLUMNS
                .into_iter()
                .enumerate()
                .map(|(index, column)| {
                    vec![
                        json!(columns.len() + index),
                        json!(column),
                        json!("TEXT"),
                        json!(0),
                        Value::Null,
                        json!(0),
                    ]
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual_columns.split_off(columns.len()),
                expected,
                "{name}: root binding evidence columns"
            );
            assert!(
                rows(
                    &conn,
                    "SELECT 1 FROM root_binding WHERE file_id IS NOT NULL OR volume_uuid IS NOT NULL"
                )
                .is_empty(),
                "{name}: migration must not assign filesystem identities to historical bindings"
            );
        }
        if table == "catalog_registry_key" {
            assert_eq!(
                actual_columns.split_off(columns.len()),
                vec![vec![
                    json!(columns.len()),
                    json!("root_state"),
                    json!("INTEGER"),
                    json!(1),
                    json!("0"),
                    json!(0)
                ]],
                "{name}: registry signer state column"
            );
            assert!(
                rows(
                    &conn,
                    "SELECT 1 FROM catalog_registry_key WHERE root_state IS NOT 0"
                )
                .is_empty(),
                "{name}: old registry signers must not become roots"
            );
            for (index, column) in columns.iter().enumerate() {
                if matches!(column[1].as_str(), Some("statement" | "valid_from")) {
                    for row in &mut data {
                        row[index] = Value::Null;
                    }
                }
            }
            data.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
        }
        if table == "catalog_generation" {
            let added = actual_columns.split_off(columns.len());
            assert_eq!(
                added
                    .iter()
                    .map(|column| column[1].as_str().unwrap())
                    .collect::<Vec<_>>(),
                [
                    "installed_by",
                    "card_id",
                    "target",
                    "install_pins",
                    "incarnation_digest",
                    "provisional_key_revocation"
                ],
                "{name}: added catalog generation columns"
            );
            assert_eq!(
                &added.last().unwrap()[2..],
                &[json!("INTEGER"), json!(1), json!("0"), json!(0)],
                "{name}: provisional revocation defaults to false"
            );
            for name in ["agent_id", "plan_id"] {
                let column = actual_columns
                    .iter_mut()
                    .find(|column| column[1] == name)
                    .unwrap();
                assert_eq!(
                    column[3], 0,
                    "{name} is null only for a computer generation"
                );
                column[3] = json!(1);
            }
            assert!(rows(
                &conn,
                "SELECT generation_id FROM catalog_generation WHERE target='agent'"
            )
            .is_empty());
        }
        // Archive and restore checkpoints share agent_move; its rebuild
        // appends their columns, which every captured move leaves NULL.
        if table == "agent_move" {
            let added = actual_columns.split_off(columns.len());
            assert_eq!(
                added
                    .iter()
                    .map(|col| col[1].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["kind", "archive_id", "protection_ticket"],
                "{name}: agent_move added columns"
            );
            assert!(rows(
                &conn,
                "SELECT cut_id FROM agent_move WHERE kind IS NOT NULL OR archive_id IS NOT NULL OR protection_ticket IS NOT NULL"
            )
            .is_empty());
        }
        if table == "session_binding" {
            // The schema comparison pins the appended columns. Check their backfill
            // against each captured binding while preserving every old column.
            let registered_by = columns
                .iter()
                .position(|col| col[1] == "registered_by")
                .unwrap();
            let held_on = columns.iter().position(|col| col[1] == "held_on").unwrap();
            let mut expected = data.clone();
            for binding in &mut expected {
                let registered_here =
                    binding[registered_by] != "move" && binding[held_on].is_null();
                binding.extend([json!(i64::from(registered_here)), json!(0)]);
            }
            expected.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
            assert_eq!(
                projection(&conn, &table, &actual_columns),
                expected,
                "{name}: session registration backfill"
            );
            actual_columns.truncate(columns.len());
        }
        assert_eq!(actual_columns, columns, "{name}: {table} columns");
        if matches!(table.as_str(), "cortexkit_fence" | "catalog_generation") {
            continue;
        }
        let mut actual = projection(&conn, &table, &columns);
        if table == "cortexkit_schema_version" {
            let mut versions = Vec::new();
            actual.retain(|row| {
                if let Some(version) = row[1].as_i64().filter(|v| row[0] == "projects" && *v >= 28)
                {
                    versions.push(version);
                    false
                } else {
                    true
                }
            });
            versions.sort_unstable();
            assert_eq!(
                versions,
                (28..=90)
                    .chain([i64::from(entorhinal_core::SCHEMA_VERSION)])
                    .collect::<Vec<_>>(),
                "{name}: new migration rows"
            );
        }
        assert_eq!(actual, data, "{name}: {table} rows");
    }
    store
}

fn check_history(file: &StoreFile, name: &str, state: &str, base: Option<i64>) {
    let store = migrate_history(file, name);
    check_store(file, &store, state, base);
    let conn = file.read();
    check_rebuild(&conn, file.path());
    let enable = rows(&conn, "SELECT actor,payload_json,stream,entry FROM registry_journal WHERE op='identity_log.enable'");
    let expected = match name {
        "legacy-zero" => Some(("operator", "{}")),
        "legacy-supersede" => Some(("operator", "{\"supersedes_through\":1}")),
        "legacy-catch-up" | "native-installed" => Some(("log", "{}")),
        _ => None,
    };
    assert_eq!(
        enable,
        expected
            .into_iter()
            .map(|(a, p)| vec![json!(a), json!(p), json!("local"), Value::Null])
            .collect::<Vec<_>>()
    );
    if name.starts_with("legacy-") {
        let migration = rows(&conn, "SELECT log_position,stream,origin,json_extract(CAST(entry AS TEXT),'$.excluded') FROM registry_journal WHERE op='log.migrated'");
        let excluded = if name == "legacy-zero" {
            "[]".into()
        } else {
            format!("[\"{}\"]", "b".repeat(32))
        };
        assert_eq!(
            migration,
            vec![vec![
                json!(base),
                json!("shared"),
                json!("log"),
                json!(excluded)
            ]]
        );
    }
    if matches!(name, "legacy-zero" | "legacy-supersede") {
        assert_eq!(rows(&conn, "SELECT stream,origin,json_extract(CAST(entry AS TEXT),'$.op') FROM registry_journal WHERE op='root_key.backfill'"), vec![vec![json!("shared"), json!("here"), json!("project.shared")]]);
    }
    if name == "legacy-zero" {
        assert_eq!(rows(&conn, "SELECT stream,entry IS NULL FROM registry_journal WHERE op='hub.snapshot' ORDER BY seq"), vec![vec![json!("local"), json!(1)], vec![json!("shared"), json!(0)]]);
    }
    if name == "legacy-catch-up" {
        assert_eq!(rows(&conn, "SELECT json_extract(payload_json,'$.snapshot_part.part'),json_extract(payload_json,'$.snapshot_part.parts'),json_extract(payload_json,'$.snapshot_part.supersedes_through'),stream,origin FROM registry_journal WHERE op='shared.snapshot' ORDER BY seq"),
            [(1,1,None),(1,1,Some(1)),(1,2,None),(2,2,None)].into_iter().map(|(part,count,supersedes)| vec![json!(part),json!(count),json!(supersedes),json!("shared"),json!("log")]).collect::<Vec<_>>());
        assert_eq!(rows(&conn, "SELECT op FROM registry_journal WHERE stream='shared' AND origin='log' AND op IN ('member.set_box','member.set_name','project.shared') ORDER BY seq"),
            ["member.set_box", "member.set_name", "project.shared"].into_iter().map(|op| vec![json!(op)]).collect::<Vec<_>>());
        assert_eq!(
            rows(
                &conn,
                "SELECT COUNT(*) FROM registry_journal WHERE op='agent.import' AND actor='log'"
            ),
            vec![vec![json!(2)]]
        );
    }
    if name == "native-installed" {
        check_pending(file, &store);
        assert_eq!(rows(&conn, "SELECT request_key,expected,outcome FROM hub_attempt WHERE request_key='outstanding-hub-attempt'"), vec![vec![json!("outstanding-hub-attempt"), json!(83), Value::Null]]);
        assert_eq!(rows(&conn, "SELECT op_id,sent_at_ms FROM hub_attempt_send WHERE request_key='outstanding-hub-attempt' ORDER BY sent_at_ms"), vec![vec![json!("31".repeat(16)),json!(600)],vec![json!("32".repeat(16)),json!(650)]]);
        assert_eq!(
            rows(
                &conn,
                "SELECT epoch,source_kind,source_id FROM hub_held_epoch ORDER BY epoch"
            ),
            [1, 2]
                .into_iter()
                .map(|epoch| vec![json!(epoch), json!("join"), json!("baseline-join")])
                .collect::<Vec<_>>()
        );
    }
    if name == "native-enabling" {
        let plan = store.hub_enable_plan().unwrap().unwrap();
        assert_eq!(plan.enable_id, "a1".repeat(16));
        assert_eq!(
            plan.snapshot_digest,
            entorhinal_catalog::sha256_hex(plan.preimage.as_bytes())
        );
        assert_eq!(
            serde_json::from_str::<Value>(&plan.preimage).unwrap()["engram_through"],
            0
        );
    }
}

fn check_rebuild(expected: &Connection, source: &str) {
    let empty = StoreFile::new("sharing-history-rebuild");
    drop(empty.open());
    let conn = Connection::open(empty.path()).unwrap();
    let columns = table_info(expected, "registry_journal")
        .iter()
        .map(|column| column[1].as_str().unwrap().to_owned())
        .collect::<Vec<_>>()
        .join(",");
    conn.execute("ATTACH DATABASE ?1 AS history", [source])
        .unwrap();
    conn.execute(
        &format!("INSERT INTO registry_journal ({columns}) SELECT {columns} FROM history.registry_journal ORDER BY seq"),
        [],
    ).unwrap();
    drop(conn);
    empty.open().rebuild().unwrap();
    let rebuilt = empty.read();
    for table in DERIVED {
        let columns = table_info(expected, table);
        assert_eq!(
            projection(&rebuilt, table, &columns),
            projection(expected, table, &columns),
            "rebuild of {table}"
        );
    }
}

#[tokio::test]
async fn sharing_baseline_history_replies_and_prefixes() {
    let dir = artifacts();
    for (name, state, base) in STORES {
        let source = dir.join(format!("{name}.db"));
        let frozen = fs::read(&source).unwrap();
        let file = StoreFile::copy(&source);
        check_history(&file, name, state, *base);
        for (kind, actual) in history_outputs(&dir, name, *base).await {
            let path = dir.join(format!("{name}.{kind}"));
            let mut expected = fs::read_to_string(&path).unwrap();
            if kind == "prefixes.json" {
                // Compare every surviving projection without changing the historical sample bytes.
                let mut prefixes: Vec<Value> = serde_json::from_str(&expected).unwrap();
                for prefix in &mut prefixes {
                    let tables = prefix["tables"].as_object_mut().unwrap();
                    for table in RETIRED_SHARED_TABLES {
                        tables.remove(*table);
                    }
                }
                expected = format!("{}\n", serde_json::to_string_pretty(&prefixes).unwrap());
            } else if kind == "unselected.jsonl" || (kind == "default.jsonl" && base.is_none()) {
                reply_exceptions::apply(&path, name, *state == "disabled", &mut expected);
            } else if kind == "default.jsonl" {
                add_held_elsewhere(&path, &mut expected, None);
            }
            assert_eq!(expected, actual, "{}", path.display());
        }
        assert_eq!(fs::read(source).unwrap(), frozen);
    }
}

#[test]
fn sharing_baseline_migration_preserves_observer_and_adoption_clears_pending() {
    let source = artifacts().join("switch-observer.db");
    let frozen = fs::read(&source).unwrap();
    let file = StoreFile::copy(&source);
    let store = migrate_history(&file, "switch-observer");
    check_store(&file, &store, "enabled", Some(17));
    check_pending(&file, &store);
    check_rebuild(&file.read(), file.path());
    assert_eq!(fs::read(source).unwrap(), frozen);

    let source = artifacts().join("native-installed.db");
    let file = StoreFile::copy(&source);
    let store = file.open();
    check_pending(&file, &store);
    store.check_store_origin(Some(BOX_A), NOW).unwrap();
    let other = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    store.check_store_origin(Some(other), NOW).unwrap();
    assert!(store.is_foreign());
    store.adopt_store(other, false, NOW).unwrap();
    assert!(!store.is_foreign());
    assert_eq!(store.identity_log_status().unwrap().pending_write_count, 0);
}

#[test]
fn sharing_baseline_verify_rejects_corrupt_migration_marker_rows() {
    let source = artifacts().join("legacy-zero.db");
    for (field, error) in [
        ("entry=NULL", "is shared but carries no entry bytes"),
        ("entry=X'7b'", "EOF while parsing an object"),
        ("payload_json='{'", "EOF while parsing an object"),
        ("created_at='unreadable'", "unreadable journal time"),
    ] {
        let file = StoreFile::copy(&source);
        let store = file.open();
        assert!(store.verify().unwrap().ok);
        let conn = Connection::open(file.path()).unwrap();
        assert_eq!(conn.execute(
            &format!("UPDATE registry_journal SET {field} WHERE op='log.migrated' AND stream='shared'"),
            [],
        ).unwrap(), 1);
        drop(conn);
        let failed = store.verify().unwrap_err();
        assert!(failed.to_string().contains(error), "{field}: {failed}");
    }
}
