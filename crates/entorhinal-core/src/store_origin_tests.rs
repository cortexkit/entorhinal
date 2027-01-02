use super::*;
use serde_json::{json, Value};
const OLD: &str = "11111111111111111111111111111111";
const NEW: &str = "22222222222222222222222222222222";

// Every identity_log_state column is either reset to its fresh-store value by
// adoption or kept as the singleton key. The schema guard below rejects any
// column missing from both lists.
const RESET_LOG_COLUMNS: &[&str] = &[
    "state",
    "last_applied_position",
    "last_seen_head",
    "enable_parts",
    "hub_log_base",
    "hub_ready",
    "enable_id",
    "enable_snapshot_digest",
    "installed_hub_id",
    "hub_move_hold_until_ms",
    "hub_move_hold_key",
    "hub_move_persistent",
    "recovery_revision",
];
const PRESERVED_LOG_COLUMNS: &[&str] = &["id"];

fn populated() -> (TestStore, String, String) {
    let f = TestStore::new("store-origin");
    let root = f.root.join("repo");
    fs::create_dir_all(&root).unwrap();
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .status()
        .unwrap()
        .success());
    let root = RegistryStore::canonical_mutation_root(root.to_str().unwrap()).unwrap();
    f.store
        .register(RegisterRequest {
            project_id: Some("pj-P".into()),
            name: "Project".into(),
            workspace_id: Some("W".into()),
            roots: vec![root.clone()],
            ..Default::default()
        })
        .unwrap();
    f.store.bind_root(&root, "test").unwrap();
    f.store.approve_root(&root, "test").unwrap();
    f.store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let body = f
        .store
        .agent_mutation(
            "agent.create",
            json!({"role":"head","name":"Ada","tag":"head","project_id":"pj-P","request_key":"head"}),
            1,
        )
        .unwrap();
    let id = serde_json::from_slice::<Value>(&body).unwrap()["result"]["agent"]["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    f.store.check_store_origin(Some(OLD), 1).unwrap();
    f.store.check_store_origin(Some(NEW), 2).unwrap();
    (f, root, id)
}
fn count(store: &RegistryStore, table: &str) -> i64 {
    store
        .read(|c| c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)))
        .unwrap()
}
fn snapshot(store: &RegistryStore, table: &str) -> Vec<Vec<rusqlite::types::Value>> {
    store
        .read(|c| {
            let mut q = c.prepare(&format!("SELECT * FROM {table} ORDER BY 1"))?;
            let n = q.column_count();
            let rows = q
                .query_map([], |r| (0..n).map(|i| r.get(i)).collect())?
                .collect();
            rows
        })
        .unwrap()
}
fn seed_local(store: &RegistryStore) {
    store.db.with_conn_fenced(|tx| tx.execute_batch(r#"
        INSERT INTO self_identity VALUES(1,'old-author',1);
        INSERT INTO member_name_sync VALUES(1,'MacBook');
        INSERT INTO retired_binding SELECT 'retired',canonical_root,project_id,incarnation,'replaced',1 FROM root_binding LIMIT 1;
        INSERT INTO workspace_root SELECT workspace_id,'/old/workspace',1 FROM workspace;
        INSERT INTO root_owned_remotes SELECT canonical_root,'["origin"]' FROM project_root;
        INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms) VALUES('cut','agent','source','peer','preparing','{}',1,0,1,1,1);
        INSERT INTO agent_waiting(agent_id,module,cut_id,since_ms,streams_json) VALUES('agent','automation','cut',1,'[]');
        UPDATE move_setting SET lid_close_moves=1;
        INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner,ended_at_ms) VALUES('session','ref','agent','harness','session','/repo','host',1,'broca',NULL);
        INSERT INTO session_network VALUES('session','ref','no',1);
        INSERT INTO agent_data_ref VALUES('agent','sealed-part','part');
        INSERT INTO register_many_receipt VALUES('batch','digest','{}',1);
        INSERT INTO pending_entry(entry_id,expected_head) VALUES('pending',1);
        INSERT INTO consent_grant VALUES('grant','agent','register_project','W',1,'card',NULL);
        INSERT INTO consent_request VALUES('agent','projects_register','key','digest','scope',1,1,'card','{}','awaiting',NULL);
        INSERT INTO consent_write_plan VALUES('agent','projects_register','key','{}');
        INSERT INTO consent_feed_cursor VALUES('scope',1,4);
        INSERT INTO agent_audit(time_ms,agent_id,action,target_json,authorization_json,outcome_json) VALUES(1,'agent','projects_register','{}','{}','{}');
        INSERT INTO catalog_registry VALUES('registry',1,1,'incarnation');
        INSERT INTO catalog_scope_map VALUES('@scope','registry');
        INSERT INTO catalog_registry_key(registry_url,chain_index,key_id,public_key) VALUES('registry',0,'key','pub');
        INSERT INTO catalog_feed VALUES('@scope','registry',1,NULL);
        INSERT INTO catalog_defaults VALUES('registry',1,'{}','sig',NULL);
        INSERT INTO catalog_status VALUES('pkg','1','registry',1,'then','then',0,'{}','sig');
        INSERT INTO catalog_update_poll VALUES(1,'{}');
        INSERT INTO catalog_browse_state VALUES(1,'registry',7,'digest');
        INSERT INTO catalog_browse_page VALUES(0,'','"e1"','{}');
        INSERT INTO catalog_browse_package(name,kind,version,title,summary,publisher,first_party) VALUES('@cortexkit/skill-a','skill','1.0.0',NULL,'summary','@cortexkit',1);
        INSERT INTO catalog_publisher_revocation VALUES('@scope','publisher','then','test');
        INSERT INTO catalog_starter_proof VALUES('pkg','1','proof');
        INSERT INTO catalog_publisher_grant VALUES('grant','pub','install','agent','{}',1,NULL,NULL);
        INSERT INTO catalog_audit VALUES(1,1,'grant','grant','{}');
        INSERT INTO catalog_plan VALUES('plan','agent','install','spec','pending',NULL,NULL,'digest',NULL,1,NULL);
        INSERT INTO catalog_prepared VALUES('plan','{}');
        INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,installed_by,card_id)
            VALUES('gen','agent','plan','active','{}','digest',1,1,'agent_request','install-card');
        INSERT INTO catalog_transition VALUES('entity','id','transition','digest','{}');
        INSERT INTO catalog_review_v2 VALUES('review','digest','change',NULL,NULL,NULL,'{}','{}',1,10,NULL);
        INSERT INTO catalog_review_v2_attempt VALUES('request','review','digest','binding','pending',NULL,NULL,1,1);
        INSERT INTO catalog_review_grant_id VALUES('0101','review',NULL,1);
        CREATE TABLE catalog_poll_clock(id INTEGER PRIMARY KEY,offset_ms INTEGER NOT NULL);
        INSERT INTO catalog_poll_clock VALUES(1,42);
    "#)).unwrap();
}

#[test]
fn adopt_store_clears_local_state_keeps_shared() {
    let (f, _, _) = populated();
    seed_local(&f.store);
    let shared = [
        "project",
        "workspace",
        "project_workspace",
        "project_alias",
        "project_root_key",
        "project_root",
        "derived_root_parent",
        "workspace_member",
        "agent",
        "agent_name_claim",
        "member_name",
        "catalog_install_pin",
        "project_pack",
        "catalog_install_lock",
        "catalog_use",
    ];
    let before: Vec<_> = shared.iter().map(|t| snapshot(&f.store, t)).collect();
    let journal = snapshot(&f.store, "registry_journal");
    let generation = f.store.generation().unwrap();
    let waiting_revision = f.store.agent_waiting_revision().unwrap();
    let restored_joins = f.store.store_folder().join(crate::restored_joins::FILE);
    std::fs::write(&restored_joins, b"prior restore history").unwrap();
    f.store.adopt_store(NEW, false, 3).unwrap();
    assert!(!restored_joins.exists());
    // This independent list makes omitting any cleared table observable.
    for table in [
        "self_identity",
        "member_name_sync",
        "agent_move",
        "agent_waiting",
        "register_many_receipt",
        "session_network",
        "session_binding",
        "agent_data_ref",
        "pending_entry",
        "consent_write_plan",
        "consent_request",
        "consent_feed_cursor",
        "consent_grant",
        "agent_audit",
        "catalog_generation",
        "catalog_prepared",
        "catalog_plan",
        "catalog_transition",
        "catalog_review_v2_attempt",
        "catalog_review_v2",
        "catalog_review_grant_id",
        "catalog_starter_proof",
        "catalog_status",
        "catalog_update_poll",
        "catalog_browse_state",
        "catalog_browse_page",
        "catalog_browse_package",
        "catalog_publisher_revocation",
        "catalog_feed",
        "catalog_defaults",
        "catalog_scope_map",
        "catalog_registry_key",
        "catalog_registry",
        "catalog_publisher_grant",
        "catalog_audit",
        "catalog_poll_clock",
        "root_binding",
        "retired_binding",
        "root_approval",
        "workspace_root",
        "root_owned_remotes",
    ] {
        assert_eq!(count(&f.store, table), 0, "adoption must clear {table}");
    }
    assert_eq!(f.store.agent_waiting_revision().unwrap(), waiting_revision + 1);
    assert!(!f.store.move_setting().unwrap().lid_close_moves);
    for (table, rows) in shared.iter().zip(before) {
        assert_eq!(snapshot(&f.store, table), rows, "kept {table}");
    }
    let after = snapshot(&f.store, "registry_journal");
    assert_eq!(&after[..journal.len()], &journal);
    assert_eq!(after.len(), journal.len() + 1);
    assert!(f
        .store
        .agent_changes(generation, None)
        .unwrap()
        .entries
        .is_empty());
    assert!(f
        .store
        .journal_tail(0, 1000)
        .unwrap()
        .entries
        .iter()
        .all(|e| e.op != "store.adopt"));
    assert_eq!(f.store.identity_log_status().unwrap().state, "disabled");
    assert!(!f.store.is_foreign());
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn adopt_store_rebuild_does_not_resurrect_authority() {
    let (f, root, _) = populated();
    f.store.adopt_store(NEW, false, 3).unwrap();
    f.store.rebuild().unwrap();
    assert_eq!(
        count(&f.store, "root_approval"),
        0,
        "replay must clear old approvals"
    );
    assert_eq!(
        count(&f.store, "root_binding"),
        0,
        "replay must clear old bindings"
    );
    f.store.bind_root(&root, "test").unwrap();
    f.store.approve_root(&root, "test").unwrap();
    let bound = snapshot(&f.store, "root_binding");
    let approvals = snapshot(&f.store, "root_approval");
    assert!(!approvals.is_empty());
    f.store.rebuild().unwrap();
    assert_eq!(snapshot(&f.store, "root_binding"), bound);
    assert_eq!(snapshot(&f.store, "root_approval"), approvals);
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn adopt_store_shared_registry_resets_and_replays_empty() {
    let (f, _, _) = populated();
    f.store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE identity_log_state SET state='enabled'", [])
                .map(|_| ())
        })
        .unwrap();
    assert!(f.store.check_enable_preconditions(1).is_err());
    f.store.adopt_store(NEW, false, 3).unwrap();
    assert!(f.store.enable_registry_is_empty().unwrap());
    f.store.check_enable_preconditions(1).unwrap();
    f.store.rebuild().unwrap();
    for table in crate::derived_tables::DERIVED_TABLES {
        assert_eq!(count(&f.store, table), 0, "reset {table}");
    }
    assert!(f.store.verify().unwrap().ok);
    assert!(f
        .store
        .journal_tail(0, 1000)
        .unwrap()
        .entries
        .iter()
        .all(|e| e.op != "store.adopt"));
}

#[test]
fn adopt_store_same_machine_changes_only_origin() {
    let (f, _, _) = populated();
    seed_local(&f.store);
    let tables = f.store.read(|c| c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT IN ('store_origin','cortexkit_fence') ORDER BY name")?.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()).unwrap();
    let before: Vec<_> = tables.iter().map(|t| snapshot(&f.store, t)).collect();
    let restored_joins = f.store.store_folder().join(crate::restored_joins::FILE);
    std::fs::write(&restored_joins, b"prior restore history").unwrap();
    f.store.adopt_store(NEW, true, 3).unwrap();
    assert_eq!(std::fs::read(restored_joins).unwrap(), b"prior restore history");
    for (table, rows) in tables.iter().zip(before) {
        assert_eq!(snapshot(&f.store, table), rows, "same-machine kept {table}");
    }
    assert_eq!(
        f.store.check_store_origin(Some(NEW), 4).unwrap().as_deref(),
        Some(NEW)
    );
}

#[test]
fn adopt_store_failure_rolls_back_the_entire_reset() {
    let (f, _, _) = populated();
    seed_local(&f.store);
    let journal = snapshot(&f.store, "registry_journal");
    let author = snapshot(&f.store, "self_identity");
    let approvals = snapshot(&f.store, "root_approval");
    f.store.db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER refuse_origin BEFORE INSERT ON store_origin BEGIN SELECT RAISE(ABORT,'origin refused'); END;")).unwrap();
    assert!(f.store.adopt_store(NEW, false, 3).is_err());
    assert_eq!(snapshot(&f.store, "registry_journal"), journal);
    assert_eq!(snapshot(&f.store, "self_identity"), author);
    assert_eq!(snapshot(&f.store, "root_approval"), approvals);
    assert!(f.store.is_foreign());
}

fn non_default_log_values() -> Vec<(&'static str, rusqlite::types::Value)> {
    use rusqlite::types::Value as Sql;
    vec![
        ("state", Sql::Text("enabled".into())),
        ("last_applied_position", Sql::Integer(42)),
        ("last_seen_head", Sql::Integer(99)),
        ("enable_parts", Sql::Text("[\"part\"]".into())),
        ("hub_log_base", Sql::Integer(7)),
        ("hub_ready", Sql::Integer(1)),
        ("enable_id", Sql::Text("enable-id".into())),
        ("enable_snapshot_digest", Sql::Text("snapshot-digest".into())),
        ("installed_hub_id", Sql::Text("installed-hub".into())),
        ("hub_move_hold_until_ms", Sql::Integer(123_456)),
        ("hub_move_hold_key", Sql::Text("hold-request".into())),
        ("hub_move_persistent", Sql::Integer(1)),
        ("recovery_revision", Sql::Integer(5)),
    ]
}

fn seed_non_default_log_state(store: &RegistryStore, state: &str) {
    store
        .db
        .with_conn_fenced(|tx| {
            for (col, value) in non_default_log_values() {
                let value = if col == "state" {
                    rusqlite::types::Value::Text(state.to_owned())
                } else {
                    value
                };
                tx.execute(
                    &format!("UPDATE identity_log_state SET {col}=?1 WHERE id=1"),
                    rusqlite::params![value],
                )?;
            }
            tx.execute(
                "UPDATE catalog_install_marker SET error_code='hash_mismatch' WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
}

// Populates every live hub_* table plus the machine-local tables that are not
// covered by seed_local. Must fail loudly on an insert a schema change breaks
// rather than leaving a table empty, so pre-adoption assertions stay honest.
fn seed_hub_tables(store: &RegistryStore) {
    store.db.with_conn_fenced(|tx| tx.execute_batch(r#"
        INSERT INTO hub_anchor VALUES('box','v1',X'0102',1);
        INSERT INTO hub_attempt(request_key,params_digest,key,expected,value,step)
            VALUES('req-hub-1','digest','epoch',0,X'00','pending');
        INSERT INTO hub_attempt_send VALUES('req-hub-1','op-1',100,'process');
        INSERT INTO hub_committed_epoch VALUES(1,X'0102','{"state":"committed"}');
        INSERT INTO hub_epoch_requeue VALUES('removal-1');
        INSERT INTO hub_epoch_status VALUES(1,3,'pending','mint-1',2);
        INSERT INTO hub_held_epoch VALUES(3,'mint','mint-1');
        INSERT INTO hub_join_result(hub_id,report,id_changes,done_at_ms)
            VALUES('hub-old','{}','{}',123);
        INSERT INTO hub_kv_cache VALUES('epoch',4,4,X'0102','{"state":"committed"}',100,0);
        INSERT INTO hub_local_reply VALUES('req-hub-2','digest','{}');
        INSERT INTO hub_log_entry VALUES(1,X'00');
        INSERT INTO hub_log_writer VALUES(1,'entry-hub-1','box',1);
        INSERT INTO hub_membership VALUES(1,'member_added','{}');
        INSERT INTO hub_membership_scan VALUES(1,X'0102');
         INSERT INTO hub_move_admission(request_key,hold_until_ms) VALUES('move-hub-1',999999);
        INSERT INTO hub_move_receipt VALUES('move-receipt-1',1,'hub-target');
        INSERT INTO hub_move_committed_hold VALUES(1,'move-receipt-1');
        INSERT INTO hub_own_start VALUES(1,'move-receipt-1',0,'hub-old','fleet-old',NULL,NULL);
        INSERT INTO first_list_place VALUES('agent-1','box',2,NULL);
        INSERT INTO hub_leave_reservation(id,request_key,reservation_id,join_id,hub_id,installed_hub_id,fleet_id)
            VALUES(1,'leave-req-1','res-1','join-1','hub-new','hub-old','fleet-new');
        INSERT INTO hub_recovery_record(key,kind,incident_id,signer,envelope,body_sha256,state)
            VALUES('recovery.hold.i.s','hold','i','s',X'01','0000000000000000000000000000000000000000000000000000000000000000','verified');
        INSERT INTO hub_recovery_incident(incident_id,fleet_id,hub_id,finished_phase,finished_at)
            VALUES('i','fleet-old','hub-old','complete',100);
        INSERT INTO hub_recovery_incident(incident_id,fleet_id,hub_id,finished_phase,finished_at,expired_at)
            VALUES('expired','fleet-old','hub-old','overridden',1,34560000001);
        INSERT INTO hub_leave_receipt(request_key,reservation_id,join_id,hub_id,installed_hub_id,fleet_id)
            VALUES('leave-req-1','res-1','join-1','hub-new','hub-old','fleet-new');
        INSERT INTO hub_reconcile_incident(id,incident_id,fleet_id,hub_id,origin,cause,detected_at_ms,local_applied_position)
            VALUES(1,'incident-1','fleet-old','hub-old','origin','lists_parted',100,12);
        INSERT INTO hub_seed_epoch_marker VALUES(1,'hub-old',3,'mint-1');
        INSERT INTO pending_entry VALUES('pending-hub-1',12);
         INSERT INTO pending_join(id,hub_id,fleet_id,old_fleet_id,plan,step) VALUES(1,'hub-new','fleet-new','fleet-old','{}',2);
        INSERT INTO pending_reconcile VALUES(1,'incident-1','fleet-old','hub-old','report',10,12,'tip','backup','{}',2);
         INSERT INTO hub_reconcile_status(id,incident_id,state,updated_at_ms) VALUES(1,'incident-1','running',1);
        INSERT INTO role_gen_high_water VALUES('head',5);
        INSERT INTO agent_waiting_discard VALUES('agent-1','broca','session-1',100);
        INSERT INTO project_pack_resolution VALUES('pack-1','[]');
        INSERT INTO project_pack_certification VALUES('pkg','1.0.0','plugin','manifest','archive','publisher');
        INSERT INTO placement_fact_published VALUES('fact-1',123);
    "#)).unwrap();
}

fn hub_tables(store: &RegistryStore) -> Vec<String> {
    store
        .read(|c| {
            let mut q = c.prepare(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'hub_%' ORDER BY name",
            )?;
            let rows = q
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .unwrap()
}

#[test]
fn adopt_store_clears_hub_tables_and_resets_identity_log_columns() {
    let (f, _, _) = populated();
    let fresh = TestStore::new("store-origin-fresh");
    seed_local(&f.store);
    seed_hub_tables(&f.store);
    seed_non_default_log_state(&f.store, "enabled");

    let cols = identity_log_column_names(&f.store);
    let fresh_row = snapshot(&fresh.store, "identity_log_state");
    let seeded_row = snapshot(&f.store, "identity_log_state");
    for (i, col) in cols.iter().enumerate() {
        if RESET_LOG_COLUMNS.contains(&col.as_str()) {
            assert_ne!(
                seeded_row[0][i], fresh_row[0][i],
                "seed must make identity_log_state.{col} non-default so its reset is exercised"
            );
        }
    }

    let hubs = hub_tables(&f.store);
    for table in &hubs {
        assert!(count(&f.store, table) > 0, "seed populated {table}");
    }
    for table in [
        "role_gen_high_water",
        "pending_reconcile",
        "agent_waiting_discard",
        "project_pack_resolution",
        "project_pack_certification",
        "placement_fact_published",
    ] {
        assert!(count(&f.store, table) > 0, "seed populated {table}");
    }

    f.store.adopt_store(NEW, false, 3).unwrap();

    for table in &hubs {
        assert_eq!(count(&f.store, table), 0, "adoption must clear hub table {table}");
    }
    assert_eq!(count(&f.store, "pending_reconcile"), 0);
    for table in crate::store_origin::LOCAL_TABLES {
        if *table != "move_setting" {
            assert_eq!(count(&f.store, table), 0, "adoption must clear {table}");
        }
    }
    for table in crate::derived_tables::DERIVED_TABLES {
        assert_eq!(count(&f.store, table), 0, "shared reset must clear {table}");
    }
    assert_eq!(
        snapshot(&f.store, "identity_log_state"),
        fresh_row,
        "identity_log_state must match a freshly opened store"
    );
    assert_eq!(count(&f.store, "move_setting"), 1);
    assert!(!f.store.move_setting().unwrap().lid_close_moves);
    // Change-marker rows keep their identity and monotonic revision so existing
    // watchers still read them; stale error details from the old machine go away.
    assert_eq!(count(&f.store, "agent_waiting_marker"), 1);
    assert_eq!(count(&f.store, "catalog_install_marker"), 1);
    assert_eq!(f.store.catalog_install_error().unwrap(), None);
    assert_eq!(count(&f.store, "catalog_default_install_genesis"), 0);
    assert_eq!(
        f.store.check_store_origin(Some(NEW), 4).unwrap().as_deref(),
        Some(NEW)
    );
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn adopt_store_clears_hub_tables_without_shared_reset() {
    let (f, _, _) = populated();
    let fresh = TestStore::new("store-origin-fresh-disabled");
    seed_hub_tables(&f.store);
    // state stays 'disabled', so adoption keeps shared derived projections while
    // still clearing this computer's hub caches, attempts and log positions.
    seed_non_default_log_state(&f.store, "disabled");

    let cols = identity_log_column_names(&f.store);
    let fresh_row = snapshot(&fresh.store, "identity_log_state");
    let seeded_row = snapshot(&f.store, "identity_log_state");
    for (i, col) in cols.iter().enumerate() {
        if RESET_LOG_COLUMNS.contains(&col.as_str()) && col != "state" {
            assert_ne!(
                seeded_row[0][i], fresh_row[0][i],
                "seed must make identity_log_state.{col} non-default so its reset is exercised"
            );
        }
    }

    let projects_before = snapshot(&f.store, "project");
    let agents_before = snapshot(&f.store, "agent");
    assert!(!projects_before.is_empty() && !agents_before.is_empty());

    f.store.adopt_store(NEW, false, 3).unwrap();

    for table in hub_tables(&f.store) {
        if table == "hub_membership" {
            // hub_membership is journal-derived (DERIVED_TABLES), not machine-local:
            // a non-shared reset keeps derived tables, matching replay.
            assert_eq!(count(&f.store, &table), 1, "derived {table} kept");
        } else {
            assert_eq!(count(&f.store, &table), 0, "adoption must clear {table}");
        }
    }
    for table in crate::store_origin::LOCAL_TABLES {
        if *table != "move_setting" {
            assert_eq!(count(&f.store, table), 0, "adoption must clear {table}");
        }
    }
    assert_eq!(
        snapshot(&f.store, "identity_log_state"),
        fresh_row,
        "hub and log-position columns reset even when shared state is kept"
    );
    assert_eq!(snapshot(&f.store, "project"), projects_before);
    assert_eq!(snapshot(&f.store, "agent"), agents_before);
    assert_eq!(count(&f.store, "catalog_default_install_genesis"), 1);
    assert_eq!(count(&f.store, "catalog_default_install_fleet"), 1);
    assert_eq!(count(&f.store, "catalog_install_marker"), 1);
    assert_eq!(f.store.catalog_install_error().unwrap(), None);
}

fn identity_log_column_names(store: &RegistryStore) -> Vec<String> {
    store
        .read(|c| {
            let mut q = c.prepare("PRAGMA table_info(identity_log_state)")?;
            let rows = q
                .query_map([], |r| r.get::<_, String>(1))?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .unwrap()
}

// Every table belongs to exactly one bucket so a migration can never add a table
// that adoption silently leaves behind on a new computer (or deletes twice).
// Tables here are not cleared through LOCAL_TABLES: either the store keeps them
// (journal, provenance header, migration/lease metadata, SQLite's sequence table),
// or a table needs specific handling noted beside it.
const SPECIAL_TABLES: &[&str] = &[
    "registry_journal",
    "store_origin",
    "identity_log_state",
    // Both checkpoints are cleared with the old hub identity on restore or
    // adoption, including when adoption retains other machine-local data.
    "hub_reconcile_incident",
    "pending_reconcile",
    "hub_reconcile_status",
    "cortexkit_schema_version",
    "cortexkit_schema_needed",
    "cortexkit_owner",
    "cortexkit_fence",
    "sqlite_sequence",
    // Triggers advance this revision as agent_waiting is cleared; watchers on
    // this computer rely on the counter moving forward rather than resetting.
    "agent_waiting_marker",
    // Singleton revision row stays so query_row readers and watchers keep working;
    // adopt_store resets its error_code separately.
    "catalog_install_marker",
    // Monotonic watermark shared with external liveness watchers; resetting it
    // could reuse a registration revision those watchers still have queued.
    "session_registration_clock",
    // Seeds catalog_default_install_fleet on rebuild: kept with local derived
    // rows when reset_shared is false, deleted when shared tables are reset.
    "catalog_default_install_genesis",
    // Created lazily by the catalog poller and deleted by adopt_store when present.
    "catalog_poll_clock",
];

#[test]
fn adopt_store_schema_accounts_for_every_table_and_log_column() {
    let f = TestStore::new("store-origin-schema-guard");
    // A fenced write creates cortexkit_fence if no write has needed it yet.
    f.store.db.with_conn_fenced(|_| Ok(())).unwrap();

    let tables: Vec<String> = f
        .store
        .read(|c| {
            let mut q = c.prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?;
            let rows = q
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .unwrap();

    let derived = crate::derived_tables::DERIVED_TABLES;
    let local = crate::store_origin::LOCAL_TABLES;
    for (list_name, list) in [
        ("DERIVED_TABLES", derived),
        ("LOCAL_TABLES", local),
        ("SPECIAL_TABLES", SPECIAL_TABLES),
    ] {
        let unique: std::collections::BTreeSet<_> = list.iter().collect();
        assert_eq!(unique.len(), list.len(), "{list_name} has duplicate entries");
        for table in list {
            if list_name == "SPECIAL_TABLES" && *table == "catalog_poll_clock" {
                continue; // created lazily by the poller, not on open
            }
            assert!(
                tables.iter().any(|t| t.as_str() == *table),
                "{list_name} names {table}, which is not a live table"
            );
        }
    }

    for table in &tables {
        let memberships = [
            derived.contains(&table.as_str()),
            local.contains(&table.as_str()),
            SPECIAL_TABLES.contains(&table.as_str()),
        ];
        let count = memberships.iter().filter(|m| **m).count();
        assert_eq!(
            count, 1,
            "table {table} must belong to exactly one of DERIVED_TABLES, LOCAL_TABLES, SPECIAL_TABLES (found {count})"
        );
    }

    // LOCAL_TABLES is deleted in array order without deferring foreign keys, so a
    // child table must always appear before the LOCAL_TABLES parent it references.
    for (child_pos, child) in local.iter().enumerate() {
        let parents: Vec<String> = f
            .store
            .read(|c| {
                let mut q = c.prepare(&format!("PRAGMA foreign_key_list({child})"))?;
                let rows = q
                    .query_map([], |r| r.get::<_, String>(2))?
                    .collect::<rusqlite::Result<Vec<_>>>();
                rows
            })
            .unwrap();
        for parent in parents {
            if let Some(parent_pos) = local.iter().position(|t| *t == parent.as_str()) {
                assert!(
                    child_pos < parent_pos,
                    "LOCAL_TABLES must list child {child} before parent {parent}"
                );
            }
        }
    }

    let columns = identity_log_column_names(&f.store);
    for (list_name, list) in [
        ("RESET_LOG_COLUMNS", RESET_LOG_COLUMNS),
        ("PRESERVED_LOG_COLUMNS", PRESERVED_LOG_COLUMNS),
    ] {
        let unique: std::collections::BTreeSet<_> = list.iter().collect();
        assert_eq!(unique.len(), list.len(), "{list_name} has duplicate entries");
        for col in list {
            assert!(
                columns.iter().any(|c| c.as_str() == *col),
                "{list_name} names {col}, which is not an identity_log_state column"
            );
        }
    }
    for col in &columns {
        let memberships = [
            RESET_LOG_COLUMNS.contains(&col.as_str()),
            PRESERVED_LOG_COLUMNS.contains(&col.as_str()),
        ];
        assert_eq!(
            memberships.iter().filter(|m| **m).count(),
            1,
            "identity_log_state.{col} must be in either RESET_LOG_COLUMNS or PRESERVED_LOG_COLUMNS"
        );
    }

    let mut seeded_cols: Vec<_> = non_default_log_values().iter().map(|(c, _)| *c).collect();
    seeded_cols.sort_unstable();
    let mut reset_cols = RESET_LOG_COLUMNS.to_vec();
    reset_cols.sort_unstable();
    assert_eq!(
        seeded_cols, reset_cols,
        "non-default seed values must exercise exactly RESET_LOG_COLUMNS"
    );
}
