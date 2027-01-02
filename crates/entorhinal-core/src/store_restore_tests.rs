use std::{collections::BTreeMap, fs, path::Path};

use rusqlite::{
    params,
    types::{Value as SqlValue, ValueRef},
    Connection,
};
use serde_json::{json, Value};

use crate::{
    mutations::tests::Fixture,
    project_removal_receipt::{Owner, Receipt, Scope},
    shared_entry::{ProjectEntry, TableChanges},
    store_restore::{
        check_offline_restore_lease, inspect_offline_store_here, inspect_store_inventory,
        inspect_store_path_readonly, read_restore_undone, stage_and_adopt_backup_store,
        stage_and_adopt_backup_store_guarded, undo_restore_swap, LiveFonso, LocalOriginCheck,
        OfflineHereInspection, OfflineInspectError, OfflineRestoreError, RestoreAdoption,
        RestoreInventory, UndoOutcome, PLAN_FACTS_FOLDER,
    },
    RegistryStore,
};

const OLD_MACHINE: &str = "old-machine-id";
const NEW_MACHINE: &str = "new-machine-id";
const OLD_USER_MARKER: &str = "old-alice";
const APP_ROOT: &str = "/Users/old-alice/Work/app";
const WEB_ROOT: &str = "/Users/old-alice/Work/web";
const DOCS_ROOT: &str = "/Users/old-alice/Documents/docs";
const GONE_ROOT: &str = "/Users/old-alice/Work/gone";
const WORK_PARENT: &str = "/Users/old-alice/Work";

#[test]
fn last_computer_restore_keeps_places_in_the_first_snapshot() {
    use crate::enable_state::HubSnapshot;

    let fixture = Fixture::new("last-computer-first-places");
    let store = &fixture.store;
    let source = "01".repeat(16);
    let far = "02".repeat(16);
    let replacement = "03".repeat(16);
    let ids = (1..=6)
        .map(|n| format!("agent_{n:016x}"))
        .collect::<Vec<_>>();
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("INSERT INTO member_name(author,display_name) VALUES(?1,'Far')", [&far])?;
            for id in &ids {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                       VALUES(?1,?1,'helper','assistant',1,1)",
                    [id],
                )?;
            }
            for (id, (holder, generation)) in ids.iter().zip([
                (json!(source), 4),
                (json!(far), 7),
                (json!({"kind":"archive", "archive_id":"ab".repeat(16)}), 8),
                (json!({"kind":"archive", "archive_id":"bc".repeat(16)}), 9),
            ]) {
                let mut record = json!({
                    "holder":holder, "gen":generation,
                    "writer":if generation == 9 { &far } else { &source },
                    "v":1, "holder_ep":0, "forced":false,
                });
                if holder["kind"] == "archive" {
                    record["cut_id"] = holder["archive_id"].clone();
                }
                tx.execute(
                    "INSERT INTO hub_kv_cache VALUES(?1,1,1,X'01',?2,10,0)",
                    params![format!("residence.{id}"), record.to_string()],
                )?;
            }
            tx.execute(
                "INSERT INTO agent_move(cut_id,agent_id,side,step,peer,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms)
                   VALUES('completed',?1,'source','released',?2,'{}',0,0,0,1,1)",
                params![ids[4], far],
            )?;
            tx.execute("INSERT INTO hub_log_writer VALUES(1,'placed-by-create',?1,0)", [&far])?;
            tx.execute(
                "INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin,log_position,entry_id)
                    VALUES('agent.create',?1,'fixture',1,'direct','shared','log',1,'placed-by-create')",
                [json!({"entry":{"agent_id":ids[5]}}).to_string()],
            )?;
            tx.execute("UPDATE identity_log_state SET last_applied_position=1 WHERE id=1", [])?;
            Ok(())
        })
        .unwrap();

    store
        .apply_replacement_restore(&source, "restored", false, 20)
        .unwrap();
    store
        .begin_hub_enable(&"ab".repeat(16), &replacement)
        .unwrap();
    let plan = store.hub_enable_plan().unwrap().unwrap();
    let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
    let claims = snapshot
        .image
        .claims
        .iter()
        .map(|claim| {
            (
                claim.agent_id.as_str(),
                claim.holder.as_deref(),
                claim.generation,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        claims,
        vec![
            (ids[0].as_str(), Some(replacement.as_str()), 4),
            (ids[1].as_str(), Some(far.as_str()), 7),
            (ids[2].as_str(), None, 0),
            (ids[3].as_str(), None, 0),
            (ids[4].as_str(), Some(far.as_str()), 1),
            (ids[5].as_str(), Some(far.as_str()), 1),
        ]
    );
    assert!(snapshot.tables["member_name"]
        .iter()
        .any(|row| { row["author"] == far && row["display_name"] == "Far" }));
}

fn count(store: &RegistryStore, table: &str) -> i64 {
    store
        .read(|c| c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)))
        .unwrap()
}

fn snapshot_table(conn: &Connection, table: &str) -> Vec<Vec<SqlValue>> {
    let columns = conn
        .prepare(&format!("SELECT * FROM \"{table}\""))
        .unwrap()
        .column_count();
    let order = (1..=columns)
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let mut stmt = conn
        .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY {order}"))
        .unwrap();
    stmt.query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

fn table_snapshot(store: &RegistryStore, table: &str) -> Vec<Vec<SqlValue>> {
    store.read(|c| Ok(snapshot_table(c, table))).unwrap()
}

// Compare every application table (lease fence metadata and SQLite's internal
// sequence bookkeeping are excluded, matching verify/rebuild conventions).
fn snapshot_tables(store: &RegistryStore) -> BTreeMap<String, Vec<Vec<SqlValue>>> {
    store
        .read(|conn| {
            let names = conn
                .prepare(
                    "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name <> 'cortexkit_fence' ORDER BY name",
                )?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(names
                .into_iter()
                .map(|name| {
                    let rows = snapshot_table(conn, &name);
                    (name, rows)
                })
                .collect())
        })
        .unwrap()
}

// Every table in sqlite_master other than the append-only journal must be free
// of the old computer's username paths and machine id.
fn assert_no_old_machine_cells(store: &RegistryStore) {
    store
        .read(|conn| {
            let tables = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name <> 'registry_journal' ORDER BY name")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(tables.len() > 50, "expected to scan all application tables");
            for table in tables {
                let mut stmt = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
                let columns = stmt.column_count();
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    for i in 0..columns {
                        let found = match row.get_ref(i)? {
                            ValueRef::Text(bytes) | ValueRef::Blob(bytes) => [
                                OLD_USER_MARKER.as_bytes(),
                                b"/Users/old-alice",
                                OLD_MACHINE.as_bytes(),
                            ]
                            .iter()
                            .any(|needle| {
                                bytes.len() >= needle.len()
                                    && bytes.windows(needle.len()).any(|w| w == *needle)
                            }),
                            _ => false,
                        };
                        assert!(
                            !found,
                            "table {table} row {:?} still carries old machine/user data",
                            row.get_ref(i)?
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

fn assert_verify_and_rebuild_preserve_every_table(store: &RegistryStore) {
    let before = snapshot_tables(store);
    let verified = store.verify().unwrap();
    assert!(verified.ok, "verify failed: {verified:?}");
    assert_eq!(
        snapshot_tables(store),
        before,
        "verify must not write live cells"
    );
    let rebuilt = store.rebuild().unwrap();
    assert!(rebuilt.replay.ok, "rebuild replay differed: {rebuilt:?}");
    assert_eq!(
        snapshot_tables(store),
        before,
        "rebuild must reproduce the exact post-restore tables"
    );
}

// Write a local journal row and apply it through the exact projection replay
// function `replay_journal` calls, so live tables and a later rebuild always
// agree without touching the filesystem for historical paths.
fn journal_local(store: &RegistryStore, op: &str, payload: Value, now: i64) {
    store
        .db
        .with_conn_fenced(|tx| {
            let seq = crate::mutations::append(tx, op, &payload, "operator", None, now, "direct")?;
            crate::placement::replay_facts(tx, &payload)?;
            let enabled = crate::log_schema::log_enabled(tx)?;
            let request = payload.get("request").cloned().unwrap_or(payload);
            if op == crate::folder_presence::OP {
                crate::folder_presence::replay(tx, request)
            } else if op == "member.set_name" {
                crate::shared_entry::replay_member_name(tx, request)
            } else if op == "member.set_box" {
                crate::member_box::replay(tx, request)
            } else {
                crate::mutations::replay(tx, seq, op, request, now, enabled)
            }
        })
        .unwrap();
}

fn journal_project_entry(store: &RegistryStore, entry: &ProjectEntry, now: i64) {
    let bytes = crate::shared_entry::canonical_bytes(entry);
    store
        .db
        .with_conn_fenced(|tx| {
            let seq = crate::mutations::append(
                tx,
                &entry.op,
                &json!({}),
                "operator",
                None,
                now,
                "direct",
            )?;
            entry.restore(tx, seq, false)?;
            tx.execute(
                "UPDATE registry_journal SET stream='shared',origin='here',entry=?2 WHERE seq=?1",
                params![seq, bytes],
            )?;
            Ok(())
        })
        .unwrap();
}

fn register_project(
    store: &RegistryStore,
    id: &str,
    name: &str,
    workspace: &str,
    roots: &[&str],
    parents: &[&str],
    now: i64,
) {
    journal_local(
        store,
        "register",
        json!({
            "projectId": id,
            "name": name,
            "workspaceId": workspace,
            "roots": roots,
            "derivedRootParents": parents,
        }),
        now,
    );
}

fn bind_and_approve(
    store: &RegistryStore,
    root: &str,
    project_id: &str,
    epoch: &str,
    incarnation: &str,
    replaced: Option<&str>,
    now: i64,
) {
    journal_local(
        store,
        "bind_root",
        json!({
            "canonicalRoot": root,
            "projectId": project_id,
            "incarnation": incarnation,
            "registrationEpoch": epoch,
            "replacedEpoch": replaced,
        }),
        now,
    );
    journal_local(
        store,
        "approve_root",
        json!({"canonicalRoot": root, "registrationEpoch": epoch}),
        now + 1,
    );
}

fn create_assistant(store: &RegistryStore, name: &str, key: &str, now: i64) -> String {
    store
        .agent_mutation(
            "agent.create",
            json!({"role": "assistant", "name": name, "tag": "test", "request_key": key}),
            now,
        )
        .unwrap();
    store
        .read(|c| {
            c.query_row("SELECT agent_id FROM agent WHERE name=?1", [name], |r| {
                r.get(0)
            })
        })
        .unwrap()
}

fn install_catalog_pin(store: &RegistryStore, now: i64) {
    use crate::catalog_default_install::History;
    use crate::catalog_install_target::{InstallPin, InstallPinSet, InstallSelection, InstalledBy};
    use crate::catalog_pin_source::{CatalogDigests, PinSource};
    use entorhinal_catalog::{defaults::InstallEntry, Kind};

    let pin = InstallPin {
        name: "@example/toolkit".to_string(),
        version: "1.2.3".to_string(),
        kind: Kind::Plugin,
        role: None,
        source: PinSource::Catalog(CatalogDigests {
            manifest_sha256: "a".repeat(64),
            archive_sha256: "b".repeat(64),
            publisher_fingerprint: "c".repeat(64),
        }),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: now,
    };
    // Every registry created by a current version starts with signed defaults.
    let default = InstallPin {
        name: "@cortexkit/starter".to_string(),
        installed_by: InstalledBy::Default,
        ..pin.clone()
    };
    let applied = InstallEntry {
        name: default.name.clone(),
        version: default.version.clone(),
    };
    let closure = vec![default.exact_pin(), pin.exact_pin()];
    let set = InstallPinSet {
        op: crate::catalog_install_target::SET_OP.to_string(),
        selection: InstallSelection {
            pins: vec![default, pin],
            closure,
            ..Default::default()
        },
        edit: None,
        base_pin_digest: None,
        default_install: Some(History {
            applied: Some(applied),
            removed: Vec::new(),
        }),
        automatic_audit: Vec::new(),
        automatic_tried: Vec::new(),
    };
    journal_local(
        store,
        crate::catalog_install_target::SET_OP,
        json!({"entry": set}),
        now,
    );
}

fn set_project_pack(store: &RegistryStore, project_id: &str, now: i64) {
    journal_local(
        store,
        crate::project_pack::SET_OP,
        json!({
            "entry": {
                "op": crate::project_pack::SET_OP,
                "project_id": project_id,
                "pack": {
                    "name": "@example/project-memory",
                    "version": "0.1.0",
                    "manifest_sha256": "d".repeat(64),
                    "archive_sha256": "e".repeat(64),
                    "publisher_fingerprint": "f".repeat(64),
                },
                "set_at_ms": now,
                "set_by": "operator",
            }
        }),
        now,
    );
}

fn set_user_profile_and_expertise(store: &RegistryStore, now: i64) {
    for (field, value, scope, offset) in [
        ("name", json!("Alice Example"), None, 0),
        (
            "expertise",
            json!("Rust and distributed systems"),
            Some(crate::user_profile::UserScope {
                kind: "project".to_string(),
                id: "pj-app".to_string(),
            }),
            1,
        ),
    ] {
        let entry = crate::user_profile::UserEntry {
            op: crate::user_profile::SET_OP.to_string(),
            field: field.to_string(),
            value,
            scope,
            principal: "direct".to_string(),
            actor: Some("operator".to_string()),
        };
        journal_local(
            store,
            crate::user_profile::SET_OP,
            json!({"entry": entry}),
            now + offset,
        );
    }
}

struct Populated {
    // Drop the cloned store handle before `_fixture` removes the scratch directory
    // on Windows, where open SQLite file handles fail directory deletion (error 32).
    store: RegistryStore,
    _fixture: Fixture,
    live_fonsos: Vec<LiveFonso>,
    retired_id: String,
    merged_id: String,
}

fn seed_volatile_local_rows(store: &RegistryStore, include_poll_clock: bool) {
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                r#"
        INSERT INTO self_identity VALUES(1,'old-machine-id-author',1);
        INSERT INTO member_name_sync VALUES(1,'old-machine-id');
        INSERT INTO member_name VALUES('11111111111111111111111111111111','old-alice');
        INSERT INTO member_box VALUES('11111111111111111111111111111111','22222222222222222222222222222222');
        INSERT INTO hub_membership(position,kind,body) VALUES(1,'member.joined','{"machine":"old-machine-id","root":"/Users/old-alice/Work/app"}');
        INSERT INTO folder_presence(machine,subject_kind,subject_id,root_key) VALUES('old-machine-id','project','pj-app','acme/app');
        INSERT INTO hub_kv_cache(key,revision,accepted_revision,value,body,read_at_ms,integrity_failed)
            VALUES('KV_residence',1,1,x'01','{"holder":"old-machine-id","path":"/Users/old-alice/Work/app"}',1,0);
        INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms)
            VALUES('cut','agent','source','peer','preparing','{"cwd":"/Users/old-alice/Work/app","machine":"old-machine-id"}',1,0,1,1,1);
        INSERT INTO agent_waiting(agent_id,module,cut_id,since_ms,streams_json) VALUES('agent','automation','cut',1,'[]');
        UPDATE move_setting SET lid_close_moves=1;
        INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner,ended_at_ms)
            VALUES('session','ref','agent','harness','session','/Users/old-alice/Work/app','host',1,'broca',NULL);
        INSERT INTO session_network VALUES('session','ref','no',1);
        INSERT INTO consent_grant VALUES('grant','agent','register_project','ws-main',1,'card',NULL);
        INSERT INTO consent_request VALUES('agent','projects_register','key','digest','scope',1,1,'card','{}','awaiting',NULL);
        INSERT INTO consent_write_plan VALUES('agent','projects_register','key','{}');
        INSERT INTO consent_feed_cursor VALUES('scope',1,4);
        INSERT INTO agent_audit(time_ms,agent_id,action,target_json,authorization_json,outcome_json)
            VALUES(1,'agent','projects_register','{"path":"/Users/old-alice/Work/app","machine":"old-machine-id"}','{}','{}');
        INSERT INTO catalog_publisher_grant VALUES('grant','pub','install','agent','{}',1,NULL,NULL);
        INSERT INTO catalog_audit VALUES(1,1,'grant','grant','{}');
        INSERT INTO role_gen_high_water VALUES('role-a',3);
        INSERT INTO catalog_plan VALUES('plan','agent','install','{"machine":"old-machine-id"}','pending',NULL,NULL,'digest',NULL,1,NULL);
        INSERT INTO catalog_prepared VALUES('plan','{}');
        INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,installed_by,card_id)
            VALUES('gen','agent','plan','active','{}','digest',1,1,'agent_request','install-card');
        INSERT INTO catalog_transition VALUES('entity','id','transition','digest','{}');
        INSERT INTO catalog_review_v2 VALUES('review','digest','change',NULL,NULL,NULL,'{}','{}',1,10,NULL);
        INSERT INTO catalog_review_v2_attempt VALUES('request','review','digest','binding','pending',NULL,NULL,1,1);
        INSERT INTO catalog_review_grant_id VALUES('0101','review',NULL,1);
        "#,
            )?;
            if include_poll_clock {
                tx.execute_batch(
                    "CREATE TABLE catalog_poll_clock(id INTEGER PRIMARY KEY, offset_ms INTEGER NOT NULL);
                     INSERT INTO catalog_poll_clock VALUES(1,42);",
                )?;
            }
            Ok(())
        })
        .unwrap();
}

fn populated_shared_store(
    label: &str,
    include_poll_clock: bool,
    foreign_before: bool,
) -> Populated {
    let f = Fixture::new(label);
    let mut store = f.store.clone();

    register_project(
        &store,
        "pj-app",
        "App",
        "ws-main",
        &[APP_ROOT],
        &[WORK_PARENT],
        10,
    );
    register_project(&store, "pj-web", "Web", "ws-main", &[WEB_ROOT], &[], 11);
    register_project(
        &store,
        "pj-docs",
        "Docs",
        "ws-docs",
        &[DOCS_ROOT],
        &["/Users/old-alice/Documents"],
        12,
    );
    register_project(&store, "pj-gone", "Gone", "ws-main", &[GONE_ROOT], &[], 13);

    bind_and_approve(
        &store,
        APP_ROOT,
        "pj-app",
        "epoch-app-1",
        "inc-app-1",
        None,
        20,
    );
    // Rebinding the checkout retires epoch-app-1 into retired_binding with its path.
    bind_and_approve(
        &store,
        APP_ROOT,
        "pj-app",
        "epoch-app-2",
        "inc-app-2",
        Some("epoch-app-1"),
        22,
    );
    bind_and_approve(
        &store,
        WEB_ROOT,
        "pj-web",
        "epoch-web-1",
        "inc-web-1",
        None,
        25,
    );
    bind_and_approve(
        &store,
        DOCS_ROOT,
        "pj-docs",
        "epoch-docs-1",
        "inc-docs-1",
        None,
        27,
    );
    bind_and_approve(
        &store,
        GONE_ROOT,
        "pj-gone",
        "epoch-gone-1",
        "inc-gone-1",
        None,
        29,
    );

    journal_local(
        &store,
        "set_workspace_root",
        json!({"workspaceId": "ws-main", "root": WORK_PARENT}),
        31,
    );
    journal_local(
        &store,
        "set_workspace_root",
        json!({"workspaceId": "ws-docs", "root": "/Users/old-alice/Documents"}),
        32,
    );
    journal_local(
        &store,
        crate::workspace_approval::APPROVE,
        json!({"workspaceId": "ws-main", "root": WORK_PARENT, "fileId": "unix:1:500", "actor": "operator"}),
        33,
    );
    journal_local(
        &store,
        crate::workspace_approval::APPROVE,
        json!({"workspaceId": "ws-docs", "root": "/Users/old-alice/Documents", "fileId": "unix:1:501", "actor": "operator"}),
        34,
    );
    journal_local(
        &store,
        "set_owned_remotes",
        json!({"root": APP_ROOT, "remotes": ["origin", "upstream"]}),
        35,
    );

    // A machine-neutral root key on a surviving project must keep its exact row.
    let mut tables = BTreeMap::new();
    tables.insert(
        "project_root_key".to_string(),
        TableChanges {
            upsert: vec![BTreeMap::from([
                ("project_id".to_string(), json!("pj-app")),
                ("kind".to_string(), json!("label")),
                ("root_key".to_string(), json!("acme/app-label")),
                ("created_at".to_string(), json!(36)),
            ])],
            delete: Vec::new(),
        },
    );
    journal_project_entry(
        &store,
        &ProjectEntry {
            op: "project.shared".to_string(),
            tables,
            agents: Vec::new(),
            member_name: None,
            member_box: None,
            requesting_agent_id: None,
            authorization: None,
        },
        36,
    );

    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    store.use_sequential_ids();
    let ada = create_assistant(&store, "Ada", "create-ada", 40);
    let grace = create_assistant(&store, "Grace", "create-grace", 41);
    let linus = create_assistant(&store, "Linus", "create-linus", 42);
    let retired_id = create_assistant(&store, "RetiredBot", "create-retired", 43);
    store
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id": retired_id, "request_key": "dispose-retired"}),
            44,
        )
        .unwrap();
    let merged_id = create_assistant(&store, "MergedBot", "create-merged", 45);
    store
        .agent_mutation(
            "agent.merge",
            json!({"agent_id": merged_id, "into_agent_id": ada, "request_key": "merge-merged"}),
            46,
        )
        .unwrap();

    install_catalog_pin(&store, 50);
    set_project_pack(&store, "pj-app", 51);
    set_user_profile_and_expertise(&store, 52);

    let receipt = Receipt {
        removal_id: "aabbccddeeff00112233445566778899".to_string(),
        project_id: "pj-gone".to_string(),
        removed_at_ms: 54,
        owners: vec![Owner {
            computer: "11111111111111111111111111111111".to_string(),
            module: "cortexkit".to_string(),
            scope: Scope::ThisComputer,
            review_digest: "2".repeat(64),
            selected: Vec::new(),
            shared_with: None,
        }],
    };
    journal_local(
        &store,
        "remove",
        json!({"projectId": "pj-gone", "removal_receipt": receipt}),
        55,
    );

    journal_local(
        &store,
        "member.set_name",
        json!({"op": "member.set_name", "author": "33333333333333333333333333333333", "display_name": "Studio"}),
        56,
    );
    journal_local(
        &store,
        "member.set_box",
        json!({"op": "member.set_box", "author": "33333333333333333333333333333333", "box_id": "44444444444444444444444444444444"}),
        57,
    );
    journal_local(
        &store,
        crate::folder_presence::OP,
        json!({
            "op": crate::folder_presence::OP,
            "machine": "33333333333333333333333333333333",
            "subjects": [{"subject_kind": "project", "subject_id": "pj-app", "keys": ["acme/app-label"]}],
        }),
        58,
    );

    // Enable the identity log and populate hub positions so the store looks like
    // a live shared-enabled fleet member before the restore wipes them.
    store
        .apply_entry("identity_log.enable", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',last_applied_position=42,last_seen_head=99,hub_log_base=7,hub_ready=1,installed_hub_id='old-hub-box',enable_id='enable-old',enable_snapshot_digest='snapshot-old',hub_move_hold_until_ms=123456,hub_move_hold_key='hold-request',enable_parts='[\"part\"]' WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    // All journal-backed shared and local tables replay cleanly before restore.
    let pre_verify = store.verify().unwrap();
    assert!(
        pre_verify.ok,
        "fixture must start verify-clean: {pre_verify:?}"
    );

    seed_volatile_local_rows(&store, include_poll_clock);

    store.check_store_origin(Some(OLD_MACHINE), 60).unwrap();
    if foreign_before {
        store
            .check_store_origin(Some("other-daemon-machine"), 61)
            .unwrap();
        assert!(store.is_foreign());
    } else {
        assert!(!store.is_foreign());
    }

    // Sanity-check seeded fixtures are non-empty in the rows tests rely on.
    for table in [
        "agent",
        "agent_name_claim",
        "project",
        "workspace",
        "project_workspace",
        "workspace_member",
        "project_root",
        "project_root_key",
        "project_alias",
        "derived_root_parent",
        "root_binding",
        "root_approval",
        "retired_binding",
        "root_owned_remotes",
        "workspace_root",
        "workspace_root_approval",
        "user_profile",
        "user_expertise",
        "catalog_install_pin",
        "project_pack",
        "project_removal_receipt",
        "removed_project",
        "agent_move",
        "session_binding",
        "consent_request",
        "consent_grant",
        "catalog_generation",
        "catalog_publisher_grant",
        "agent_audit",
        "hub_membership",
        "member_name",
        "member_box",
        "folder_presence",
        "hub_kv_cache",
        "role_gen_high_water",
    ] {
        assert!(count(&store, table) > 0, "fixture table {table} is empty");
    }

    let mut live_fonsos = vec![
        LiveFonso {
            agent_id: ada,
            name: "Ada".to_string(),
        },
        LiveFonso {
            agent_id: grace,
            name: "Grace".to_string(),
        },
        LiveFonso {
            agent_id: linus,
            name: "Linus".to_string(),
        },
    ];
    live_fonsos.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));

    Populated {
        store,
        _fixture: f,
        live_fonsos,
        retired_id,
        merged_id,
    }
}

#[test]
fn store_restore_inventory_counts_live_fonsos_and_entities() {
    let p = populated_shared_store("store-restore-inventory", false, false);
    let expected = RestoreInventory {
        fonsos: p.live_fonsos.clone(),
        projects: 3,
        folder_backed_projects: 3,
        workspaces: 2,
        packages: 2,
    };

    let generation = p.store.generation().unwrap();
    assert_eq!(p.store.restore_inventory().unwrap(), expected);

    // Read through an independent read-only SQLite connection, the way restore
    // `--check` inspects a backup handoff file without mutating it.
    let path = p._fixture.root.join("store.db");
    let conn =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert_eq!(inspect_store_inventory(&conn).unwrap(), expected);
    drop(conn);
    assert_eq!(p.store.generation().unwrap(), generation);

    // `here_now` on a different destination store reads only that store's rows.
    let here = Fixture::new("store-restore-inventory-here");
    here.store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    register_project(&here.store, "pj-here", "Here", "ws-here", &[], &[], 5);
    create_assistant(&here.store, "LocalOnly", "create-local", 6);
    let here_inv = here.store.restore_inventory().unwrap();
    assert_eq!(here_inv.projects, 1);
    assert_eq!(here_inv.workspaces, 1);
    assert_eq!(here_inv.packages, 0);
    assert_eq!(here_inv.fonsos.len(), 1);
    assert_eq!(here_inv.fonsos[0].name, "LocalOnly");
    assert_eq!(here_inv.folder_backed_projects, 1);
    here.store
        .register(crate::RegisterRequest {
            project_id: Some("pj-fedcba9876543210".into()),
            name: "Rootless".into(),
            ..Default::default()
        })
        .unwrap();
    let rootless = here.store.restore_inventory().unwrap();
    assert_eq!((rootless.projects, rootless.folder_backed_projects), (2, 1));
}

#[test]
fn store_restore_last_computer_clears_paths_and_preserves_shared_ids() {
    let p = populated_shared_store("store-restore-last", true, true);
    let store = &p.store;

    let preserved = [
        "agent",
        "agent_name_claim",
        "project",
        "project_root_key",
        "project_workspace",
        "project_alias",
        "project_pack",
        "project_removal_receipt",
        "removed_project",
        "workspace",
        "workspace_member",
        "user_profile",
        "user_expertise",
        "catalog_install_pin",
        "catalog_install_lock",
        "catalog_use",
        "catalog_kind_default",
        "catalog_kind_default_statement",
        "catalog_default_install_record",
        "placement_fact",
        "placement_state",
    ];
    let before_preserved: Vec<_> = preserved.iter().map(|t| table_snapshot(store, t)).collect();
    let journal_before = table_snapshot(store, "registry_journal");
    let generation_before = store.generation().unwrap();
    let fresh = Fixture::new("store-restore-fresh-ref");
    let fresh_log_state = table_snapshot(&fresh.store, "identity_log_state");

    let origin_before: String = store
        .read(|c| c.query_row("SELECT machine_id FROM store_origin", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(origin_before, OLD_MACHINE);
    assert!(store.is_foreign());

    let inventory = store
        .apply_replacement_restore(OLD_MACHINE, "run-1", false, 999)
        .unwrap();
    assert_eq!(
        inventory,
        RestoreInventory {
            fonsos: p.live_fonsos.clone(),
            projects: 3,
            folder_backed_projects: 3,
            workspaces: 2,
            packages: 2,
        }
    );
    assert_eq!(store.restore_inventory().unwrap(), inventory);
    assert!(!inventory
        .fonsos
        .iter()
        .any(|f| f.agent_id == p.retired_id || f.agent_id == p.merged_id));
    assert_ne!(p.retired_id, p.merged_id);

    for (table, before) in preserved.iter().zip(before_preserved) {
        assert_eq!(
            table_snapshot(store, table),
            before,
            "preserved table {table} changed"
        );
    }

    // Retired and merged agents keep their terminal rows in `agent`.
    let terminal: Vec<(String, String)> = store
        .read(|c| {
            c.prepare("SELECT agent_id,terminal_reason FROM agent WHERE terminal_reason IS NOT NULL ORDER BY agent_id")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        })
        .unwrap();
    assert_eq!(terminal.len(), 2);
    assert!(terminal.contains(&(p.retired_id.clone(), "retired".to_string())));
    assert!(terminal.contains(&(p.merged_id.clone(), "merged".to_string())));

    assert_eq!(table_snapshot(store, "identity_log_state"), fresh_log_state);
    assert_eq!(store.identity_log_status().unwrap().state, "disabled");
    assert_eq!(count(store, "store_origin"), 0);
    assert!(!store.is_foreign());
    assert_eq!(count(store, "move_setting"), 1);
    assert!(!store.move_setting().unwrap().lid_close_moves);
    assert_eq!(store.catalog_install_error().unwrap(), None);
    assert_eq!(count(store, "catalog_default_install_genesis"), 0);
    assert_eq!(count(store, "catalog_poll_clock"), 0);

    for table in [
        "hub_membership",
        "member_name",
        "member_box",
        "folder_presence",
        "catalog_default_install_fleet",
        "project_root",
        "root_approval",
        "root_binding",
        "retired_binding",
        "workspace_root",
        "workspace_root_approval",
        "root_owned_remotes",
        "derived_root_parent",
        "consent_grant",
        "catalog_publisher_grant",
        "agent_audit",
        "agent_move",
        "agent_waiting",
        "session_binding",
        "session_network",
        "consent_request",
        "consent_write_plan",
        "catalog_generation",
        "catalog_plan",
        "catalog_prepared",
        "catalog_review_v2",
        "catalog_review_v2_attempt",
        "hub_kv_cache",
        "self_identity",
        "member_name_sync",
        "role_gen_high_water",
    ] {
        assert_eq!(count(store, table), 0, "last_computer must clear {table}");
    }
    for table in crate::store_origin::LOCAL_TABLES {
        if *table != "move_setting" {
            assert_eq!(
                count(store, table),
                0,
                "LOCAL_TABLES must be empty: {table}"
            );
        }
    }

    // Journal is append-only history: existing rows survive and one store.adopt
    // row is appended with the exact restore payload and provenance columns.
    let journal_after = table_snapshot(store, "registry_journal");
    assert_eq!(&journal_after[..journal_before.len()], &journal_before);
    assert_eq!(journal_after.len(), journal_before.len() + 1);
    store
        .read(|c| {
            let row: (String, String, String, i64, String, String, String) = c.query_row(
                "SELECT op,actor,principal,created_at,stream,origin,payload_json FROM registry_journal ORDER BY seq DESC LIMIT 1",
                [],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )?;
            assert_eq!(row.0, "store.adopt");
            assert_eq!(row.1, "restore");
            assert_eq!(row.2, "direct");
            assert_eq!(row.3, 999);
            assert_eq!(row.4, "local");
            assert_eq!(row.5, "here");
            let payload: Value = serde_json::from_str(&row.6).unwrap();
            assert_eq!(
                payload,
                json!({"storeMachineId": OLD_MACHINE, "restoreRun": "run-1", "restoreMode": "last_computer"})
            );
            Ok(())
        })
        .unwrap();

    assert!(!store
        .journal_tail(0, 1000)
        .unwrap()
        .entries
        .iter()
        .any(|e| e.op == "store.adopt"));
    assert!(store
        .journal_tail(generation_before, 1000)
        .unwrap()
        .entries
        .is_empty());
    assert!(store
        .agent_changes(generation_before, None)
        .unwrap()
        .entries
        .is_empty());
    assert!(!store
        .agent_changes(0, Some(1000))
        .unwrap()
        .entries
        .iter()
        .any(|e| e.op == "store.adopt"));

    // Not one non-journal table contains an old path or the old machine id.
    assert_no_old_machine_cells(store);

    // Startup binds provenance to the new daemon's machine_id from HELLO_ACK.
    assert_eq!(count(store, "store_origin"), 0);
    assert_eq!(
        store
            .check_store_origin(Some(NEW_MACHINE), 1000)
            .unwrap()
            .as_deref(),
        Some(NEW_MACHINE)
    );
    assert!(!store.is_foreign());

    assert_verify_and_rebuild_preserve_every_table(store);
    assert_eq!(count(store, "store_origin"), 1);
    assert_no_old_machine_cells(store);
}

#[test]
fn computer_replacement_keep_preserves_local_authority_and_clears_the_old_fleet() {
    use crate::computer_replacement::{IncomingReplacement, ReplacementState};

    let p = populated_shared_store("replacement-kept-local-authority", false, false);
    let store = &p.store;
    let preserved = [
        "project_root",
        "root_approval",
        "root_binding",
        "workspace_root",
        "workspace_root_approval",
        "consent_grant",
        "catalog_publisher_grant",
        "project",
        "workspace",
        "user_profile",
        "catalog_install_pin",
    ];
    let before: Vec<_> = preserved.iter().map(|t| table_snapshot(store, t)).collect();
    assert!(before.iter().all(|table| !table.is_empty()));
    store
        .record_replacement_notice(Some(IncomingReplacement {
            id: "old-computer".into(),
            by: None,
            at_ms: 72,
            state: ReplacementState::Kept,
            same_key: false,
        }))
        .unwrap();
    let report = store
        .apply_replacement_kept("old-computer", 72, 100)
        .unwrap();
    assert!(report.applied);
    for (table, before) in preserved.iter().zip(before) {
        assert_eq!(
            table_snapshot(store, table),
            before,
            "keeping this computer must preserve {table}"
        );
    }
    assert_eq!(
        count(store, "role_gen_high_water"),
        1,
        "keeping this computer must preserve role_gen_high_water"
    );
    assert_eq!(
        store
            .agent_snapshot()
            .unwrap()
            .agents
            .iter()
            .filter(|a| a.status == "live")
            .count(),
        p.live_fonsos.len(),
        "keeping this computer must never retire Fonsos"
    );
    for table in [
        "hub_membership",
        "member_name",
        "member_box",
        "folder_presence",
        "catalog_default_install_fleet",
        "hub_kv_cache",
        "agent_move",
        "agent_waiting",
        "session_binding",
        "session_network",
        "self_identity",
    ] {
        assert_eq!(
            count(store, table),
            0,
            "keeping this computer must clear {table}"
        );
    }
    let reset = store
        .read(|conn| {
            conn.query_row(
                "SELECT state='disabled' AND last_applied_position=0 AND last_seen_head=0
           AND enable_parts IS NULL AND hub_log_base IS NULL AND hub_ready=0 AND enable_id IS NULL
           AND enable_snapshot_digest IS NULL AND installed_hub_id IS NULL
           AND hub_move_hold_until_ms IS NULL AND hub_move_hold_key IS NULL
           FROM identity_log_state WHERE id=1",
                [],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap();
    assert!(reset);
    assert_verify_and_rebuild_preserve_every_table(store);
    store
        .apply_replacement_restore(OLD_MACHINE, "keep-restore", true, 110)
        .unwrap();
    assert!(store.active_replacement().is_none());
    assert_eq!(count(store, "computer_replacement"), 0);
}

#[test]
fn computer_replacement_same_key_preserves_all_application_tables() {
    use crate::computer_replacement::{
        IncomingReplacement, ReplacementState, ReplacementTransition,
    };

    for prior_replace in [false, true] {
        let p = Fixture::new("replacement-same-key");
        let store = &p.store;
        register_project(store, "pj-app", "App", "ws-main", &[APP_ROOT], &[], 10);
        bind_and_approve(
            store,
            APP_ROOT,
            "pj-app",
            "epoch-app-1",
            "inc-app-1",
            None,
            20,
        );
        store
            .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
            .unwrap();
        create_assistant(store, "Ada", "create-ada", 40);
        let box_id = "ab".repeat(16);
        let (snapshot, part) = replacement_hub_snapshot(store, &box_id);
        let entry_id = part.entry_id.clone();
        store
            .install_hub_snapshot(&snapshot, &[(part, 0)], &box_id)
            .unwrap();
        assert!(store
            .backfill_hub_log_wire(1, &entry_id, &box_id, 0, b"retained snapshot")
            .unwrap());
        let mut before = snapshot_tables(store);
        before.remove("computer_replacement");
        let mut notice = IncomingReplacement {
            id: "same-key".into(),
            by: None,
            at_ms: 72,
            state: ReplacementState::Replaced,
            same_key: true,
        };
        if prior_replace {
            assert!(matches!(
                store
                    .record_replacement_notice(Some(notice.clone()))
                    .unwrap(),
                ReplacementTransition::Changed(_)
            ));
        }
        notice.state = ReplacementState::Kept;
        assert!(matches!(
            store.record_replacement_notice(Some(notice)).unwrap(),
            ReplacementTransition::NeedsSameKeyLift(_)
        ));
        assert!(
            !store
                .apply_replacement_kept("same-key", 72, 100)
                .unwrap()
                .applied
        );
        assert!(
            store
                .apply_replacement_same_key_lift("same-key", 72)
                .unwrap()
                .applied
        );
        assert!(
            !store
                .apply_replacement_same_key_lift("same-key", 72)
                .unwrap()
                .applied
        );
        assert!(!store.active_replacement().unwrap().is_fence_active());
        let mut after = snapshot_tables(store);
        after.remove("computer_replacement");
        assert_eq!(before, after);
        assert_verify_and_rebuild_preserve_every_table(store);
    }
}

fn replacement_hub_snapshot(
    store: &RegistryStore,
    box_id: &str,
) -> (
    crate::enable_state::HubSnapshot,
    crate::remote_apply::RemoteEntry,
) {
    store.begin_hub_enable(&"cd".repeat(16), box_id).unwrap();
    let plan = store.hub_enable_plan().unwrap().unwrap();
    let snapshot = serde_json::from_str(&plan.preimage).unwrap();
    let part = crate::remote_apply::RemoteEntry {
        position: 1,
        entry_id: "ef".repeat(16),
        author: box_id.into(),
        signer: "test".into(),
        key_id: "test".into(),
        envelope_version: 1,
        kind: "snapshot".into(),
        entry: plan.preimage.into_bytes(),
    };
    (snapshot, part)
}

fn different_key_keep(store: &RegistryStore) {
    use crate::computer_replacement::{IncomingReplacement, ReplacementState};
    store
        .record_replacement_notice(Some(IncomingReplacement {
            id: "other-computer".into(),
            by: None,
            at_ms: 72,
            state: ReplacementState::Kept,
            same_key: false,
        }))
        .unwrap();
    assert!(
        store
            .apply_replacement_kept("other-computer", 72, 100)
            .unwrap()
            .applied
    );
}

#[test]
fn computer_replacement_kept_rejoins_with_matching_roots_after_reopen() {
    let p = populated_shared_store("replacement-kept-rejoin", false, false);
    let source = Fixture::new("replacement-hub-snapshot");
    register_project(&source.store, "pj-web", "Web", "ws-main", &[], &[], 10);
    register_project(&source.store, "pj-new-app", "App", "ws-main", &[], &[], 11);
    source
        .store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO project_root_key VALUES('pj-new-app','label','acme/app-label',12)",
                [],
            )
        })
        .unwrap();
    let box_id = "ab".repeat(16);
    let (snapshot, part) = replacement_hub_snapshot(&source.store, &box_id);
    let descriptor = descriptor_at(
        &p.store,
        &std::path::PathBuf::from(p._fixture.dir("reopen")),
    );
    let cortexkit_store::StorageBackend::Sqlite { path } = &descriptor.backend else {
        unreachable!()
    };
    p.store
        .db
        .with_conn(|conn| conn.execute("VACUUM INTO ?1", [path]))
        .unwrap();
    let store = RegistryStore::open(&descriptor).unwrap();
    different_key_keep(&store);
    assert_eq!(store.identity_log_status().unwrap().state, "disabled");
    for table in [
        "project",
        "project_root",
        "root_approval",
        "workspace_root_approval",
    ] {
        let original = table_snapshot(&p.store, table);
        assert!(!original.is_empty(), "fixture is missing {table}");
        assert_eq!(table_snapshot(&store, table), original);
    }
    assert!(count(&store, "agent") > 0);
    assert!(store.check_enable_preconditions(1).is_err());
    assert!(!store.complete_kept_hub_rejoin(101).unwrap());
    let backup = store.backup_before_kept_rejoin().unwrap().unwrap();
    assert!(backup.exists());
    assert!(store.prepare_kept_hub_rejoin(1).unwrap());
    drop(store);

    let store = RegistryStore::open(&descriptor).unwrap();
    assert!(!store.prepare_kept_hub_rejoin(1).unwrap());
    store.check_enable_preconditions(1).unwrap();
    store
        .install_hub_snapshot(&snapshot, &[(part, 0)], &box_id)
        .unwrap();
    assert_eq!(count(&store, "project_root"), 0);
    drop(store);

    let store = RegistryStore::open(&descriptor).unwrap();
    assert!(store.complete_kept_hub_rejoin(102).unwrap());
    store.remove_kept_rejoin_backup();
    assert!(!backup.exists());
    assert!(!store.complete_kept_hub_rejoin(103).unwrap());
    store.read(|conn| {
        for (root, id, epoch) in [(APP_ROOT,"pj-new-app","epoch-app-2"), (WEB_ROOT,"pj-web","epoch-web-1")] {
            let rows = conn.query_row(
                "SELECT r.project_id,b.project_id,b.registration_epoch FROM project_root r JOIN root_binding b USING(canonical_root)
                 JOIN root_approval a USING(registration_epoch) WHERE r.canonical_root=?1",
                [root], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
            )?;
            assert_eq!(rows, (id.into(),id.into(),epoch.into()));
        }
        let workspace: String = conn.query_row("SELECT root FROM workspace_root_approval WHERE workspace_id='ws-main'", [], |r| r.get(0))?;
        assert_eq!(workspace, WORK_PARENT);
        assert!(conn.query_row("SELECT rejoin_pending=0 AND kept_journal_seq IS NULL AND rejoin_roots IS NULL AND rejoin_target_position IS NULL FROM computer_replacement", [], |r| r.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
    assert_eq!(count(&store, "project_root"), 2);
    assert_eq!(count(&store, "root_approval"), 2);
    assert_eq!(count(&store, "workspace_root_approval"), 1);
    assert_eq!(count(&store, "root_owned_remotes"), 1);
    assert_eq!(count(&store, "retired_binding"), 1);
    assert_eq!(count(&store, "agent"), 0);
    assert_eq!(
        count(&store, "role_gen_high_water"),
        count(&p.store, "role_gen_high_water"),
        "kept hub rejoin must preserve role_gen_high_water"
    );
    assert_eq!(
        count(&store, "consent_grant"),
        count(&p.store, "consent_grant")
    );
    assert_eq!(
        count(&store, "catalog_publisher_grant"),
        count(&p.store, "catalog_publisher_grant")
    );
    assert_verify_and_rebuild_preserve_every_table(&store);
}

#[test]
fn computer_replacement_kept_rejoin_does_not_discard_a_new_project() {
    let f = Fixture::new("replacement-new-project");
    different_key_keep(&f.store);
    f.store
        .register(crate::mutations::RegisterRequest {
            project_id: Some("pj-fresh".into()),
            name: "Fresh".into(),
            ..Default::default()
        })
        .unwrap();
    let before = snapshot_tables(&f.store);
    assert!(!f.store.prepare_kept_hub_rejoin(1).unwrap());
    assert_eq!(snapshot_tables(&f.store), before);
}

#[test]
fn store_restore_same_computer_preserves_paths_grants_and_audit() {
    let p = populated_shared_store("store-restore-same", false, false);
    let store = &p.store;

    let preserved = [
        "project_root",
        "root_approval",
        "root_binding",
        "retired_binding",
        "workspace_root",
        "workspace_root_approval",
        "root_owned_remotes",
        "derived_root_parent",
        "consent_grant",
        "catalog_publisher_grant",
        "agent_audit",
        "project",
        "agent",
        "project_root_key",
        "project_pack",
        "project_removal_receipt",
        "removed_project",
        "user_profile",
        "catalog_install_pin",
    ];
    let before: Vec<_> = preserved.iter().map(|t| table_snapshot(store, t)).collect();
    let generation_before = store.generation().unwrap();

    let inventory = store
        .apply_replacement_restore(OLD_MACHINE, "run-same", true, 888)
        .unwrap();
    assert_eq!(inventory.fonsos, p.live_fonsos);
    assert_eq!(inventory.projects, 3);

    for (table, before) in preserved.iter().zip(before) {
        assert_eq!(
            table_snapshot(store, table),
            before,
            "same_computer must preserve {table}"
        );
    }
    let root_count: i64 = store
        .read(|c| {
            c.query_row(
                "SELECT COUNT(*) FROM project_root WHERE canonical_root LIKE '/Users/old-alice/%'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(root_count, 3, "same_computer keeps surviving project paths");

    for table in [
        "agent_move",
        "session_binding",
        "consent_request",
        "consent_write_plan",
        "catalog_generation",
        "catalog_plan",
        "catalog_prepared",
        "hub_membership",
        "member_name",
        "member_box",
        "folder_presence",
        "catalog_default_install_fleet",
        "hub_kv_cache",
        "self_identity",
        "role_gen_high_water",
    ] {
        assert_eq!(count(store, table), 0, "same_computer must clear {table}");
    }
    for table in crate::store_origin::LOCAL_TABLES {
        if !matches!(
            *table,
            "consent_grant" | "catalog_publisher_grant" | "agent_audit" | "move_setting"
        ) {
            assert_eq!(count(store, table), 0, "same_computer LOCAL_TABLES {table}");
        }
    }

    assert_eq!(store.identity_log_status().unwrap().state, "disabled");
    assert_eq!(count(store, "store_origin"), 0);
    assert!(!store.is_foreign());
    assert!(!store.move_setting().unwrap().lid_close_moves);

    assert!(store
        .journal_tail(generation_before, 1000)
        .unwrap()
        .entries
        .is_empty());
    assert!(store
        .agent_changes(generation_before, None)
        .unwrap()
        .entries
        .is_empty());

    assert_verify_and_rebuild_preserve_every_table(store);
}

#[test]
fn store_restore_is_idempotent_and_restamps_new_machine_origin() {
    let p = populated_shared_store("store-restore-idempotent", true, false);
    let store = &p.store;

    let first = store
        .apply_replacement_restore(OLD_MACHINE, "run-1", false, 999)
        .unwrap();
    assert_verify_and_rebuild_preserve_every_table(store);
    assert_eq!(
        store
            .check_store_origin(Some(NEW_MACHINE), 1000)
            .unwrap()
            .as_deref(),
        Some(NEW_MACHINE)
    );
    assert!(!store.is_foreign());

    // A second restore (e.g. re-run of the same restore_run) must succeed with
    // identical inventory and no UNIQUE request_key or NOT NULL failures.
    let tables_after_first = snapshot_tables(store);
    let second = store
        .apply_replacement_restore(OLD_MACHINE, "run-1", false, 999)
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(count(store, "store_origin"), 0);
    assert!(!store.is_foreign());
    assert_no_old_machine_cells(store);

    let tables_after_second = snapshot_tables(store);
    for (table, rows) in &tables_after_first {
        // store_origin is intentionally wiped again by the second restore.
        if table != "registry_journal" && table != "store_origin" {
            assert_eq!(
                &tables_after_second[table], rows,
                "second run changed {table}"
            );
        }
    }
    assert_eq!(
        tables_after_second["registry_journal"].len(),
        tables_after_first["registry_journal"].len() + 1
    );

    assert_verify_and_rebuild_preserve_every_table(store);
    assert_eq!(
        store
            .check_store_origin(Some(NEW_MACHINE), 1001)
            .unwrap()
            .as_deref(),
        Some(NEW_MACHINE)
    );
    assert!(!store.is_foreign());
    assert_verify_and_rebuild_preserve_every_table(store);
}

#[test]
fn store_restore_origin_requires_a_post_adopt_local_create_and_no_fleet_history() {
    let fixture = Fixture::new("store-restore-origin");
    let store = fixture.store;
    let check = || store.check_local_fonsos_made_here_offline().unwrap();
    assert_eq!(check(), LocalOriginCheck::MadeHere(vec![]));
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let first = LiveFonso {
        agent_id: create_assistant(&store, "First", "create-first", 10),
        name: "First".into(),
    };
    assert_eq!(check(), LocalOriginCheck::MadeHere(vec![first.clone()]));
    store
        .apply_replacement_restore(OLD_MACHINE, "run-origin", false, 11)
        .unwrap();
    assert_eq!(check(), LocalOriginCheck::NotMadeHere(vec![first.clone()]));
    let second = LiveFonso {
        agent_id: create_assistant(&store, "Second", "create-second", 12),
        name: "Second".into(),
    };
    assert_eq!(check(), LocalOriginCheck::NotMadeHere(vec![first.clone()]));
    let all = store.restore_inventory().unwrap().fonsos;
    assert!(all.contains(&second));
    store.db.with_conn_fenced(|tx| {
        tx.execute("UPDATE registry_journal SET origin='log' WHERE op='agent.create' AND json_extract(payload_json, '$.entry.agent_id')=?1", [&second.agent_id])?;
        Ok(())
    }).unwrap();
    assert_eq!(check(), LocalOriginCheck::NotMadeHere(all.clone()));
    store.db.with_conn_fenced(|tx| {
        tx.execute_batch("UPDATE registry_journal SET origin='here' WHERE origin='log'; UPDATE identity_log_state SET state='enabled'")
    }).unwrap();
    assert_eq!(check(), LocalOriginCheck::NotMadeHere(all));
}

#[test]
fn store_restore_origin_accepts_local_evidence_from_before_sharing_existed() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE agent(agent_id, name, terminal_reason);
        CREATE TABLE registry_journal(seq, op, payload_json);
        INSERT INTO agent VALUES('agent_0123456789abcdef', 'Local', NULL);
        INSERT INTO registry_journal VALUES(1, 'agent.create', '{\"entry\":{\"agent_id\":\"agent_0123456789abcdef\"}}');").unwrap();
    assert_eq!(
        crate::store_restore::check_local_fonsos_made_here_offline(&conn).unwrap(),
        LocalOriginCheck::MadeHere(vec![LiveFonso {
            agent_id: "agent_0123456789abcdef".into(),
            name: "Local".into()
        }])
    );
}

#[test]
fn store_restore_here_reads_live_wal_under_an_active_writer_lease() {
    let fixture = Fixture::new("restore-here-wal");
    let store = &fixture.store;
    let data = store.store_folder();
    let path = data.join("store.db");
    let descriptor = descriptor_at(store, data);
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let fonso = LiveFonso {
        agent_id: create_assistant(store, "Local", "restore-here-create", 10),
        name: "Local".into(),
    };
    assert!(data.join("store.db-wal").exists());
    assert!(matches!(
        check_offline_restore_lease(data, &descriptor),
        Err(OfflineRestoreError::InUse)
    ));
    match inspect_offline_store_here(&path) {
        OfflineHereInspection::Local { inventory, origin } => {
            assert_eq!(inventory, store.restore_inventory().unwrap());
            assert_eq!(origin, LocalOriginCheck::MadeHere(vec![fonso.clone()]));
        }
        other => panic!("expected a local WAL snapshot, got {other:?}"),
    }
    store
        .apply_replacement_restore(OLD_MACHINE, "run-origin", false, 11)
        .unwrap();
    assert!(
        matches!(inspect_offline_store_here(&path), OfflineHereInspection::Local {
        origin: LocalOriginCheck::NotMadeHere(bad), .. } if bad == vec![fonso])
    );
    store
        .db
        .with_conn_fenced(|tx| tx.execute_batch("UPDATE identity_log_state SET state='enabled'"))
        .unwrap();
    assert!(matches!(
        inspect_offline_store_here(&path),
        OfflineHereInspection::Joined { .. }
    ));
}

#[test]
fn store_restore_here_distinguishes_missing_corrupt_and_stopped_stores() {
    let fixture = Fixture::new("restore-here-stopped");
    let data = fixture.root.join("data");
    let descriptor = descriptor_at(&fixture.store, &data);
    let path = data.join("store.db");
    assert!(matches!(
        inspect_offline_store_here(&path),
        OfflineHereInspection::Missing
    ));
    drop(RegistryStore::open(&descriptor).unwrap());
    let before = fs::read(&path).unwrap();
    assert!(
        matches!(inspect_offline_store_here(&path), OfflineHereInspection::Local {
        origin: LocalOriginCheck::MadeHere(fonsos), .. } if fonsos.is_empty())
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(!data.join("store.db-wal").exists());
    assert!(!data.join("store.db-shm").exists());
    let lone_wal = data.join("store.db-wal");
    fs::write(&lone_wal, b"unfinished WAL").unwrap();
    assert!(matches!(
        inspect_offline_store_here(&path),
        OfflineHereInspection::Unreadable(_)
    ));
    assert!(!data.join("store.db-shm").exists());
    assert_eq!(fs::read(&lone_wal).unwrap(), b"unfinished WAL");
    fs::remove_file(lone_wal).unwrap();
    fs::write(&path, [0; 128]).unwrap();
    assert!(
        matches!(inspect_offline_store_here(&path), OfflineHereInspection::Unreadable(reason) if !reason.is_empty())
    );
}

fn backup_store(fixture: &Populated) -> std::path::PathBuf {
    let backup = fixture._fixture.root.join("backup.db");
    fixture
        .store
        .db
        .with_conn(|conn| conn.execute("VACUUM INTO ?1", [backup.to_str().unwrap()]))
        .unwrap();
    backup
}

fn descriptor_at(store: &RegistryStore, dir: &Path) -> cortexkit_store::StorageDescriptor {
    cortexkit_store::StorageDescriptor {
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: dir.join("store.db").to_str().unwrap().into(),
        },
        ..store.descriptor.as_ref().clone()
    }
}

fn adoption(this_computer: bool) -> RestoreAdoption<'static> {
    RestoreAdoption {
        preserve_fleet_for: None,
        source_machine_id: OLD_MACHINE,
        restore_run: "run-stage",
        this_computer,
        now_ms: 500,
    }
}

#[test]
fn store_restore_inspection_is_immutable_and_distinguishes_failures() {
    let p = populated_shared_store("restore-inspect", false, false);
    let backup = backup_store(&p);
    let before = fs::read(&backup).unwrap();
    let inspection = inspect_store_path_readonly(&backup).unwrap();
    assert_eq!(inspection.schema_version, crate::SCHEMA_VERSION);
    assert_eq!(inspection.inventory, p.store.restore_inventory().unwrap());
    assert_eq!(
        inspection.origin,
        LocalOriginCheck::NotMadeHere(p.live_fonsos)
    );
    assert_eq!(inspection.file_bytes, before.len() as u64);
    assert_eq!(fs::read(&backup).unwrap(), before);
    for suffix in ["-wal", "-shm"] {
        assert!(!backup.with_file_name(format!("backup.db{suffix}")).exists());
    }
    let missing = backup.with_file_name("missing.db");
    assert_eq!(
        inspect_store_path_readonly(&missing),
        Err(OfflineInspectError::Missing)
    );
    let corrupt = backup.with_file_name("corrupt.db");
    fs::write(&corrupt, [0; 128]).unwrap();
    assert!(matches!(
        inspect_store_path_readonly(&corrupt),
        Err(OfflineInspectError::Corrupt(_))
    ));
    // A store ahead only by harmless steps (needed <= SCHEMA_VERSION) is readable.
    let harmless_future = backup.with_file_name("future-harmless.db");
    fs::copy(&backup, &harmless_future).unwrap();
    let newer = crate::SCHEMA_VERSION + 1;
    Connection::open(&harmless_future)
        .unwrap()
        .execute(
            "INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES (?1, ?2, 0)",
            params![crate::MIGRATION_NAMESPACE, newer],
        )
        .unwrap();
    let harmless_inspection = inspect_store_path_readonly(&harmless_future).unwrap();
    assert_eq!(harmless_inspection.schema_version, newer);

    // A store requiring a newer version refuses with UpdateRequired.
    let future = backup.with_file_name("future.db");
    fs::copy(&harmless_future, &future).unwrap();
    Connection::open(&future)
        .unwrap()
        .execute(
            "UPDATE cortexkit_schema_needed SET version = ?1 WHERE namespace = ?2",
            params![newer, crate::MIGRATION_NAMESPACE],
        )
        .unwrap();
    assert_eq!(
        inspect_store_path_readonly(&future),
        Err(OfflineInspectError::UpdateRequired {
            found: newer,
            supported: crate::SCHEMA_VERSION
        })
    );

    // An unmarked future store (no cortexkit_schema_needed table) also fails closed.
    let unmarked = backup.with_file_name("future-unmarked.db");
    fs::copy(&harmless_future, &unmarked).unwrap();
    Connection::open(&unmarked)
        .unwrap()
        .execute("DROP TABLE cortexkit_schema_needed", [])
        .unwrap();
    assert_eq!(
        inspect_store_path_readonly(&unmarked),
        Err(OfflineInspectError::UpdateRequired {
            found: newer,
            supported: crate::SCHEMA_VERSION
        })
    );
}

#[test]
fn store_restore_stages_both_adoption_modes_and_undoes_the_swap() {
    let p = populated_shared_store("restore-stage", false, false);
    let backup = backup_store(&p);
    let original = fs::read(&backup).unwrap();
    for this_computer in [false, true] {
        let data = p._fixture.root.join(format!("data-{this_computer}"));
        let undo = p._fixture.root.join(format!("undo-{this_computer}"));
        fs::create_dir(&undo).unwrap();
        let descriptor = descriptor_at(&p.store, &data);
        let old = if this_computer {
            drop(RegistryStore::open(&descriptor).unwrap());
            assert!(!data.join("store.db-wal").exists());
            assert!(!data.join("store.db-shm").exists());
            for entry in ["catalog", "session-moves"] {
                fs::create_dir(data.join(entry)).unwrap();
                fs::write(data.join(entry).join("previous"), entry).unwrap();
            }
            fs::create_dir(data.join(PLAN_FACTS_FOLDER)).unwrap();
            fs::write(
                data.join(PLAN_FACTS_FOLDER).join("plan-facts.json"),
                br#"{"v":1}"#,
            )
            .unwrap();
            fs::write(
                data.join("restore-undone.json"),
                br#"{"v":1,"restore_run":"earlier-restore"}"#,
            )
            .unwrap();
            Some(fs::read(data.join("store.db")).unwrap())
        } else {
            None
        };
        let mut progress = Vec::new();
        let inventory = stage_and_adopt_backup_store(
            &backup,
            &data,
            &undo,
            &descriptor,
            adoption(this_computer),
            Some(&mut |done, total| progress.push((done, total))),
        )
        .unwrap();
        assert_eq!(progress.first(), Some(&(0, original.len() as u64)));
        assert_eq!(
            progress.last(),
            Some(&(original.len() as u64, original.len() as u64))
        );
        assert_eq!(fs::read(&backup).unwrap(), original);
        assert_eq!(inventory.fonsos, p.live_fonsos);
        assert_eq!(inventory.folder_backed_projects, 3);
        assert!(fs::read_dir(data.join("catalog")).unwrap().next().is_none());
        assert!(!data.join("store.db.restore-staging").exists());
        assert!(!data.join(PLAN_FACTS_FOLDER).exists());
        assert_eq!(read_restore_undone(&data).unwrap(), None);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(data.join("store.db"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let store = RegistryStore::open(&descriptor).unwrap();
        assert_eq!(
            store.pending_restore_hub_start().unwrap().as_deref(),
            Some(adoption(this_computer).restore_run)
        );
        assert!(store.verify().unwrap().ok);
        assert_eq!(
            count(&store, "project_root"),
            if this_computer { 3 } else { 0 }
        );
        assert_eq!(count(&store, "consent_grant"), i64::from(this_computer));
        drop(store);
        let newer = fs::read(data.join("store.db")).unwrap();
        fs::write(data.join("engram-catalog.json"), b"new catalog").unwrap();
        fs::create_dir(data.join(PLAN_FACTS_FOLDER)).unwrap();
        let facts_path = Path::new(PLAN_FACTS_FOLDER).join("plan-facts.json");
        fs::write(data.join(&facts_path), br#"{"v":1,"other":true}"#).unwrap();
        if let Some(old) = &old {
            assert_eq!(fs::read(undo.join("store.db")).unwrap(), *old);
        }
        assert_eq!(
            undo_restore_swap(&data, &undo, &descriptor).unwrap(),
            UndoOutcome::Undone
        );
        if let Some(old) = old {
            assert_eq!(
                read_restore_undone(&data).unwrap().as_deref(),
                Some(adoption(this_computer).restore_run)
            );
            assert_eq!(fs::read(data.join("store.db")).unwrap(), old);
            assert_eq!(fs::read(data.join(&facts_path)).unwrap(), br#"{"v":1}"#);
            for entry in ["catalog", "session-moves"] {
                assert_eq!(
                    fs::read_to_string(data.join(entry).join("previous")).unwrap(),
                    entry
                );
            }
        } else {
            for entry in ["store.db", "catalog", "session-moves", PLAN_FACTS_FOLDER] {
                assert!(!data.join(entry).exists());
            }
        }
        assert_eq!(
            undo_restore_swap(&data, &undo, &descriptor).unwrap(),
            UndoOutcome::Nothing
        );
        assert_eq!(fs::read(undo.join("taken-back/store.db")).unwrap(), newer);
        assert_eq!(
            fs::read(undo.join("taken-back").join(&facts_path)).unwrap(),
            br#"{"v":1,"other":true}"#
        );
        assert_eq!(
            fs::read(undo.join("taken-back/engram-catalog.json")).unwrap(),
            b"new catalog"
        );
    }
}

#[test]
fn store_restore_undo_knows_a_restore_that_an_older_version_made() {
    let p = populated_shared_store("restore-older-undo", false, false);
    let backup = backup_store(&p);
    for readable in [true, false] {
        let data = p._fixture.root.join(format!("older-data-{readable}"));
        let undo = p._fixture.root.join(format!("older-undo-{readable}"));
        fs::create_dir(&undo).unwrap();
        let descriptor = descriptor_at(&p.store, &data);
        drop(RegistryStore::open(&descriptor).unwrap());
        stage_and_adopt_backup_store(&backup, &data, &undo, &descriptor, adoption(false), None)
            .unwrap();
        let marker = undo.join("undo-marker.json");
        let mut written: Value = serde_json::from_slice(&fs::read(&marker).unwrap()).unwrap();
        written.as_object_mut().unwrap().remove("restore_run");
        fs::write(&marker, written.to_string()).unwrap();
        if !readable {
            fs::write(data.join("store.db"), b"damaged").unwrap();
        }
        assert_eq!(
            undo_restore_swap(&data, &undo, &descriptor).unwrap(),
            UndoOutcome::Undone
        );
        assert_eq!(
            read_restore_undone(&data).unwrap().as_deref(),
            readable.then_some(adoption(false).restore_run)
        );
    }
}

#[test]
fn store_restore_undo_leaves_empty_and_unmoved_crash_entries_alone() {
    let fixture = Fixture::new("restore-crash");
    let data = fixture.root.join("data");
    let undo = fixture.root.join("undo");
    let descriptor = descriptor_at(&fixture.store, &data);
    fs::create_dir(&data).unwrap();
    fs::create_dir(&undo).unwrap();
    fs::write(data.join("store.db"), b"not opened by undo").unwrap();
    fs::write(data.join("store.db.restore-staging"), b"staging").unwrap();
    fs::create_dir(data.join("catalog")).unwrap();
    fs::write(data.join("catalog/previous"), b"unmoved").unwrap();
    assert_eq!(
        undo_restore_swap(&data, &undo, &descriptor).unwrap(),
        UndoOutcome::Nothing
    );
    assert!(data.join("store.db.restore-staging").exists());

    fs::rename(data.join("store.db"), undo.join("store.db")).unwrap();
    fs::write(
        undo.join("undo-marker.json"),
        br#"{"had_live_files":true,"moved":["store.db","catalog"],"undone":false}"#,
    )
    .unwrap();
    assert_eq!(
        undo_restore_swap(&data, &undo, &descriptor).unwrap(),
        UndoOutcome::Undone
    );
    assert_eq!(
        fs::read(data.join("store.db")).unwrap(),
        b"not opened by undo"
    );
    assert_eq!(fs::read(data.join("catalog/previous")).unwrap(), b"unmoved");
    assert!(!data.join("store.db.restore-staging").exists());
    assert_eq!(
        undo_restore_swap(&data, &undo, &descriptor).unwrap(),
        UndoOutcome::Nothing
    );

    fs::remove_file(undo.join("undo-marker.json")).unwrap();
    fs::rename(data.join("store.db"), undo.join("store.db")).unwrap();
    assert_eq!(
        undo_restore_swap(&data, &undo, &descriptor).unwrap(),
        UndoOutcome::Undone
    );
    assert_eq!(
        fs::read(data.join("store.db")).unwrap(),
        b"not opened by undo"
    );
    assert!(data.join("catalog/previous").exists());
}

#[test]
fn store_restore_refuses_live_sidecars_or_an_active_lease() {
    let p = populated_shared_store("restore-in-use", false, false);
    let backup = backup_store(&p);
    let data = p._fixture.root.join("data");
    let undo = p._fixture.root.join("undo");
    let descriptor = descriptor_at(&p.store, &data);
    fs::create_dir(&data).unwrap();
    fs::create_dir(&undo).unwrap();
    let stage =
        || stage_and_adopt_backup_store(&backup, &data, &undo, &descriptor, adoption(false), None);
    for name in ["store.db-wal", "store.db-shm"] {
        fs::write(data.join(name), b"writer").unwrap();
        assert!(matches!(stage(), Err(OfflineRestoreError::InUse)));
        assert_eq!(fs::read(data.join(name)).unwrap(), b"writer");
        fs::remove_file(data.join(name)).unwrap();
    }
    let held = cortexkit_store::acquire_store_lease(&descriptor).unwrap();
    assert!(matches!(stage(), Err(OfflineRestoreError::InUse)));
    drop(held);
    assert!(fs::read_dir(&undo).unwrap().next().is_none());
    assert!(!data.join("store.db.restore-staging").exists());
    assert!(!data.join("store.db").exists());
}

#[test]
fn store_restore_drains_stopped_wal_sidecars_and_preserves_wal_data_in_undo() {
    let p = populated_shared_store("restore-stopped-wal", false, false);
    let backup = backup_store(&p);
    let data = p._fixture.root.join("data");
    let undo = p._fixture.root.join("undo");
    let descriptor = descriptor_at(&p.store, &data);
    fs::create_dir(&undo).unwrap();

    // Create a local store in WAL mode, pin a read snapshot so a committed
    // Fonso stays in `store.db-wal`, then snapshot the three files to simulate
    // a stopped/killed module that exited without closing SQLite.
    let live_dir = p._fixture.root.join("live-source");
    let live_descriptor = descriptor_at(&p.store, &live_dir);
    let live_store = RegistryStore::open(&live_descriptor).unwrap();
    live_store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    let pin = rusqlite::Connection::open_with_flags(
        live_dir.join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    pin.execute_batch("BEGIN; SELECT COUNT(*) FROM project;")
        .unwrap();
    let wal_agent_id = create_assistant(&live_store, "WAL-ONLY", "rk-wal-only", 1_700_000_000_000);

    fs::create_dir(&data).unwrap();
    for name in ["store.db", "store.db-wal", "store.db-shm"] {
        fs::copy(live_dir.join(name), data.join(name)).unwrap();
    }
    assert!(data.join("store.db-wal").metadata().unwrap().len() > 0);
    drop(pin);
    drop(live_store);

    let mut saw_wal_fonso = false;
    stage_and_adopt_backup_store_guarded(
        &backup,
        &data,
        &undo,
        &descriptor,
        adoption(false),
        None,
        |inspection| {
            if let OfflineHereInspection::Local { inventory, .. } = inspection {
                saw_wal_fonso = inventory.fonsos.iter().any(|f| f.agent_id == wal_agent_id);
            }
            true
        },
    )
    .unwrap();
    assert!(
        saw_wal_fonso,
        "uncheckpointed WAL rows must be folded into store.db before authorization"
    );
    assert!(!data.join("store.db-wal").exists());
    assert!(!data.join("store.db-shm").exists());

    assert_eq!(
        undo_restore_swap(&data, &undo, &descriptor).unwrap(),
        UndoOutcome::Undone
    );
    let restored_local = inspect_offline_store_here(&data.join("store.db"));
    match restored_local {
        OfflineHereInspection::Local { inventory, .. } => {
            assert!(
                inventory.fonsos.iter().any(|f| f.agent_id == wal_agent_id),
                "undo must preserve the Fonso that had only been in store.db-wal"
            );
        }
        other => panic!("expected local store after undo, got {other:?}"),
    }
}

#[test]
fn store_restore_refuses_in_use_when_unleased_sqlite_connection_holds_live_db() {
    let p = populated_shared_store("restore-unleased-sqlite", false, false);
    let backup = backup_store(&p);
    let data = p._fixture.root.join("data");
    let undo = p._fixture.root.join("undo");
    let descriptor = descriptor_at(&p.store, &data);
    fs::create_dir(&undo).unwrap();

    // Open and close once so store.db exists in WAL mode, then hold only a raw
    // SQLite WAL connection (no store lease).
    drop(RegistryStore::open(&descriptor).unwrap());
    let reader = rusqlite::Connection::open_with_flags(
        data.join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    reader
        .execute_batch("BEGIN; SELECT COUNT(*) FROM project;")
        .unwrap();
    assert!(matches!(
        stage_and_adopt_backup_store(&backup, &data, &undo, &descriptor, adoption(false), None),
        Err(OfflineRestoreError::InUse)
    ));

    // Even an idle open WAL connection still holds the shared-memory lock so SQLite
    // keeps the sidecars and placement refuses InUse.
    reader.execute_batch("COMMIT;").unwrap();
    assert!(matches!(
        stage_and_adopt_backup_store(&backup, &data, &undo, &descriptor, adoption(false), None),
        Err(OfflineRestoreError::InUse)
    ));

    drop(reader);
    stage_and_adopt_backup_store(&backup, &data, &undo, &descriptor, adoption(false), None)
        .unwrap();
}

#[test]
fn store_restore_guard_authorizes_under_the_lease_before_changing_either_store() {
    let p = populated_shared_store("restore-guard", false, false);
    let backup = backup_store(&p);
    let data = p._fixture.root.join("data");
    let undo = p._fixture.root.join("undo");
    let descriptor = descriptor_at(&p.store, &data);
    fs::create_dir(&undo).unwrap();
    drop(RegistryStore::open(&descriptor).unwrap());
    let original = fs::read(data.join("store.db")).unwrap();
    let mut checked = false;
    let result = stage_and_adopt_backup_store_guarded(
        &backup,
        &data,
        &undo,
        &descriptor,
        adoption(false),
        None,
        |inspection| {
            assert!(matches!(inspection, OfflineHereInspection::Local { .. }));
            assert!(matches!(
                check_offline_restore_lease(&data, &descriptor),
                Err(OfflineRestoreError::InUse)
            ));
            checked = true;
            false
        },
    );
    assert!(matches!(
        result,
        Err(OfflineRestoreError::DestinationRefused)
    ));
    assert!(checked);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);
    assert!(!data.join("store.db.restore-staging").exists());
    assert!(fs::read_dir(undo).unwrap().next().is_none());
}

#[test]
fn store_restore_migrates_the_staged_copy_without_upgrading_the_backup() {
    let fixture = Fixture::new("restore-migrate-copy");
    let source = fixture.root.join("source");
    let data = fixture.root.join("data");
    let undo = fixture.root.join("undo");
    fs::create_dir(&undo).unwrap();
    let previous_chain = &crate::MIGRATIONS[..crate::MIGRATIONS.len() - 1];
    let previous = previous_chain.last().unwrap().version;
    drop(
        RegistryStore::open_with_migrations(
            &descriptor_at(&fixture.store, &source),
            previous_chain,
        )
        .unwrap(),
    );
    let backup = source.join("store.db");
    let before = fs::read(&backup).unwrap();
    assert_eq!(
        inspect_store_path_readonly(&backup).unwrap().schema_version,
        previous
    );
    stage_and_adopt_backup_store(
        &backup,
        &data,
        &undo,
        &descriptor_at(&fixture.store, &data),
        adoption(false),
        None,
    )
    .unwrap();
    assert_eq!(
        inspect_store_path_readonly(&data.join("store.db"))
            .unwrap()
            .schema_version,
        crate::SCHEMA_VERSION
    );
    assert_eq!(fs::read(&backup).unwrap(), before);
}

#[test]
fn store_restore_verification_failure_never_moves_live_entries() {
    let p = populated_shared_store("restore-verify-failure", false, false);
    let backup = backup_store(&p);
    Connection::open(&backup)
        .unwrap()
        .execute("UPDATE agent SET name='Unjournaled'", [])
        .unwrap();
    let data = p._fixture.root.join("data");
    let undo = p._fixture.root.join("undo");
    let descriptor = descriptor_at(&p.store, &data);
    fs::create_dir(&data).unwrap();
    fs::create_dir(&undo).unwrap();
    fs::write(data.join("store.db"), b"original bytes").unwrap();
    assert!(matches!(
        stage_and_adopt_backup_store(&backup, &data, &undo, &descriptor, adoption(false), None),
        Err(OfflineRestoreError::ReplayMismatch)
    ));
    assert_eq!(fs::read(data.join("store.db")).unwrap(), b"original bytes");
    assert!(fs::read_dir(&undo).unwrap().next().is_none());
    assert!(fs::read_dir(&data).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .contains("restore-staging")));
}
