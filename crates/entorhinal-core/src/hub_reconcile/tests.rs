use super::*;
use crate::mutations::tests::Fixture;

fn detect(store: &RegistryStore, cause: Cause) -> Incident {
    store.db.with_conn_fenced(|tx| tx.execute(
        "UPDATE identity_log_state SET state='enabled',hub_log_base=0,installed_hub_id='hub',last_applied_position=3 WHERE id=1", [],
    )).unwrap();
    store
        .record_hub_reconcile_incident(
            &store.reconcile_installed_log().unwrap().unwrap(),
            &IncidentIdentity {
                incident_id: crate::hub_leave::new_id().unwrap(),
                fleet_id: "fleet".into(),
                hub_id: "hub".into(),
                origin: "ab".repeat(16),
            },
            cause,
            123,
            Some(2),
        )
        .unwrap()
        .unwrap()
}

#[test]
fn hub_reconcile_records_compared_hub_without_committing_the_move() {
    let fixture = Fixture::new("reconcile-compared-hub");
    let store = &fixture.store;
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0,
          installed_hub_id='origin',last_applied_position=3 WHERE id=1;",
            )
        })
        .unwrap();
    let checked = store.reconcile_installed_log().unwrap().unwrap();
    let identity = IncidentIdentity {
        incident_id: "ab".repeat(16),
        fleet_id: "fleet".into(),
        hub_id: "surviving".into(),
        origin: "cd".repeat(16),
    };
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch("UPDATE identity_log_state SET last_applied_position=4 WHERE id=1;")
        })
        .unwrap();
    assert!(store
        .record_hub_reconcile_incident(&checked, &identity, Cause::ListsParted, 0, Some(4))
        .unwrap()
        .is_none());
    let checked = store.reconcile_installed_log().unwrap().unwrap();
    let incident = store
        .record_hub_reconcile_incident(&checked, &identity, Cause::ListsParted, 1, Some(4))
        .unwrap()
        .unwrap();
    assert_eq!(incident.identity.hub_id, "surviving");
    assert_eq!(store.installed_hub_id().unwrap().as_deref(), Some("origin"));
}

fn checkpoint(store: &RegistryStore, open: &Incident) -> PendingReconcile {
    let digest = "ad".repeat(32);
    PendingReconcile {
        incident_id: open.identity.incident_id.clone(),
        fleet_id: open.identity.fleet_id.clone(),
        hub_id: open.identity.hub_id.clone(),
        report_digest: digest.clone(),
        common_prefix: 2,
        target_hub_head: 2,
        target_tip_sha256: "bf".repeat(32),
        backup_path: store.preserve_pre_reconcile_backup(100, &digest).unwrap(),
        plan: json!({"choices":{"entry":"leave_untouched"}, "roots": ["/here"]}),
        step: 0,
    }
}

#[test]
fn hub_reconcile_migration_backfills_a_v81_checkpoint() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(V81_HUB_RECONCILE).unwrap();
    conn.execute_batch(
        "INSERT INTO hub_reconcile_incident VALUES
           (1,'incident','fleet','hub','computer','hub_log_gap',1,5,4,1,'recovery','[]',1);
         INSERT INTO pending_reconcile VALUES
           (1,'incident','fleet','hub','report',2,4,'tip','backup',
            '{\"entries\":[[\"a\",{}],[\"b\",{}]],\"outcomes\":{\"a\":{}}}',1);",
    )
    .unwrap();
    conn.execute_batch(V82_HUB_RECONCILE_STATUS).unwrap();
    let status: (String, String, String, i64, i64) = conn
        .query_row(
            "SELECT incident_id,recovery_id,phase,done,total FROM hub_reconcile_status",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap();
    assert_eq!(
        status,
        (
            "incident".into(),
            "recovery".into(),
            "replay_local".into(),
            2,
            4
        )
    );
}

#[test]
fn hub_reconcile_keeps_backup_and_preserves_signed_floors_and_surviving_sessions() {
    let fixture = Fixture::new("hub-reconcile-reset");
    let store = &fixture.store;
    let open = detect(store, Cause::HubLogGap);
    store.db.with_conn_fenced(|tx| tx.execute_batch(
        "INSERT INTO store_origin VALUES('original',99);
         INSERT INTO role_gen_high_water VALUES('executive',13);
         INSERT INTO hub_committed_epoch VALUES(1,x'abc0','{\"e\":4}');
         INSERT INTO hub_held_epoch VALUES(4,'mint','mint');
         INSERT INTO project(project_id,name,implicit,created_at,updated_at) VALUES('pj-1','Lost Project',0,1,1);
         INSERT INTO session_binding(ref_kind,ref,agent_id,project_root,registered_by,registered_at_ms)
             VALUES('body','keep','survivor','/here','host',41),('body','discard','lost','/else','host',42);
         INSERT INTO session_network VALUES('body','keep','yes',43),('body','discard','no',44);",
    )).unwrap();
    let saved = checkpoint(store, &open);
    assert!(store
        .reset_for_reconcile(&saved, &["survivor".into()])
        .is_err());
    assert!(store.pending_hub_reconcile().unwrap().is_none());
    store.record_hold_acknowledged(&saved.incident_id).unwrap();
    store
        .record_start_plan(&saved.incident_id, "recovery", &[])
        .unwrap();
    assert!(store
        .reset_for_reconcile(&saved, &["survivor".into()])
        .is_err());
    store
        .record_start_acknowledged(&saved.incident_id, "recovery", &[])
        .unwrap();
    store
        .reset_for_reconcile(&saved, &["survivor".into()])
        .unwrap();
    assert_eq!(store.pending_hub_reconcile().unwrap(), Some(saved.clone()));
    let running = store.hub_reconcile_status().unwrap().unwrap();
    assert_eq!(running.recovery_id.as_deref(), Some("recovery"));
    assert_eq!(running.phase.as_deref(), Some("replay_hub"));
    assert_eq!((running.done, running.total), (0, 2));
    store
        .advance_hub_reconcile(&saved.incident_id, 0, 1)
        .unwrap();
    assert!(store
        .advance_hub_reconcile(&saved.incident_id, 0, 2)
        .is_err());
    assert!(store
        .advance_hub_reconcile(&saved.incident_id, 1, 0)
        .is_err());
    assert_eq!(store.pending_hub_reconcile().unwrap().unwrap().step, 1);
    let local = store.hub_reconcile_status().unwrap().unwrap();
    assert_eq!(local.phase.as_deref(), Some("replay_local"));
    assert_eq!(local.done, 1);
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        0
    );
    assert!(store.hub_log_base().unwrap().is_none());
    assert!(store.db.with_conn_fenced(crate::hub_join::reset).is_err());
    assert_eq!(
        store
            .read(|conn| conn.query_row(
                "SELECT (SELECT gen FROM role_gen_high_water WHERE role='executive'),
            (SELECT machine_id FROM store_origin), (SELECT epoch FROM hub_held_epoch),
            (SELECT json_extract(body,'$.e') FROM hub_committed_epoch),
            (SELECT count(*) FROM project), (SELECT count(*) FROM session_binding),
            (SELECT count(*) FROM session_network),
            (SELECT network FROM session_network WHERE ref='keep' AND since_ms=43),
            (SELECT project_root FROM session_binding WHERE ref='keep' AND registered_at_ms=41)",
                [],
                |r| Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, i64>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, String>(8)?
                )),
            ))
            .unwrap(),
        (
            13,
            "original".into(),
            4,
            4,
            0,
            1,
            1,
            "yes".into(),
            "/here".into()
        )
    );

    store.clear_incident_if_started(&saved.incident_id).unwrap();
    assert!(store.pending_hub_reconcile().unwrap().is_none());
    let completed = store.hub_reconcile_status().unwrap().unwrap();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.done, 2);
    assert_eq!(completed.renamed, Some(json!([])));
    let backup = Connection::open_with_flags(
        &saved.backup_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(
        backup
            .query_row(
                "SELECT name FROM project WHERE project_id='pj-1'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "Lost Project"
    );
    assert_eq!(
        backup
            .query_row("SELECT count(*) FROM session_network", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn hub_reconcile_cannot_clear_incident_without_both_permission_acknowledgments() {
    let fixture = Fixture::new("hub-reconcile-ack");
    let store = &fixture.store;
    let first = detect(store, Cause::ListsParted);
    assert_eq!(first, detect(store, Cause::HubLogGap));
    let id = first.identity.incident_id;
    assert!(store.clear_incident_if_started(&id).is_err());
    assert!(store.record_start_acknowledged(&id, "early", &[]).is_err());
    // Neither flag on its own is enough, even if a future caller persists the
    // acknowledgments out of order.
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE hub_reconcile_incident SET start_acknowledged=1", [])
        })
        .unwrap();
    assert!(store.clear_incident_if_started(&id).is_err());
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute("UPDATE hub_reconcile_incident SET start_acknowledged=0", [])
        })
        .unwrap();
    assert!(store.record_hold_acknowledged("another-incident").is_err());
    store.record_hold_acknowledged(&id).unwrap();
    assert!(store.clear_incident_if_started(&id).is_err());
    assert!(store
        .record_start_acknowledged(&id, "recovery", &[])
        .is_err());
    let witnesses = ["ab".repeat(16)];
    store
        .record_start_plan(&id, "recovery", &witnesses)
        .unwrap();
    store
        .record_start_plan(&id, "recovery", &witnesses)
        .unwrap();
    let planned = store.hub_reconcile_incident().unwrap().unwrap();
    assert_eq!(planned.recovery_id.as_deref(), Some("recovery"));
    assert_eq!(planned.witnesses_json, Some(json!(witnesses)));
    assert!(!planned.start_acknowledged);
    for (recovery_id, witness_list) in [("other", witnesses.as_slice()), ("recovery", &[])] {
        assert!(
            matches!(store.record_start_plan(&id, recovery_id, witness_list),
            Err(RegistryError::Domain { code, .. }) if code == "recovery_conflict")
        );
    }
    assert!(store
        .record_start_acknowledged(&id, "recovery", &[])
        .is_err());
    store
        .record_start_acknowledged(&id, "recovery", &witnesses)
        .unwrap();
    store
        .record_start_plan(&id, "recovery", &witnesses)
        .unwrap();
    assert!(
        store
            .hub_reconcile_incident()
            .unwrap()
            .unwrap()
            .start_acknowledged
    );
    store.clear_incident_if_started(&id).unwrap();
    assert!(store.hub_reconcile_incident().unwrap().is_none());
}

#[test]
fn hub_reconcile_validates_blockers_explicit_choices_and_live_digest() {
    let mut report = json!({"report_digest":"current","blockers":[{"kind":"member_removed_reopened"}],
        "items":[{"entry_id":"lost","category":"own_destructive","default_action":"require_choice"}]});
    fn code(result: Result<(), RegistryError>) -> String {
        let RegistryError::Domain { code, .. } = result.unwrap_err() else {
            panic!("expected a refusal")
        };
        code
    }
    let empty = BTreeMap::new();
    assert_eq!(
        code(validate_choices("old", &report, &empty)),
        "reconcile_report_stale"
    );
    assert_eq!(
        code(validate_choices("current", &report, &empty)),
        "reconcile_blocked"
    );
    report["blockers"] = json!([]);
    assert_eq!(
        code(validate_choices("current", &report, &empty)),
        "reconcile_choice_required"
    );
    for choice in [Choice::ApplyAgain, Choice::LeaveUntouched] {
        validate_choices(
            "current",
            &report,
            &BTreeMap::from([("lost".into(), choice)]),
        )
        .unwrap();
    }
    assert_eq!(
        code(validate_choices(
            "current",
            &report,
            &BTreeMap::from([("lost".into(), Choice::Carry)])
        )),
        "reconcile_choice_required"
    );
}

#[test]
fn hub_reconcile_canonical_pending_rows_bind_content_and_identity_not_count() {
    let fixture = Fixture::new("hub-reconcile-pending");
    let store = &fixture.store;
    detect(store, Cause::HubLogGap);
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "UPDATE identity_log_state SET last_applied_position=0;
         INSERT INTO pending_entry VALUES('a',1);
         INSERT INTO hub_attempt(request_key,params_digest,key,expected,value,step,continuation)
         VALUES('request','digest','key',0,x'01','write','{\"a\":1,\"b\":2}');",
            )
        })
        .unwrap();
    let snapshot = || store.reconcile_local_history().unwrap().unwrap().pending;
    let before = snapshot();
    store
        .db
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE hub_attempt SET continuation=?1",
                ["{\"b\":2, \"a\":1}"],
            )
        })
        .unwrap();
    assert_eq!(snapshot(), before);
    store
        .db
        .with_conn_fenced(|tx| tx.execute("UPDATE hub_attempt SET value=x'02'", []))
        .unwrap();
    let changed = snapshot();
    assert_ne!(report_digest(&changed), report_digest(&before));
    store
        .db
        .with_conn_fenced(|tx| tx.execute("UPDATE pending_entry SET entry_id='b'", []))
        .unwrap();
    assert_ne!(report_digest(&snapshot()), report_digest(&changed));
}
