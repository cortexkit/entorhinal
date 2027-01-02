use super::*;

fn row(i: u8, value: u8) -> VerifiedRecoveryRecord {
    VerifiedRecoveryRecord {
        key: format!("recovery.hold.{i}.signer"),
        kind: "hold",
        incident_id: i.to_string(),
        recovery_id: None,
        signer: "signer".into(),
        page_index: None,
        envelope: vec![value],
        body_sha256: format!("{value:064x}"),
    }
}

#[test]
fn hub_recovery_migration_limits_incidents_and_keeps_first_verified_bytes() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE identity_log_state(id INTEGER PRIMARY KEY); INSERT INTO identity_log_state VALUES(1);").unwrap();
    db.execute_batch(V86_HUB_RECOVERY).unwrap();
    db.execute_batch(V88_HUB_RECOVERY_DELIVERY).unwrap();
    db.execute_batch("CREATE TABLE hub_leave_reservation(id INTEGER); CREATE TABLE hub_leave_receipt(id INTEGER);").unwrap();
    db.execute_batch(crate::hub_reconcile::V89_RECONCILE_FENCE)
        .unwrap();
    let tx = db.transaction().unwrap();
    save_intents(
        &tx,
        &[RecoveryIntent {
            row: row(0, 7),
            body: vec![0],
            hub_id: "hub".into(),
            fleet_id: "fleet".into(),
        }],
    )
    .unwrap();
    assert!(stored(&tx, &row(0, 7).key).unwrap().is_none());
    assert_eq!(
        save(&tx, &row(0, 7), false).unwrap(),
        RecordOutcome::Stored(vec![7])
    );
    assert_eq!(
        save(&tx, &row(0, 7), false).unwrap(),
        RecordOutcome::Stored(vec![7])
    );
    assert_eq!(
        save(&tx, &row(0, 8), false).unwrap(),
        RecordOutcome::Conflict
    );
    for i in 1..8 {
        assert_eq!(
            save(&tx, &row(i, i), true).unwrap(),
            RecordOutcome::Stored(vec![i])
        );
    }
    assert_eq!(
        save(&tx, &row(8, 8), true).unwrap(),
        RecordOutcome::Capacity
    );
    assert_eq!(
        tx.query_row::<i64, _, _>(
            "SELECT recovery_revision FROM identity_log_state",
            [],
            |r| r.get(0)
        )
        .unwrap(),
        8
    );
    assert_eq!(
        stored(&tx, &row(0, 7).key).unwrap(),
        Some(StoredRecoveryRecord::Verified {
            envelope: vec![7],
            body_sha256: row(0, 7).body_sha256
        })
    );
    assert_eq!(
        save(&tx, &row(0, 8), true).unwrap(),
        RecordOutcome::Conflict
    );
    assert_eq!(
        stored(&tx, &row(0, 7).key).unwrap(),
        Some(StoredRecoveryRecord::Conflict)
    );
    clear(&tx).unwrap();
    assert_eq!(
        tx.query_row::<i64, _, _>("SELECT count(*) FROM hub_recovery_record", [], |r| r.get(0))
            .unwrap(),
        0
    );
}
