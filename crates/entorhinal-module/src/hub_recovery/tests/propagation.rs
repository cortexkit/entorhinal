use entorhinal_core::hub_recovery::RecoveryWork;

use super::*;
use crate::hub_reconcile::callosum::{
    HoldOutcome, PermissionRecoveryClient, PermissionRecoveryStatus,
};

pub(super) fn sample() -> Value {
    json!({"incident_id":"1".repeat(32),"recovery_id":"2".repeat(64),
        "fleet_id":"0102030405060708090a0b0c0d0e0f10",
        "hub_id":"abcdef0102030405abcdef0102030405abcdef0102030405abcdef0102030405"})
}

pub(super) fn service<'a>(
    f: &'a Fixture,
    signer: &'a dyn cortexkit_claustrum_client::CredentialResolver,
) -> Service<'a> {
    Service {
        sql: f.sql.clone(),
        snapshot: f.sql.test_store().hub_recovery_snapshot().unwrap(),
        membership: &f.member,
        signer,
        vault: &f.keys.keys,
        machine: f.own,
        bucket: None,
        deadline: Instant::now() + Duration::from_secs(10),
    }
}

#[derive(Default)]
struct ConnectedDevices {
    calls: Mutex<Vec<(bool, IncidentIdentity)>>,
    pending: AtomicBool,
}

#[async_trait::async_trait]
impl PermissionRecoveryClient for ConnectedDevices {
    async fn advertises_permission_recovery(&self, _: Instant) -> Result<bool, HandlerError> {
        Ok(true)
    }
    async fn hold(&self, id: &IncidentIdentity, _: Instant) -> Result<HoldOutcome, HandlerError> {
        self.calls.lock().unwrap().push((false, id.clone()));
        if self.pending.swap(false, Ordering::Relaxed) {
            Ok(HoldOutcome::GuardsPending { modules: None })
        } else {
            Ok(HoldOutcome::Held)
        }
    }
    async fn start(
        &self,
        id: &IncidentIdentity,
        _: &str,
        witnesses: &[String],
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        assert_eq!(witnesses, [A, B]);
        self.calls.lock().unwrap().push((true, id.clone()));
        Ok(HoldOutcome::Held)
    }
    async fn status(
        &self,
        _: &str,
        _: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        Ok(None)
    }
}

fn work(f: &Fixture, own: &str) -> Vec<RecoveryWork> {
    f.sql.test_store().hub_recovery_work(own, "").unwrap()
}

#[tokio::test]
async fn hub_recovery_propagates_saved_hold_after_power_cut_and_resumes_remote_handoff() {
    let origin = Fixture::new("hub-recovery-origin-power-cut", &sample(), A, B);
    let (hold, start) = origin.start_bodies([Some(0), Some(0)]);
    let client = ConnectedDevices::default();
    let signer = ClaustrumCredentialResolver::with_target(origin.other_keys.clone(), 0);
    let store = origin.sql.test_store();
    store
        .record_hub_reconcile_incident(
            &store.reconcile_installed_log().unwrap().unwrap(),
            &origin.identity,
            entorhinal_core::hub_reconcile::Cause::HubLogGap,
            1,
            Some(11),
        )
        .unwrap();
    store
        .save_hub_recovery_intent(
            &origin.identity.hub_id,
            &origin.identity.fleet_id,
            hold_intent(&origin.identity).unwrap(),
        )
        .unwrap();
    drop(store);
    let mut origin_service = service(&origin, &signer);
    origin_service.machine = B;
    origin_service.sign_origin(hold, 0).await.unwrap();
    let original = work(&origin, B).pop().unwrap();
    origin.hub.0.lock().unwrap().cut = Some(Cut::Before);
    assert_eq!(
        origin_service
            .drive_work(original, &client, Some(&origin.hub))
            .await
            .unwrap_err()
            .code,
        "hub_not_ready"
    );
    assert!(origin.hub.0.lock().unwrap().values.is_empty());
    origin.restart();
    let queued = work(&origin, B).pop().unwrap();
    let (key, bytes) = (queued.key.clone(), queued.envelope.clone());
    origin_service
        .drive_work(queued, &client, Some(&origin.hub))
        .await
        .unwrap();
    assert_eq!(origin.hub.0.lock().unwrap().values[&key], bytes);
    assert!(work(&origin, B).is_empty());

    let reader = Fixture::new("hub-recovery-offline-witness", &sample(), A, B);
    let reader_signer = ClaustrumCredentialResolver::with_target(reader.keys.clone(), 0);
    let start_bytes = origin.signed(&start, B, 0, false).await;
    // The witness comes back with a log cursor older than the start, and the
    // bucket replay can arrive in either order.
    reader.with_db(|db| {
        db.execute("UPDATE identity_log_state SET last_applied_position=5", [])
            .unwrap();
    });
    let reader_service = service(&reader, &reader_signer);
    reader_service
        .observe_bucket(&start.key(), start_bytes)
        .await
        .unwrap();
    reader_service.observe_bucket(&key, bytes).await.unwrap();
    assert_eq!(reader.revision(), 1);
    assert!(client.calls.lock().unwrap().is_empty());
    reader.restart();
    reader.with_db(|db| {
        db.execute("UPDATE identity_log_state SET last_applied_position=6", [])
            .unwrap();
    });
    client.pending.store(true, Ordering::Relaxed);
    let reader_service = service(&reader, &reader_signer);
    for row in work(&reader, A) {
        reader_service.drive_work(row, &client, None).await.unwrap();
    }
    assert_eq!(
        client.calls.lock().unwrap().as_slice(),
        &[(false, origin.identity.clone())]
    );
    assert_eq!(reader.revision(), 2);
    reader.restart();
    for row in work(&reader, A) {
        reader_service.drive_work(row, &client, None).await.unwrap();
    }
    assert_eq!(
        client.calls.lock().unwrap().as_slice(),
        &[
            (false, origin.identity.clone()),
            (false, origin.identity.clone()),
            (true, origin.identity.clone()),
        ]
    );
    reader.restart();
    assert!(work(&reader, A).is_empty());
}

#[tokio::test]
async fn hub_recovery_keeps_two_origins_beside_its_own_incident_and_rejects_a_foreign_hold() {
    let mut reader = Fixture::new("hub-recovery-two-origins", &sample(), A, B);
    let own = IncidentIdentity {
        origin: A.into(),
        incident_id: "0".repeat(32),
        ..reader.identity.clone()
    };
    let store = reader.sql.test_store();
    store
        .record_hub_reconcile_incident(
            &store.reconcile_installed_log().unwrap().unwrap(),
            &own,
            entorhinal_core::hub_reconcile::Cause::HubLogGap,
            1,
            Some(11),
        )
        .unwrap();
    drop(store);
    let other = IncidentIdentity {
        origin: E.into(),
        incident_id: "9".repeat(32),
        ..reader.identity.clone()
    };
    let signer = ClaustrumCredentialResolver::with_target(reader.keys.clone(), 0);
    let before = service(&reader, &signer);
    let (hold, _) = reader.start_bodies([Some(0), Some(0)]);
    let spoof = reader.signed(&hold, E, 0, false).await;
    assert_eq!(
        before
            .observe_bucket(&hold.key(), spoof)
            .await
            .unwrap_err()
            .code,
        "recovery_scope_mismatch"
    );
    assert_eq!(reader.revision(), 0);
    let client = ConnectedDevices::default();
    for incident in [&reader.identity, &other] {
        let intent = hold_intent(incident).unwrap();
        let body = Body::parse(Kind::Hold, serde_json::from_slice(&intent.body).unwrap()).unwrap();
        before
            .observe_bucket(
                &body.key(),
                reader.signed(&body, body.signer(), 0, false).await,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        reader.revision(),
        1,
        "the unknown writer is not evidence yet"
    );
    let waiting = work(&reader, A)
        .into_iter()
        .find(|row| row.waiting)
        .unwrap();
    assert_eq!(
        before
            .drive_work(waiting, &client, None)
            .await
            .unwrap_err()
            .code,
        "writer_unknown"
    );
    reader.restart();
    reader
        .member
        .episodes
        .insert((E.into(), 0), (0, None, reader.other_keys.public_hex()));
    let service = service(&reader, &signer);
    for row in work(&reader, A) {
        service.drive_work(row, &client, None).await.unwrap();
    }
    for row in work(&reader, A) {
        service.drive_work(row, &client, None).await.unwrap();
    }
    assert_eq!(
        client.calls.lock().unwrap().as_slice(),
        &[(false, reader.identity.clone()), (false, other)]
    );
    assert_eq!(
        reader
            .sql
            .test_store()
            .hub_reconcile_incident()
            .unwrap()
            .unwrap()
            .identity,
        own
    );
    assert_eq!(reader.revision(), 2);
}
