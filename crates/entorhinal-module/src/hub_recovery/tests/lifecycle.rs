use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use entorhinal_catalog::{jcs, sha256_hex};
use entorhinal_core::hub_recovery::RECOVERY_RETENTION_MS;
use sha2::{Digest, Sha256};

use super::{
    propagation::{sample, service},
    *,
};
use crate::hub_reconcile::callosum::{
    HoldOutcome, PermissionRecoveryClient, PermissionRecoveryStatus, TerminalPhase,
};

fn evidence(f: &Fixture, kind: Kind, signer: &str, data: Value) -> Body {
    let mut body = json!({"v":1,"incident_id":f.identity.incident_id,"hub_id":f.identity.hub_id,
        "fleet_id":f.identity.fleet_id,"recovery_id":f.recovery,"signer":signer,
        "witnesses_sha256":sha256_hex(jcs::to_string(&json!([A,B])).unwrap())});
    body.as_object_mut()
        .unwrap()
        .extend(data.as_object().unwrap().clone());
    Body::parse(kind, body).unwrap()
}

fn page(f: &Fixture, signer: &str) -> Body {
    evidence(
        f,
        Kind::Page,
        signer,
        json!({"index":0,"pairs":[["deny.test","a".repeat(64)]]}),
    )
}

fn done(f: &Fixture, signer: &str) -> Body {
    evidence(f, Kind::Done, signer, json!({}))
}

fn receipt(f: &Fixture, page: &Body) -> Body {
    let digest = Sha256::digest(jcs::to_string(&page.value["pairs"]).unwrap());
    evidence(
        f,
        Kind::Receipt,
        page.signer(),
        json!({"page_count":1,"total_pairs":1,"pages_sha256":sha256_hex(digest)}),
    )
}

fn publish(f: &Fixture, body: &Body) -> Value {
    json!({"incident_id":f.identity.incident_id,"recovery_id":f.recovery,"kind":body.kind.name(),"body":body.value})
}

async fn observe(f: &Fixture, body: &Body) -> Vec<u8> {
    let bytes = f
        .signed(body, body.signer(), 0, body.signer() == f.own)
        .await;
    f.hub
        .0
        .lock()
        .unwrap()
        .normal_write(&body.key(), bytes.clone());
    let signer = ClaustrumCredentialResolver::with_target(f.keys.clone(), 0);
    service(f, &signer)
        .observe_bucket(&body.key(), bytes.clone())
        .await
        .unwrap();
    bytes
}

async fn start(f: &Fixture) -> Vec<u8> {
    let (hold, start) = f.start_bodies([Some(0), Some(0)]);
    let bytes = observe(f, &hold).await;
    observe(f, &start).await;
    bytes
}

fn read(f: &Fixture, signer: &str) -> Value {
    json!({"incident_id":f.identity.incident_id,"recovery_id":f.recovery,"signer":signer})
}

fn saved(f: &Fixture, body: &Body) -> bool {
    f.sql
        .test_store()
        .hub_recovery_record(&body.key())
        .unwrap()
        .is_some()
}

#[tokio::test]
async fn recovery_page_delete_resumes_after_power_cut_and_never_relays_pages_again() {
    let f = Fixture::new("recovery-clean-pages", &sample(), A, B);
    start(&f).await;
    let page = page(&f, A);
    let bytes = observe(&f, &page).await;
    observe(&f, &receipt(&f, &page)).await;
    observe(&f, &done(&f, A)).await;
    observe(&f, &done(&f, B)).await;
    assert_eq!(
        f.serve(WITNESS, read(&f, A)).await.unwrap()["receipt_state"],
        "verified"
    );
    f.sql
        .test_store()
        .finish_hub_recovery(&f.identity.incident_id, "complete", 1)
        .unwrap();
    let signer = ClaustrumCredentialResolver::with_target(f.keys.clone(), 0);
    let clean = service(&f, &signer);
    let first = clean
        .settled_starts(&f.identity.incident_id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    f.hub.0.lock().unwrap().cut = Some(Cut::After);
    assert!(clean.clean_pages(&f.hub, first).await.is_err());
    assert!(f
        .hub
        .get(&page.key(), Instant::now())
        .await
        .unwrap()
        .is_none());
    assert!(
        saved(&f, &page),
        "the bucket acknowledgement precedes the local delete"
    );
    let outgoing = f
        .serve(OUTGOING, json!({"peer_machine_id":B}))
        .await
        .unwrap();
    assert!(!outgoing["envelopes_b64url"]
        .as_array()
        .unwrap()
        .contains(&json!(URL_SAFE_NO_PAD.encode(&bytes))));

    f.restart();
    let clean = service(&f, &signer);
    let again = clean
        .settled_starts(&f.identity.incident_id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    clean.clean_pages(&f.hub, again).await.unwrap();
    assert!(!saved(&f, &page));
    let mut p = read(&f, A);
    p["index"] = 0.into();
    assert_eq!(f.serve(READ, p).await.unwrap_err().code, "not_ready");
    let result = f.serve(WITNESS, read(&f, A)).await.unwrap();
    assert_eq!(result["receipt_state"], "verified");
    assert_eq!(result["done"], true);
    let writes = f.hub.0.lock().unwrap().submitted.len();
    assert_eq!(
        f.serve(PUBLISH, publish(&f, &page)).await.unwrap(),
        json!({})
    );
    assert_eq!(
        f.serve(
            INGEST,
            json!({"peer_machine_id":B,"envelope_b64url":URL_SAFE_NO_PAD.encode(&bytes)})
        )
        .await
        .unwrap(),
        json!({})
    );
    clean.observe_bucket(&page.key(), bytes).await.unwrap();
    assert!(!saved(&f, &page));
    assert_eq!(f.hub.0.lock().unwrap().submitted.len(), writes);
}

#[tokio::test]
async fn recovery_override_retains_unsettled_pages_until_expiry_and_old_hold_stays_closed() {
    let f = Fixture::new("recovery-expire-override", &sample(), A, B);
    let stale = start(&f).await;
    let page = page(&f, A);
    observe(&f, &page).await;
    assert!(finish(
        &f.sql,
        &f.identity.incident_id,
        TerminalPhase::Overridden,
        Instant::now() + Duration::from_secs(10)
    )
    .await
    .unwrap());
    let rows = f.sql.test_store().hub_recovery_incidents(true).unwrap();
    let incident = &rows[0];
    let expiry = incident.finished_at.unwrap() + RECOVERY_RETENTION_MS;
    let signer = ClaustrumCredentialResolver::with_target(f.keys.clone(), 0);
    let clean = service(&f, &signer);
    assert!(clean
        .settled_starts(&f.identity.incident_id)
        .await
        .unwrap()
        .is_empty());
    clean.expire(&f.hub, incident, expiry - 1).await.unwrap();
    assert!(saved(&f, &page));
    assert!(f
        .hub
        .get(&page.key(), Instant::now())
        .await
        .unwrap()
        .is_some());

    f.hub.0.lock().unwrap().cut = Some(Cut::After);
    assert!(clean.expire(&f.hub, incident, expiry).await.is_err());
    assert!(saved(&f, &page));
    assert!(f
        .hub
        .get(&page.key(), Instant::now())
        .await
        .unwrap()
        .is_none());
    f.restart();
    service(&f, &signer)
        .expire(&f.hub, incident, expiry)
        .await
        .unwrap();
    let store = f.sql.test_store();
    assert!(store.hub_recovery_incidents(true).unwrap().is_empty());
    assert!(store
        .hub_recovery_finished(&f.identity.incident_id)
        .unwrap());
    assert_eq!(
        f.serve(
            INGEST,
            json!({"peer_machine_id":B,"envelope_b64url":URL_SAFE_NO_PAD.encode(stale)})
        )
        .await
        .unwrap(),
        json!({})
    );
    assert!(store.hub_recovery_incidents(false).unwrap().is_empty());
    assert!(
        store.hub_recovery_work(A, "").unwrap().is_empty(),
        "the stale hold must not be handed to Connected Devices"
    );
}

#[tokio::test]
async fn recovery_publisher_accepts_delete_marker_without_attempting_a_write() {
    let f = Fixture::new("recovery-publish-deleted", &sample(), A, B);
    start(&f).await;
    let page = page(&f, A);
    f.hub.0.lock().unwrap().markers.insert(page.key(), 42);
    assert_eq!(
        f.serve(PUBLISH, publish(&f, &page)).await.unwrap(),
        json!({})
    );
    assert!(f.hub.0.lock().unwrap().submitted.is_empty());
    assert!(!saved(&f, &page));
}

#[tokio::test]
async fn recovery_origin_deletes_removed_witness_pages_only_after_finish() {
    let mut f = Fixture::new("recovery-clean-removed", &sample(), A, B);
    start(&f).await;
    let removed = page(&f, A);
    observe(&f, &removed).await;
    observe(&f, &done(&f, B)).await;
    f.member.episodes.get_mut(&(A.into(), 0)).unwrap().1 = Some(9);
    f.with_db(|db| {
        db.execute("INSERT INTO hub_log_writer VALUES(9,?1,?2,0)", [E, B])
            .unwrap();
        db.execute(
            "INSERT INTO hub_membership VALUES(9,'member.removed','{}')",
            [],
        )
        .unwrap();
    });
    let signer = ClaustrumCredentialResolver::with_target(f.other_keys.clone(), 0);
    let mut clean = service(&f, &signer);
    clean.machine = B;
    let settled = clean
        .settled_starts(&f.identity.incident_id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    clean.clean_pages(&f.hub, settled).await.unwrap();
    assert!(f
        .hub
        .get(&removed.key(), Instant::now())
        .await
        .unwrap()
        .is_some());
    assert!(saved(&f, &removed));
    f.sql
        .test_store()
        .finish_hub_recovery(&f.identity.incident_id, "complete", 1)
        .unwrap();
    let settled = clean
        .settled_starts(&f.identity.incident_id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    clean.clean_pages(&f.hub, settled).await.unwrap();
    assert!(f
        .hub
        .get(&removed.key(), Instant::now())
        .await
        .unwrap()
        .is_none());
    assert!(!saved(&f, &removed));
}

#[derive(Default)]
struct StatusScript {
    calls: Mutex<Vec<String>>,
    unsupported: bool,
}

#[async_trait::async_trait]
impl PermissionRecoveryClient for StatusScript {
    async fn advertises_permission_recovery(&self, _: Instant) -> Result<bool, HandlerError> {
        Ok(!self.unsupported)
    }
    async fn hold(&self, _: &IncidentIdentity, _: Instant) -> Result<HoldOutcome, HandlerError> {
        unreachable!()
    }
    async fn start(
        &self,
        _: &IncidentIdentity,
        _: &str,
        _: &[String],
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        unreachable!()
    }
    async fn status(
        &self,
        id: &str,
        _: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        let mut calls = self.calls.lock().unwrap();
        calls.push(id.into());
        match calls.len() {
            1 => Err(crate::hub_reconcile::callosum::unavailable()),
            2 => Ok(None),
            3 => Ok(Some(
                serde_json::from_value(
                    json!({"phase":"overridden","done":"none","blockers":[],"more_blockers":false}),
                )
                .unwrap(),
            )),
            _ => panic!("a finished recovery must not be polled"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn recovery_status_unavailable_stays_open_until_terminal_and_new_facts_skip_the_wait() {
    use crate::two_machine_acceptance::drive;
    drive(Box::pin(async {
        let f = Fixture::new("recovery-finish-status", &sample(), A, B);
        start(&f).await;
        let script = StatusScript::default();
        let health = Health::default();
        let mut poll = RecoveryPoll::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        assert!(poll
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            health.summary().as_deref(),
            Some("Shared permissions are paused until your other computers have answered.")
        );
        poll.run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap();
        assert_eq!(script.calls.lock().unwrap().len(), 1);
        observe(&f, &page(&f, A)).await;
        assert!(poll
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap()
            .is_some());
        assert_eq!(script.calls.lock().unwrap().len(), 2);
        assert!(!f
            .sql
            .test_store()
            .hub_recovery_finished(&f.identity.incident_id)
            .unwrap());
        observe(&f, &done(&f, A)).await;
        assert!(poll
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap()
            .is_none());
        f.restart();
        assert!(RecoveryPoll::default()
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap()
            .is_none());
        assert!(health.summary().is_none());
        assert!(f
            .sql
            .test_store()
            .hub_recovery_finished(&f.identity.incident_id)
            .unwrap());
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn recovery_given_up_before_connected_devices_knew_it_ends_by_itself() {
    use crate::two_machine_acceptance::drive;
    drive(Box::pin(async {
        let f = Fixture::new("recovery-abandoned", &sample(), A, B);
        start(&f).await;
        f.with_db(|db| {
            db.execute("UPDATE hub_recovery_incident SET abandoned=1", [])
                .unwrap();
        });
        let script = StatusScript::default();
        let health = Health::default();
        let finished = || {
            f.sql
                .test_store()
                .hub_recovery_finished(&f.identity.incident_id)
                .unwrap()
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        // A failed question says nothing about what Connected Devices knows.
        RecoveryPoll::default()
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap();
        assert!(!finished());
        assert!(health.summary().is_some());
        assert!(RecoveryPoll::default()
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap()
            .is_none());
        assert!(finished());
        assert!(health.summary().is_none());
        assert_eq!(script.calls.lock().unwrap().len(), 2);
    }))
    .await;
}

#[tokio::test(start_paused = true)]
async fn recovery_health_claims_no_pause_when_connected_devices_cannot_pause() {
    use crate::two_machine_acceptance::drive;
    drive(Box::pin(async {
        let f = Fixture::new("recovery-old-devices", &sample(), A, B);
        start(&f).await;
        let script = StatusScript {
            unsupported: true,
            ..Default::default()
        };
        let health = Health::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let next = RecoveryPoll::default()
            .run(&f.sql, &script, &health, A, deadline)
            .await
            .unwrap();
        assert!(next.is_some(), "an update may bring the capability");
        assert!(health.summary().is_none());
        assert!(script.calls.lock().unwrap().is_empty());
        assert!(!f
            .sql
            .test_store()
            .hub_recovery_finished(&f.identity.incident_id)
            .unwrap());
    }))
    .await;
}
