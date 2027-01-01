use std::cell::Cell as WallClock;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use entorhinal_catalog::{jcs, sha256_hex};
use entorhinal_core::{hub_reconcile::IncidentIdentity, hub_recovery::RECOVERY_RETENTION_MS};
use sha2::{Digest, Sha256};

use super::{
    broker::{Broker, LinkTransport},
    machine::hang_guard,
    *,
};
use crate::{
    hub_identity_log::{IdentityLog, Link},
    hub_membership::tests::{anchor, own_key, ChangingRoster},
    hub_reconcile::callosum::{HoldOutcome, PermissionRecoveryClient, PermissionRecoveryStatus},
    hub_residence::SnapshotClaims,
    hub_switch::{Probe, Runtime, Switch},
    hub_write::{Transport, PROJECTION_SNAPSHOT_KIND},
    tests::reserved,
};

const HUB: &str = "0909090909090909090909090909090909090909090909090909090909090909";
const CALLOSUM: RouteKey = (92, 1);
const COMPUTERS: [&str; 3] = [A, B, C];
const MOVING: &str = "Your computers are still bringing their shared permissions together. Turn on Garden shed and wait until it has answered, then choose the new main computer again.";

thread_local! { static NOW: WallClock<i64> = const { WallClock::new(700) }; }

fn clock() -> i64 {
    NOW.get()
}

type Log = IdentityLog<LinkTransport, TestKeys>;

struct Resume(Arc<Log>);

#[async_trait::async_trait]
impl Probe for Resume {
    fn activate(&self) {}
    async fn head(&self, _: Instant) -> Result<u64, HandlerError> {
        unreachable!()
    }
    async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
        Ok(A.into())
    }
    async fn start_installed(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        Some(self.0.start_installed_tail(deadline).await.map(|task| {
            *runtime.tail.lock().unwrap() = Some(task);
            *runtime.shared.lock().unwrap() = Some(self.0.clone());
        }))
    }
}

struct EmptyClaims;

impl SnapshotClaims for EmptyClaims {
    fn claim(&self, _: &str) -> Option<(Option<String>, i64)> {
        None
    }
    fn hub_ready(&self) -> bool {
        true
    }
}

#[derive(Default)]
struct Calls {
    held: BTreeMap<&'static str, String>,
    started: BTreeMap<&'static str, String>,
}

struct ConnectedDevices {
    own: &'static str,
    calls: Arc<Mutex<Calls>>,
    hub: Arc<Broker>,
}

#[async_trait::async_trait]
impl PermissionRecoveryClient for ConnectedDevices {
    async fn advertises_permission_recovery(&self, _: Instant) -> Result<bool, HandlerError> {
        Ok(true)
    }
    async fn hold(
        &self,
        incident: &IncidentIdentity,
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        let prior = self
            .calls
            .lock()
            .unwrap()
            .held
            .insert(self.own, incident.incident_id.clone());
        assert!(prior.is_none_or(|first| first == incident.incident_id));
        Ok(HoldOutcome::Held)
    }
    async fn start(
        &self,
        incident: &IncidentIdentity,
        recovery: &str,
        witnesses: &[String],
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        assert_eq!(witnesses, COMPUTERS);
        let mut calls = self.calls.lock().unwrap();
        assert_eq!(calls.held[self.own], incident.incident_id);
        calls.started.insert(self.own, recovery.into());
        Ok(HoldOutcome::Held)
    }
    async fn status(
        &self,
        incident: &str,
        _: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        let calls = self.calls.lock().unwrap();
        if !calls.held.get(self.own).is_some_and(|id| id == incident) {
            return Ok(None);
        }
        let Some(recovery) = calls.started.get(self.own) else {
            return Ok(Some(
                serde_json::from_value(
                    json!({"phase":"holding","done":"none","more_blockers":false,"blockers":[]}),
                )
                .unwrap(),
            ));
        };
        let bucket = self.hub.recovery_entries();
        let missing: Vec<_> = COMPUTERS
            .into_iter()
            .filter(|id| !bucket.contains_key(&format!("recovery.done.{recovery}.{id}")))
            .collect();
        let reply = if missing.is_empty() {
            json!({"phase":"complete","held":false,"done":"acknowledged","more_blockers":false,"blockers":[]})
        } else {
            json!({"phase":"waiting","done":"none","more_blockers":false,"blockers":[],"missing_witnesses":missing})
        };
        Ok(Some(serde_json::from_value(reply).unwrap()))
    }
}

struct Fleet {
    keys: Arc<TestKeys>,
    hub: Arc<Broker>,
    peers: Arc<ChangingRoster>,
    calls: Arc<Mutex<Calls>>,
}

impl Fleet {
    fn new() -> Self {
        let keys = Arc::new(TestKeys::new());
        let peers = COMPUTERS.map(|id| anchor(id, &keys)).to_vec();
        Self {
            keys,
            peers: Arc::new(ChangingRoster(tokio::sync::watch::channel(peers).0)),
            hub: Arc::default(),
            calls: Arc::default(),
        }
    }

    async fn append(&self, expected: u64, writer: &str, kind: &str, body: Value) {
        let (key, id) = (
            crate::fleet_record::LOG_KEY,
            format!("{:032x}", expected + 1),
        );
        let wire = crate::fleet_record::prepare(
            &signer(&self.keys),
            self.keys.as_ref(),
            &crate::fleet_record::Header {
                key: key.into(),
                entry_id: id.clone(),
                kind: kind.into(),
                writer: writer.into(),
                writer_ep: 0,
            },
            &body,
        )
        .await
        .unwrap();
        let transport = LinkTransport(self.hub.clone(), Arc::default(), A);
        let write = entorhinal_core::hub_store::HubAttemptWrite {
            request_key: id.clone(),
            params_digest: String::new(),
            step: kind.into(),
            key: key.into(),
            expected,
            value: wire.into_bytes(),
        };
        assert_eq!(
            transport.send(&write, &id, Instant::now()).await.unwrap(),
            Some(expected + 1)
        );
    }

    fn machine(&self, id: &'static str) -> Computer {
        let mut machine = Machine::new(&format!("permissions-{}", &id[..1]));
        machine.store().apply_entry("test.recovery.setup", "{}", "fixture", None, |tx| tx.execute_batch(
            "UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=0,last_seen_head=0 WHERE id=1;"
        )).unwrap();
        machine.store().record_first_hub_id(HUB).unwrap();
        let handler = machine.hub_handler();
        handler.clock = clock;
        handler.health.origin.set_daemon(Some(id.into()));
        handler.health.hub.movement.set_installed(Some(HUB.into()));
        handler
            .health
            .hub
            .movement
            .observe(crate::hub_move::ConnectionState {
                hub: Some(crate::hub_move::HubRef {
                    id: HUB.into(),
                    generation: 1,
                }),
                moving: false,
            });
        handler.route_admissions().insert(
            CALLOSUM,
            RouteAdmission::from_bind(Some(reserved("callosum")), None),
        );
        handler.permission_recovery = Arc::new(ConnectedDevices {
            own: id,
            calls: self.calls.clone(),
            hub: self.hub.clone(),
        });
        let log = Arc::new(
            handler
                .activate_hub_identity_log(
                    id.parse().unwrap(),
                    Link {
                        transport: Arc::new(LinkTransport(
                            self.hub.clone(),
                            handler.health.clone(),
                            id,
                        )),
                        trust: self.keys.clone(),
                        signer: Arc::new(signer(&self.keys)),
                        vault: self.keys.clone(),
                        peers: self.peers.clone(),
                    },
                )
                .unwrap(),
        );
        *handler.hub_shared_log.lock().unwrap() = Some(log.clone());
        Computer { machine, log, id }
    }
}

struct Computer {
    machine: Machine,
    log: Arc<Log>,
    id: &'static str,
}

impl Computer {
    fn watch(&self, fleet: &Fleet) {
        let handler = &self.machine.handler;
        let (feed, _) = fleet.hub.watch(handler.health.clone(), self.id, true);
        handler
            .activate_hub_residence(self.log.clone(), feed, Arc::new(EmptyClaims))
            .unwrap();
    }

    fn applied(&self) -> i64 {
        self.machine
            .store()
            .identity_log_status()
            .unwrap()
            .last_applied_position
    }

    fn keys(&self, kind: &str) -> usize {
        self.machine
            .query(&format!(
                "SELECT key FROM hub_recovery_record WHERE kind='{kind}' AND state='verified'"
            ))
            .len()
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.call_as(CALLOSUM, method, params).await
    }

    async fn call_as(&self, route: RouteKey, method: &str, params: Value) -> Value {
        let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        match drive(self.machine.handler.handle_served_request(&body, route)).await {
            HandlerOutcome::Response(bytes) => {
                serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
            }
            HandlerOutcome::Error { code, message }
            | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
                panic!("{method} on {} returned {code}: {message}", self.id)
            }
            HandlerOutcome::Streamed => panic!("unexpected streamed reply to {method}"),
        }
    }

    async fn publish(&self, incident: &str, recovery: &str) -> Vec<u8> {
        let hash = sha256_hex(jcs::to_string(&json!(COMPUTERS)).unwrap());
        let pairs = json!([["deny.example", "a".repeat(64)]]);
        let pages_hash = sha256_hex(Sha256::digest(jcs::to_string(&pairs).unwrap()));
        let mut saved_page = Vec::new();
        for (kind, extra) in [
            ("page", json!({"index":0,"pairs":pairs})),
            (
                "receipt",
                json!({"page_count":1,"total_pairs":1,"pages_sha256":pages_hash}),
            ),
            ("done", json!({})),
        ] {
            let mut body = json!({"v":1,"incident_id":incident,"recovery_id":recovery,"hub_id":HUB,
                "fleet_id":format!("{:032x}",1),"signer":self.id,"witnesses_sha256":hash});
            body.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            assert_eq!(
                self.call(
                    crate::hub_recovery::PUBLISH,
                    json!({"incident_id":incident,"recovery_id":recovery,"kind":kind,"body":body})
                )
                .await,
                json!({})
            );
            if kind == "page" {
                if let rusqlite::types::Value::Blob(bytes) = self.machine.query(&format!(
                    "SELECT envelope FROM hub_recovery_record WHERE kind='page' AND signer='{}'",
                    self.id
                ))[0][0]
                    .clone()
                {
                    saved_page = bytes;
                }
            }
        }
        assert!(!saved_page.is_empty());
        saved_page
    }
}

async fn until(label: &str, predicate: impl Fn() -> bool) {
    hang_guard(label, async {
        while !predicate() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn recovery_three_computers_rejoin_wait_clean_move_and_expire() {
    drive(Box::pin(async {
        let fleet = Fleet::new();
        fleet.append(0,A,PROJECTION_SNAPSHOT_KIND,json!({"op":PROJECTION_SNAPSHOT_KIND,"snapshot_id":"snapshot","part":1,"parts":1,"tables":{}})).await;
        // A running computer adds its own key record when the list has none,
        // which would move the positions this test relies on.
        for (index,id) in [(1,A),(2,B),(3,C)] {
            fleet.append(index,id,"member.key",{ let mut key = own_key(id,&fleet.keys); key["fingerprint"] = json!("self-fingerprint"); key }).await;
        }
        for (index,id,name) in [(4,A,"Studio"),(5,B,"Attic"),(6,C,"Garden shed")] {
            fleet.append(index,id,"member.set_name",json!({"op":"member.set_name","author":id,"display_name":name})).await;
        }
        let mut a = fleet.machine(A);
        a.watch(&fleet);
        let b = fleet.machine(B);
        let c = fleet.machine(C);
        until("B and C applied the surviving list", || [ &b, &c ].iter().all(|machine| machine.applied() >= 7)).await;
        b.machine.handler.stop_hub_tail().await;
        c.machine.handler.stop_hub_tail().await;
        let handler = a.machine.hub_handler();
        handler.hub_switch = Some(Switch::with_probe(Arc::new(Resume(a.log.clone()))));
        fleet.append(7,A,"member.set_name",json!({"op":"member.set_name","author":A,"display_name":"Studio Mac"})).await;
        until("A applied the lost update", || a.applied() == 8).await;
        a.machine.handler.stop_hub_tail().await;
        fleet.hub.restore_log(7);
        let tail = a.log.start_installed_tail(Instant::now()+std::time::Duration::from_secs(10)).await.unwrap();
        *a.machine.handler.hub_tail_task.lock().unwrap() = Some(tail);
        let tail = b.log.start_installed_tail(Instant::now()+std::time::Duration::from_secs(10)).await.unwrap();
        *b.machine.handler.hub_tail_task.lock().unwrap() = Some(tail);
        b.watch(&fleet);
        until("A sees the split", || a.machine.store().hub_reconcile_incident().unwrap().is_some()).await;
        until("A publishes the hold in the surviving bucket", || !fleet.hub.recovery_entries().is_empty()).await;
        until("B sees the hold", || fleet.calls.lock().unwrap().held.contains_key(B)).await;
        assert!(b.machine.store().hub_reconcile_incident().unwrap().is_none());
        assert!(!fleet.calls.lock().unwrap().held.contains_key(C));
        assert_eq!(b.machine.store().reconcile_member_names().unwrap()[A], "Studio");

        let incident = a.machine.store().hub_reconcile_incident().unwrap().unwrap().identity.incident_id;
        let report = a.call_as(DIRECT,"hub.reconcile_report",json!({})).await;
        assert_eq!(report["witnesses"],json!(COMPUTERS));
        let apply = a.call_as(DIRECT,"hub.reconcile_apply",json!({"report_digest":report["report_digest"]})).await;
        let recovery = apply["recovery_id"].as_str().unwrap();
        until("A finished joining the surviving list", || a.machine.store().hub_reconcile_status().unwrap().is_some_and(|s| s.state == "completed")).await;
        // The probe reinstalls the log tail; reconnect the same bucket watch as on an ordinary join.
        until("A's replacement tail was installed", || a.machine.handler.hub_tail_task.lock().unwrap().is_some()).await;
        a.watch(&fleet);
        until("B received the start after the hold", || fleet.calls.lock().unwrap().started.get(B).is_some_and(|id| id == recovery)).await;
        a.publish(&incident,recovery).await;
        b.publish(&incident,recovery).await;
        let waiting = "Shared permissions are paused until Garden shed has answered.";
        until("the cached health names the outstanding computer", || [ &a, &b ].iter().all(|m| m.machine.handler.health.recovery.summary().as_deref() == Some(waiting))).await;
        assert_eq!(b.machine.handler.health().await.summary.as_deref(),Some(waiting));
        assert_eq!(b.machine.handler.health().await.status,HealthStatus::Degraded);
        assert_eq!(fleet.hub.recovery_entries().len(),8);
        let admission = json!({"request_key":"a1".repeat(16),"target_machine_id":B});
        let refusal = b.machine.handler.hub_move_write(crate::hub_move::ADMIT,admission.clone(),CALLOSUM,Instant::now()).await.unwrap_err();
        assert_eq!(refusal.code,"recovery_open");
        assert_eq!(refusal.message,MOVING);

        let tail = c.log.start_installed_tail(Instant::now()+std::time::Duration::from_secs(10)).await.unwrap();
        *c.machine.handler.hub_tail_task.lock().unwrap() = Some(tail);
        c.watch(&fleet);
        until("C received the hold, start and both receipts", || fleet.calls.lock().unwrap().started.contains_key(C)
            && c.keys("page") == 2 && c.keys("receipt") == 2 && c.keys("done") == 2).await;
        let old_page = c.publish(&incident,recovery).await;
        let computers = [&a,&b,&c];
        until("each computer finished and removed the settled pages", || computers.iter().all(|m| {
            m.machine.store().hub_recovery_finished(&incident).unwrap() && m.keys("page") == 0
                && m.machine.handler.health.recovery.summary().is_none()
        }) && fleet.hub.recovery_entries().len() == 8).await;
        for machine in computers {
            assert_eq!(machine.keys("hold"),1);
            assert_eq!(machine.keys("start"),1);
            assert_eq!(machine.keys("receipt"),3);
            assert_eq!(machine.keys("done"),3);
            assert_eq!(machine.machine.handler.health().await.status,HealthStatus::Ok);
        }
        b.machine.store().apply_entry("test.recovery.epoch", "{}", "fixture", None, |tx| tx.execute_batch(
            "INSERT OR IGNORE INTO hub_committed_epoch VALUES(1,X'00','{}');"
        )).unwrap();
        assert!(b.machine.handler.hub_move_write(crate::hub_move::ADMIT,admission,CALLOSUM,Instant::now()).await.is_ok());
        assert_eq!(a.call(crate::hub_recovery::INGEST,json!({"peer_machine_id":C,"envelope_b64url":URL_SAFE_NO_PAD.encode(old_page)})).await,json!({}));
        assert_eq!(fleet.hub.recovery_entries().len(),8);
        assert!(computers.iter().all(|m| m.keys("page") == 0));

        NOW.set(clock()+RECOVERY_RETENTION_MS);
        for machine in computers { machine.log.sql.recovery_maintenance().notify_one(); }
        until("retention leaves only the durable incident rows", || fleet.hub.recovery_entries().is_empty()
            && computers.iter().all(|m| m.machine.rows("hub_recovery_record").is_empty())).await;
        for machine in computers {
            assert_eq!(machine.machine.query("SELECT finished_phase FROM hub_recovery_incident WHERE expired_at IS NOT NULL"),
                vec![vec![rusqlite::types::Value::Text("complete".into())]]);
        }
        for machine in [a,b,c] { machine.machine.close().await; }
    })).await;
}
