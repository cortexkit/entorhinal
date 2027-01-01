use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialGetTarget,
    CredentialResolverError, CredentialResolverFuture,
};
use entorhinal_core::{hub_reconcile::IncidentIdentity, RegistryStore};
use serde_json::json;

use crate::{
    fleet_record::{self, UnverifiedRecord},
    hub_write::{tests::TestKeys, HubSql},
    StorageDescriptor,
};

use super::{
    record::{Body, Kind},
    *,
};

mod lifecycle;
mod propagation;
mod relay;
mod replay;

const A: &str = "0000000000000000000000000000000a";
const B: &str = "0000000000000000000000000000000b";
const E: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const F: &str = "ffffffffffffffffffffffffffffffff";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Cut {
    Before,
    After,
}

#[derive(Default)]
struct HubState {
    values: BTreeMap<String, Vec<u8>>,
    revisions: BTreeMap<String, u64>,
    markers: BTreeMap<String, u64>,
    bytes: u64,
    limit: u64,
    last: u64,
    cut: Option<Cut>,
    submitted: Vec<(String, Vec<u8>)>,
    scripted_size: Option<usize>,
}

impl HubState {
    fn fill_to(&mut self, free_above_reserve: u64) {
        self.bytes = self.limit - RESERVE - free_above_reserve;
    }

    fn normal_write(&mut self, key: &str, value: Vec<u8>) {
        crate::hub_transport::check_kv_size(key, value.len()).unwrap();
        assert!(self.bytes + value.len() as u64 <= self.limit);
        self.bytes += value.len() as u64;
        self.last += 1;
        self.revisions.insert(key.into(), self.last);
        self.values.insert(key.to_owned(), value);
    }
}

#[derive(Clone, Default)]
struct FakeBucket(Arc<Mutex<HubState>>);

#[async_trait::async_trait]
impl Bucket for FakeBucket {
    async fn entry(
        &self,
        key: &str,
        _: Instant,
    ) -> Result<Option<crate::hub_transport::KvEntry>, HandlerError> {
        let h = self.0.lock().unwrap();
        Ok(if let Some(bytes) = h.values.get(key) {
            Some(crate::hub_transport::KvEntry {
                revision: h.revisions.get(key).copied().unwrap_or(h.last),
                value: Some(bytes.clone()),
            })
        } else {
            h.markers.get(key).map(|rev| crate::hub_transport::KvEntry {
                revision: *rev,
                value: None,
            })
        })
    }
    async fn delete(&self, key: &str, expected: u64, _: Instant) -> Result<(), HandlerError> {
        let mut h = self.0.lock().unwrap();
        if h.revisions.get(key).copied().unwrap_or(h.last) != expected {
            return Err(hub_not_ready());
        }
        let cut = h.cut.take();
        if cut == Some(Cut::Before) {
            return Err(hub_not_ready());
        }
        let bytes = h.values.remove(key).ok_or_else(hub_not_ready)?;
        h.bytes = h.bytes.saturating_sub(bytes.len() as u64);
        h.last += 1;
        let last = h.last;
        h.markers.insert(key.into(), last);
        if cut == Some(Cut::After) {
            Err(hub_not_ready())
        } else {
            Ok(())
        }
    }
    async fn keys(
        &self,
        prefix: &str,
        limit: usize,
        _: Instant,
    ) -> Result<Vec<String>, HandlerError> {
        let keys: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .values
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        assert!(keys.len() <= limit);
        Ok(keys)
    }
    async fn quota(&self, _: Instant) -> Result<Quota, HandlerError> {
        let h = self.0.lock().unwrap();
        Ok(Quota {
            remaining: h.limit.saturating_sub(h.bytes).saturating_sub(RESERVE),
            sequence: h.last,
        })
    }
    fn write_bytes(&self, key: &str, size: usize, _: Quota) -> u64 {
        (key.len() + size + 150) as u64
    }
    fn scripted_preflight_size(&self) -> Option<usize> {
        self.0.lock().unwrap().scripted_size
    }
    async fn create(
        &self,
        key: &str,
        bytes: Vec<u8>,
        quota: Quota,
        _: Instant,
    ) -> Result<bool, HandlerError> {
        let mut h = self.0.lock().unwrap();
        h.submitted.push((key.into(), bytes.clone()));
        let cut = h.cut.take();
        if cut == Some(Cut::Before) {
            return Err(hub_not_ready());
        }
        if h.last != quota.sequence || h.values.contains_key(key) || h.markers.contains_key(key) {
            return Ok(false);
        }
        h.bytes += self.write_bytes(key, bytes.len(), quota);
        assert!(h.bytes <= h.limit - RESERVE);
        h.last += 1;
        let last = h.last;
        h.revisions.insert(key.into(), last);
        h.values.insert(key.into(), bytes);
        if cut == Some(Cut::After) {
            return Err(hub_not_ready());
        }
        Ok(true)
    }
}

struct KeyCounter {
    keys: TestKeys,
    refused: AtomicBool,
    signs: AtomicU64,
}

type VaultFuture<'a> = CredentialResolverFuture<'a, Result<Value, CredentialResolverError>>;

impl CredentialGetTarget for KeyCounter {
    fn credential_get<'a>(&'a self, _: &'a str, _: Option<u64>, _: bool) -> VaultFuture<'a> {
        panic!("private key read")
    }
    fn credential_public_key<'a>(&'a self, id: &'a str) -> VaultFuture<'a> {
        self.keys.credential_public_key(id)
    }
    fn credential_sign<'a>(&'a self, id: &'a str, bytes: &'a [u8]) -> VaultFuture<'a> {
        Box::pin(async move {
            if self.refused.load(Ordering::Relaxed) {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::AuthRequired,
                    "test vault unavailable",
                ));
            }
            self.signs.fetch_add(1, Ordering::Relaxed);
            self.keys.credential_sign(id, bytes).await
        })
    }
}

struct Membership {
    /// Opening sequence (0 for episode zero), removal sequence, public key.
    episodes: BTreeMap<(String, u64), (u64, Option<u64>, String)>,
}

impl Proof for Membership {
    fn own_signing_ep(&self, applied: u64) -> Option<u64> {
        self.episode_at(B, applied)
    }
    fn ready(&self, _: u64) -> bool {
        true
    }
    fn episode_at(&self, box_id: &str, position: u64) -> Option<u64> {
        self.episodes
            .iter()
            .find_map(|((id, ep), (opened, closed, _))| {
                (id == box_id && *opened <= position && closed.is_none_or(|n| n > position))
                    .then_some(*ep)
            })
    }
    fn first_admitted(&self, box_id: &str, start: u64, applied: u64) -> Option<u64> {
        self.episodes.iter().find_map(|((id, ep), (opened, _, _))| {
            (id == box_id && *opened > start && *opened <= applied).then_some(*ep)
        })
    }
    fn closed_at(&self, box_id: &str, ep: u64, applied: u64) -> Option<u64> {
        self.episodes
            .get(&(box_id.into(), ep))?
            .1
            .filter(|n| *n <= applied)
    }
    fn signed(&self, wire: &UnverifiedRecord, _: u64) -> Result<(), HandlerError> {
        let header = wire.header();
        let (_, _, key) = self
            .episodes
            .get(&(header.writer.clone(), header.writer_ep))
            .ok_or_else(writer_unknown)?;
        if wire.signed_by(key) {
            Ok(())
        } else {
            Err(HandlerError::new(
                "signature_invalid",
                "test signature does not match",
            ))
        }
    }
}

struct Fixture {
    dir: PathBuf,
    descriptor: StorageDescriptor,
    slot: Arc<Mutex<Option<RegistryStore>>>,
    sql: HubSql,
    hub: FakeBucket,
    member: Membership,
    keys: Arc<KeyCounter>,
    other_keys: Arc<TestKeys>,
    identity: IncidentIdentity,
    recovery: String,
    own: &'static str,
}

impl Fixture {
    fn new(name: &str, body: &Value, own: &'static str, origin: &'static str) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor_in(&std::env::temp_dir(), name);
        let store = RegistryStore::open(&descriptor).unwrap();
        let identity = IncidentIdentity {
            incident_id: body["incident_id"].as_str().unwrap().into(),
            fleet_id: body["fleet_id"].as_str().unwrap().into(),
            hub_id: body["hub_id"].as_str().unwrap().into(),
            origin: origin.into(),
        };
        store.initialize_hub_join_replay(&identity.hub_id).unwrap();
        let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
        db.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=12,last_seen_head=12 WHERE id=1",[]).unwrap();
        db.execute("INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin,entry_id,log_position)
                    VALUES('hub.snapshot','{}','log',0,'entorhinal','local','log',?1,1)",[&identity.fleet_id]).unwrap();
        let slot = Arc::new(Mutex::new(Some(store)));
        let sql = HubSql::new(&slot, Arc::default());
        let keys = Arc::new(KeyCounter {
            keys: TestKeys::new(),
            refused: AtomicBool::new(false),
            signs: AtomicU64::new(0),
        });
        let other_keys = Arc::new(TestKeys::with_seed(19));
        let member = Membership {
            episodes: BTreeMap::from([
                ((own.into(), 0), (0, None, keys.keys.public_hex())),
                ((origin.into(), 0), (0, None, other_keys.public_hex())),
            ]),
        };
        let hub = FakeBucket::default();
        hub.0.lock().unwrap().limit = 64 * 1024 * 1024;
        Self {
            dir,
            descriptor,
            slot,
            sql,
            hub,
            member,
            keys,
            other_keys,
            identity,
            recovery: body["recovery_id"].as_str().unwrap().into(),
            own,
        }
    }

    fn with_db(&self, f: impl FnOnce(rusqlite::Connection)) {
        let folder = self.sql.test_store().store_folder().to_path_buf();
        f(rusqlite::Connection::open(folder.join("store.db")).unwrap());
    }

    fn restart(&self) {
        self.slot.lock().unwrap().take();
        *self.slot.lock().unwrap() = Some(RegistryStore::open(&self.descriptor).unwrap());
    }

    fn revision(&self) -> u64 {
        self.sql
            .test_store()
            .hub_recovery_snapshot()
            .unwrap()
            .revision
    }

    async fn signed(&self, body: &Body, writer: &str, episode: u64, local_key: bool) -> Vec<u8> {
        let mut header = body.header(episode).unwrap();
        header.writer = writer.into();
        let target: Arc<dyn CredentialGetTarget> = if local_key {
            self.keys.clone()
        } else {
            self.other_keys.clone()
        };
        let signer = ClaustrumCredentialResolver::with_target(target, 0);
        fleet_record::prepare(&signer, &self.keys.keys, &header, &body.value)
            .await
            .unwrap()
            .into_bytes()
    }

    async fn put(&self, body: &Body, episode: u64) {
        let bytes = self
            .signed(body, body.signer(), episode, body.signer() == self.own)
            .await;
        self.hub.0.lock().unwrap().values.insert(body.key(), bytes);
    }

    fn start_bodies(&self, episodes: [Option<u64>; 2]) -> (Body, Body) {
        let witnesses = vec![self.own.to_owned(), self.identity.origin.clone()];
        let [hold, start] =
            origin_intents(&self.identity, &self.recovery, 6, &witnesses, &episodes).unwrap();
        (
            Body::parse(Kind::Hold, serde_json::from_slice(&hold.body).unwrap()).unwrap(),
            Body::parse(Kind::Start, serde_json::from_slice(&start.body).unwrap()).unwrap(),
        )
    }

    async fn seed(&self) {
        let (hold, start) = self.start_bodies([Some(0), Some(0)]);
        self.put(&hold, 0).await;
        self.put(&start, 0).await;
    }

    async fn serve_as(
        &self,
        machine: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, HandlerError> {
        let signer = ClaustrumCredentialResolver::with_target(self.keys.clone(), 0);
        Service {
            sql: self.sql.clone(),
            snapshot: self.sql.test_store().hub_recovery_snapshot().unwrap(),
            membership: &self.member,
            signer: &signer,
            vault: &self.keys.keys,
            machine,
            bucket: Some(Box::new(self.hub.clone())),
            deadline: Instant::now() + Duration::from_secs(10),
        }
        .run(Request::decode(method, params)?)
        .await
    }

    async fn serve(&self, method: &str, params: Value) -> Result<Value, HandlerError> {
        self.serve_as(self.own, method, params).await
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.slot.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn hub_recovery_admits_only_the_live_unscoped_callosum_route() {
    let sample = json!({"incident_id":"1".repeat(32),"recovery_id":"2".repeat(64),
        "fleet_id":"3".repeat(32),"hub_id":"4".repeat(64)});
    let f = Fixture::new("recovery-route", &sample, A, B);
    let handler = ProjectsHandler::with_runtime("recovery-route".into(), || 0);
    *handler.store.lock().unwrap() = Some(f.sql.test_store());
    let local = (1, 1);
    let direct = (2, 1);
    let paired = (3, 1);
    handler.route_admissions().insert(
        local,
        crate::RouteAdmission::from_bind(Some(crate::tests::reserved("callosum")), None),
    );
    handler.route_admissions().insert(
        direct,
        crate::RouteAdmission::from_bind(Some(subc_protocol::Principal::Direct), None),
    );
    handler.route_admissions().insert(
        paired,
        crate::RouteAdmission::from_bind(
            Some(crate::tests::reserved("callosum")),
            Some(&crate::tests::app_stamp()),
        ),
    );
    let p =
        json!({"incident_id":sample["incident_id"],"recovery_id":sample["recovery_id"],"signer":A});
    for method in METHODS {
        assert!(handler.admit(method, direct).is_err());
        assert!(handler.admit(method, paired).is_err());
        assert!(handler.admit(method, local).is_ok());
    }
    assert_eq!(handler.serve_recovery(WITNESS,p.clone(),local,Instant::now()).await.unwrap(),
        br#"{"result":{"applied_log_position":12,"done":false,"receipt_state":"unknown","recovery_revision":0,"state":"unknown"}}"#);
    handler.admission_for(local).disconnected.cancel();
    assert_eq!(
        handler
            .serve_recovery(WITNESS, p, local, Instant::now())
            .await
            .unwrap_err()
            .code,
        "caller_forbidden"
    );
}
