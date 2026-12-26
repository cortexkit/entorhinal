use super::*;
use crate::tool_provider::tests::Fixture;
use entorhinal_core::{
    agent::consent::{GrantClass, StandingGrant},
    catalog_grants::{Operation, PublisherGrant},
    RegistryStore,
};
use std::{collections::VecDeque, path::Path, sync::Mutex};

type Log = Arc<Mutex<Vec<Call>>>;

#[derive(Debug, PartialEq, Eq)]
enum Call {
    Pull,
    Publish(Vec<u8>),
    Ack,
    Term,
}

struct FakeDelivery(Vec<u8>, Log);

#[async_trait]
impl Delivery for FakeDelivery {
    fn body(&self) -> &[u8] {
        &self.0
    }

    async fn ack(self) -> Result<(), String> {
        self.1.lock().unwrap().push(Call::Ack);
        Ok(())
    }

    async fn term(self) -> Result<(), String> {
        self.1.lock().unwrap().push(Call::Term);
        Ok(())
    }
}

#[derive(Default)]
struct FakeInbox {
    pending: VecDeque<Vec<u8>>,
    unacked: bool,
    fail_publish: bool,
    log: Log,
}

#[async_trait]
impl Inbox for FakeInbox {
    type Delivery = FakeDelivery;

    async fn is_empty(&mut self) -> Result<bool, String> {
        Ok(self.pending.is_empty() && !self.unacked)
    }

    async fn next(&mut self) -> Result<Option<FakeDelivery>, String> {
        self.log.lock().unwrap().push(Call::Pull);
        self.pending
            .pop_front()
            .map(|body| Some(FakeDelivery(body, self.log.clone())))
            .ok_or_else(|| "bus lost".into())
    }

    async fn publish(&mut self, _: &str, body: Vec<u8>) -> Result<(), String> {
        self.log.lock().unwrap().push(Call::Publish(body));
        if self.fail_publish {
            return Err("publish failed".into());
        }
        Ok(())
    }
}

impl FakeInbox {
    async fn deliver(&mut self, worker: &Worker, body: Vec<u8>) -> Vec<u8> {
        self.pending.push_back(body);
        self.log.lock().unwrap().clear();
        worker.step(self).await.unwrap();
        let trace = self.log.lock().unwrap();
        let [Call::Pull, Call::Publish(body), Call::Ack] = trace.as_slice() else {
            panic!("expected pull, publish, and ack in order; got {trace:?}");
        };
        body.clone()
    }
}

const REQUEST_TIME: i64 = 1_500_000;
const APPLIED_TIME: i64 = 1_500_200;

fn event(id: &str) -> Vec<u8> {
    serde_json::to_vec(
        &json!({"revoke_id":"rvk_42", "module":"entorhinal", "grant_id":id,
        // Cingulate can send timestamps that do not match the stored grant.
        "granted_at_ms": 1_000_000, "requested_at_ms": REQUEST_TIME}),
    )
    .unwrap()
}

fn record_vector(name: &str, body: &[u8]) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/grant-revoke-v1")
        .join(format!("served-{name}.json"));
    if std::env::var_os("ENTO_WRITE_SERVED_VECTORS").is_some() {
        std::fs::write(&path, body).unwrap();
    }
    assert_eq!(std::fs::read(path).unwrap(), body);
}

fn workspace_grant(f: &Fixture, store: &RegistryStore, id: &str, granted_at_ms: i64) {
    store
        .consent_transaction(|tx| {
            tx.put_grant(&StandingGrant {
                id: id.into(),
                holder_agent_id: f.agents[0].clone(),
                class: GrantClass::RegisterProject,
                scope_id: "W".into(),
                granted_at_ms,
                card_ref: format!("el_{granted_at_ms}"),
                revoked_at_ms: None,
            })
        })
        .unwrap();
}

#[tokio::test]
async fn grant_revoke_workspace_clock_skew_matches_served_vectors() {
    let mut f = Fixture::new();
    f.handler.clock = || APPLIED_TIME;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let worker = f.handler.grant_revoke_worker();
    let mut bus = FakeInbox::default();
    let id = "grt_02";

    workspace_grant(&f, &store, id, APPLIED_TIME + 1);
    let confirmed = bus.deliver(&worker, event(id)).await;
    record_vector("revoked", &confirmed);
    assert_eq!(
        store.consent_grants().unwrap()[0].revoked_at_ms,
        Some(APPLIED_TIME)
    );

    let confirmed = bus.deliver(&worker, event(id)).await;
    record_vector("not-found", &confirmed);
    assert_eq!(
        store.consent_grants().unwrap()[0].revoked_at_ms,
        Some(APPLIED_TIME)
    );
}

#[test]
fn grant_revoke_legacy_confirmation_encoding_matches_served_vector() {
    let confirmation = Confirmation {
        revoke_id: "rvk_42".into(),
        grant_id: "grt_02".into(),
        outcome: RevokeOutcome::KeptRegranted,
        applied_at_ms: APPLIED_TIME,
    };
    record_vector(
        "kept-regranted",
        &serde_json::to_vec(&confirmation).unwrap(),
    );
}

#[tokio::test]
async fn grant_revoke_workspace_superseded_id_leaves_regrant_live() {
    let mut f = Fixture::new();
    f.handler.clock = || APPLIED_TIME;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let worker = f.handler.grant_revoke_worker();
    workspace_grant(&f, &store, "workspace-old", REQUEST_TIME - 2);
    workspace_grant(&f, &store, "workspace-new", REQUEST_TIME - 1);

    let body = FakeInbox::default()
        .deliver(&worker, event("workspace-old"))
        .await;
    assert_eq!(json_body(&body)["outcome"], "not_found");
    let grants = store.consent_grants().unwrap();
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].id, "workspace-new");
    assert_eq!(grants[0].card_ref, format!("el_{}", REQUEST_TIME - 1));
    assert_eq!(grants[0].revoked_at_ms, None);
}

fn json_body(body: &[u8]) -> serde_json::Value {
    serde_json::from_slice(body).unwrap()
}

#[tokio::test(start_paused = true)]
async fn grant_revoke_first_drain_stops_waiting_at_two_seconds() {
    let drain = FirstDrain::default();
    let wait = drain.wait(Instant::now() + Duration::from_secs(10));
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    tokio::time::advance(Duration::from_millis(1999)).await;
    assert!(futures_util::poll!(&mut wait).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        futures_util::poll!(&mut wait),
        std::task::Poll::Ready(false)
    );
}

fn publisher_grant(f: &Fixture, granted_at_ms: i64) -> PublisherGrant {
    PublisherGrant {
        id: "publisher-old".into(),
        publisher_fingerprint: "ab".repeat(32),
        operation: Operation::Install,
        placement_agent_id: f.agents[0].clone(),
        ceiling: vec!["cap/old.read@1".into()],
        card_ref: Some("el_old".into()),
        granted_at_ms,
        revoked_at_ms: None,
    }
}

#[tokio::test]
async fn grant_revoke_legacy_publisher_clock_skew_writes_one_revoke_audit_row() {
    let mut f = Fixture::new();
    f.handler.clock = || APPLIED_TIME;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let worker = f.handler.grant_revoke_worker();
    let mut bus = FakeInbox::default();
    let grant = publisher_grant(&f, APPLIED_TIME + 1);
    store
        .insert_publisher_grant(&grant, &json!("setup"))
        .unwrap();
    for (outcome, revoked_at) in [
        ("revoked", Some(APPLIED_TIME)),
        ("not_found", Some(APPLIED_TIME)),
    ] {
        let body = bus.deliver(&worker, event(&grant.id)).await;
        assert_eq!(json_body(&body)["outcome"], outcome);
        assert_eq!(
            store.publisher_grants().unwrap()[0].revoked_at_ms,
            revoked_at
        );
    }
    let audit = store.catalog_audit().unwrap();
    let kinds: Vec<_> = audit
        .iter()
        .map(|row| row["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["grant_insert", "grant_revoke"]);
    assert_eq!(
        audit[1]["detail"]["principal"],
        json!(crate::tests::reserved("cingulate"))
    );
}

#[tokio::test]
async fn grant_revoke_publisher_superseded_id_leaves_regrant_live() {
    let mut f = Fixture::new();
    f.handler.clock = || APPLIED_TIME;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let worker = f.handler.grant_revoke_worker();
    let mut grant = publisher_grant(&f, REQUEST_TIME - 2);
    store
        .insert_publisher_grant(&grant, &json!("setup"))
        .unwrap();
    grant.id = "publisher-new".into();
    grant.ceiling = vec!["cap/new.read@1".into()];
    grant.card_ref = Some("el_new".into());
    grant.granted_at_ms = REQUEST_TIME - 1;
    store
        .insert_publisher_grant(&grant, &json!("setup"))
        .unwrap();

    let body = FakeInbox::default()
        .deliver(&worker, event("publisher-old"))
        .await;
    assert_eq!(json_body(&body)["outcome"], "not_found");
    let grants = store.publisher_grants().unwrap();
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].id, grant.id);
    assert_eq!(grants[0].card_ref, grant.card_ref);
    assert_eq!(grants[0].ceiling, ["cap/new.read@1", "cap/old.read@1"]);
    assert_eq!(grants[0].revoked_at_ms, None);
}

#[tokio::test]
async fn grant_revoke_publisher_regrant_drops_revoked_ceiling() {
    let f = Fixture::new();
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    let principal = json!("setup");
    let mut grant = publisher_grant(&f, REQUEST_TIME - 1);
    store.insert_publisher_grant(&grant, &principal).unwrap();
    assert!(store
        .revoke_publisher_grant(&grant.id, APPLIED_TIME, &principal)
        .unwrap());

    grant.id = "publisher-new".into();
    grant.ceiling = vec!["cap/new.read@1".into()];
    grant.card_ref = Some("el_new".into());
    grant.granted_at_ms = APPLIED_TIME + 1;
    store.insert_publisher_grant(&grant, &principal).unwrap();

    let grants = store.publisher_grants().unwrap();
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].ceiling, ["cap/new.read@1"]);
    assert_eq!(grants[0].id, grant.id);
    assert_eq!(grants[0].card_ref, grant.card_ref);
    assert_eq!(grants[0].revoked_at_ms, None);
}

#[tokio::test]
async fn grant_revoke_publish_failure_leaves_delivery_unacked_and_first_drain_pending() {
    let mut f = Fixture::new();
    f.handler.clock = || APPLIED_TIME;
    let store = f.handler.with_store(|store| Ok(store.clone())).unwrap();
    workspace_grant(&f, &store, "grt_02", REQUEST_TIME - 1);
    let worker = f.handler.grant_revoke_worker();
    let body = event("grt_02");
    let mut bus = FakeInbox {
        pending: VecDeque::from([body.clone()]),
        unacked: true,
        fail_publish: true,
        ..FakeInbox::default()
    };
    assert_eq!(worker.step(&mut bus).await.unwrap_err(), "publish failed");
    assert_eq!(
        store.consent_grants().unwrap()[0].revoked_at_ms,
        Some(APPLIED_TIME)
    );
    assert!(matches!(
        bus.log.lock().unwrap().as_slice(),
        [Call::Pull, Call::Publish(_)]
    ));

    // Nothing new is queued, but the outstanding delivery has not redelivered yet.
    assert_eq!(worker.step(&mut bus).await.unwrap_err(), "bus lost");
    assert!(!worker.drain.ready());
    bus.fail_publish = false;
    let confirmed = bus.deliver(&worker, body).await;
    assert_eq!(json_body(&confirmed)["outcome"], "not_found");
    bus.unacked = false;
    // An empty snapshot completes the drain. The next pull can fail without
    // suspending standing grants again.
    assert_eq!(worker.step(&mut bus).await.unwrap_err(), "bus lost");
    assert!(worker.drain.ready());
}
