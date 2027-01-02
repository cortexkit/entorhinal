use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use async_trait::async_trait;

mod end_all;
mod history;
mod lift_limit;
mod offline;
mod phone;
use entorhinal_core::{
    mail_assignments::{
        AssignmentInput, AssignmentState, MailAckStatus, MailComputerAck, MailMutation, MailSource,
    },
    HubContinuation, RegistryStore,
};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    peer::{CallerAttestation, CallerClaim, CallerOrigin, OperatorApp},
    scope::ScopeStamp,
    Principal,
};
use tokio::{
    sync::{Notify, Semaphore},
    time::{timeout, Instant},
};

use super::{
    fake_mail_source::FakeMailSource,
    provider_client::{Availability, MailSourceClient},
};
use super::{ACCESS, ACK, ACTIVE, COMMIT, PREPARE, READ, RESTRICTIONS, RESULT, WATCH};
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    hub_identity_log::{LocalReplan, SharedLog},
    tests::{app_stamp, flow_stamp, phone_stamp, reserved, scratch_descriptor},
    HandlerError, ProjectsHandler, RouteAdmission, RouteKey,
};

const BOX: &str = "01010101010101010101010101010101";
const REMOTE_BOX: &str = "02020202020202020202020202020202";
const DIRECT: RouteKey = (1, 1);
const PLEXUS: RouteKey = (2, 1);
const CEREB: RouteKey = (3, 1);
const APP: RouteKey = (4, 1);
const PHONE: RouteKey = (5, 1);
const BASAL: RouteKey = (6, 1);
const PREFRONTAL: RouteKey = (7, 1);
const BASAL_SCOPED: RouteKey = (8, 1);
const OPERATOR_APP: RouteKey = (9, 1);
const OTHER_APP: RouteKey = (10, 1);
const AGENT: &str = "agent_0123456789abcdef";
const OTHER: &str = "agent_1123456789abcdef";
const UNRESTRICTED: &str = "agent_2123456789abcdef";
const INCARNATION: &str = "daemon-mail-1";
const GMAIL: &str = r#"{"source":"gmail","addresses":[{"address_id":"adr-1","address":"billing@example.com","account_name":"billing@example.com","can_assign":true},{"address_id":"adr-2","address":"ada@example.org","account_name":"ada@example.org","can_assign":false,"reason":"not_readable"}]}"#;

fn ready(spawn: u64) -> Availability {
    Availability::Ready {
        incarnation: Some(INCARNATION.into()),
        spawn: Some(spawn),
        last_exit_ms: None,
    }
}

struct NoopWatchTransport;

#[async_trait]
impl crate::watches::WatchTransport for NoopWatchTransport {
    async fn emit(&self, _: Vec<u8>) -> Result<(), HandlerError> {
        panic!("refused watch must never emit frames")
    }

    async fn ended(&self) {
        std::future::pending::<()>().await
    }
}

#[derive(Default)]
struct Prompt {
    calls: Mutex<Vec<(RouteKey, String)>>,
    words: Mutex<Option<Value>>,
    decline: AtomicBool,
    declined_recently: AtomicBool,
    unavailable: AtomicBool,
    on_confirm: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.calls.lock().unwrap().push((route, summary.into()));
        if let Some(action) = self.on_confirm.lock().unwrap().take() {
            action();
        }
        if self.unavailable.load(Ordering::Acquire) {
            Err(OperatorConfirmError::PresenceUnavailable)
        } else if self.decline.load(Ordering::Acquire) {
            Err(OperatorConfirmError::Declined)
        } else if self.declined_recently.load(Ordering::Acquire) {
            Err(OperatorConfirmError::DeclinedRecently {
                retry_after_ms: Some(4_000),
            })
        } else {
            Ok(())
        }
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: RouteKey,
        _: &str,
    ) -> Result<(), OperatorConfirmError> {
        panic!("mail presence must never use the trusted-app bypass");
    }

    async fn ask_operator(
        &self,
        summary: &str,
        words: Option<Value>,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.words.lock().unwrap().clone_from(&words);
        self.confirm_operator(summary, route).await
    }
}

struct Fixture {
    dir: PathBuf,
    handler: Arc<ProjectsHandler>,
    source: Arc<FakeMailSource>,
    prompt: Arc<Prompt>,
}

impl Fixture {
    fn new(label: &str) -> Self {
        Self::with_clock(label, || 700)
    }

    fn with_clock(label: &str, clock: fn() -> i64) -> Self {
        let (dir, descriptor) = scratch_descriptor(label);
        let prompt = Arc::new(Prompt::default());
        let mut handler = ProjectsHandler::with_runtime("mail-fixture".into(), clock)
            .with_operator_confirmer(prompt.clone());
        handler.health.origin.set_daemon(Some(BOX.into()));
        handler.mail.ids = Some(AtomicI64::new(1));
        let source = Arc::new(FakeMailSource {
            discovery: Mutex::new(Ok(BTreeMap::from([
                ("plexus".into(), ready(1)),
                ("cerebellum".into(), ready(1)),
            ]))),
            gmail: Mutex::new(GMAIL.as_bytes().to_vec()),
        });
        handler.mail.client = source.clone();
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
            .unwrap();
        for (id, name) in [(AGENT, "Mail owner"), (OTHER, "Other owner")] {
            store
                .with_principal("reserved:prefrontal")
                .agent_mutation_with_id(
                    "agent.create",
                    json!({"role":"assistant","name":name,"tag":"mail","request_key":id}),
                    10,
                    Some(id),
                )
                .unwrap();
        }
        handler.health.origin.check(&store).unwrap();
        *handler.store.lock().unwrap() = Some(store);
        let handler = Arc::new(handler);
        assert!(handler.this.set(Arc::downgrade(&handler)).is_ok());
        let fixture = Self {
            dir,
            handler,
            prompt,
            source,
        };
        fixture.bind(DIRECT, Principal::Direct, None);
        fixture.bind_operator_app(OPERATOR_APP, super::OPERATOR_APP_ID);
        fixture.bind_operator_app(OTHER_APP, "other-app");
        fixture.bind_provider(PLEXUS, "plexus", INCARNATION, 1);
        fixture.bind_provider(CEREB, "cerebellum", INCARNATION, 1);
        fixture.bind(APP, reserved("callosum"), Some(&app_stamp()));
        fixture.bind(PHONE, reserved("callosum"), Some(&phone_stamp(None)));
        fixture.bind(BASAL, reserved("basal"), None);
        fixture.bind(PREFRONTAL, reserved("prefrontal"), None);
        fixture.bind(
            BASAL_SCOPED,
            reserved("basal"),
            Some(&flow_stamp(Some("flow-x"))),
        );
        fixture
    }

    fn bind(&self, route: RouteKey, principal: Principal, scope: Option<&ScopeStamp>) {
        self.handler
            .route_admissions()
            .insert(route, RouteAdmission::from_bind(Some(principal), scope));
    }

    fn bind_operator_app(&self, route: RouteKey, app: &str) {
        let mut admission = RouteAdmission::from_bind(Some(Principal::Direct), None);
        admission.operator_app = Some(OperatorApp::new(app, 42));
        self.handler.route_admissions().insert(route, admission);
    }

    fn bind_provider(&self, route: RouteKey, module: &str, incarnation: &str, spawn: u64) {
        let mut admission = RouteAdmission::from_bind(Some(reserved(module)), None);
        admission.caller_attestation = Some(
            CallerAttestation::new(
                incarnation,
                spawn,
                1,
                CallerClaim::Own,
                true,
                CallerOrigin::Release,
                "",
            )
            .unwrap(),
        );
        self.handler.route_admissions().insert(route, admission);
    }

    async fn watch_request(&self, route: RouteKey, params: Value) -> Value {
        let body = json!({"method":WATCH,"params":params});
        match self
            .handler
            .serve_watch(
                &NoopWatchTransport,
                &serde_json::to_vec(&body).unwrap(),
                route,
            )
            .await
        {
            HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
            HandlerOutcome::Error { code, message } => {
                json!({"error":{"code":code,"message":message}})
            }
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => json!({"error":{"code":code,"message":message,"detail":detail}}),
            _ => panic!("unexpected watch outcome on {route:?}"),
        }
    }

    fn store(&self) -> RegistryStore {
        self.handler.with_store(|store| Ok(store.clone())).unwrap()
    }

    async fn request(&self, route: RouteKey, method: &str, params: Value) -> Value {
        let body = json!({"method":method,"params":params});
        match self
            .handler
            .handle_served_request(&serde_json::to_vec(&body).unwrap(), route)
            .await
        {
            HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
            HandlerOutcome::Error { code, message } => {
                json!({"error":{"code":code,"message":message}})
            }
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => json!({"error":{"code":code,"message":message,"detail":detail}}),
            _ => panic!("unexpected outcome for {method}"),
        }
    }

    async fn ok(&self, route: RouteKey, method: &str, params: Value) -> Value {
        let reply = self.request(route, method, params).await;
        assert!(reply.get("result").is_some(), "{method}: {reply}");
        reply["result"].clone()
    }

    async fn prepare(&self, route: RouteKey, agent: &str, change: Value) -> Value {
        self.ok(route, PREPARE, json!({"agent_id":agent,"change":change}))
            .await
    }

    async fn ack(&self, route: RouteKey) -> Value {
        self.ok(
            route,
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"1"}),
        )
        .await
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn assign() -> Value {
    json!({"kind":"assign","source":"gmail","module_id":"plexus","computer_id":BOX,"address_id":"adr-1","rule":{"all_new":true}})
}

fn commit(review: &Value, request_id: &str) -> Value {
    json!({"review_id":review["review_id"],"digest":review["digest"],"request_id":request_id})
}

#[tokio::test]
async fn served_admission_uses_route_principal_and_operator_app_stamp_only() {
    let f = Fixture::new("mail-admission");
    let fonso = (20, 1);
    let flow = (21, 1);
    let non_provider = (22, 1);
    let paired_fonso = (23, 1);
    let scoped_operator = (24, 1);
    let mut stamp = app_stamp();
    stamp.attributes.agent_id = Some(AGENT.into());
    f.bind(paired_fonso, reserved("callosum"), Some(&stamp));
    f.bind(fonso, Principal::Direct, Some(&flow_stamp(None)));
    f.bind(flow, reserved("plexus"), Some(&flow_stamp(Some("flow-x"))));
    f.bind(non_provider, reserved("basal"), None);
    let mut scoped_app =
        RouteAdmission::from_bind(Some(Principal::Direct), Some(&flow_stamp(None)));
    scoped_app.operator_app = Some(OperatorApp::new(super::OPERATOR_APP_ID, 42));
    f.handler
        .route_admissions()
        .insert(scoped_operator, scoped_app);

    for route in [
        DIRECT,
        OTHER_APP,
        APP,
        fonso,
        flow,
        paired_fonso,
        scoped_operator,
        PLEXUS,
        CEREB,
        BASAL,
        PREFRONTAL,
    ] {
        for method in [PREPARE, COMMIT, RESULT, READ] {
            let reply = f.request(route, method, json!({})).await;
            assert_eq!(
                reply["error"]["code"], "caller_forbidden",
                "{method} on {route:?}: {reply}"
            );
        }
        assert_eq!(
            f.handler.admit(WATCH, route).unwrap_err().code,
            "caller_forbidden",
            "watch admit on {route:?}"
        );
        let watch_reply = f.watch_request(route, json!({})).await;
        assert_eq!(
            watch_reply["error"]["code"], "caller_forbidden",
            "serve_watch on {route:?}: {watch_reply}"
        );
    }
    for route in [
        DIRECT,
        OPERATOR_APP,
        OTHER_APP,
        APP,
        PHONE,
        fonso,
        flow,
        paired_fonso,
        non_provider,
        BASAL,
        PREFRONTAL,
    ] {
        for (method, params) in [
            (RESTRICTIONS, json!({})),
            (ACCESS, json!({"agent_id":AGENT})),
            (ACK, json!({"agent_id":AGENT,"restriction_revision":"1"})),
        ] {
            let reply = f.request(route, method, params).await;
            assert_eq!(
                reply["error"]["code"], "caller_forbidden",
                "{method} on {route:?}: {reply}"
            );
        }
    }
    for route in [
        DIRECT,
        OPERATOR_APP,
        OTHER_APP,
        APP,
        PHONE,
        fonso,
        flow,
        paired_fonso,
        PLEXUS,
        CEREB,
        BASAL_SCOPED,
    ] {
        let reply = f.request(route, ACTIVE, json!({})).await;
        assert_eq!(
            reply["error"]["code"], "caller_forbidden",
            "active on {route:?}: {reply}"
        );
    }
    for route in [BASAL, PREFRONTAL] {
        f.ok(route, ACTIVE, json!({})).await;
    }
    for route in [PLEXUS, CEREB] {
        f.ok(route, RESTRICTIONS, json!({})).await;
        f.ok(route, ACCESS, json!({"agent_id":AGENT})).await;
    }
    let spoof = f
        .request(
            PLEXUS,
            ACCESS,
            json!({"agent_id":AGENT,"module_id":"cerebellum"}),
        )
        .await;
    assert_eq!(spoof["error"]["code"], "invalid_params");
    f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert!(f.handler.admit(WATCH, OPERATOR_APP).is_ok());
    assert_eq!(
        f.prepare(OPERATOR_APP, AGENT, assign()).await["needs_presence"],
        true
    );
}

#[tokio::test]
async fn commit_presence_cannot_be_bypassed_but_narrowing_and_unassign_do_not_prompt() {
    let f = Fixture::new("mail-presence");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    let request = commit(&review, "assign");
    f.prompt.decline.store(true, Ordering::Release);
    assert_eq!(
        f.request(OPERATOR_APP, COMMIT, request.clone()).await["error"]["code"],
        "not_verified"
    );
    assert!(f
        .store()
        .mail_assignments_for_agent(AGENT)
        .unwrap()
        .assignments
        .is_empty());
    f.prompt.decline.store(false, Ordering::Release);
    let first = f.ok(OPERATOR_APP, COMMIT, request.clone()).await;
    assert_eq!(first["state"], "pending");
    assert!(first.get("effective_ms").is_none());
    assert_eq!(f.ok(OPERATOR_APP, COMMIT, request.clone()).await, first);
    let mut wrong = request.clone();
    wrong["digest"] = json!("0".repeat(64));
    assert_eq!(
        f.request(OPERATOR_APP, COMMIT, wrong).await["error"]["code"],
        "request_key_reused"
    );
    let id = first["assignment_id"].clone();
    let narrow = f.prepare(OPERATOR_APP, AGENT, json!({"kind":"edit","assignment_id":id,"expected_revision":"1","rule":{"from":["partner@example.org"]}})).await;
    assert_eq!(narrow["rule_change"], "narrower");
    assert_eq!(narrow["needs_presence"], false);
    assert_eq!(
        f.ok(OPERATOR_APP, COMMIT, commit(&narrow, "narrow")).await["revision"],
        "2"
    );
    let wider = f.prepare(OPERATOR_APP, AGENT, json!({"kind":"edit","assignment_id":id,"expected_revision":"2","rule":{"all_new":true}})).await;
    assert_eq!(wider["rule_change"], "wider");
    assert_eq!(wider["needs_presence"], true);
    assert_eq!(
        f.ok(OPERATOR_APP, COMMIT, commit(&wider, "wide")).await["revision"],
        "3"
    );
    let unassign = f
        .prepare(
            OPERATOR_APP,
            AGENT,
            json!({"kind":"unassign","assignment_id":id,"expected_revision":"3"}),
        )
        .await;
    assert_eq!(unassign["needs_presence"], false);
    assert_eq!(
        f.ok(OPERATOR_APP, COMMIT, commit(&unassign, "unassign"))
            .await["removed"],
        true
    );
    let prompts = f.prompt.calls.lock().unwrap();
    assert_eq!(prompts.len(), 3);
    assert!(prompts.iter().all(|(route, _)| *route == OPERATOR_APP));
    assert!(prompts[0].1.contains("billing@example.com"));
    assert_eq!(
        prompts[0].1,
        "Let Fonso Mail owner read mail from billing@example.com? It loses wider access to your mail on all your computers."
    );
    // The limit already holds, so a wider rule doesn't announce it again.
    assert_eq!(
        prompts[2].1,
        "Change which messages from billing@example.com Fonso Mail owner can read?"
    );
    assert!(f
        .store()
        .mail_assignments_for_agent(AGENT)
        .unwrap()
        .restriction
        .is_some());
}

#[tokio::test]
async fn commit_rechecks_source_and_replays_changed_since_review_without_prompting_again() {
    let f = Fixture::new("mail-changed-after-prompt");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    let source = f.source.clone();
    *f.prompt.on_confirm.lock().unwrap() = Some(Box::new(move || {
        *source.gmail.lock().unwrap() = GMAIL
            .replace("billing@example.com", "new@example.com")
            .into_bytes();
    }));
    let request = commit(&review, "changed");
    let failure = f.request(OPERATOR_APP, COMMIT, request.clone()).await;
    assert_eq!(failure["error"]["code"], "changed_since_review");
    *f.source.gmail.lock().unwrap() = GMAIL.as_bytes().to_vec();
    assert_eq!(f.request(OPERATOR_APP, COMMIT, request).await, failure);
    assert_eq!(
        f.ok(OPERATOR_APP, RESULT, json!({"request_id":"changed"}))
            .await,
        json!({"status":"not_done","code":"changed_since_review"})
    );
    assert_eq!(
        f.request(DIRECT, RESULT, json!({"request_id":"changed"}))
            .await["error"]["code"],
        "caller_forbidden"
    );
    assert_eq!(
        f.request(APP, RESULT, json!({"request_id":"changed"}))
            .await["error"]["code"],
        "caller_forbidden"
    );
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert!(f
        .store()
        .mail_assignments_for_agent(AGENT)
        .unwrap()
        .assignments
        .is_empty());
}

struct Head {
    checks: AtomicUsize,
    unreachable: AtomicBool,
    linked: AtomicBool,
    started: Notify,
    release: Semaphore,
}

#[async_trait]
impl SharedLog for Head {
    fn mail_members(&self, _: u64) -> Option<Vec<(String, u64)>> {
        Some(vec![(BOX.into(), 0), (REMOTE_BOX.into(), 0)])
    }

    fn linked(&self) -> bool {
        self.linked.load(Ordering::Acquire)
    }

    async fn catch_up(&self, _: Instant) -> Result<(), HandlerError> {
        self.checks.fetch_add(1, Ordering::AcqRel);
        self.started.notify_one();
        self.release.acquire().await.unwrap().forget();
        if self.unreachable.load(Ordering::Acquire) {
            Err(super::hub_not_ready())
        } else {
            Ok(())
        }
    }

    async fn applied(&self, _: Instant) -> Result<u64, HandlerError> {
        Ok(0)
    }
    async fn start_installed_tail(
        &self,
        _: Instant,
    ) -> Result<tokio::task::JoinHandle<()>, HandlerError> {
        unreachable!()
    }
    async fn append_local(
        &self,
        _: &str,
        _: &str,
        _: u64,
        _: Value,
        _: Option<&HubContinuation>,
        _: LocalReplan,
        _: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        unreachable!()
    }
}

#[tokio::test]
async fn fresh_access_coalesces_one_live_head_and_fails_closed_after_hub_loss() {
    let f = Fixture::new("mail-fresh");
    f.handler.health.hub_membership.store(1, Ordering::Release);
    f.store().apply_entry("fixture", "{}", "fixture", None, |tx| {
        tx.execute("UPDATE identity_log_state SET state='enabled',last_applied_position=7,last_seen_head=7", [])?;
        Ok(())
    }).unwrap();
    let head = Arc::new(Head {
        checks: AtomicUsize::new(0),
        unreachable: AtomicBool::new(false),
        linked: AtomicBool::new(true),
        started: Notify::new(),
        release: Semaphore::new(0),
    });
    *f.handler.hub_shared_log.lock().unwrap() = Some(head.clone());
    let request = json!({"agent_id":AGENT,"fresh":true});
    crate::hub_residence::install_observed_claim(&f.handler, AGENT, BOX);
    let first = f.request(PLEXUS, ACCESS, request.clone());
    let second = f.request(CEREB, ACCESS, request.clone());
    let drive = async {
        head.started.notified().await;
        // Wait until both requests hold receivers for the in-flight check.
        timeout(Duration::from_secs(2), async {
            while f.handler.mail.fresh_joined.load(Ordering::Acquire) < 2 {
                assert_eq!(head.checks.load(Ordering::Acquire), 1);
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        head.release.add_permits(1);
    };
    let (a, b, ()) = tokio::join!(first, second, drive);
    assert_eq!(a["result"]["sync_state"], "current");
    assert_eq!(b, a);
    assert_eq!(head.checks.load(Ordering::Acquire), 1);
    head.unreachable.store(true, Ordering::Release);
    head.release.add_permits(1);
    let refused = f.request(PLEXUS, ACCESS, request).await;
    assert_eq!(refused["error"]["code"], "hub_not_ready");
    assert!(refused.get("result").is_none());
    assert_eq!(head.checks.load(Ordering::Acquire), 2);
}

#[tokio::test]
async fn mail_sync_waits_for_each_live_provider_then_activates_and_keeps_scope() {
    let f = Fixture::new("mail-sync");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    let applied = f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    assert_eq!(applied["state"], "pending");
    assert!(f.handler.mail_sync_pass().await.unwrap());
    let rows = f.store().mail_assignments_for_agent(AGENT).unwrap();
    assert_eq!(rows.computer_acks[0].status, MailAckStatus::Waiting);
    assert_eq!(rows.assignments[0].state, AssignmentState::Pending);
    f.ack(PLEXUS).await;
    assert!(f.handler.mail_sync_pass().await.unwrap());
    assert_eq!(
        f.store()
            .mail_assignments_for_agent(AGENT)
            .unwrap()
            .assignments[0]
            .state,
        AssignmentState::Pending
    );
    f.handler.start_mail_sync();
    f.ack(CEREB).await;
    timeout(Duration::from_secs(3), async {
        loop {
            let changed = f.handler.commits.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
            if read["assignments"][0]["state"] == "active" {
                break;
            }
            changed.await;
        }
    })
    .await
    .unwrap();
    f.handler.stop_mail_sync().await;
    f.handler.hub_sql.wait().await;
    assert!(!f.handler.mail_sync_pass().await.unwrap());
    let rows = f.store().mail_assignments_for_agent(AGENT).unwrap();
    assert_eq!(rows.computer_acks[0].status, MailAckStatus::Confirmed);
    assert_eq!(rows.assignments[0].effective_ms, Some(700));
    assert_eq!(
        f.ok(PLEXUS, ACCESS, json!({"agent_id":AGENT})).await["assignments"][0]["assignment_id"],
        applied["assignment_id"]
    );
    assert_eq!(
        f.ok(CEREB, ACCESS, json!({"agent_id":AGENT})).await["assignments"],
        json!([])
    );
}

#[test]
fn activation_confirmation_requires_every_current_membership_episode() {
    use super::sync::all_computers_confirmed;
    let remote = REMOTE_BOX;
    let members = vec![(BOX.into(), 0), (remote.into(), 4)];
    let ack = |computer: &str, epoch| MailComputerAck {
        agent_id: AGENT.into(),
        computer_id: computer.into(),
        restriction_revision: "1".into(),
        status: MailAckStatus::Confirmed,
        reason: None,
        module_id: None,
        provider_set: vec![],
        updated_at_ms: 700,
        writer_episode: Some(epoch),
    };
    let mut acks = vec![ack(BOX, 0)];
    assert!(!all_computers_confirmed(&members, &acks, "1"));
    acks.push(ack(remote, 3));
    assert!(!all_computers_confirmed(&members, &acks, "1"));
    acks[1].writer_episode = Some(4);
    assert!(!all_computers_confirmed(&members, &acks, "2"));
    assert!(all_computers_confirmed(&members, &acks, "1"));
}

#[tokio::test]
async fn reconciler_does_not_activate_after_only_local_computer_confirms() {
    let f = Fixture::new("mail-remote-not-confirmed");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    f.ack(PLEXUS).await;
    f.ack(CEREB).await;
    let store = f.store();
    store
        .apply_mail_mutation(
            MailMutation::ComputerAck {
                agent_id: AGENT.into(),
                computer_id: BOX.into(),
                restriction_revision: 1,
                status: MailAckStatus::Confirmed,
                reason: None,
                module_id: None,
                provider_set_json: r#"["cerebellum","plexus"]"#.into(),
                updated_at_ms: 700,
            },
            "fixture",
        )
        .unwrap();
    store
        .apply_entry("fixture", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let hub = Arc::new(Head {
        checks: AtomicUsize::new(0),
        unreachable: AtomicBool::new(false),
        linked: AtomicBool::new(true),
        started: Notify::new(),
        release: Semaphore::new(2),
    });
    *f.handler.hub_shared_log.lock().unwrap() = Some(hub.clone());
    f.handler.mail_sync_pass().await.unwrap();
    assert_eq!(hub.checks.load(Ordering::Acquire), 2);
    let rows = store.mail_assignments_for_agent(AGENT).unwrap();
    assert_eq!(rows.computer_acks.len(), 1);
    assert_eq!(rows.computer_acks[0].status, MailAckStatus::Confirmed);
    assert_eq!(rows.assignments[0].state, AssignmentState::Pending);
}

#[tokio::test]
async fn discovery_failure_is_waiting_not_an_empty_confirmed_provider_set() {
    let f = Fixture::new("mail-unknown-inventory");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    *f.source.discovery.lock().unwrap() = Err(super::hub_not_ready());
    f.handler.mail_sync_pass().await.unwrap();
    let rows = f.store().mail_assignments_for_agent(AGENT).unwrap();
    assert_eq!(rows.computer_acks[0].status, MailAckStatus::Waiting);
    assert_eq!(
        rows.computer_acks[0].reason.unwrap().as_str(),
        "not_confirmed"
    );
    assert_eq!(rows.assignments[0].state, AssignmentState::Pending);
    *f.source.discovery.lock().unwrap() = Ok(BTreeMap::new());
    f.handler.mail_sync_pass().await.unwrap();
    let rows = f.store().mail_assignments_for_agent(AGENT).unwrap();
    assert_eq!(rows.computer_acks[0].status, MailAckStatus::Confirmed);
    assert!(rows.computer_acks[0].provider_set.is_empty());
    assert_eq!(
        rows.assignments[0].state,
        AssignmentState::Pending,
        "a removed source cannot activate a grant"
    );
}

struct MailWatchSink {
    notices: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    closed: Notify,
}

#[async_trait]
impl crate::watches::WatchTransport for MailWatchSink {
    async fn emit(&self, bytes: Vec<u8>) -> Result<(), HandlerError> {
        self.notices.send(bytes).unwrap();
        Ok(())
    }

    async fn ended(&self) {
        self.closed.notified().await;
    }
}

#[tokio::test]
async fn assignments_watch_wakes_on_provider_ack_and_releases_route() {
    let f = Fixture::new("mail-ack-watch");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    let (notices, mut incoming) = tokio::sync::mpsc::unbounded_channel();
    let sink = MailWatchSink {
        notices,
        closed: Notify::new(),
    };
    let request = serde_json::to_vec(&json!({"method":WATCH,"params":{"agent_id":AGENT}})).unwrap();
    let watch = f.handler.serve_watch(&sink, &request, OPERATOR_APP);
    let drive = async {
        let initial: Value = serde_json::from_slice(&incoming.recv().await.unwrap()).unwrap();
        assert_eq!(initial["kind"], "resync");
        assert_eq!(initial["agent_id"], AGENT);
        f.ack(PLEXUS).await;
        let notice: Value = serde_json::from_slice(&incoming.recv().await.unwrap()).unwrap();
        assert_eq!(notice["cursor"]["seq"], 1);
        sink.closed.notify_one();
    };
    let (outcome, ()) = timeout(Duration::from_secs(3), async { tokio::join!(watch, drive) })
        .await
        .unwrap();
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    assert_eq!(f.handler.health.watches_open.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn mail_bus_marker_changes_on_mutation_and_residence_without_ack_loop() {
    use crate::served_vectors::bus_changes_tests::{Published, KEYS};
    let f = Fixture::new("mail-bus-marker");
    let mut publisher = Published::start(&f.handler, Arc::default());
    let initial = publisher.take(KEYS).await["mail"]["generation"]
        .as_i64()
        .unwrap();
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    let assigned = publisher.take(&["mail", "registry"]).await["mail"]["generation"]
        .as_i64()
        .unwrap();
    assert!(assigned > initial);
    // Provider confirmations must not bump `entorhinal.changes` key `mail`
    // (otherwise providers watching that key would loop on their own acks).
    let ack_rev_before = f.handler.mail.ack_revision.load(Ordering::Acquire);
    f.ack(PLEXUS).await;
    assert_eq!(
        f.handler.mail.ack_revision.load(Ordering::Acquire),
        ack_rev_before + 1
    );
    // A duplicate ack from the same provider process is a pure no-op.
    f.ack(PLEXUS).await;
    assert_eq!(
        f.handler.mail.ack_revision.load(Ordering::Acquire),
        ack_rev_before + 1
    );
    // A partial computer ack (plexus confirmed, cerebellum still unconfirmed)
    // writes `mail.computer_ack` to the journal without bumping `mail`.
    f.handler.mail_sync_pass().await.unwrap();
    let _ = publisher.take(&["registry"]).await;
    f.ack(CEREB).await;
    // Activating the pending assignment advances `mail` once.
    f.handler.mail_sync_pass().await.unwrap();
    let mut activated = None;
    for _ in 0..4 {
        let (key, value) = publisher.next_put().await;
        if key == "mail" {
            activated = value["generation"].as_i64();
            break;
        }
    }
    let activated = activated.expect("mail.activate must publish mail marker");
    assert!(activated > assigned);
    f.handler.watches.resync_all();
    let mut moved = None;
    for _ in 0..4 {
        let (key, value) = publisher.next_put().await;
        if key == "mail" {
            let generation = value["generation"].as_i64().unwrap();
            if generation > activated {
                moved = Some(generation);
                break;
            }
        }
    }
    assert!(moved.expect("residence change must advance mail marker") > activated);
    crate::tests::stop_store_tasks(&f.handler).await;
}

#[tokio::test]
async fn provider_ack_is_bound_to_live_process_and_isolated_across_provider_set_changes() {
    let f = Fixture::new("mail-provider-spawn");
    // Start with only plexus installed so plexus settles on its own first.
    f.source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .remove("cerebellum");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    f.ack(PLEXUS).await;
    f.handler.mail_sync_pass().await.unwrap();
    let settled = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(settled["assignments"][0]["state"], "active");
    assert_eq!(settled["limit"]["waiting"], json!([]));

    // Adding a second provider keeps plexus's settled ack valid and waits only
    // for the new cerebellum process to read mail.restrictions and confirm.
    f.source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("cerebellum".into(), ready(1));
    f.handler.mail_sync_pass().await.unwrap();
    let waiting_cereb = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(
        waiting_cereb["limit"]["waiting"][0]["module_id"],
        "cerebellum"
    );
    assert_eq!(
        waiting_cereb["limit"]["waiting"][0]["reason"],
        "not_confirmed"
    );
    f.ack(CEREB).await;
    f.handler.mail_sync_pass().await.unwrap();
    let both_settled = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(both_settled["limit"]["waiting"], json!([]));

    // Restarting cerebellum to spawn 2 invalidates only cerebellum's ack.
    f.source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("cerebellum".into(), ready(2));
    // A late in-flight ack from spawn 1 is refused and cannot settle spawn 2.
    let stale = f
        .request(
            CEREB,
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"1"}),
        )
        .await;
    assert_eq!(stale["error"]["code"], "stale_caller");
    f.handler.mail_sync_pass().await.unwrap();
    let waiting_restart = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(
        waiting_restart["limit"]["waiting"][0]["module_id"],
        "cerebellum"
    );
    assert_eq!(
        waiting_restart["limit"]["waiting"][0]["reason"],
        "not_confirmed"
    );

    // Once spawn 2 confirms, both providers are settled without re-acking plexus.
    let cereb_v2 = (30, 1);
    f.bind_provider(cereb_v2, "cerebellum", INCARNATION, 2);
    f.ack(cereb_v2).await;
    f.handler.mail_sync_pass().await.unwrap();
    let recovered = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(recovered["limit"]["waiting"], json!([]));
}

#[tokio::test]
async fn mail_access_and_active_report_residence_without_weakening_restrictions() {
    let f = Fixture::new("mail-residence-access");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "pending")).await;
    f.ack(PLEXUS).await;
    f.ack(CEREB).await;
    f.handler.mail_sync_pass().await.unwrap();

    let here = f
        .ok(PLEXUS, ACCESS, json!({"agent_id":AGENT,"fresh":true}))
        .await;
    assert_eq!(here["residence"], "here");
    assert_eq!(here["residence_revision"], "0");
    assert_eq!(here["broad_access_restricted"], true);
    assert_eq!(here["assignments"].as_array().unwrap().len(), 1);
    let active_here = f.ok(BASAL, ACTIVE, json!({})).await;
    assert_eq!(active_here["residence_revision"], "0");
    assert_eq!(active_here["assignments"].as_array().unwrap().len(), 1);

    // When the Fonso moves off this computer, residence turns elsewhere and
    // mail.active drops it, while mail.access keeps restrictions in force.
    f.store()
        .record_replacement_notice(Some(
            entorhinal_core::computer_replacement::IncomingReplacement {
                id: "replace-1".into(),
                by: Some("Other Mac".into()),
                at_ms: 800,
                state: entorhinal_core::computer_replacement::ReplacementState::Replaced,
                same_key: false,
            },
        ))
        .unwrap();
    f.handler.watches.resync_all();

    let elsewhere = f
        .ok(PLEXUS, ACCESS, json!({"agent_id":AGENT,"fresh":true}))
        .await;
    assert_eq!(elsewhere["residence"], "elsewhere");
    assert_eq!(elsewhere["residence_revision"], "1");
    assert_eq!(elsewhere["broad_access_restricted"], true);
    assert_eq!(elsewhere["assignments"].as_array().unwrap().len(), 1);
    let active_elsewhere = f.ok(BASAL, ACTIVE, json!({})).await;
    assert_eq!(active_elsewhere["residence_revision"], "1");
    assert!(active_elsewhere["assignments"]
        .as_array()
        .unwrap()
        .is_empty());

    // Starting hub residence reports unknown rather than elsewhere, still keeping restrictions.
    let starting = Fixture::new("mail-residence-unknown");
    let review = starting.prepare(OPERATOR_APP, AGENT, assign()).await;
    starting
        .ok(OPERATOR_APP, COMMIT, commit(&review, "pending"))
        .await;
    starting.ack(PLEXUS).await;
    starting.ack(CEREB).await;
    starting.handler.mail_sync_pass().await.unwrap();
    starting
        .store()
        .apply_entry("fixture", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',last_applied_position=7,last_seen_head=7",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let unknown = starting.ok(PLEXUS, ACCESS, json!({"agent_id":AGENT})).await;
    assert_eq!(unknown["residence"], "unknown");
    assert_eq!(unknown["broad_access_restricted"], true);
    assert_eq!(unknown["assignments"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn served_vectors() {
    static VECTOR_CLOCK: AtomicI64 = AtomicI64::new(700);
    fn vector_clock() -> i64 {
        VECTOR_CLOCK.load(Ordering::Acquire)
    }
    VECTOR_CLOCK.store(700, Ordering::Release);
    let f = Fixture::with_clock("mail-served-vectors", vector_clock);
    let mut records = BTreeMap::new();
    let assign_request = json!({"agent_id":AGENT,"change":assign()});
    let review = record(
        &f,
        &mut records,
        "prepare-assign.json",
        OPERATOR_APP,
        PREPARE,
        assign_request,
    )
    .await;
    let first = record(
        &f,
        &mut records,
        "commit-pending.json",
        OPERATOR_APP,
        COMMIT,
        commit(&review, "pending"),
    )
    .await;
    assert_eq!(first["state"], "pending");
    let id = first["assignment_id"].clone();
    assert_eq!(
        record(
            &f,
            &mut records,
            "restriction-ack.json",
            PLEXUS,
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"1"})
        )
        .await["acked"],
        true
    );
    assert_eq!(
        record(
            &f,
            &mut records,
            "restriction-ack-cerebellum.json",
            CEREB,
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"1"})
        )
        .await["acked"],
        true
    );
    f.handler.mail_sync_pass().await.unwrap();
    let apple = json!({"kind":"assign","source":"apple_mail","module_id":"cerebellum","computer_id":BOX,"address_id":"address-1","rule":{"all_new":true}});
    let apple_review = f.prepare(OPERATOR_APP, AGENT, apple).await;
    let active = record(
        &f,
        &mut records,
        "commit-active.json",
        OPERATOR_APP,
        COMMIT,
        commit(&apple_review, "active"),
    )
    .await;
    assert_eq!(active["state"], "active");
    assert_eq!(active["effective_ms"], 700);

    let mut take = assign();
    take["kind"] = json!("move");
    take["assignment_id"] = id.clone();
    take["expected_revision"] = json!("1");
    take["expected_owner"] = json!(AGENT);
    let mov = record(
        &f,
        &mut records,
        "prepare-move.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":OTHER,"change":take}),
    )
    .await;
    assert_eq!(mov["previous"]["assignment_id"], id);
    assert_eq!(mov["needs_presence"], true);
    f.ok(OPERATOR_APP, COMMIT, commit(&mov, "move")).await;
    for route in [PLEXUS, CEREB] {
        f.ok(
            route,
            ACK,
            json!({"agent_id":OTHER,"restriction_revision":"1"}),
        )
        .await;
    }
    f.handler.mail_sync_pass().await.unwrap();
    assert_eq!(
        record(
            &f,
            &mut records,
            "result-done.json",
            OPERATOR_APP,
            RESULT,
            json!({"request_id":"active"})
        )
        .await["status"],
        "done"
    );
    assert_eq!(
        record(
            &f,
            &mut records,
            "result-unknown.json",
            OPERATOR_APP,
            RESULT,
            json!({"request_id":"never-sent"})
        )
        .await["status"],
        "unknown"
    );
    let mut wrong_move = assign();
    wrong_move["kind"] = json!("move");
    wrong_move["assignment_id"] = id.clone();
    wrong_move["expected_revision"] = json!("1");
    wrong_move["expected_owner"] = json!(OTHER);
    assert_eq!(
        f.request(
            OPERATOR_APP,
            PREPARE,
            json!({"agent_id":AGENT,"change":wrong_move})
        )
        .await["error"]["code"],
        "changed_since_review"
    );
    let taken = record(
        &f,
        &mut records,
        "prepare-address-taken.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":AGENT,"change":assign()}),
    )
    .await;
    assert_eq!(taken["error"]["code"], "address_taken");

    // Advance the clock before revision 2 so revision 1 stays in history as a
    // non-empty prior interval [700, 1700) for RuleHistory verification.
    VECTOR_CLOCK.store(1700, Ordering::Release);
    let assigned = active["assignment_id"].clone();
    let edit = json!({"kind":"edit","assignment_id":assigned,"expected_revision":"1","rule":{"from":["partner@example.org"]}});
    let narrow = record(
        &f,
        &mut records,
        "prepare-narrow-edit.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":AGENT,"change":edit}),
    )
    .await;
    assert_eq!(narrow["needs_presence"], false);
    f.ok(OPERATOR_APP, COMMIT, commit(&narrow, "narrow")).await;
    let edit = json!({"kind":"edit","assignment_id":assigned,"expected_revision":"2","rule":{"all_new":true}});
    let wide = record(
        &f,
        &mut records,
        "prepare-wide-edit.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":AGENT,"change":edit}),
    )
    .await;
    assert_eq!(wide["needs_presence"], true);
    let unassign = json!({"kind":"unassign","assignment_id":assigned,"expected_revision":"2"});
    let removal = record(
        &f,
        &mut records,
        "prepare-unassign.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":AGENT,"change":unassign}),
    )
    .await;
    assert_eq!(removal["needs_presence"], false);
    f.source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("cerebellum".into(), Availability::TooOld);
    let mut unowned = assign();
    unowned["address_id"] = json!("adr-2");
    let too_old = record(
        &f,
        &mut records,
        "prepare-too-old.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":OTHER,"change":unowned}),
    )
    .await;
    assert_eq!(too_old["error"]["code"], "too_old");
    f.source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("cerebellum".into(), ready(1));

    record(
        &f,
        &mut records,
        "assignments-read.json",
        OPERATOR_APP,
        READ,
        json!({"agent_id":AGENT}),
    )
    .await;
    let all = record(
        &f,
        &mut records,
        "assignments-read-all.json",
        OPERATOR_APP,
        READ,
        json!({}),
    )
    .await;
    assert!(all.get("agent_id").is_none() && all.get("limit").is_none());
    let active_list = record(&f, &mut records, "active.json", BASAL, ACTIVE, json!({})).await;
    assert_eq!(active_list["assignments"].as_array().unwrap().len(), 2);
    assert_eq!(active_list["sync_state"], "current");
    assert_eq!(active_list["residence_revision"], "0");
    let active_p1 = record(
        &f,
        &mut records,
        "active-page-1.json",
        BASAL,
        ACTIVE,
        json!({"limit":1}),
    )
    .await;
    assert!(active_p1["next_cursor"].is_object());
    assert_eq!(active_p1["residence_revision"], "0");
    let active_p2 = record(
        &f,
        &mut records,
        "active-page-2.json",
        BASAL,
        ACTIVE,
        json!({"cursor":active_p1["next_cursor"],"limit":1}),
    )
    .await;
    assert!(active_p2.get("next_cursor").is_none());
    assert_eq!(active_p2["residence_revision"], "0");
    for (file, method, params) in [
        (
            "prepare-refused-direct.json",
            PREPARE,
            json!({"agent_id":AGENT,"change":assign()}),
        ),
        (
            "commit-refused-direct.json",
            COMMIT,
            commit(&review, "direct-commit"),
        ),
        (
            "result-refused-direct.json",
            RESULT,
            json!({"request_id":"active"}),
        ),
        (
            "assignments-read-refused-direct.json",
            READ,
            json!({"agent_id":AGENT}),
        ),
        ("active-refused-direct.json", ACTIVE, json!({})),
        ("restrictions-refused-direct.json", RESTRICTIONS, json!({})),
        (
            "access-refused-direct.json",
            ACCESS,
            json!({"agent_id":AGENT,"fresh":true}),
        ),
        (
            "restriction-ack-refused-direct.json",
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"1"}),
        ),
    ] {
        let refused = record(&f, &mut records, file, DIRECT, method, params).await;
        assert_eq!(refused["error"]["code"], "caller_forbidden", "{file}");
    }
    let active_scoped = record(
        &f,
        &mut records,
        "active-refused-scoped.json",
        BASAL_SCOPED,
        ACTIVE,
        json!({}),
    )
    .await;
    assert_eq!(active_scoped["error"]["code"], "caller_forbidden");
    let r_p1 = record(
        &f,
        &mut records,
        "restrictions-page-1.json",
        CEREB,
        RESTRICTIONS,
        json!({"limit":1}),
    )
    .await;
    assert!(r_p1["next_cursor"].is_string());
    let r_p2 = record(
        &f,
        &mut records,
        "restrictions-page-2.json",
        CEREB,
        RESTRICTIONS,
        json!({"cursor":r_p1["next_cursor"],"limit":1}),
    )
    .await;
    assert!(r_p2.get("next_cursor").is_none());
    record(
        &f,
        &mut records,
        "restrictions.json",
        CEREB,
        RESTRICTIONS,
        json!({}),
    )
    .await;
    let access = record(
        &f,
        &mut records,
        "access.json",
        CEREB,
        ACCESS,
        json!({"agent_id":AGENT,"fresh":true}),
    )
    .await;
    assert_eq!(access["residence"], "here");
    assert_eq!(access["residence_revision"], "0");
    assert_eq!(access["assignments"][0]["effective_ms"], 1700);
    assert_eq!(
        access["assignments"][0]["history"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Record a deterministic not_done receipt via mail.result after a mid-commit mismatch.
    let mismatch_review = f
        .prepare(
            OPERATOR_APP,
            AGENT,
            json!({"kind":"edit","assignment_id":assigned,"expected_revision":"2","rule":{"from":["narrow@example.org"]}}),
        )
        .await;
    let source = f.source.clone();
    *f.prompt.on_confirm.lock().unwrap() = None;
    let prev = source.discovery.lock().unwrap().as_ref().unwrap().clone();
    source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("cerebellum".into(), Availability::TooOld);
    let _ = f
        .request(OPERATOR_APP, COMMIT, commit(&mismatch_review, "not-done"))
        .await;
    *source.discovery.lock().unwrap() = Ok(prev);
    assert_eq!(
        record(
            &f,
            &mut records,
            "result-not-done.json",
            OPERATOR_APP,
            RESULT,
            json!({"request_id":"not-done"})
        )
        .await,
        json!({"status":"not_done","code":"changed_since_review"})
    );

    // Record an elsewhere access reply proving restrictions stay intact when
    // the Fonso no longer lives on this computer.
    f.store()
        .record_replacement_notice(Some(
            entorhinal_core::computer_replacement::IncomingReplacement {
                id: "replace-1".into(),
                by: Some("Other Mac".into()),
                at_ms: 1800,
                state: entorhinal_core::computer_replacement::ReplacementState::Replaced,
                same_key: false,
            },
        ))
        .unwrap();
    f.handler.watches.resync_all();
    let elsewhere = record(
        &f,
        &mut records,
        "access-elsewhere.json",
        CEREB,
        ACCESS,
        json!({"agent_id":AGENT,"fresh":true}),
    )
    .await;
    assert_eq!(elsewhere["residence"], "elsewhere");
    assert_eq!(elsewhere["residence_revision"], "1");
    assert_eq!(elsewhere["broad_access_restricted"], true);
    assert_eq!(elsewhere["assignments"].as_array().unwrap().len(), 1);

    // Record watch refusal over serve_watch for plain local Direct without operator_app.
    let watch_refused = f.watch_request(DIRECT, json!({})).await;
    assert_eq!(watch_refused["error"]["code"], "caller_forbidden");
    records.insert(
        "assignments-watch-refused-direct.json",
        json!({
            "caller": "direct",
            "request": {"method": WATCH, "params": {}},
            "reply": watch_refused,
        }),
    );

    // Record mail.access for a live local Fonso that was never restricted,
    // plus the mixed-version case where Service Connections lacks mail-source/v1
    // while assigning an Apple Mail address, on a fresh un-fenced store.
    let f2 = Fixture::new("mail-vectors-mixed");
    f2.store()
        .with_principal("reserved:prefrontal")
        .agent_mutation_with_id(
            "agent.create",
            json!({"role":"assistant","name":"Unrestricted Fonso","tag":"plain","request_key":UNRESTRICTED}),
            10,
            Some(UNRESTRICTED),
        )
        .unwrap();
    let unrestricted = record(
        &f2,
        &mut records,
        "access-unrestricted.json",
        CEREB,
        ACCESS,
        json!({"agent_id":UNRESTRICTED,"fresh":true}),
    )
    .await;
    assert_eq!(unrestricted["broad_access_restricted"], false);
    assert_eq!(unrestricted["restriction_revision"], "0");
    assert_eq!(unrestricted["residence"], "here");
    assert_eq!(unrestricted["assignments"], json!([]));

    f2.source
        .discovery
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .insert("plexus".into(), Availability::TooOld);
    let apple_change = json!({
        "kind": "assign",
        "source": "apple_mail",
        "module_id": "cerebellum",
        "computer_id": BOX,
        "address_id": "apple-1",
        "rule": {"all_new": true}
    });
    let apple_blocked = record(
        &f2,
        &mut records,
        "prepare-apple-mail-plexus-too-old.json",
        OPERATOR_APP,
        PREPARE,
        json!({"agent_id":UNRESTRICTED,"change":apple_change}),
    )
    .await;
    assert_eq!(apple_blocked["error"]["code"], "too_old");
    assert_eq!(apple_blocked["error"]["detail"]["module_id"], "plexus");

    // An Apple Mail assignment already committed on another computer stays
    // pending while Service Connections on this computer lacks mail-source/v1.
    f2.store()
        .apply_mail_mutation(
            MailMutation::Assign(AssignmentInput {
                assignment_id: "00000000000000000000000000000099".into(),
                agent_id: UNRESTRICTED.into(),
                computer_id: BOX.into(),
                source: MailSource::AppleMail,
                module_id: "cerebellum".into(),
                address_id: "apple-1".into(),
                address: "desk@example.com".into(),
                rule_json: r#"{"all_new":true}"#.into(),
                state: AssignmentState::Pending,
                effective_ms: None,
                updated_at_ms: 1900,
            }),
            "fixture",
        )
        .unwrap();
    f2.ok(
        CEREB,
        ACK,
        json!({"agent_id":UNRESTRICTED,"restriction_revision":"1"}),
    )
    .await;
    f2.handler.mail_sync_pass().await.unwrap();
    let pending_old_plexus = record(
        &f2,
        &mut records,
        "assignments-read-plexus-too-old.json",
        OPERATOR_APP,
        READ,
        json!({"agent_id":UNRESTRICTED}),
    )
    .await;
    assert_eq!(pending_old_plexus["assignments"][0]["state"], "pending");
    assert_eq!(
        pending_old_plexus["limit"]["waiting"][0]["module_id"],
        "plexus"
    );
    assert_eq!(
        pending_old_plexus["limit"]["waiting"][0]["reason"],
        "too_old"
    );
    let pending_access = record(
        &f2,
        &mut records,
        "access-pending-apple-mail.json",
        CEREB,
        ACCESS,
        json!({"agent_id":UNRESTRICTED}),
    )
    .await;
    assert_eq!(pending_access["assignments"][0]["state"], "pending");
    assert!(pending_access["assignments"][0]
        .get("effective_ms")
        .is_none());
    lift_limit::record_lift_limit(&mut records).await;
    end_all::record_end_all(&mut records).await;
    offline::record_offline_and_unverified(&mut records).await;
    offline::record_finished_changes(&mut records).await;
    publish_vectors("mail-assignments-v1", records);
}

async fn record(
    f: &Fixture,
    records: &mut BTreeMap<&'static str, Value>,
    name: &'static str,
    route: RouteKey,
    method: &str,
    params: Value,
) -> Value {
    let reply = f.request(route, method, params.clone()).await;
    let caller = if route == PLEXUS {
        "reserved:plexus"
    } else if route == CEREB {
        "reserved:cerebellum"
    } else if route == BASAL || route == BASAL_SCOPED {
        "reserved:basal"
    } else if route == PREFRONTAL {
        "reserved:prefrontal"
    } else {
        "direct"
    };
    let mut entry =
        json!({"caller":caller,"request":{"method":method,"params":params},"reply":reply});
    if route == OPERATOR_APP {
        entry["operator_app"] = json!(super::OPERATOR_APP_ID);
    }
    if route == BASAL_SCOPED {
        entry["scope"] = json!({"flow_id":"flow-x"});
    }
    records.insert(name, entry);
    reply.get("result").cloned().unwrap_or(reply)
}

fn publish_vectors(folder: &str, records: BTreeMap<&str, Value>) {
    use sha2::{Digest, Sha256};
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(folder);
    let write = std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    let mut sums = String::new();
    for (name, record) in records {
        use std::fmt::Write as _;
        let bytes = format!("{}\n", serde_json::to_string_pretty(&record).unwrap());
        writeln!(sums, "{:x}  {name}", Sha256::digest(bytes.as_bytes())).unwrap();
        let path = dir.join(name);
        if write && std::fs::read(&path).ok().as_deref() != Some(bytes.as_bytes()) {
            std::fs::write(&path, bytes.as_bytes()).unwrap();
        }
        assert_eq!(
            std::fs::read(path).unwrap(),
            bytes.as_bytes(),
            "served bytes for {name}"
        );
    }
    let path = dir.join("SHA256SUMS");
    if write && std::fs::read_to_string(&path).ok().as_deref() != Some(sums.as_str()) {
        std::fs::write(&path, &sums).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), sums);
}

#[tokio::test]
async fn provider_draft_shapes_decode_bare_and_enveloped_addresses() {
    let fake = FakeMailSource {
        discovery: Mutex::new(Ok(BTreeMap::from([("plexus".into(), ready(1))]))),
        gmail: Mutex::new(br#"{"source":"gmail","addresses":[{"address_id":"adr-1","address":"billing@example.com","account_name":"billing@example.com","can_assign":true}]}"#.to_vec()),
    };
    let gmail = fake.source_addresses("plexus").await.unwrap();
    let apple = fake.source_addresses("cerebellum").await.unwrap();
    assert_eq!(gmail.source.as_str(), "gmail");
    assert_eq!(gmail.addresses[0].address, "billing@example.com");
    assert_eq!(apple.source.as_str(), "apple_mail");
    assert_eq!(apple.addresses[1].reason.as_deref(), Some("use_gmail"));
}
