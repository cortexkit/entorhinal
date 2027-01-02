use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    hub_residence::attach_observed_claims,
    rest_ops::{END, STATUS},
    watches::{WatchTransport, WHERE},
    HandlerError,
};
use entorhinal_core::{
    computer_removal::{RemovalObservation, RemovedBy, REST_REASON},
    computer_replacement::{IncomingReplacement, ReplacementState},
};
use std::sync::Mutex;
use tokio::{
    sync::{mpsc, Notify, Semaphore},
    time::{timeout, Duration},
};

const AGENT: &str = "agent_0000000000000261";
const LOCAL_AGENT: &str = "agent_0000000000000262";
const REMOTE_AGENT: &str = "agent_0000000000000263";
const RECORDED_AGENTS: [&str; 3] = [AGENT, LOCAL_AGENT, REMOTE_AGENT];
const LOCAL_BOX: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const REMOTE_BOX: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const LOCAL_CUT: &str = "cccccccccccccccccccccccccccccccc";
const OTHER: RouteKey = (340, 1);
const HERE: RouteKey = (341, 1);

fn remote(at_ms: i64) -> RemovalObservation {
    RemovalObservation::Removed {
        at_ms,
        by: RemovedBy::OtherDevice,
        box_id: Some("ac".repeat(16)),
    }
}

struct Confirm {
    questions: Mutex<Vec<String>>,
    entered: Notify,
    permit: Semaphore,
}

#[async_trait::async_trait]
impl OperatorConfirmer for Confirm {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.questions.lock().unwrap().push(summary.into());
        self.entered.notify_one();
        self.permit.acquire().await.unwrap().forget();
        Ok(())
    }
}

struct RestFixture {
    dir: PathBuf,
    descriptor: cortexkit_store_types::StorageDescriptor,
    handler: Arc<ProjectsHandler>,
    confirmer: Arc<Confirm>,
}

impl RestFixture {
    async fn new(label: &str, permits: usize) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor(label);
        let confirmer = Arc::new(Confirm {
            questions: Mutex::default(),
            entered: Notify::new(),
            permit: Semaphore::new(permits),
        });
        let handler = Self::open(&descriptor, confirmer.clone()).await;
        handler.with_store(|store| store.apply_entry("fixture.rest", "{}", "fixture", None, |tx| {
            seed_agent(tx, AGENT, "Fern", None, false, false);
            tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner) VALUES('broca-session','fern-ref',?1,'pi','fern-session','','host',40,'broca')", [AGENT])?;
            Ok(())
        })).unwrap();
        Self {
            dir,
            descriptor,
            handler,
            confirmer,
        }
    }

    async fn open(
        descriptor: &cortexkit_store_types::StorageDescriptor,
        confirmer: Arc<Confirm>,
    ) -> Arc<ProjectsHandler> {
        let handler = Arc::new(
            ProjectsHandler::with_runtime(INCARNATION.into(), || 700)
                .with_operator_confirmer(confirmer),
        );
        install_store(
            &handler.store,
            &handler.health,
            &handler.catalog_sql,
            Ok(RegistryStore::open(descriptor).unwrap()),
        );
        handler.catalog_sql.wait().await;
        let mut direct = RouteAdmission::from_bind(Some(Principal::Direct), None);
        direct.operator_app = Some(subc_protocol::peer::OperatorApp::new(
            crate::mail_assignments::OPERATOR_APP_ID,
            42,
        ));
        handler.route_admissions().insert(HERE, direct);
        handler.route_admissions().insert(
            OTHER,
            RouteAdmission::from_bind(Some(reserved("automation")), None),
        );
        handler
    }

    async fn reopen(&mut self) {
        crate::tests::stop_store_tasks(&self.handler).await;
        self.handler.store.lock().unwrap().take();
        self.handler = Self::open(&self.descriptor, self.confirmer.clone()).await;
    }

    async fn stop(self) {
        crate::tests::stop_store_tasks(&self.handler).await;
        drop(self);
    }

    async fn observation(&self, observation: RemovalObservation) {
        self.handler
            .apply_removal_observation(observation, true)
            .await
            .unwrap();
    }

    async fn call(&self, route: RouteKey, method: &str, params: Value) -> Value {
        call(&self.handler, route, method, params).await
    }

    fn store(&self) -> RegistryStore {
        self.handler.with_store(|s| Ok(s.clone())).unwrap()
    }
}

impl Drop for RestFixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

async fn call(handler: &ProjectsHandler, route: RouteKey, method: &str, params: Value) -> Value {
    let request = json!({"method":method,"params":params});
    match handler
        .handle_served_request(&serde_json::to_vec(&request).unwrap(), route)
        .await
    {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        refused => refusal(refused),
    }
}

#[tokio::test]
async fn agent_rest_is_served_before_connected_devices_answers_and_confirmation_survives_restart() {
    let mut f = RestFixture::new("agent-rest-restart", 1).await;
    f.observation(remote(40)).await;
    f.reopen().await;
    assert!(f.handler.health.fence.is_active());
    assert_eq!(
        f.call(OTHER, STATUS, json!({})).await["result"]["rest"],
        json!({"reason":REST_REASON,"at_ms":40,"fonsos":1})
    );
    let view = f
        .call(OTHER, "agent.where", json!({"agent_id":AGENT}))
        .await;
    assert_eq!(view["result"]["rests"], REST_REASON);
    assert_eq!(view["result"]["epoch"], 0);
    let params = json!({"at_ms":40, "request_key":"allow-fern"});
    assert_eq!(
        f.call(HERE, END, params.clone()).await,
        json!({"result":{"rest":null}})
    );
    assert_eq!(*f.confirmer.questions.lock().unwrap(), ["Let the Fonso on this computer work again? This computer was removed from your account. If it already works on another computer, it would work in both places."]);
    f.reopen().await;
    assert!(!f.handler.health.fence.is_active());
    f.observation(remote(40)).await;
    assert_eq!(
        f.call(HERE, END, params).await,
        json!({"result":{"rest":null}})
    );
    assert_eq!(
        f.call(HERE, END, json!({"at_ms":41,"request_key":"allow-fern"}))
            .await["code"],
        "request_key_reused"
    );
    assert_eq!(f.confirmer.questions.lock().unwrap().len(), 1);
    f.observation(remote(50)).await;
    assert_eq!(
        f.call(HERE, END, json!({"at_ms":40,"request_key":"allow-fern"}))
            .await["code"],
        "rest_changed"
    );
    let refusal = f
        .call(HERE, "register", json!({"name":"New project"}))
        .await;
    assert_eq!(refusal["code"], "computer_removed");
    assert_eq!(refusal["detail"]["at_ms"], 50);
    assert_eq!(refusal["detail"]["causes"][0]["code"], "computer_removed");
    f.stop().await;
}

#[tokio::test]
async fn agent_rest_readded_during_prompt_is_not_confirmed() {
    let f = RestFixture::new("agent-rest-question-race", 0).await;
    f.observation(remote(40)).await;
    let handler = f.handler.clone();
    let request = tokio::spawn(async move {
        call(
            &handler,
            HERE,
            END,
            json!({"at_ms":40,"request_key":"pending"}),
        )
        .await
    });
    timeout(Duration::from_secs(5), f.confirmer.entered.notified())
        .await
        .unwrap();
    f.observation(RemovalObservation::InAccount).await;
    f.confirmer.permit.add_permits(1);
    assert_eq!(request.await.unwrap()["code"], "not_resting");
    assert!(!f.handler.health.fence.is_active());
    // The same removal would return a saved success instead of asking again
    // if the delayed approval had survived the computer rejoining the account.
    f.observation(remote(40)).await;
    assert_eq!(f.store().plan_end_rest(40, "pending").unwrap(), Some(1));
    f.stop().await;
}

#[tokio::test]
async fn agent_rest_outlasts_a_same_key_replacement() {
    let f = RestFixture::new("agent-rest-and-replacement", 0).await;
    f.observation(remote(40)).await;
    let mut notice = IncomingReplacement {
        id: "copied-computer".into(),
        by: Some("Studio".into()),
        at_ms: 50,
        state: ReplacementState::Replaced,
        same_key: true,
    };
    f.handler
        .apply_replacement_notice(Some(notice.clone()), false)
        .await
        .unwrap();
    assert_eq!(
        f.call(OTHER, STATUS, json!({})).await["result"]["rest"],
        Value::Null
    );
    let view = f
        .call(OTHER, "agent.where", json!({"agent_id":AGENT}))
        .await;
    assert_eq!(view["result"]["holder_name"], "Studio");
    assert!(view["result"].get("rests").is_none());
    notice.state = ReplacementState::Kept;
    f.handler
        .apply_replacement_notice(Some(notice), false)
        .await
        .unwrap();
    assert!(f.handler.health.fence.is_active());
    assert_eq!(
        f.call(OTHER, STATUS, json!({})).await["result"]["rest"]["at_ms"],
        40
    );
    assert_eq!(
        f.call(OTHER, "agent.where", json!({"agent_id":AGENT}))
            .await["result"]["rests"],
        REST_REASON
    );
    f.stop().await;
}

#[tokio::test]
async fn agent_rest_keeps_other_holders_and_archives_and_releases_local_roles() {
    let f = RestFixture::new("agent-rest-places", 0).await;
    let store = f.store();
    let away = "agent_0000000000000262";
    let archived = "agent_0000000000000263";
    store
        .apply_entry("fixture.rest-places", "{}", "fixture", None, |tx| {
            seed_agent(tx, away, "Moss", None, false, false);
            seed_agent(tx, archived, "Elm", None, false, false);
            let retired = "agent_0000000000000264";
            seed_agent(tx, retired, "Juniper", None, false, false);
            tx.execute(
                "UPDATE agent SET terminal_reason='retired', terminal_at_ms=30 WHERE agent_id=?1",
                [retired],
            )?;
            tx.execute(
                "UPDATE agent_name_claim SET released_at_ms=30 WHERE agent_id=?1",
                [retired],
            )?;
            Ok(())
        })
        .unwrap();
    let local_box = "ac".repeat(16);
    let other_box = "bd".repeat(16);
    for (id, holder, epoch) in [
        (AGENT, json!(local_box), 5),
        (away, json!(other_box), 2),
        (
            archived,
            json!({"kind":"archive", "archive_id":"elm-archive"}),
            3,
        ),
    ] {
        let body = json!({"holder":holder,"gen":epoch,"writer":local_box});
        store
            .record_hub_kv(
                &format!("residence.{id}"),
                1,
                Some((b"accepted", Some(&body))),
                42,
            )
            .unwrap();
    }
    let role = "watch.github";
    let before = store.grant_local_role_gen(role, || true).unwrap().unwrap();
    f.observation(remote(40)).await;
    assert_eq!(store.grant_local_role_gen(role, || true).unwrap(), None);
    assert_eq!(
        f.call(OTHER, STATUS, json!({})).await["result"]["rest"]["fonsos"],
        1
    );
    let here = f
        .call(OTHER, "agent.where", json!({"agent_id":AGENT}))
        .await;
    assert_eq!(here["result"]["rests"], REST_REASON);
    assert_eq!(here["result"]["epoch"], 5);
    let away = f.call(OTHER, "agent.where", json!({"agent_id":away})).await;
    assert_eq!(away["result"]["holder"], other_box);
    assert_eq!(away["result"]["status"], "held_elsewhere");
    assert!(away["result"].get("rests").is_none());
    let archived = f
        .call(OTHER, "agent.where", json!({"agent_id":archived}))
        .await;
    assert_eq!(archived["result"]["archive_id"], "elm-archive");
    assert_eq!(archived["result"]["status"], "archived");
    assert!(archived["result"].get("rests").is_none());
    f.observation(RemovalObservation::InAccount).await;
    assert!(store.grant_local_role_gen(role, || true).unwrap().unwrap() > before);
    drop(store);
    f.stop().await;
}

struct Sink(mpsc::UnboundedSender<Value>);

#[async_trait::async_trait]
impl WatchTransport for Sink {
    async fn emit(&self, bytes: Vec<u8>) -> Result<(), HandlerError> {
        self.0
            .send(serde_json::from_slice(&bytes).unwrap())
            .unwrap();
        Ok(())
    }

    async fn ended(&self) {
        std::future::pending().await
    }
}

async fn record(
    f: &RestFixture,
    phase: &str,
    route: RouteKey,
    method: &str,
    params: Value,
) -> (String, Value) {
    let reply = f.call(route, method, params.clone()).await;
    let principal = if route == HERE {
        json!({"kind":"direct"})
    } else {
        json!({"kind":"reserved","moduleId":"automation"})
    };
    let row = json!({"phase":phase,"principal":principal,"request":{"method":method,"params":params},"reply":reply});
    (format!("  {row}"), reply)
}

fn seed_recorded_claims(f: &RestFixture) {
    let store = f.store();
    store
        .apply_entry("fixture.rest-claims", "{}", "fixture", None, |tx| {
            seed_agent(tx, LOCAL_AGENT, "Moss", None, false, false);
            seed_agent(tx, REMOTE_AGENT, "Elm", None, false, false);
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0, hub_ready=1,
            installed_hub_id=?1, last_applied_position=1, last_seen_head=1 WHERE id=1",
                ["dd".repeat(32)],
            )?;
            tx.execute(
                "INSERT INTO hub_membership(position,kind,body) VALUES(1,'member.key',?1)",
                [json!({"box_id":REMOTE_BOX}).to_string()],
            )?;
            tx.execute(
                "INSERT INTO member_name(author, display_name) VALUES(?1,'Studio')",
                [REMOTE_BOX],
            )?;
            Ok(())
        })
        .unwrap();
    for (id, body) in [
        (
            LOCAL_AGENT,
            json!({"v":1,"holder":LOCAL_BOX,"holder_ep":0,"gen":3,"cut_id":LOCAL_CUT,"writer":LOCAL_BOX,"forced":false}),
        ),
        (
            REMOTE_AGENT,
            json!({"v":1,"holder":REMOTE_BOX,"holder_ep":0,"gen":2,"writer":REMOTE_BOX,"forced":false}),
        ),
    ] {
        store
            .record_hub_kv(
                &format!("residence.{id}"),
                1,
                Some((b"accepted fixture claim", Some(&body))),
                42,
            )
            .unwrap();
    }
    attach_observed_claims(&f.handler, &[LOCAL_AGENT, REMOTE_AGENT]);
}

async fn read_phase(f: &RestFixture, phase: &str, resting: bool, rows: &mut Vec<String>) -> Value {
    let mut entries = Vec::new();
    for (id, epoch, working_status) in [
        (AGENT, 0, "unclaimed"),
        (LOCAL_AGENT, 3, "held_here"),
        (REMOTE_AGENT, 2, "held_elsewhere"),
    ] {
        let (row, single) = record(f, phase, OTHER, "agent.where", json!({"agent_id":id})).await;
        rows.push(row);
        let mut entry = single["result"].clone();
        let rests_here = resting && id != REMOTE_AGENT;
        assert_eq!(entry["epoch"], epoch);
        assert_eq!(entry["known"], true);
        assert_eq!(
            entry["status"],
            if rests_here {
                "held_elsewhere"
            } else {
                working_status
            }
        );
        assert_eq!(entry["stale"], resting && id == REMOTE_AGENT);
        if rests_here {
            assert_eq!(entry["rests"], REST_REASON);
            for field in ["holder", "holder_box", "holder_name"] {
                assert_eq!(entry.get(field), Some(&Value::Null), "{field}");
            }
        } else {
            assert!(entry.get("rests").is_none());
        }
        if id == LOCAL_AGENT {
            assert_eq!(entry["cut_id"], LOCAL_CUT);
            if !resting {
                assert_eq!(entry["holder"], LOCAL_BOX);
            }
        } else if id == REMOTE_AGENT {
            assert_eq!(entry["holder"], REMOTE_BOX);
            assert_eq!(entry["holder_box"], REMOTE_BOX);
            assert_eq!(entry["holder_name"], "Studio");
        }
        entry["agent_id"] = json!(id);
        entries.push(entry);
    }
    let (row, many) = record(
        f,
        phase,
        OTHER,
        "agent.where_many",
        json!({"agentIds":RECORDED_AGENTS}),
    )
    .await;
    rows.push(row);
    assert_eq!(many["result"]["agents"], json!(entries));
    let (row, session) = record(
        f,
        phase,
        OTHER,
        "agent.session_residence",
        json!({"runner":"broca","session":"fern-session"}),
    )
    .await;
    rows.push(row);
    assert_eq!(
        session["result"]["state"],
        if resting { "resting" } else { "unclaimed" }
    );
    let (row, status) = record(f, phase, OTHER, STATUS, json!({})).await;
    rows.push(row);
    assert_eq!(
        status["result"]["rest"],
        if resting {
            json!({"reason":REST_REASON,"at_ms":40,"fonsos":2})
        } else {
            Value::Null
        }
    );
    many
}

#[tokio::test]
async fn agent_rest_recordings_match_served_replies() {
    let f = RestFixture::new("agent-rest-recordings", 1).await;
    seed_recorded_claims(&f);
    let mut reads = Vec::new();
    let mut notices = Vec::new();
    let mut ends = Vec::new();
    let params = json!({"agentIds":RECORDED_AGENTS});
    let watch_request = json!({"method":WHERE,"params":params});
    let (tx, mut rx) = mpsc::unbounded_channel();
    let handler = f.handler.clone();
    let wire = serde_json::to_vec(&watch_request).unwrap();
    let watch = tokio::spawn(async move { handler.serve_watch(&Sink(tx), &wire, OTHER).await });
    let mut watch_entry =
        |phase: &str, notice: Value, many: Value| {
            assert_eq!(notice["kind"], "resync");
            notices.push(format!("  {}", json!({
            "phase":phase, "request":watch_request,"notice":notice,
            "follow_up":{"request":{"method":"agent.where_many","params":params},"reply":many},
        })));
        };
    let initial = timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    watch_entry(
        "working",
        initial,
        read_phase(&f, "working", false, &mut reads).await,
    );

    let end = json!({"at_ms":40,"request_key":"allow"});
    let (row, absent) = record(&f, "working", HERE, END, end.clone()).await;
    assert_eq!(absent["code"], "not_resting");
    ends.push(row);

    f.observation(RemovalObservation::Removed {
        at_ms: 40,
        by: RemovedBy::OtherDevice,
        box_id: Some(LOCAL_BOX.into()),
    })
    .await;
    assert!(f.handler.residence().is_none());
    let started = timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let resting = read_phase(&f, "resting", true, &mut reads).await;
    watch_entry("resting", started, resting.clone());
    let (tx, mut first) = mpsc::unbounded_channel();
    let handler = f.handler.clone();
    let wire = serde_json::to_vec(&watch_request).unwrap();
    let second_watch =
        tokio::spawn(async move { handler.serve_watch(&Sink(tx), &wire, OTHER).await });
    watch_entry(
        "subscribe_while_resting",
        timeout(Duration::from_secs(5), first.recv())
            .await
            .unwrap()
            .unwrap(),
        resting.clone(),
    );
    second_watch.abort();
    let _ = second_watch.await;
    assert_eq!(
        read_phase(&f, "second_read", true, &mut reads).await,
        resting
    );
    for (phase, route, params, code) in [
        (
            "wrong_removal",
            HERE,
            json!({"at_ms":39,"request_key":"old"}),
            "rest_changed",
        ),
        ("not_direct", OTHER, end.clone(), "caller_forbidden"),
    ] {
        let (row, reply) = record(&f, phase, route, END, params).await;
        assert_eq!(reply["code"], code);
        ends.push(row);
    }
    let (row, reply) = record(&f, "confirmed", HERE, END, end.clone()).await;
    assert_eq!(reply["result"], json!({"rest":null}));
    ends.push(row);
    // Let the read side catch up without replacing either accepted claim.
    attach_observed_claims(&f.handler, &[LOCAL_AGENT, REMOTE_AGENT]);
    let ended = timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    watch_entry(
        "ended",
        ended,
        read_phase(&f, "ended", false, &mut reads).await,
    );
    let (row, replay) = record(&f, "second_read", HERE, END, end).await;
    assert_eq!(reply, replay);
    ends.push(row);
    watch.abort();
    let _ = watch.await;

    let mut future = resting["result"]["agents"][0].clone();
    future["rests"] = json!("future_rest_reason");
    published_file("agent-rest-v1", "reads.json", reads);
    published_file("agent-rest-v1", "watch.json", notices);
    published_file("agent-rest-v1", "end-rest.json", ends);
    published_file(
        "agent-rest-v1",
        "future-rest-word.json",
        vec![format!("  {future}")],
    );
    f.stop().await;
}
