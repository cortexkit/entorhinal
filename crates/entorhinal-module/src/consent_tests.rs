use super::*;
use crate::{
    consent_client::{ConsentConnector, CALL_BUDGET},
    fake_cingulate::{decoder, Effect, FakeCingulate},
    tests::scratch_descriptor,
};
use std::path::PathBuf;

struct Fixture {
    root: PathBuf,
    descriptor: cortexkit_store_types::StorageDescriptor,
    store: Arc<Mutex<Option<RegistryStore>>>,
    fake: FakeCingulate,
    coordinator: ConsentCoordinator,
    stamp: ScopeStamp,
}
impl Fixture {
    fn new() -> Self {
        let (root, descriptor) = scratch_descriptor("cingulate-consent");
        let store = RegistryStore::open(&descriptor).unwrap();
        Self {
            root,
            descriptor,
            store: Arc::new(Mutex::new(Some(store))),
            fake: FakeCingulate::new(),
            coordinator: ConsentCoordinator::default(),
            stamp: stamp("agent-a", "head:a", 7),
        }
    }
    fn store(&self) -> RegistryStore {
        self.store.lock().unwrap().clone().unwrap()
    }
    /// The weak store slot a consent wait holds, as the module passes it.
    fn slot(&self) -> StoreSlot {
        Arc::downgrade(&self.store)
    }
    fn reopen(&mut self) {
        drop(self.store.lock().unwrap().take());
        *self.store.lock().unwrap() = Some(RegistryStore::open(&self.descriptor).unwrap());
        self.coordinator = ConsentCoordinator::default();
    }
    fn row(&self, tool: &str, key: &str) -> ConsentRequest {
        row(&self.stamp, tool, key, self.fake.now())
    }
    async fn obtain(&self, row: &ConsentRequest) -> ConsentAttempt {
        self.coordinator
            .obtain(
                ConsentCall {
                    store: self.slot(),
                    connector: &self.fake,
                    stamp: &self.stamp,
                    deadline: Instant::now() + CALL_BUDGET,
                    now_ms: &|| self.fake.now(),
                },
                row,
                &context(),
            )
            .await
            .unwrap()
    }
    fn saved(&self, row: &ConsentRequest) -> ConsentRequest {
        self.store()
            .consent_request(&row.identity)
            .unwrap()
            .unwrap()
    }
    fn begin(&self, row: &ConsentRequest) {
        self.store()
            .consent_transaction(|tx| tx.begin_request(row))
            .unwrap();
    }
    async fn route(&self) -> Box<dyn ConsentRoute> {
        self.fake
            .open(&self.stamp, Instant::now() + CALL_BUDGET)
            .await
            .unwrap()
    }
    async fn capture(&self) -> CaptureReport {
        capture_feed(
            &self.slot(),
            self.route().await.as_ref(),
            &Owner::from_stamp(&self.stamp).unwrap(),
            Instant::now() + CALL_BUDGET,
        )
        .await
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn stamp(agent: &str, scope: &str, epoch: i64) -> ScopeStamp {
    serde_json::from_value(json!({"owner":{"kind":"reserved", "module_id":"prefrontal"}, "ref":scope, "scope_epoch":epoch, "kind":"head", "attributes":{"agent_id":agent}, "owner_authorized":true})).unwrap()
}
fn row(stamp: &ScopeStamp, tool: &str, key: &str, now: i64) -> ConsentRequest {
    ConsentRequest {
        identity: RequestIdentity {
            agent_id: stamp.attributes.agent_id.clone().unwrap(),
            tool: tool.into(),
            request_key: key.into(),
        },
        args_digest: "argument-digest".into(),
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch as i64,
        created_at_ms: now,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    }
}
fn context() -> CardContext {
    CardContext {
        caller_label: "ALF".into(),
        target_kind: "project".into(),
        target_label: "Project P".into(),
        target_scope: json!({"project_id":"P", "workspace_id":"W"}),
        approves_folder: false,
        applies_to_every_computer: false,
        everyday: false,
        words: false,
        consumer_words: Default::default(),
        kind_title: None,
        policy: Default::default(),
    }
}
fn id(attempt: ConsentAttempt) -> String {
    match attempt.decision {
        ConsentDecision::Pending(Some(id)) => id,
        other => panic!("expected pending id, got {other:?}"),
    }
}
async fn call(route: &dyn ConsentRoute, method: &str, params: Value) -> Value {
    bounded_call(route, method, params, Instant::now() + CALL_BUDGET)
        .await
        .unwrap()
}

#[test]
fn every_card_matches_frozen_cingulate_decoder_and_external_key_vector() {
    let f = Fixture::new();
    let key = RequestIdentity {
        agent_id: "agent-a".into(),
        tool: "projects_register".into(),
        request_key: "same key".into(),
    };
    assert_eq!(
        external_key(&key),
        "ent1:9fea9bcea5dff166551bee4d8efe244ce2a4b05ae46087b973d18ba462e97ba5"
    );
    for (tool, choices) in [
        ("projects_create_workspace", vec!["approve_once", "deny"]),
        (
            "projects_register",
            vec!["approve_once", "approve_always_workspace", "deny"],
        ),
    ] {
        let row = f.row(tool, "same key");
        let body = render_card(&row, &context()).unwrap();
        decoder::decode(body.clone()).unwrap();
        assert_eq!(
            body["options"]
                .as_array()
                .unwrap()
                .iter()
                .map(|o| o["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            choices
        );
        assert_eq!(body["default"], "deny");
        assert_eq!(body["on_expiry"], "deny");
        assert_eq!(body["late_execution"], "notify_only");
        assert_eq!(body["urgency"], "high");
        assert_eq!(body["material_damage"], false);
        assert_eq!(body["expires_in_ms"], 600_000);
        assert_eq!(body["binding"], json!(Binding::for_request(&row)));
        assert_eq!(body["dedup_key"], external_key(&row.identity));
        assert_eq!(body["requester_ref"], body["dedup_key"]);
        assert_eq!(
            body["scope"],
            json!({"action":tool, "target":{"project_id":"P", "workspace_id":"W"}})
        );
        assert!(body["title"].as_str().unwrap().contains("ALF"));
        assert!(body["prompt"].as_str().unwrap().contains("Project P"));
    }
    let mut other = key.clone();
    other.tool = "projects_create_workspace".into();
    assert_ne!(external_key(&key), external_key(&other));
    other = key.clone();
    other.agent_id = "agent-b".into();
    assert_ne!(external_key(&key), external_key(&other));
}

#[tokio::test]
async fn awaits_100000_then_detaches_and_closes_the_stamped_carrier() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    let id = id(f.obtain(&row).await);
    let calls = f.fake.calls();
    assert_eq!(
        calls.iter().map(|c| c.method.as_str()).collect::<Vec<_>>(),
        ["consent.request", "consent.await", "consent.detach"]
    );
    assert_eq!(
        calls[1].params,
        json!({"elicitation_id":id, "timeout_ms":100000})
    );
    assert!(calls.iter().all(
        |c| c.owner == Owner::from_stamp(&f.stamp).unwrap() && c.deadline == calls[0].deadline
    ));
    let (opened, closed) = f.fake.routes();
    assert_eq!(opened.len(), 1);
    assert_eq!(closed, 1);
    assert_eq!(opened[0].scope_ref, f.stamp.scope_ref);
    assert_eq!(opened[0].scope_epoch, 7);
    assert_eq!(f.fake.record(&id)["state"], "pending");
    assert_eq!(f.saved(&row).state, RequestState::Awaiting);
}

#[tokio::test]
async fn settled_detach_is_consumed_in_the_same_call() {
    for (choice, expected) in [("approve_once", "approved"), ("deny", "consent_declined")] {
        let f = Fixture::new();
        let row = f.row("projects_register", "key");
        f.fake.script("consent.detach", Effect::Answer(choice));
        let attempt = f.obtain(&row).await;
        match &attempt.decision {
            ConsentDecision::Approved(answer) => {
                assert_eq!(expected, "approved");
                assert_eq!(answer.choice.as_deref(), Some(choice));
            }
            ConsentDecision::Refused(code) => assert_eq!(*code, expected),
            other => panic!("settled detach returned {other:?}"),
        }
        assert_eq!(
            f.saved(&row).settlement.unwrap().choice.as_deref(),
            Some(choice)
        );
        assert_eq!(
            f.saved(&row).state,
            RequestState::Awaiting,
            "executor, not transport, makes terminal writes"
        );
        assert_eq!(f.fake.record("el_1").get("detached"), None);
    }
}

#[tokio::test]
async fn await_settlement_and_expiry_are_not_pending_or_implicit_approval() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    f.fake
        .script("consent.await", Effect::Answer("approve_always_workspace"));
    assert!(matches!(
        f.obtain(&row).await.decision,
        ConsentDecision::Approved(_)
    ));
    assert!(!f.fake.calls().iter().any(|c| c.method == "consent.detach"));
    let g = Fixture::new();
    let row = g.row("projects_register", "key");
    let id = id(g.obtain(&row).await);
    g.fake.set_now(601_000);
    assert_eq!(
        g.obtain(&row).await.decision,
        ConsentDecision::Refused("consent_expired")
    );
    assert_eq!(g.fake.record(&id)["state"], "expired");
}

#[tokio::test]
async fn ambiguous_request_captures_before_deciding_and_never_resends() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    f.fake.script("consent.request", Effect::LoseReply);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    assert_eq!(f.saved(&row).elicitation_id, None);
    f.fake.answer("el_1", "approve_once");
    assert!(matches!(
        f.obtain(&row).await.decision,
        ConsentDecision::Approved(_)
    ));
    assert_eq!(f.saved(&row).elicitation_id.as_deref(), Some("el_1"));
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        1
    );
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .map(|c| c.method.as_str())
            .collect::<Vec<_>>(),
        ["consent.request", "consent.answers", "consent.ack"]
    );
    assert_eq!(f.saved(&row).state, RequestState::Awaiting);
    assert_eq!(
        f.store()
            .consent_feed_cursor(&row.scope_ref, row.scope_epoch)
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn never_committed_request_waits_eleven_minutes_and_captures_even_at_cutoff() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    f.fake.script("consent.request", Effect::FailBefore);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    f.fake.set_now(660_999);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    f.fake.set_now(661_000);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Refused("consent_lost")
    );
    assert_eq!(f.fake.card_count(), 0);
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        1
    );
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.answers")
            .count(),
        2
    );
    let g = Fixture::new();
    let row = g.row("projects_register", "late-key");
    g.fake.script("consent.request", Effect::LoseReply);
    drop(g.obtain(&row).await);
    g.fake.answer("el_1", "approve_once");
    g.fake.set_now(661_000);
    assert!(
        matches!(g.obtain(&row).await.decision, ConsentDecision::Approved(_)),
        "capture precedes the cutoff decision"
    );
}

#[tokio::test]
async fn request_without_a_card_ends_after_the_clock_is_set_back() {
    const CREATED: i64 = 10_000_000;
    let f = Fixture::new();
    f.fake.set_now(CREATED);
    let row = f.row("projects_register", "key");
    f.fake.script("consent.request", Effect::FailBefore);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    // A smaller correction may leave a real card that can still be answered.
    f.fake.set_now(CREATED - AMBIGUOUS_LIFETIME_MS + 1);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    f.fake.set_now(CREATED - AMBIGUOUS_LIFETIME_MS);
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Refused("consent_lost")
    );
    assert_eq!(f.fake.card_count(), 0);
}

#[tokio::test]
async fn definite_refusal_deletes_row_but_cancelled_preserves_ambiguous_request() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    f.fake.script(
        "consent.request",
        Effect::Refuse("elicitation_requester_refused"),
    );
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Refused("consent_unavailable")
    );
    assert!(f.store().consent_request(&row.identity).unwrap().is_none());
    f.fake
        .script("consent.request", Effect::Refuse("cancelled"));
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    assert_eq!(f.saved(&row).state, RequestState::Awaiting);
    drop(f.obtain(&row).await);
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        2
    );
}

#[test]
fn decoder_port_matches_frozen_v2_inputs_and_rejects_closed_shape_and_bad_reference() {
    for input in [
        include_str!("../tests/fixtures/cingulate-v2/cerebellum-request.json"),
        include_str!("../tests/fixtures/cingulate-v2/cerebellum-ref-request.json"),
    ] {
        let envelope: Value = serde_json::from_str(input).unwrap();
        let params = envelope["params"].clone();
        decoder::decode(params.clone()).unwrap();
        for bad in [
            Value::Null,
            json!(0),
            json!(""),
            json!("a\n"),
            json!("é"),
            json!("x".repeat(129)),
        ] {
            let mut mutant = params.clone();
            mutant["requester_ref"] = bad;
            assert_eq!(decoder::decode(mutant), Err("elicitation_invalid_request"));
        }
        for key in ["agent_id", "owner", "call_key", "unknown"] {
            let mut mutant = params.clone();
            mutant[key] = json!("spoof");
            assert_eq!(decoder::decode(mutant), Err("elicitation_invalid_request"));
        }
        let mut mutant = params.clone();
        mutant["options"][0]["next_step"] = json!("retry");
        assert_eq!(decoder::decode(mutant), Err("elicitation_invalid_request"));
        let mut mutant = params.clone();
        mutant["default"] = json!("allow_once");
        assert_eq!(
            decoder::decode(mutant),
            Err("elicitation_fail_closed_required")
        );
        let mut mutant = params.clone();
        mutant["expires_in_ms"] = json!(0);
        assert_eq!(decoder::decode(mutant), Err("elicitation_invalid_request"));
    }
}

#[test]
fn decoder_port_validates_optional_applies_to_tokens() {
    let envelope: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/cingulate-v2/cerebellum-request.json"
    ))
    .unwrap();
    let mut params = envelope["params"].clone();
    assert!(decoder::decode(params.clone())
        .unwrap()
        .get("applies_to")
        .is_none());
    for token in ["_".into(), "every_computer".into(), "a0".repeat(32)] {
        params["applies_to"] = json!(token);
        let decoded = decoder::decode(params.clone()).unwrap();
        assert_eq!(decoded["applies_to"], token);
    }
    for bad in [
        Value::Null,
        json!(1),
        json!(""),
        json!("Every_computer"),
        json!("every-computer"),
        json!("é"),
        json!("a".repeat(65)),
    ] {
        params["applies_to"] = bad;
        assert_eq!(
            decoder::decode(params.clone()),
            Err("elicitation_invalid_request"),
            "accepted invalid applies_to: {:?}",
            params["applies_to"]
        );
    }
}

#[test]
fn render_card_refuses_catalog_operations_other_than_install() {
    let f = Fixture::new();
    let row = f.row("catalog_install", "example-key");
    let mut context = context();
    context.target_scope = json!({"target": {
        "prepared": {"checks": [], "packages": []},
        "drops": [{"name":"@example/plant-list", "version":"1.0.0"}]
    }});
    let unknown = render_card(&f.row("example_tool", "example-key"), &context).unwrap_err();
    assert_eq!(unknown.code, "invalid_request");
    assert_eq!(render_card(&row, &context).unwrap_err(), unknown);
    for operation in [json!("remove"), json!("review"), json!(true)] {
        context.target_scope["operation"] = operation;
        assert_eq!(render_card(&row, &context).unwrap_err(), unknown);
    }

    context.target_scope["operation"] = json!("install");
    assert!(render_card(&row, &context).is_ok());
}

#[test]
fn render_card_everyday_and_omits_removed_publisher_always_option() {
    let f = Fixture::new();
    let row = f.row("projects_register", "everyday-key");
    let mut plain = context();
    plain.everyday = false;
    let plain_card = render_card(&row, &plain).unwrap();
    assert!(plain_card.get("everyday").is_none());
    assert!(decoder::decode(plain_card).is_ok());

    let mut everyday = context();
    everyday.everyday = true;
    let everyday_card = render_card(&row, &everyday).unwrap();
    assert_eq!(everyday_card["everyday"], json!(true));
    assert!(decoder::decode(everyday_card).is_ok());

    let install_row = f.row("catalog_install", "pub-key");
    let mut install_ctx = context();
    install_ctx.target_scope = json!({
        "operation": "install",
        "target": {
            "prepared": {
                "packages": [{"root_certified": false}],
                "checks": []
            }
        }
    });
    let install_card = render_card(&install_row, &install_ctx).unwrap();
    let option_ids: Vec<&str> = install_card["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["id"].as_str().unwrap())
        .collect();
    assert!(
        !option_ids.contains(&"approve_always_publisher"),
        "removed publisher-always option must never be rendered: {option_ids:?}"
    );
}

#[test]
fn recorded_decision_refuses_settlement_dated_far_in_future_after_clock_step_back() {
    let f = Fixture::new();
    let mut row = f.row("projects_register", "future-settlement");
    row.settlement = Some(entorhinal_core::agent::consent::RecordedSettlement {
        elicitation_id: "el_future".into(),
        state: "answered".into(),
        choice: Some("approve_once".into()),
        settled_at_ms: 100_000_000,
        picks: None,
        grant_containers: vec![],
    });
    // Within 60 s NTP step-back grace: still accepted.
    assert!(matches!(
        recorded_decision(&row, 100_000_000 - 30_000),
        Some(ConsentDecision::Approved(_))
    ));
    // Clock stepped back a full day: refused as consent_lost instead of staying fresh for a day.
    assert_eq!(
        recorded_decision(&row, 100_000_000 - 86_400_000),
        Some(ConsentDecision::Refused("consent_lost"))
    );
}

#[tokio::test]
async fn binding_mismatch_cannot_authorize_read_or_ambiguous_feed_recovery() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    let id = id(f.obtain(&row).await);
    f.fake.answer(&id, "approve_once");
    let mut wrong = f.fake.record(&id);
    wrong["binding"]["args_digest"] = json!("other-arguments");
    f.fake.script("consent.get", Effect::Record(wrong));
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Pending(Some(id.clone()))
    );
    assert_eq!(f.saved(&row).settlement, None);
    let g = Fixture::new();
    let row = g.row("projects_register", "key");
    g.begin(&row);
    let mut wrong = f.fake.record(&id);
    wrong["binding"]["tool"] = json!("projects_create_workspace");
    g.fake.script(
        "consent.answers",
        Effect::Record(json!({"records":[wrong], "cursor":1})),
    );
    assert_eq!(
        g.obtain(&row).await.decision,
        ConsentDecision::Pending(None)
    );
    assert_eq!(g.saved(&row).settlement, None);
}

#[tokio::test]
async fn fake_enforces_owner_dedup_cumulative_ack_tombstones_and_nonunique_reference() {
    let f = Fixture::new();
    let route = f.route().await;
    let row = f.row("projects_register", "key");
    let body = render_card(&row, &context()).unwrap();
    let a = call(route.as_ref(), "consent.request", body.clone()).await["elicitation_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut refresh = body.clone();
    refresh["requester_ref"] = json!("changed ref");
    assert_eq!(
        call(route.as_ref(), "consent.request", refresh).await["elicitation_id"],
        a
    );
    let mut same_ref = body.clone();
    same_ref["dedup_key"] = json!("different key");
    let b = call(route.as_ref(), "consent.request", same_ref).await["elicitation_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, b);
    let another = f
        .fake
        .open(&stamp("agent-b", "head:b", 7), Instant::now() + CALL_BUDGET)
        .await
        .unwrap();
    let c = call(another.as_ref(), "consent.request", body.clone()).await["elicitation_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, c);
    assert!(
        matches!(bounded_call(another.as_ref(), "consent.get", json!({"elicitation_id":a}), Instant::now()+CALL_BUDGET).await, Err(ConsentError::Refused(code)) if code == "elicitation_not_owner")
    );
    f.fake.answer(&a, "approve_once");
    f.fake.answer(&c, "approve_once");
    f.fake.answer(&b, "approve_once");
    let answers = call(route.as_ref(), "consent.answers", json!({"since":0})).await;
    assert_eq!(answers["cursor"], 3);
    assert_eq!(answers["records"].as_array().unwrap().len(), 2);
    assert!(answers["records"]
        .as_array()
        .unwrap()
        .iter()
        .all(|r| r.get("cursor").is_none()));
    call(route.as_ref(), "consent.ack", json!({"cursor":3})).await;
    assert!(
        call(route.as_ref(), "consent.answers", json!({"since":0})).await["records"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        call(another.as_ref(), "consent.answers", json!({"since":0})).await["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let d = call(route.as_ref(), "consent.request", body).await["elicitation_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, d, "settled dedup never suppresses a new request");
    f.fake.answer(&d, "approve_once");
    f.fake.set_now(1_000 + RETENTION_MS);
    let tombstones = call(route.as_ref(), "consent.answers", json!({"since":3})).await;
    assert_eq!(
        tombstones["records"][0],
        json!({"elicitation_id":d, "state":"expired", "settled_at":1000})
    );
    assert!(settlement(&tombstones["records"][0]).is_none());
}

#[tokio::test]
async fn feed_commit_failure_rolls_back_settlement_and_cursor_without_ack() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    let id = id(f.obtain(&row).await);
    f.fake.answer(&id, "approve_once");
    let db = rusqlite::Connection::open(f.root.join("store.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_cursor BEFORE INSERT ON consent_feed_cursor BEGIN SELECT RAISE(ABORT, 'page commit failed'); END;").unwrap();
    let capture = f.capture().await;
    assert!(!capture.complete);
    assert_eq!(capture.cursor, 0);
    assert_eq!(f.saved(&row).settlement, None);
    assert_eq!(
        f.store()
            .consent_feed_cursor(&row.scope_ref, row.scope_epoch)
            .unwrap(),
        0
    );
    assert!(!f.fake.calls().iter().any(|c| c.method == "consent.ack"));
    db.execute_batch("DROP TRIGGER fail_cursor;").unwrap();
    assert!(f.capture().await.complete);
    assert!(f.saved(&row).settlement.is_some());
    assert_eq!(f.saved(&row).state, RequestState::Awaiting);
}

#[tokio::test]
async fn reversed_retries_and_restart_preserve_other_answer_before_cumulative_ack() {
    let mut f = Fixture::new();
    let a = f.row("projects_create_workspace", "a");
    let b = f.row("projects_register", "b");
    let aid = id(f.obtain(&a).await);
    let bid = id(f.obtain(&b).await);
    f.fake.answer(&aid, "approve_once");
    f.fake.answer(&bid, "approve_always_workspace");
    f.fake.page_size(1);
    let capture = f.capture().await;
    assert!(capture.complete);
    assert_eq!(capture.cursor, 2);
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.ack")
            .map(|c| c.params["cursor"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    let outcome = json!({"applied":"b"});
    assert!(matches!(
        f.obtain(&b).await.decision,
        ConsentDecision::Approved(_)
    ));
    f.store()
        .consent_transaction(|tx| {
            tx.finish_request(&b.identity, &b.args_digest, RequestState::Applied, &outcome)
        })
        .unwrap();
    f.reopen();
    let restarted = ConsentCoordinator::default();
    let attempt = restarted
        .obtain(
            ConsentCall {
                store: f.slot(),
                connector: &f.fake,
                stamp: &f.stamp,
                deadline: Instant::now() + CALL_BUDGET,
                now_ms: &|| f.fake.now(),
            },
            &a,
            &context(),
        )
        .await
        .unwrap();
    assert!(
        matches!(attempt.decision, ConsentDecision::Approved(ref answer) if answer.elicitation_id == aid)
    );
    assert_eq!(f.saved(&a).state, RequestState::Awaiting);
    assert_eq!(f.saved(&b).outcome, Some(outcome));
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        2
    );
}

#[tokio::test]
async fn terminal_replay_ignores_ack_retention_and_epoch_but_awaiting_does_not() {
    let f = Fixture::new();
    let row = f.row("projects_register", "key");
    let id = id(f.obtain(&row).await);
    f.fake.answer(&id, "approve_once");
    assert!(f.capture().await.complete);
    let outcome = json!({"result":{"applied":true}});
    f.store()
        .consent_transaction(|tx| {
            tx.finish_request(
                &row.identity,
                &row.args_digest,
                RequestState::Applied,
                &outcome,
            )
        })
        .unwrap();
    f.fake.set_now(1_000 + RETENTION_MS);
    let current_stamp = stamp("agent-a", "head:a", 8);
    let mut current = row.clone();
    current.scope_epoch = 8;
    let count = f.fake.calls().len();
    let replay = f
        .coordinator
        .obtain(
            ConsentCall {
                store: f.slot(),
                connector: &f.fake,
                stamp: &current_stamp,
                deadline: Instant::now() + CALL_BUDGET,
                now_ms: &|| f.fake.now(),
            },
            &current,
            &context(),
        )
        .await
        .unwrap();
    assert_eq!(replay.decision, ConsentDecision::Replay(outcome));
    assert_eq!(f.fake.calls().len(), count);
    let awaiting = f.row("projects_register", "awaiting");
    f.begin(&awaiting);
    let mut changed = awaiting.clone();
    changed.scope_epoch = 8;
    assert_eq!(
        f.coordinator
            .obtain(
                ConsentCall {
                    store: f.slot(),
                    connector: &f.fake,
                    stamp: &current_stamp,
                    deadline: Instant::now() + CALL_BUDGET,
                    now_ms: &|| f.fake.now()
                },
                &changed,
                &context()
            )
            .await
            .unwrap()
            .decision,
        ConsentDecision::Refused("consent_lost")
    );
    let mut conflict = current.clone();
    conflict.args_digest = "other".into();
    assert_eq!(
        f.coordinator
            .obtain(
                ConsentCall {
                    store: f.slot(),
                    connector: &f.fake,
                    stamp: &current_stamp,
                    deadline: Instant::now() + CALL_BUDGET,
                    now_ms: &|| f.fake.now()
                },
                &conflict,
                &context()
            )
            .await
            .err()
            .unwrap()
            .code,
        "request_key_conflict"
    );
}

#[tokio::test]
async fn recorded_retention_loss_and_missing_card_refuse_without_reraising() {
    let f = Fixture::new();
    let a = f.row("projects_register", "a");
    let b = f.row("projects_register", "b");
    let aid = id(f.obtain(&a).await);
    let bid = id(f.obtain(&b).await);
    f.fake.answer(&aid, "approve_once");
    assert!(f.capture().await.complete);
    f.fake.answer(&bid, "approve_once");
    f.fake.set_now(1_000 + RETENTION_MS);
    assert_eq!(
        f.obtain(&a).await.decision,
        ConsentDecision::Refused("consent_lost")
    );
    assert_eq!(
        f.obtain(&b).await.decision,
        ConsentDecision::Refused("consent_lost")
    );
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn feed_hangs_share_deadline_and_do_not_change_committed_outcome() {
    for method in ["consent.answers", "consent.ack"] {
        let f = Fixture::new();
        let a = f.row("projects_register", "a");
        let b = f.row("projects_register", "b");
        let aid = id(f.obtain(&a).await);
        let bid = id(f.obtain(&b).await);
        f.fake.answer(&aid, "approve_once");
        f.fake.answer(&bid, "approve_once");
        let outcome = json!({"applied":"a"});
        f.store()
            .consent_transaction(|tx| {
                tx.finish_request(&a.identity, &a.args_digest, RequestState::Applied, &outcome)
            })
            .unwrap();
        f.fake.script(method, Effect::Hang);
        let deadline = Instant::now() + CALL_BUDGET;
        let route = f.route().await;
        let report = capture_feed(
            &f.slot(),
            route.as_ref(),
            &Owner::from_stamp(&f.stamp).unwrap(),
            deadline,
        )
        .await;
        assert!(!report.complete);
        assert!(Instant::now() <= deadline, "paused clock deadline");
        assert_eq!(f.saved(&a).outcome, Some(outcome.clone()));
        assert_eq!(f.saved(&a).state, RequestState::Applied);
        assert_eq!(f.saved(&b).state, RequestState::Awaiting);
        if method == "consent.answers" {
            assert_eq!(report.cursor, 0);
            assert_eq!(f.saved(&b).settlement, None);
        } else {
            assert_eq!(report.cursor, 2);
            assert!(f.saved(&b).settlement.is_some());
        }
        assert!(f.capture().await.complete);
        assert!(matches!(
            f.obtain(&b).await.decision,
            ConsentDecision::Approved(_)
        ));
        assert_eq!(
            f.obtain(&a).await.decision,
            ConsentDecision::Replay(outcome)
        );
        assert_eq!(
            f.fake
                .calls()
                .iter()
                .filter(|c| c.method == "consent.request")
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn feed_page_or_ack_failure_stops_at_last_committed_cursor_and_later_capture_recovers() {
    for method in ["consent.answers", "consent.ack"] {
        let f = Fixture::new();
        let a = f.row("projects_register", "a");
        let b = f.row("projects_register", "b");
        let aid = id(f.obtain(&a).await);
        let bid = id(f.obtain(&b).await);
        f.fake.answer(&aid, "approve_once");
        f.fake.answer(&bid, "approve_once");
        f.fake.page_size(1);
        if method == "consent.answers" {
            let first = call(
                f.route().await.as_ref(),
                "consent.answers",
                json!({"since":0}),
            )
            .await;
            f.fake.script(method, Effect::Record(first));
        }
        f.fake.script(method, Effect::Refuse("consent_unavailable"));
        let report = f.capture().await;
        assert!(!report.complete);
        assert_eq!(report.cursor, 1);
        assert!(f.saved(&a).settlement.is_some());
        assert!(f.saved(&b).settlement.is_none());
        assert!(f
            .fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.ack")
            .all(|c| c.params["cursor"] == 1));
        assert!(f.capture().await.complete);
        assert!(f.saved(&b).settlement.is_some());
        assert_eq!(f.saved(&a).state, RequestState::Awaiting);
    }
}

#[tokio::test(start_paused = true)]
async fn preterminal_capture_timeout_returns_pending_then_uses_saved_answer_without_resend() {
    for method in ["consent.answers", "consent.ack"] {
        let f = Fixture::new();
        let row = f.row("projects_register", "key");
        f.fake.script("consent.request", Effect::LoseReply);
        drop(f.obtain(&row).await);
        f.fake.answer("el_1", "approve_once");
        f.fake.script(method, Effect::Hang);
        assert_eq!(
            f.obtain(&row).await.decision,
            ConsentDecision::Pending(None)
        );
        assert_eq!(f.saved(&row).state, RequestState::Awaiting);
        assert!(matches!(
            f.obtain(&row).await.decision,
            ConsentDecision::Approved(_)
        ));
        assert_eq!(
            f.fake
                .calls()
                .iter()
                .filter(|c| c.method == "consent.request")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn lease_serializes_same_key_through_commit_but_not_two_tools_with_one_key() {
    let f = Fixture::new();
    let a = f.row("projects_register", "same");
    let b = f.row("projects_create_workspace", "same");
    f.fake.script("consent.await", Effect::Hang);
    let future = f.obtain(&a);
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            _ = &mut future => panic!("wait must remain held"),
            _ = tokio::task::yield_now() => {
                if f.store().consent_request(&a.identity).unwrap().is_some_and(|r| r.elicitation_id.is_some()) { break; }
            }
        }
    }
    assert_eq!(f.saved(&a).elicitation_id.as_deref(), Some("el_1"));
    assert_eq!(
        f.obtain(&a).await.decision,
        ConsentDecision::Pending(Some("el_1".into()))
    );
    let bid = id(f.obtain(&b).await);
    assert_ne!(bid, "el_1");
    let mut conflict = a.clone();
    conflict.args_digest = "different".into();
    assert_eq!(
        f.coordinator
            .obtain(
                ConsentCall {
                    store: f.slot(),
                    connector: &f.fake,
                    stamp: &f.stamp,
                    deadline: Instant::now() + CALL_BUDGET,
                    now_ms: &|| f.fake.now()
                },
                &conflict,
                &context()
            )
            .await
            .err()
            .unwrap()
            .code,
        "request_key_conflict"
    );
    f.fake.answer(&bid, "approve_once");
    assert!(
        matches!(f.obtain(&b).await.decision, ConsentDecision::Approved(ref answer) if answer.elicitation_id == bid)
    );
    let first = future.await;
    assert_eq!(
        first.decision,
        ConsentDecision::Pending(Some("el_1".into()))
    );
    let count = f.fake.calls().len();
    assert_eq!(
        f.obtain(&a).await.decision,
        ConsentDecision::Pending(Some("el_1".into()))
    );
    assert_eq!(
        f.fake.calls().len(),
        count,
        "lease is retained until executor drops its attempt after commit"
    );
    drop(first);
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|c| c.method == "consent.request")
            .count(),
        2
    );
}

/// A consent wait holds the store slot weakly. Once the module has closed its
/// store, the next SQL job refuses `store_unavailable`: no request row is
/// recorded and no card is shown.
#[tokio::test]
async fn closed_store_refuses_store_unavailable_without_writing() {
    let f = Fixture::new();
    let row = f.row("projects_register", "closed-store");
    let closed = f.store.lock().unwrap().take().unwrap();
    let outcome = f
        .coordinator
        .obtain(
            ConsentCall {
                store: f.slot(),
                connector: &f.fake,
                stamp: &f.stamp,
                deadline: Instant::now() + CALL_BUDGET,
                now_ms: &|| f.fake.now(),
            },
            &row,
            &context(),
        )
        .await;
    let Err(error) = outcome else {
        panic!("a closed store must refuse the consent call");
    };
    assert_eq!(error.code, "store_unavailable");
    assert!(closed.consent_request(&row.identity).unwrap().is_none());
    assert_eq!(f.fake.card_count(), 0);
}

/// Approvals returns the signed permissions the same way from all three
/// operations that report an answer.
#[tokio::test]
async fn signed_grant_containers_are_saved_from_get_await_and_the_answer_feed() {
    let containers = json!([
        {"grant_id":"01".repeat(16),"section":"notes","container_b64url":"eyJhIjoxfQ"},
        {"grant_id":"02".repeat(16),"container_b64url":"eyJhIjoyfQ"},
    ]);
    let saved_containers = |f: &Fixture, row: &ConsentRequest| {
        let settlement = f.saved(row).settlement.expect("a saved answer");
        json!(settlement.grant_containers)
    };
    let answered = |f: &Fixture, card: &str, containers: Value| {
        f.fake.answer(card, "approve_once");
        let mut record = f.fake.record(card);
        record["grant_containers"] = containers;
        record
    };
    for method in ["consent.get", "consent.await"] {
        let f = Fixture::new();
        let row = f.row("projects_register", method);
        let card = id(f.obtain(&row).await);
        let pending = f.fake.record(&card);
        let record = answered(&f, &card, containers.clone());
        if method == "consent.await" {
            f.fake.script("consent.get", Effect::Record(pending));
        }
        f.fake.script(method, Effect::Record(record));
        let decision = f.obtain(&row).await.decision;
        assert!(
            matches!(decision, ConsentDecision::Approved(_)),
            "{method}: {decision:?}"
        );
        assert_eq!(saved_containers(&f, &row), containers, "{method}");
    }

    let f = Fixture::new();
    let row = f.row("projects_register", "feed");
    let card = id(f.obtain(&row).await);
    let record = answered(&f, &card, containers.clone());
    f.fake.script(
        "consent.answers",
        Effect::Record(json!({"records":[record],"cursor":1})),
    );
    assert!(f.capture().await.complete);
    assert_eq!(saved_containers(&f, &row), containers);

    // An answer without them saves exactly what it did before.
    let f = Fixture::new();
    let row = f.row("projects_register", "plain");
    let card = id(f.obtain(&row).await);
    f.fake.answer(&card, "approve_once");
    f.obtain(&row).await;
    let plain = json!(f.saved(&row).settlement.unwrap());
    assert!(plain.get("grant_containers").is_none());
    let read: RecordedSettlement = serde_json::from_value(plain).unwrap();
    assert!(read.grant_containers.is_empty());

    // A list that can't be read approves nothing.
    let f = Fixture::new();
    let row = f.row("projects_register", "malformed");
    let card = id(f.obtain(&row).await);
    let record = answered(&f, &card, json!([{"grant_id":7}]));
    f.fake.script("consent.get", Effect::Record(record));
    assert_eq!(
        f.obtain(&row).await.decision,
        ConsentDecision::Refused("invalid_reply")
    );
}
