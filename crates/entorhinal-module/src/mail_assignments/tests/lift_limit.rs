use super::*;

fn lift() -> Value {
    json!({"agent_id":AGENT,"change":{"kind":"lift_limit"}})
}

async fn assign_mail(f: &Fixture, request: &str) -> Value {
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, request)).await
}

async fn unassign_mail(f: &Fixture, assignment: &Value, request: &str) {
    let review = f
        .prepare(
            OPERATOR_APP,
            AGENT,
            json!({"kind":"unassign",
        "assignment_id":assignment["assignment_id"],"expected_revision":assignment["revision"]}),
        )
        .await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, request)).await;
}

async fn empty_restriction(f: &Fixture) {
    let first = assign_mail(f, "initial-assign").await;
    unassign_mail(f, &first, "initial-unassign").await;
}

#[tokio::test]
async fn mail_lift_limit_declined_and_unverified_presence_change_nothing() {
    let f = Fixture::new("mail-lift-declined");
    assert_eq!(
        f.request(OPERATOR_APP, PREPARE, lift()).await["error"]["code"],
        "not_restricted"
    );
    empty_restriction(&f).await;
    let mut extra = lift();
    extra["change"]["assignment_id"] = json!("unexpected");
    assert_eq!(
        f.request(OPERATOR_APP, PREPARE, extra).await["error"]["code"],
        "invalid_params"
    );
    let review = f.ok(OPERATOR_APP, PREPARE, lift()).await;
    let request = commit(&review, "declined-lift");
    let generation = f.store().mail_change_generation().unwrap();
    f.prompt.decline.store(true, Ordering::Release);
    assert_eq!(
        f.request(OPERATOR_APP, COMMIT, request.clone()).await["error"]["code"],
        "not_verified"
    );
    assert_eq!(
        f.request(DIRECT, COMMIT, request.clone()).await["error"]["code"],
        "caller_forbidden"
    );
    assert_eq!(
        f.ok(OPERATOR_APP, RESULT, json!({"request_id":"declined-lift"}))
            .await,
        json!({"status":"unknown"})
    );
    assert_eq!(f.store().mail_change_generation().unwrap(), generation);
    let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(read["limit"]["restricted"], true);
    assert_eq!(read["limit"]["restriction_revision"], "1");

    f.prompt.decline.store(false, Ordering::Release);
    let disconnected = f.handler.admission_for(OPERATOR_APP).disconnected;
    *f.prompt.on_confirm.lock().unwrap() = Some(Box::new(move || disconnected.cancel()));
    assert_eq!(
        f.request(OPERATOR_APP, COMMIT, request).await["error"]["code"],
        "not_verified"
    );
    assert_eq!(f.store().mail_change_generation().unwrap(), generation);
}

#[tokio::test]
async fn mail_lift_limit_refuses_pending_assignment_added_during_presence() {
    let f = Fixture::new("mail-lift-race");
    empty_restriction(&f).await;
    let review = f.ok(OPERATOR_APP, PREPARE, lift()).await;
    let store = f.store();
    *f.prompt.on_confirm.lock().unwrap() = Some(Box::new(move || {
        store
            .apply_mail_mutation(
                MailMutation::Assign(AssignmentInput {
                    assignment_id: "9".repeat(32),
                    agent_id: AGENT.into(),
                    source: MailSource::AppleMail,
                    module_id: "cerebellum".into(),
                    computer_id: REMOTE_BOX.into(),
                    address_id: "adr-racing".into(),
                    address: "remote@example.com".into(),
                    rule_json: r#"{"all_new":true}"#.into(),
                    state: AssignmentState::Pending,
                    effective_ms: None,
                    updated_at_ms: 701,
                }),
                "fixture",
            )
            .unwrap();
    }));
    let refused = f
        .request(OPERATOR_APP, COMMIT, commit(&review, "racing-lift"))
        .await;
    assert_eq!(refused["error"]["code"], "assignments_present");
    assert_eq!(
        refused["error"]["detail"]["addresses"],
        json!(["remote@example.com"])
    );
    let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(read["limit"]["restriction_revision"], "1");
    assert_eq!(read["limit"]["restricted"], true);
    assert_eq!(read["assignments"][0]["state"], "pending");
}

#[tokio::test]
async fn mail_lift_limit_move_to_a_lifted_fonso_waits_for_the_new_limit() {
    let f = Fixture::new("mail-move-after-lift");
    empty_restriction(&f).await;
    let review = f.ok(OPERATOR_APP, PREPARE, lift()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "verified-lift"))
        .await;
    for route in [PLEXUS, CEREB] {
        f.ok(
            route,
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"2"}),
        )
        .await;
    }
    f.handler.mail_sync_pass().await.unwrap();
    let first = f.prepare(OPERATOR_APP, OTHER, assign()).await;
    let assigned = f
        .ok(OPERATOR_APP, COMMIT, commit(&first, "assign-other"))
        .await;
    let mut moving = assign();
    moving["kind"] = json!("move");
    moving["assignment_id"] = assigned["assignment_id"].clone();
    moving["expected_revision"] = assigned["revision"].clone();
    moving["expected_owner"] = json!(OTHER);
    let review = f.prepare(OPERATOR_APP, AGENT, moving).await;
    assert_eq!(
        review["waiting"],
        json!([{"computer_id":BOX,"reason":"not_confirmed"}])
    );
    let moved = f
        .ok(OPERATOR_APP, COMMIT, commit(&review, "move-to-lifted"))
        .await;
    assert_eq!(moved["state"], "pending");
    assert_eq!(moved["restriction_revision"], "3");
    let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(read["limit"]["restricted"], true);
    assert_eq!(read["assignments"][0]["state"], "pending");
}

pub(super) async fn record_lift_limit(records: &mut BTreeMap<&'static str, Value>) {
    let f = Fixture::new("mail-lift-limit-vectors");
    let pending = assign_mail(&f, "initial-assign").await;
    assert_eq!(pending["state"], "pending");
    let refused = record(
        &f,
        records,
        "prepare-lift-limit-assignments-present.json",
        OPERATOR_APP,
        PREPARE,
        lift(),
    )
    .await;
    assert_eq!(refused["error"]["code"], "assignments_present");
    assert_eq!(
        refused["error"]["detail"]["addresses"],
        json!(["billing@example.com"])
    );
    unassign_mail(&f, &pending, "initial-unassign").await;

    let stale = f.ok(OPERATOR_APP, PREPARE, lift()).await;
    let intervening = assign_mail(&f, "intervening-assign").await;
    unassign_mail(&f, &intervening, "intervening-unassign").await;
    let prompts = f.prompt.calls.lock().unwrap().len();
    let refused = record(
        &f,
        records,
        "commit-lift-limit-stale-after-assign-unassign.json",
        OPERATOR_APP,
        COMMIT,
        commit(&stale, "stale-lift"),
    )
    .await;
    assert_eq!(refused["error"]["code"], "changed_since_review");
    assert_eq!(f.prompt.calls.lock().unwrap().len(), prompts);

    let review = record(
        &f,
        records,
        "prepare-lift-limit.json",
        OPERATOR_APP,
        PREPARE,
        lift(),
    )
    .await;
    assert_eq!(review.as_object().unwrap().len(), 10);
    assert_eq!(review["needs_presence"], true);
    assert_eq!(review["limits_now"], json!([]));
    assert_eq!(review["rule_change"], "none");
    let request = commit(&review, "verified-lift");
    let generation = f.store().mail_change_generation().unwrap();
    let lifted = record(
        &f,
        records,
        "commit-lift-limit.json",
        OPERATOR_APP,
        COMMIT,
        request.clone(),
    )
    .await;
    assert!(f.store().mail_change_generation().unwrap() > generation);
    assert_eq!(
        lifted,
        json!({"agent_id":AGENT,"change_kind":"lift_limit","limit":{
            "restricted":false,"restriction_revision":"2","active":[],
            "waiting":[{"computer_id":BOX,"reason":"not_confirmed"}]
        }})
    );
    assert_eq!(f.prompt.calls.lock().unwrap().last().unwrap().1,
        "Allow Mail owner to use all mail again through Gmail and Apple Mail wherever permitted across your joined computers.");
    let result = record(
        &f,
        records,
        "result-lift-limit-done.json",
        OPERATOR_APP,
        RESULT,
        json!({"request_id":"verified-lift"}),
    )
    .await;
    let mut expected = lifted.clone();
    expected["status"] = json!("done");
    assert_eq!(result, expected);

    let refused = record(
        &f,
        records,
        "prepare-lift-limit-not-restricted.json",
        OPERATOR_APP,
        PREPARE,
        lift(),
    )
    .await;
    assert_eq!(refused["error"]["code"], "not_restricted");
    let restrictions = record(
        &f,
        records,
        "restrictions-after-lift.json",
        PLEXUS,
        RESTRICTIONS,
        json!({}),
    )
    .await;
    assert_eq!(
        restrictions["restrictions"],
        json!([{"agent_id":AGENT,"broad_access_restricted":false,"restriction_revision":"2"}])
    );
    let access = record(
        &f,
        records,
        "access-after-lift.json",
        PLEXUS,
        ACCESS,
        json!({"agent_id":AGENT,"fresh":true}),
    )
    .await;
    assert_eq!(access["broad_access_restricted"], false);
    assert_eq!(access["restriction_revision"], "2");
    assert_eq!(access["assignments"], json!([]));
    let read = record(
        &f,
        records,
        "assignments-read-after-lift-waiting.json",
        OPERATOR_APP,
        READ,
        json!({"agent_id":AGENT}),
    )
    .await;
    assert_eq!(read["limit"], lifted["limit"]);

    let ack = json!({"agent_id":AGENT,"restriction_revision":"2"});
    assert_eq!(
        f.ok(PLEXUS, ACK, ack.clone()).await["restriction_revision"],
        "2"
    );
    f.handler.mail_sync_pass().await.unwrap();
    let waiting = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(waiting["limit"]["waiting"][0]["module_id"], "cerebellum");
    assert_eq!(
        f.ok(CEREB, ACK, ack.clone()).await["restriction_revision"],
        "2"
    );
    f.handler.mail_sync_pass().await.unwrap();
    let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(
        read["limit"],
        json!({"restricted":false,"restriction_revision":"2","active":[{"computer_id":BOX}],"waiting":[]})
    );

    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    assert!(!review["limits_now"].as_array().unwrap().is_empty());
    assert_eq!(review["waiting"], lifted["limit"]["waiting"]);
    let assigned = record(
        &f,
        records,
        "commit-assign-after-lift.json",
        OPERATOR_APP,
        COMMIT,
        commit(&review, "re-restrict"),
    )
    .await;
    assert_eq!(assigned["state"], "pending");
    assert_eq!(assigned["restriction_revision"], "3");
    let restrictions = record(
        &f,
        records,
        "restrictions-re-restricted.json",
        PLEXUS,
        RESTRICTIONS,
        json!({}),
    )
    .await;
    assert_eq!(
        restrictions["restrictions"],
        json!([{"agent_id":AGENT,"broad_access_restricted":true,"restriction_revision":"3"}])
    );
    let generation = f.store().mail_change_generation().unwrap();
    assert_eq!(f.ok(OPERATOR_APP, COMMIT, request).await, lifted);
    assert_eq!(f.store().mail_change_generation().unwrap(), generation);
    assert_eq!(
        f.request(PLEXUS, ACK, ack).await["error"]["code"],
        "changed_since_review"
    );
    f.handler.mail_sync_pass().await.unwrap();
    let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(read["assignments"][0]["state"], "pending");
    for route in [PLEXUS, CEREB] {
        f.ok(
            route,
            ACK,
            json!({"agent_id":AGENT,"restriction_revision":"3"}),
        )
        .await;
    }
    f.handler.mail_sync_pass().await.unwrap();
    let read = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(read["assignments"][0]["state"], "active");
}
