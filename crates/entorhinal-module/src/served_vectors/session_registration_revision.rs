use super::*;

const REGISTER: &str = "agent.register_session";
const SESSIONS: &str = "agent.sessions";

async fn setup() -> SessionFixture {
    let fixture = SessionFixture::new("session-registration-revision").await;
    let source = fixture.snapshot();
    seed_agent(&source, SESSION_AGENT, "Session Agent", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    fixture
}

async fn register(fixture: &SessionFixture, params: Value) -> (String, Value) {
    fixture
        .record(SESSION_REGISTRAR, WRITER_MODULE, REGISTER, params)
        .await
}

async fn list(fixture: &SessionFixture, include_revision: bool) -> (String, Value) {
    let mut params = json!({"agent_id": SESSION_AGENT});
    if include_revision {
        params["include_revision"] = json!(true);
    }
    fixture
        .record(SESSION_READER, READER_MODULE, SESSIONS, params)
        .await
}

fn request() -> Value {
    json!({"agent_id":SESSION_AGENT, "ref_kind":"broca-session", "ref":"chat",
        "harness":"broca", "session_id":"new-chat", "runner":"broca", "role":"delegated", "network":"yes"})
}

async fn exercise() -> (Vec<String>, [i64; 2]) {
    let fixture = setup().await;
    let mut params = request();
    params["expected_registration_revision"] = json!(i64::MAX);
    let (missing, reply) = register(&fixture, params.clone()).await;
    assert_eq!(reply["code"], "registration_changed");
    assert_eq!(reply["detail"]["current"], Value::Null);

    params["expected_registration_revision"] = json!(0);
    let (created, reply) = register(&fixture, params.clone()).await;
    let first = reply["result"]["registration_revision"].as_i64().unwrap();
    assert!(first > 1);
    let (listed, reply) = list(&fixture, true).await;
    let row = &reply["result"]["sessions"][0];
    assert_eq!(row["registration_revision"], first);
    assert_eq!(row["role"], "delegated");
    assert_eq!(row["network"], "yes");
    let (_, unopted) = list(&fixture, false).await;
    let mut without_revision = row.clone();
    without_revision
        .as_object_mut()
        .unwrap()
        .remove("registration_revision");
    assert_eq!(unopted["result"]["sessions"][0], without_revision);

    params["session_id"] = json!("newest-chat");
    params["expected_registration_revision"] = json!(first);
    let (rebound, reply) = register(&fixture, params.clone()).await;
    let second = reply["result"]["registration_revision"].as_i64().unwrap();
    assert!(second > first);

    {
        let mut state = fixture.handler.liveness.lock().unwrap();
        state
            .bus
            .apply(crate::liveness_bus::tests::put(
                "broca.newest-chat",
                "broca",
                "newest-chat",
                "active",
            ))
            .unwrap();
        crate::liveness_bus::tests::reconcile(&mut state);
    }
    let (_, before) = list(&fixture, true).await;
    params["session_id"] = json!("old-chat");
    params["network"] = json!("no");
    let (stale, reply) = register(&fixture, params.clone()).await;
    assert_eq!(reply["code"], "registration_changed");
    assert_eq!(reply["detail"]["current"], before["result"]["sessions"][0]);
    assert_eq!(reply["detail"]["current"]["session"], "newest-chat");
    assert_eq!(reply["detail"]["current"]["liveness"], "active");
    assert_eq!(reply["detail"]["current"]["registration_revision"], second);
    assert_eq!(list(&fixture, true).await.1, before);

    // Omission still permits rebinding and never opts the caller into a new reply.
    params
        .as_object_mut()
        .unwrap()
        .remove("expected_registration_revision");
    let (_, reply) = register(&fixture, params).await;
    assert_eq!(reply["result"]["session_id"], "old-chat");
    assert!(reply["result"].get("registration_revision").is_none());
    (
        vec![missing, created, listed, rebound, stale],
        [first, second],
    )
}

#[tokio::test]
async fn session_registration_revision_refuses_a_stale_rebinding_without_writing() {
    Box::pin(exercise()).await;
}

#[tokio::test]
async fn session_registration_revision_records_match_published_file() {
    let (mut records, revisions) = Box::pin(exercise()).await;
    // The allocator is shared by all stores in this process. Replace only the
    // validated live tokens, not the shape or order of their wire fields.
    // Use temporary strings so the fixed numbers cannot alias live tokens.
    for record in &mut records {
        for field in ["registration_revision", "expected_registration_revision"] {
            for (index, revision) in revisions.iter().enumerate() {
                for delimiter in [',', '}'] {
                    *record = record.replace(
                        &format!("\"{field}\":{revision}{delimiter}"),
                        &format!("\"{field}\":@revision{index}@{delimiter}"),
                    );
                }
            }
        }
        *record = record
            .replace("@revision0@", "100")
            .replace("@revision1@", "101");
    }
    published_file("agent-sessions-v1", "registration-revision.json", records);
}

#[tokio::test]
async fn session_registration_revision_distinguishes_legacy_from_absent_and_allows_rekey() {
    let fixture = setup().await;
    let mut params = request();
    fixture.seed_binding(&params, Some("broca"));
    assert_eq!(
        list(&fixture, true).await.1["result"]["sessions"][0]["registration_revision"],
        1
    );

    params["expected_registration_revision"] = json!(0);
    let (_, refused) = register(&fixture, params.clone()).await;
    assert_eq!(refused["code"], "registration_changed");
    assert_eq!(refused["detail"]["current"]["registration_revision"], 1);

    params["expected_registration_revision"] = json!(1);
    let (_, upgraded) = register(&fixture, params.clone()).await;
    assert!(
        upgraded["result"]["registration_revision"]
            .as_i64()
            .unwrap()
            > 1
    );

    params["ref"] = json!("new-ref");
    params["expected_registration_revision"] = json!(0);
    let (_, rekeyed) = register(&fixture, params.clone()).await;
    assert_eq!(rekeyed["result"]["ref"], "new-ref");
    assert_eq!(
        list(&fixture, true).await.1["result"]["sessions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    for invalid in [Value::Null, json!("1"), json!(1.5)] {
        params["expected_registration_revision"] = invalid;
        assert_eq!(
            register(&fixture, params.clone()).await.1["code"],
            "invalid_request"
        );
    }
}
