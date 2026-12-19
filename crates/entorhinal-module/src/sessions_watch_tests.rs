use super::*;
use entorhinal_core::{SessionRegistration, SESSION_RETENTION_MS};

fn register(f: &Fixture, agent: &str, reference: &str, harness: &str, session: &str, runner: &str) {
    store(f)
        .register_session(&registration(agent, reference, harness, session, runner))
        .unwrap();
}

fn registration<'a>(
    agent: &'a str,
    reference: &'a str,
    harness: &'a str,
    session: &'a str,
    runner: &'a str,
) -> SessionRegistration<'a> {
    SessionRegistration {
        role: None,
        agent_id: agent,
        ref_kind: harness,
        session_ref: reference,
        harness,
        session_id: session,
        project_root: None,
        registered_by: "orchestrator",
        runner: Some(runner),
        network: None,
        now_ms: 700,
    }
}

fn listed(f: &Fixture, open: bool) -> Value {
    let bytes = f
        .handler
        .agent_sessions(json!({"agent_id":HEAD,"open":open}))
        .unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["sessions"].clone()
}

#[tokio::test(start_paused = true)]
async fn sessions_watch_other_agents_and_noop_writes_emit_nothing() {
    let f = seeded("sessions-watch-isolation").await;
    let (sink, mut receiver) = Sink::new();
    let body = request(SESSIONS, json!({"agent_id":HEAD}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    assert_eq!(
        notice(&mut receiver),
        json!({"kind":"resync","sessions":[]})
    );
    register(&f, ASSISTANT, "other", "broca", "other", "broca");
    debounce(watch.as_mut()).await;
    quiet(&mut receiver);
    register(&f, HEAD, "ours", "broca", "ours", "broca");
    debounce(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"], listed(&f, false));
    store(&f)
        .set_session_network("broca", "ours", "yes", || 701)
        .unwrap();
    debounce(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"][0]["network"], "yes");
    store(&f)
        .set_session_network("broca", "ours", "yes", || 702)
        .unwrap();
    debounce(watch.as_mut()).await;
    quiet(&mut receiver);
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
}

#[tokio::test(start_paused = true)]
async fn registry_review_sessions_watch_reports_placeholder_move_import() {
    use entorhinal_core::{
        move_record::MoveRef,
        move_store::{AgentMove, MoveSide, MoveStep},
    };
    let f = seeded("sessions-watch-placeholder").await;
    let (sink, mut receiver) = Sink::new();
    let body = request(SESSIONS, json!({"agent_id":HEAD}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"], json!([]));

    let refs = [MoveRef {
        ref_kind: "broca-session".into(),
        reference: "moved-in".into(),
    }];
    let mut row = AgentMove {
        agent_id: HEAD.into(),
        step: MoveStep::Activating,
        ..crate::session_move::archive_tests::row(
            "cut-placeholder",
            MoveSide::Receiver,
            None,
            json!({}),
        )
    };
    let db = store(&f);
    db.insert_agent_move(&row).unwrap();
    row.step = MoveStep::Activated;
    row.activated_at_ms = Some(701);
    db.activate_agent_move(&row, &refs).unwrap();
    assert_eq!(listed(&f, false)[0]["ref"], "moved-in");

    debounce(watch.as_mut()).await;
    let notified = receiver.try_recv().is_ok();
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
    assert!(
        notified,
        "move activation added a binding without any watch notice"
    );
}

#[tokio::test(start_paused = true)]
async fn sessions_watch_open_drops_heads_that_moved_away_and_shows_only_the_returning_head() {
    use entorhinal_core::{
        move_record::MoveRef,
        move_store::{AgentMove, MoveSide, MoveStep},
        session_carry::CarriedBinding,
    };
    let f = seeded("sessions-watch-moved-away").await;
    register(&f, HEAD, "old", "broca", "old", "broca");
    let (sink, mut receiver) = Sink::new();
    let body = request(SESSIONS, json!({"agent_id":HEAD,"open":true}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    let opening = notice(&mut receiver);
    assert_eq!(opening["sessions"][0]["session"], "old");
    assert_eq!(opening["sessions"], listed(&f, true));

    // The Fonso moves away with its head: the released source checkpoint
    // ends it, and the open-only watch drops it.
    let plan = |reference: &str| {
        json!({"participants":[{"module_id":"broca",
            "refs":[{"ref_kind":"broca","ref":reference}],"external":[]}]})
    };
    let db = store(&f);
    let mut away = AgentMove {
        agent_id: HEAD.into(),
        step: MoveStep::Releasing,
        ..crate::session_move::archive_tests::row("cut-away", MoveSide::Source, None, plan("old"))
    };
    db.insert_agent_move(&away).unwrap();
    away.step = MoveStep::Released;
    away.updated_at_ms = 800;
    db.checkpoint_agent_move(&away, true).unwrap();
    debounce(watch.as_mut()).await;
    assert_eq!(
        notice(&mut receiver),
        json!({"kind":"changes","sessions":[],"removed":[{"harness":"broca","session":"old"}]})
    );
    assert_eq!(listed(&f, true), json!([]));
    assert_eq!(listed(&f, false)[0]["ended_at_ms"], 800);

    // It comes back with a new head: only that one is open here.
    let refs = [MoveRef {
        ref_kind: "broca".into(),
        reference: "new".into(),
    }];
    let new = CarriedBinding {
        ref_kind: "broca".into(),
        session_ref: "new".into(),
        runner: Some("broca".into()),
        harness: Some("broca".into()),
        session_id: Some("new".into()),
        project_root: "/work".into(),
        registered_by: "orchestrator".into(),
        registered_at_ms: 900,
        ended_at_ms: None,
        network_history: Vec::new(),
        held_on: None,
    };
    let mut back = AgentMove {
        agent_id: HEAD.into(),
        step: MoveStep::Activating,
        ..crate::session_move::archive_tests::row("cut-back", MoveSide::Receiver, None, plan("new"))
    };
    db.insert_agent_move(&back).unwrap();
    back.step = MoveStep::Activated;
    back.activated_at_ms = Some(901);
    db.activate_agent_move_carrying(&back, &refs, &[new])
        .unwrap();
    debounce(watch.as_mut()).await;
    let change = notice(&mut receiver);
    assert_eq!(change["removed"], json!([]));
    assert_eq!(change["sessions"], listed(&f, true));
    let open = listed(&f, true);
    assert_eq!(open.as_array().unwrap().len(), 1);
    assert_eq!(open[0]["session"], "new");
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
}

#[tokio::test(start_paused = true)]
async fn sessions_watch_rekeys_rebinds_reopens_and_prunes() {
    let f = seeded("sessions-watch-lifecycle").await;
    register(&f, HEAD, "old", "broca", "old", "runner");
    let (sink, mut receiver) = Sink::new();
    let body = request(SESSIONS, json!({"agent_id":HEAD}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"], listed(&f, false));
    register(&f, HEAD, "rekeyed", "broca", "old", "runner");
    debounce(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"][0]["ref"], "rekeyed");
    register(&f, HEAD, "rekeyed", "broca", "new", "runner2");
    debounce(watch.as_mut()).await;
    let change = notice(&mut receiver);
    assert_eq!(change["sessions"][0]["runner"], "runner2");
    assert_eq!(
        change["removed"],
        json!([{"harness":"broca","session":"old"}])
    );
    register(&f, HEAD, "host-ref", "opencode2", "new", "runner2");
    debounce(watch.as_mut()).await;
    let change = notice(&mut receiver);
    assert_eq!(change["sessions"][0]["harness"], "opencode2");
    assert_eq!(
        change["removed"],
        json!([{"harness":"broca","session":"new"}])
    );
    store(&f)
        .end_session("opencode2", "new", None, false, 701)
        .unwrap();
    debounce(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"][0]["ended_at_ms"], 701);
    store(&f)
        .register_session(&SessionRegistration {
            role: Some("delegated"),
            ..registration(HEAD, "host-ref", "opencode2", "new", "runner2")
        })
        .unwrap();
    debounce(watch.as_mut()).await;
    assert!(notice(&mut receiver)["sessions"][0]["ended_at_ms"].is_null());
    store(&f)
        .stamp_gone_sessions([entorhinal_core::GoneSession {
            harness: "opencode2".into(),
            session_id: "new".into(),
            runner: None,
            ended_at_ms: 702,
            registration_revision: RegistryStore::session_registration_revision(),
        }])
        .unwrap();
    debounce(watch.as_mut()).await;
    assert_eq!(notice(&mut receiver)["sessions"][0]["ended_at_ms"], 702);
    store(&f)
        .prune_ended_sessions(703 + SESSION_RETENTION_MS)
        .unwrap();
    debounce(watch.as_mut()).await;
    assert_eq!(
        notice(&mut receiver),
        json!({"kind":"changes","sessions":[],"removed":[{"harness":"opencode2","session":"new"}]})
    );
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
}

#[tokio::test(start_paused = true)]
async fn sessions_watch_truncates_opening_and_recovers_broadcast_lag() {
    let f = seeded("sessions-watch-overflow").await;
    for i in 0..=crate::sessions::SESSIONS_LIMIT_DEFAULT {
        register(
            &f,
            HEAD,
            &format!("r-{i}"),
            "broca",
            &format!("s-{i}"),
            "runner",
        );
    }
    let (sink, mut receiver) = Sink::new();
    let body = request(SESSIONS, json!({"agent_id":HEAD,"open":true}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    assert_eq!(
        notice(&mut receiver),
        json!({"kind":"resync","truncated":true})
    );
    store(&f)
        .end_session("broca", "s-100", None, false, 701)
        .unwrap();
    debounce(watch.as_mut()).await;
    assert_eq!(
        notice(&mut receiver)["removed"],
        json!([{"harness":"broca","session":"s-100"}])
    );
    for _ in 0..300 {
        register(&f, HEAD, "overflow", "broca", "overflow", "runner");
    }
    debounce(watch.as_mut()).await;
    assert_eq!(
        notice(&mut receiver),
        json!({"kind":"resync","truncated":true})
    );
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
}

#[tokio::test(start_paused = true)]
async fn sessions_watch_validates_like_sessions_and_ends_on_drain() {
    let f = seeded("sessions-watch-validation").await;
    for (params, code) in [
        (json!({"agent_id":HEAD,"cursor":"x"}), "invalid_request"),
        (json!({"agent_id":HEAD,"limit":1}), "invalid_request"),
        (json!({"agent_id":HEAD,"open":null}), "invalid_request"),
        (json!({"agent_id":HEAD,"open":"yes"}), "invalid_request"),
        (json!({"agent_id":UNKNOWN}), "unknown_agent"),
    ] {
        let (sink, _) = Sink::new();
        let outcome = f
            .handler
            .serve_watch(&sink, &request(SESSIONS, params), READER)
            .await;
        assert!(matches!(outcome, HandlerOutcome::Error { code: actual, .. } if actual == code));
    }
    for principal in [None, Some(Principal::Direct), Some(reserved("any-module"))] {
        f.handler
            .route_admissions()
            .insert(READER, RouteAdmission::from_bind(principal, None));
        let (sink, mut receiver) = Sink::new();
        let body = request(SESSIONS, json!({"agent_id":HEAD}));
        let watch = f.handler.serve_watch(&sink, &body, READER);
        tokio::pin!(watch);
        pending(watch.as_mut()).await;
        notice(&mut receiver);
        sink.cancel.send_replace(true);
        assert!(matches!(watch.await, HandlerOutcome::Streamed));
    }
    let (sink, mut receiver) = Sink::new();
    let body = request(SESSIONS, json!({"agent_id":HEAD}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    notice(&mut receiver);
    f.handler.draining.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
}

#[tokio::test(start_paused = true)]
async fn sessions_watches_over_either_capacity_read_nothing_from_the_store() {
    let f = seeded("sessions-watch-capacity-reads").await;
    // Catalog watches hold slots without reading the store.
    let routes = [READER, (60, 1), (61, 1), (62, 1)];
    let mut sinks = Vec::new();
    let mut receivers = Vec::new();
    for _ in 0..routes.len() * 16 {
        let (sink, receiver) = Sink::new();
        sinks.push(sink);
        receivers.push(receiver);
    }
    let catalog = request(CATALOG, json!({}));
    let mut held = Vec::new();
    for (index, sink) in sinks.iter().enumerate() {
        let mut watch = Box::pin(f.handler.serve_watch(sink, &catalog, routes[index / 16]));
        pending(watch.as_mut()).await;
        held.push(watch);
    }
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = reads.clone();
    store(&f).set_read_hook(Some(Arc::new(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    })));
    // The 17th on a full route, then the 65th on a fresh route.
    for route in [READER, (63, 1)] {
        let (sink, _) = Sink::new();
        let outcome = f
            .handler
            .serve_watch(&sink, &request(SESSIONS, json!({"agent_id":HEAD})), route)
            .await;
        assert!(
            matches!(&outcome, HandlerOutcome::Error { code, .. } if code == "watch_capacity"),
            "{route:?}"
        );
    }
    store(&f).set_read_hook(None);
    assert_eq!(
        reads.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a refused watch must not read the store"
    );
    for (sink, watch) in sinks.iter().zip(held) {
        sink.cancel.send_replace(true);
        assert!(matches!(watch.await, HandlerOutcome::Streamed));
    }
}

#[tokio::test(start_paused = true)]
async fn served_vectors_sessions_watch_records_match_published_file() {
    let mut s = Served::with_sessions("served-sessions-watch", true).await;
    let params = json!({"agent_id":HEAD,"open":true});
    let corr = s.start(SESSIONS, params.clone()).await;
    let opening = s.frame(corr).await;
    assert_eq!(opening.header.ty, FrameType::StreamData);
    assert_eq!(
        serde_json::from_slice::<Value>(&opening.body).unwrap(),
        json!({"kind":"resync","sessions":[]})
    );
    s.success(
        "agent.register_session",
        json!({
            "agent_id":HEAD,"ref_kind":"broca","ref":"sessions-watch-ref",
            "harness":"broca","session_id":"sessions-watch-session","runner":"broca",
        }),
    )
    .await;
    let registered = s.frame(corr).await;
    assert_eq!(registered.header.ty, FrameType::StreamData);
    let registered_body: Value = serde_json::from_slice(&registered.body).unwrap();
    let listed = s.handler.agent_sessions(params.clone()).unwrap();
    assert_eq!(registered_body["kind"], "changes");
    assert_eq!(
        registered_body["sessions"],
        serde_json::from_slice::<Value>(&listed).unwrap()["result"]["sessions"]
    );
    s.success(
        "agent.end_session",
        json!({"harness":"broca","session":"sessions-watch-session"}),
    )
    .await;
    let ended = s.frame(corr).await;
    assert_eq!(ended.header.ty, FrameType::StreamData);
    assert_eq!(
        serde_json::from_slice::<Value>(&ended.body).unwrap(),
        json!({
            "kind":"changes","sessions":[],"removed":[{"harness":"broca","session":"sessions-watch-session"}]
        })
    );
    published_file(
        "agent-sessions-v1",
        "sessions-watch.json",
        vec![record(SESSIONS, params, &[opening, registered, ended])],
    );
    s.cancel(corr).await;
    s.stop().await;
}
