use super::*;
use crate::current_sessions::{QUERY, WATCH};
use entorhinal_core::{
    computer_replacement::{IncomingReplacement, ReplacementState},
    move_store::{AgentMove, MoveKind, MoveSide, MoveStep},
    GoneSession, SessionRegistration,
};

fn register(db: &RegistryStore, agent: &str, reference: &str, session: &str, now: i64) -> i64 {
    db.register_session(&SessionRegistration {
        agent_id: agent,
        ref_kind: "broca-session",
        session_ref: reference,
        harness: "broca",
        session_id: session,
        project_root: (agent == HEAD).then_some("/workspace/ada"),
        registered_by: "orchestrator",
        runner: Some("broca"),
        role: None,
        network: None,
        now_ms: now,
    })
    .unwrap()
    .registration_revision
}

fn page(f: &Fixture, params: Value) -> Value {
    let response = f.handler.handle_request(&request(QUERY, params), READER);
    let HandlerOutcome::Response(body) = response else {
        panic!("current sessions refused: {response:?}");
    };
    serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
}

fn assert_refusal(f: &Fixture, params: Value, expected: &str) {
    let outcome = f.handler.handle_request(&request(QUERY, params), DIRECT);
    assert!(
        matches!(outcome, HandlerOutcome::Error { ref code, .. } if code == expected),
        "{outcome:?}"
    );
}

fn cut(agent: &str, name: &str, side: MoveSide, kind: Option<MoveKind>) -> AgentMove {
    AgentMove {
        agent_id: agent.into(),
        ..crate::session_move::archive_tests::row(name, side, kind, json!({}))
    }
}

fn assert_notice(rx: &mut mpsc::UnboundedReceiver<Vec<u8>>, seq: u64) -> Value {
    let value = notice(rx);
    assert_eq!(
        value,
        json!({"kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}})
    );
    quiet(rx);
    value
}

#[tokio::test(start_paused = true)]
async fn current_sessions_served_samples() {
    let f = seeded("current-sessions-vectors").await;
    let db = store(&f);
    let ada_first = register(&db, HEAD, "ada-first", "ada-1", 700);
    let grace = register(&db, ASSISTANT, "grace-first", "grace-1", 701);
    let (sink, mut rx) = Sink::new();
    let watch_body = request(WATCH, json!({}));
    let watch = f.handler.serve_watch(&sink, &watch_body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;

    let opening = assert_notice(&mut rx, 0);
    let first_params = json!({"limit":1});
    let first = page(&f, first_params.clone());
    let second_params = json!({"limit":1,"cursor":first["next_cursor"]});
    let second = page(&f, second_params.clone());
    let local = page(&f, json!({}));
    assert_eq!(first["sessions"][0]["agent_id"], HEAD);
    assert_eq!(second["sessions"][0]["agent_id"], ASSISTANT);
    assert_eq!(second["next_cursor"], Value::Null);
    assert_eq!(first["revision"], second["revision"]);
    assert_eq!(
        local["sessions"],
        json!([first["sessions"][0], second["sessions"][0]])
    );
    assert_eq!(db.node_self().unwrap().sharing, "disabled");
    assert_eq!(page(&f, json!({})), local);

    // The host clock went backwards, but the latest registration is the chat.
    let ada_next = register(&db, HEAD, "ada-second", "ada-2", 699);
    debounce(watch.as_mut()).await;
    let changed_notice = assert_notice(&mut rx, 1);
    let changed = page(&f, json!({}));
    assert_eq!(changed["sessions"][0]["session"], "ada-2");
    assert_eq!(
        changed["revision"].as_u64().unwrap(),
        local["revision"].as_u64().unwrap() + 1
    );
    assert_refusal(&f, second_params.clone(), "invalid_cursor");

    db.insert_agent_move(&cut(HEAD, "ada-away", MoveSide::Source, None))
        .unwrap();
    debounce(watch.as_mut()).await;
    let moving_notice = assert_notice(&mut rx, 2);
    let moving = page(&f, json!({}));
    assert_eq!(moving["sessions"], json!([local["sessions"][1]]));
    assert_eq!(
        moving["revision"].as_u64().unwrap(),
        changed["revision"].as_u64().unwrap() + 1
    );
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));

    // The registration clock is shared by parallel tests; preserve the order
    // of this fixture's real tokens while replacing their variable integers.
    let stable = |mut reply: Value| {
        for row in reply["sessions"].as_array_mut().unwrap() {
            let token = row["registration_revision"].as_i64().unwrap();
            row["registration_revision"] = json!(
                [ada_first, grace, ada_next]
                    .iter()
                    .position(|revision| *revision == token)
                    .unwrap()
                    + 2
            );
        }
        json!({"result":reply})
    };
    let query = |label, params, reply| json!({"label":label,"method":QUERY,"params":params,"reply":stable(reply)});
    let watch = |label, notice| json!({"label":label,"method":WATCH,"params":{},"notice":notice});
    published_file(
        "agent-current-sessions-v1",
        "samples.json",
        [
            watch("watch opens", opening),
            query("first page", first_params, first),
            query("second page", second_params, second),
            query("sharing off", json!({}), local),
            watch("new chat notice", changed_notice),
            query("new chat", json!({}), changed),
            watch("move starts notice", moving_notice),
            query("Fonso leaving by a move", json!({}), moving),
        ]
        .into_iter()
        .map(|record| record.to_string())
        .collect(),
    );
}

#[tokio::test(start_paused = true)]
async fn current_sessions_watch_covers_committed_writers_but_not_liveness() {
    use crate::liveness_bus::Update;

    let f = seeded("current-sessions-watch-causes").await;
    let db = store(&f);
    let (sink, mut rx) = Sink::new();
    let body = request(WATCH, json!({}));
    let watch = f.handler.serve_watch(&sink, &body, READER);
    tokio::pin!(watch);
    pending(watch.as_mut()).await;
    assert_notice(&mut rx, 0);
    let mut seq = 0;
    macro_rules! changed {
        () => {{
            debounce(watch.as_mut()).await;
            seq += 1;
            assert_notice(&mut rx, seq);
        }};
    }

    let third = "agent_0000000000000003";
    db.with_principal("reserved:prefrontal")
        .agent_mutation_with_id(
            "agent.create",
            json!({"role":"assistant","name":"Third","tag":"test","request_key":"create-third"}),
            700,
            Some(third),
        )
        .unwrap();
    changed!();
    assert_eq!(page(&f, json!({}))["revision"], 0);

    register(&db, HEAD, "first-key", "original", 700);
    changed!();
    let prior = page(&f, json!({}));
    let revision = register(&db, HEAD, "changed-key", "original", 700);
    changed!();
    let mut current = page(&f, json!({}));
    assert_eq!(current["sessions"][0]["ref"], "changed-key");
    assert_ne!(prior["revision"], current["revision"]);
    assert_eq!(current["sessions"][0]["liveness"], "unknown");

    {
        let mut state = f.handler.liveness.lock().unwrap();
        state.bus.watch_started();
        state.bus.finish_replay();
        state
            .bus
            .apply(Update::Put(
                "_reconciled".into(),
                br#"{"bootId":"test","sessions":1}"#.to_vec(),
            ))
            .unwrap();
        state.bus.apply(Update::Put("present".into(), br#"{"harness":"broca","sessionId":"original","state":"active","lastActivityMs":1}"#.to_vec())).unwrap();
    }
    debounce(watch.as_mut()).await;
    quiet(&mut rx);
    current["sessions"][0]["liveness"] = json!("active");
    assert_eq!(page(&f, json!({})), current);

    db.end_session("broca", "original", Some("broca"), false, 710)
        .unwrap();
    changed!();
    let ended = page(&f, json!({}));
    assert_eq!(ended["sessions"][0]["ended_at_ms"], 710);
    assert_ne!(ended["revision"], current["revision"]);

    register(&db, ASSISTANT, "second-key", "second", 711);
    changed!();
    let gone = GoneSession {
        harness: "broca".into(),
        session_id: "second".into(),
        runner: Some("broca".into()),
        ended_at_ms: 712,
        registration_revision: RegistryStore::session_registration_revision(),
    };
    assert!(gone.registration_revision > revision);
    assert_eq!(db.stamp_gone_sessions([gone]).unwrap(), 1);
    changed!();
    assert_eq!(page(&f, json!({}))["sessions"][1]["ended_at_ms"], 712);

    db.with_principal("reserved:prefrontal")
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":HEAD,"request_key":"retire-chat"}),
            713,
        )
        .unwrap();
    changed!();
    assert_eq!(page(&f, json!({}))["sessions"].as_array().unwrap().len(), 1);

    let mut restore = cut(
        ASSISTANT,
        "restore-chat",
        MoveSide::Receiver,
        Some(MoveKind::Restore),
    );
    db.insert_agent_move(&restore).unwrap();
    changed!();
    assert_eq!(page(&f, json!({}))["sessions"], json!([]));
    restore.step = MoveStep::Done;
    db.checkpoint_agent_move(&restore, false).unwrap();
    changed!();
    assert_eq!(page(&f, json!({}))["sessions"][0]["agent_id"], ASSISTANT);

    // The local store ignores claims until a residence observer is selected,
    // but commits that observer uses must still invalidate the watch.
    let key = format!("residence.{ASSISTANT}");
    let claim = json!({"holder":"01".repeat(16),"gen":1,"holder_ep":1});
    let before_claim = page(&f, json!({}));
    db.record_hub_kv(&key, 1, Some((b"verified", Some(&claim))), 714)
        .unwrap();
    changed!();
    assert_eq!(page(&f, json!({})), before_claim);
    db.record_hub_kv(&key, 2, None, 715).unwrap();
    changed!();

    db.record_replacement_notice(Some(IncomingReplacement {
        id: "replacement".into(),
        by: Some("New computer".into()),
        at_ms: 716,
        state: ReplacementState::Replaced,
        same_key: false,
    }))
    .unwrap();
    changed!();
    assert_eq!(page(&f, json!({}))["sessions"], json!([]));

    db.begin_hub_join("target", "new", "old", &json!({}))
        .unwrap();
    db.reset_for_hub_join(0, 1).unwrap();
    changed!();
    assert_eq!(seq, 13);
    sink.cancel.send_replace(true);
    assert!(matches!(watch.await, HandlerOutcome::Streamed));
}

#[tokio::test]
async fn current_sessions_refuses_invalid_requests_and_nonempty_watch_arguments() {
    let f = seeded("current-sessions-shapes").await;
    for params in [
        json!({"limit":0}),
        json!({"limit":201}),
        json!({"agent_id":HEAD}),
    ] {
        assert_refusal(&f, params, "invalid_request");
    }
    assert_refusal(&f, json!({"cursor":"%"}), "invalid_cursor");
    assert_eq!(page(&f, json!({"limit":200}))["sessions"], json!([]));
    let (sink, mut rx) = Sink::new();
    let refused = f
        .handler
        .serve_watch(&sink, &request(WATCH, json!({"cursor":null})), DIRECT)
        .await;
    assert!(matches!(refused, HandlerOutcome::Error { code, .. } if code == "invalid_request"));
    quiet(&mut rx);
}
