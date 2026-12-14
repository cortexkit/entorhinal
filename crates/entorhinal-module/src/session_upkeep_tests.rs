//! Session end, the per-agent session list, queued end stamps and
//! retention, through the real handler.

use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::Principal;
use tokio::time::Duration;

use super::{RETENTION_FIRST_DELAY, RETENTION_INTERVAL};
use crate::{
    sessions::{
        tests::{code, provider, refusal, registration, result, Fixture, CALLER, EXECUTIVE, NOW},
        ProviderResolution, END_SESSION, ORCHESTRATOR_CAPABILITY, SESSIONS,
    },
    tests::reserved,
    WRITER_MODULE,
};
use entorhinal_core::{RegistryStore, SESSION_RETENTION_MS};

const HOST_MODULE: &str = "thalamus-harness";
/// A clock far enough past the epoch that the retention cutoff is positive.
const LATE: i64 = 400 * 24 * 60 * 60 * 1000;

fn store(f: &Fixture) -> RegistryStore {
    f.handler.with_store(|s| Ok(s.clone())).unwrap()
}

async fn end(f: &Fixture, route: crate::RouteKey, params: Value) -> HandlerOutcome {
    f.served(route, END_SESSION, params).await
}

fn sessions(f: &Fixture, params: Value) -> Value {
    result(f.sync(CALLER, SESSIONS, params))
}

/// `(session, ended_at_ms, liveness)` for each listed row, in list order.
fn listed(f: &Fixture, agent: &str) -> Vec<(Value, Value, Value)> {
    sessions(f, json!({"agent_id":agent}))["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["session"].clone(),
                row["ended_at_ms"].clone(),
                row["liveness"].clone(),
            )
        })
        .collect()
}

fn ended_at(f: &Fixture, agent: &str, session: &str) -> Value {
    listed(f, agent)
        .into_iter()
        .find(|(listed, _, _)| listed == session)
        .map(|(_, ended, _)| ended)
        .unwrap_or_else(|| panic!("{session} is not listed"))
}

/// Wait until the upkeep task has finished enough passes for `done` to hold.
/// Each pass signals once, and a pass may finish work queued before the work
/// a test waits for, so the condition is rechecked after every signal. A
/// stamp wait gives up after a bound so a missing stamp fails the test
/// instead of hanging it; retention waits run on tokio's paused clock, where
/// such a bound would fire early, and the clock is advanced explicitly.
async fn until(f: &Fixture, prune: bool, done: impl Fn() -> bool) {
    loop {
        let signal = if prune {
            f.handler.session_upkeep.prune_done.notified()
        } else {
            f.handler.session_upkeep.stamps_done.notified()
        };
        tokio::pin!(signal);
        signal.as_mut().enable();
        if done() {
            return;
        }
        if prune {
            signal.await;
        } else {
            tokio::time::timeout(Duration::from_secs(30), signal)
                .await
                .expect("the upkeep task finished no stamp pass");
        }
    }
}

/// Only the sole provider of agent-orchestrator/v1 may end a session. The
/// host provider may register sessions but not end them, the executive is
/// not admitted by its name, a flow route is refused before any resolution,
/// and a request through the synchronous `handle_request` path, which
/// never resolves providers, is refused.
#[tokio::test]
async fn end_session_admits_only_the_orchestrator_provider() {
    let f = Fixture::new("end-admission", true);
    let agent = f.create("Ended");
    f.providers(provider(WRITER_MODULE), provider(HOST_MODULE));
    result(
        f.register(EXECUTIVE, registration(&agent, "r1", "broca", "s1"))
            .await,
    );
    let calls = f.resolver.calls();
    let params = json!({"harness":"broca","session":"s1"});

    f.bind(CALLER, Some(reserved(WRITER_MODULE)), true);
    assert_eq!(
        code(end(&f, CALLER, params.clone()).await),
        "flow_scope_not_admitted"
    );
    assert_eq!(f.resolver.calls(), calls, "a flow route resolves nothing");

    for principal in [
        Some(reserved(HOST_MODULE)),
        Some(reserved("rogue")),
        Some(Principal::Direct),
        None,
    ] {
        f.bind(CALLER, principal.clone(), false);
        assert_eq!(
            code(end(&f, CALLER, params.clone()).await),
            "caller_forbidden",
            "{principal:?}"
        );
    }
    // A fresh route looks up the orchestrator alone: ending a session never
    // asks who provides the host capability.
    f.bind(CALLER, Some(reserved("rogue")), false);
    let before = f.resolver.calls();
    end(&f, CALLER, params.clone()).await;
    assert_eq!(f.resolver.calls() - before, 1);

    // With no sole orchestrator nobody ends sessions, not even the sole host.
    f.providers(ProviderResolution::Unprovided, provider(HOST_MODULE));
    f.bind(CALLER, Some(reserved(HOST_MODULE)), false);
    let (refused, detail) = refusal(end(&f, CALLER, params.clone()).await);
    assert_eq!(refused, "orchestrator_unbound");
    assert_eq!(
        detail,
        Some(json!({ORCHESTRATOR_CAPABILITY: "capability_unprovided"}))
    );
    // The executive is admitted only as the provider, never by its name.
    f.providers(provider("prefrontal-other"), provider(HOST_MODULE));
    f.bind(CALLER, Some(reserved(WRITER_MODULE)), false);
    assert_eq!(
        code(end(&f, CALLER, params.clone()).await),
        "caller_forbidden"
    );
    assert_eq!(
        code(f.sync(EXECUTIVE, END_SESSION, params.clone())),
        "orchestrator_unbound"
    );
    assert_eq!(
        ended_at(&f, &agent, "s1"),
        Value::Null,
        "refusals end nothing"
    );

    f.providers(provider(WRITER_MODULE), provider(HOST_MODULE));
    f.bind(CALLER, Some(reserved(WRITER_MODULE)), false);
    assert_eq!(
        result(end(&f, CALLER, params).await),
        json!({"found":true,"ended_at_ms":NOW})
    );
}

/// Ending answers `found` with the end time, repeats with the first time,
/// answers `{found: false}` for an unknown session, fills a missing runner
/// and refuses a different one.
#[tokio::test]
async fn end_session_replies_found_repeat_unknown_and_runner_mismatch() {
    let f = Fixture::new("end-replies", true);
    let agent = f.create("Ender");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    let mut hosted = registration(&agent, "r1", "broca", "s1");
    hosted["runner"] = json!("broca");
    result(f.register(EXECUTIVE, hosted).await);
    f.legacy_session(&agent, "r2", "broca", "s2");

    assert_eq!(
        code(
            end(
                &f,
                EXECUTIVE,
                json!({"harness":"broca","session":"s1","runner":"other"})
            )
            .await
        ),
        "runner_mismatch"
    );
    assert_eq!(ended_at(&f, &agent, "s1"), Value::Null);
    assert_eq!(
        result(
            end(
                &f,
                EXECUTIVE,
                json!({"harness":"broca","session":"s1","runner":"broca"})
            )
            .await
        ),
        json!({"found":true,"ended_at_ms":NOW})
    );
    assert_eq!(
        result(end(&f, EXECUTIVE, json!({"harness":"broca","session":"s1"})).await),
        json!({"found":true,"ended_at_ms":NOW})
    );
    assert_eq!(
        result(end(&f, EXECUTIVE, json!({"harness":"broca","session":"nobody"})).await),
        json!({"found":false})
    );
    // The same id under another harness is another session.
    assert_eq!(
        result(end(&f, EXECUTIVE, json!({"harness":"pi","session":"s1"})).await),
        json!({"found":false})
    );
    result(
        end(
            &f,
            EXECUTIVE,
            json!({"harness":"broca","session":"s2","runner":"broca"}),
        )
        .await,
    );
    let rows = sessions(&f, json!({"agent_id":agent}))["sessions"].clone();
    assert!(rows
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["runner"] == "broca" && row["ended_at_ms"] == NOW));

    for params in [
        json!({"harness":"broca"}),
        json!({"harness":"broca","session":"s1","extra":1}),
        json!({"harness":"broca","session":""}),
        json!({"harness":"broca","session":"s1","runner":""}),
        json!({"harness":"broca","session":"s1","runner":"x".repeat(65)}),
        json!({"harness":"broca","session":"s1","runner":"bro\nca"}),
    ] {
        assert_eq!(
            code(end(&f, EXECUTIVE, params.clone()).await),
            "invalid_request",
            "{params}"
        );
    }
}

/// `if_runnerless` ends only bindings with no recorded runner. A recorded
/// runner refuses `runner_present`, and naming a runner as well refuses
/// `invalid_params`; both write nothing. An already-ended binding repeats
/// its first end time and an unknown session answers `found: false`, as
/// without the guard.
#[tokio::test]
async fn end_session_if_runnerless_guards_runner_bindings() {
    let f = Fixture::new("end-if-runnerless", true);
    let agent = f.create("Runnerless");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    let mut hosted = registration(&agent, "r1", "broca", "s1");
    hosted["runner"] = json!("broca");
    result(f.register(EXECUTIVE, hosted).await);
    f.legacy_session(&agent, "r2", "broca", "s2");

    let (refused, detail) = refusal(
        end(
            &f,
            EXECUTIVE,
            json!({"harness":"broca","session":"s1","if_runnerless":true}),
        )
        .await,
    );
    assert_eq!(refused, "runner_present");
    assert_eq!(detail, Some(json!({"runner":"broca"})));
    assert_eq!(ended_at(&f, &agent, "s1"), Value::Null);

    let (refused, _) = refusal(
        end(
            &f,
            EXECUTIVE,
            json!({"harness":"broca","session":"s1","runner":"broca","if_runnerless":true}),
        )
        .await,
    );
    assert_eq!(refused, "invalid_params");
    assert_eq!(ended_at(&f, &agent, "s1"), Value::Null);

    assert_eq!(
        result(
            end(
                &f,
                EXECUTIVE,
                json!({"harness":"broca","session":"s2","if_runnerless":true})
            )
            .await,
        ),
        json!({"found":true,"ended_at_ms":NOW})
    );
    assert_eq!(
        result(
            end(
                &f,
                EXECUTIVE,
                json!({"harness":"broca","session":"s2","if_runnerless":true})
            )
            .await,
        ),
        json!({"found":true,"ended_at_ms":NOW}),
        "the repeat keeps the first end time"
    );
    assert_eq!(
        result(
            end(
                &f,
                EXECUTIVE,
                json!({"harness":"broca","session":"nobody","if_runnerless":true})
            )
            .await,
        ),
        json!({"found":false})
    );
    assert_eq!(
        result(end(&f, EXECUTIVE, json!({"harness":"broca","session":"s1"})).await),
        json!({"found":true,"ended_at_ms":NOW}),
        "today's request without the guard is unchanged"
    );
}
#[tokio::test]
async fn registration_requires_runner_before_writing() {
    let f = Fixture::new("register-requires-runner", true);
    let agent = f.create("Runner");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    for runner in [None, Some(json!("")), Some(Value::Null)] {
        let mut params = registration(&agent, "r1", "broca", "s1");
        params.as_object_mut().unwrap().remove("runner");
        if let Some(runner) = runner {
            params["runner"] = runner;
        }
        let outcome = f.register(EXECUTIVE, params).await;
        match outcome {
            HandlerOutcome::Error { code, message } => {
                assert_eq!(code, "invalid_request");
                assert!(message.contains("runner"), "{message}");
            }
            other => panic!("expected a runner refusal, got {other:?}"),
        }
        assert!(listed(&f, &agent).is_empty(), "refusal must bind nothing");
    }
}

/// Registration records the runner without changing its reply bytes and
/// clears an end time because the session is live again.
#[tokio::test]
async fn registration_runner_is_required_validated_and_not_echoed() {
    let f = Fixture::new("register-runner", true);
    let agent = f.create("Runner");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    let plain = registration(&agent, "r1", "broca", "s1");
    let mut with_runner = plain.clone();
    with_runner["runner"] = json!("broca");
    let HandlerOutcome::Response(first) = f.register(EXECUTIVE, with_runner).await else {
        panic!("registration with a runner refused");
    };
    let reply: Value = serde_json::from_slice(&first).unwrap();
    assert!(reply["result"].get("runner").is_none(), "{reply}");
    result(end(&f, EXECUTIVE, json!({"harness":"broca","session":"s1"})).await);
    let HandlerOutcome::Response(second) = f.register(EXECUTIVE, plain).await else {
        panic!("re-registration with a runner refused");
    };
    assert_eq!(first, second, "the runner is not part of the reply");
    let row = sessions(&f, json!({"agent_id":agent}))["sessions"][0].clone();
    assert_eq!(row["runner"], "broca");
    assert_eq!(row["ended_at_ms"], Value::Null, "re-registration reopens");

    for runner in [json!(""), json!("x".repeat(65)), json!("a\u{7}b"), json!(5)] {
        let mut params = registration(&agent, "r3", "broca", "s3");
        params["runner"] = runner.clone();
        assert_eq!(
            code(f.register(EXECUTIVE, params).await),
            "invalid_request",
            "{runner}"
        );
    }
    assert_eq!(
        listed(&f, &agent).len(),
        1,
        "refused registrations bind nothing"
    );
}

/// The list pages newest first with an opaque cursor, maps liveness as
/// `agent.session_liveness` does, reports an ended session the mirror cannot
/// vouch for as `gone`, and is open to every caller.
#[tokio::test]
async fn agent_sessions_pages_and_maps_liveness() {
    let f = Fixture::new("sessions-list", true);
    let agent = f.create("Lister");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    for (session_ref, session_id) in [
        ("r-active", "s-active"),
        ("r-idle", "s-idle"),
        ("r-gone", "s-gone"),
        ("r-missing", "s-missing"),
        ("r-ended", "s-ended"),
    ] {
        result(
            f.register(
                EXECUTIVE,
                registration(&agent, session_ref, "broca", session_id),
            )
            .await,
        );
    }
    result(
        end(
            &f,
            EXECUTIVE,
            json!({"harness":"broca","session":"s-ended"}),
        )
        .await,
    );
    let before = sessions(&f, json!({"agent_id":agent}));
    for row in before["sessions"].as_array().unwrap() {
        assert_eq!(
            row["liveness"],
            if row["ref"] == "r-ended" {
                "gone"
            } else {
                "unknown"
            }
        );
    }
    f.bus_sessions(&[("broca", "s-active", "active"), ("broca", "s-idle", "idle")]);

    let mut seen = Vec::new();
    let mut cursor = Value::Null;
    loop {
        let mut params = json!({"agent_id":agent,"limit":2});
        if !cursor.is_null() {
            params["cursor"] = cursor.clone();
        }
        let page = sessions(&f, params);
        let rows = page["sessions"].as_array().unwrap();
        assert!(rows.len() <= 2);
        for row in rows {
            seen.push((
                row["ref"].as_str().unwrap().to_owned(),
                row["liveness"].as_str().unwrap().to_owned(),
            ));
        }
        cursor = page["next_cursor"].clone();
        if cursor.is_null() {
            break;
        }
    }
    // Every registration has the same time, so ties order by reference.
    let unfiltered = sessions(&f, json!({"agent_id":agent,"limit":1}));
    assert_eq!(
        unfiltered,
        sessions(&f, json!({"agent_id":agent,"limit":1,"open":false}))
    );
    let first_open = sessions(&f, json!({"agent_id":agent,"limit":1,"open":true}));
    let mut open_seen = Vec::new();
    let mut page = first_open.clone();
    loop {
        for row in page["sessions"].as_array().unwrap() {
            assert!(row["ended_at_ms"].is_null());
            open_seen.push(row["ref"].as_str().unwrap().to_owned());
        }
        if page["next_cursor"].is_null() {
            break;
        }
        page = sessions(
            &f,
            json!({"agent_id":agent,"limit":1,"open":true,"cursor":page["next_cursor"]}),
        );
    }
    assert_eq!(open_seen, ["r-active", "r-gone", "r-idle", "r-missing"]);
    for params in [
        json!({"agent_id":agent,"open":true,"cursor":unfiltered["next_cursor"]}),
        json!({"agent_id":agent,"cursor":first_open["next_cursor"]}),
        json!({"agent_id":agent,"open":false,"cursor":first_open["next_cursor"]}),
        json!({"agent_id":agent,"open":"true"}),
    ] {
        assert_eq!(code(f.sync(CALLER, SESSIONS, params)), "invalid_request");
    }
    assert_eq!(
        seen,
        [
            ("r-active", "active"),
            ("r-ended", "gone"),
            ("r-gone", "gone"),
            ("r-idle", "active"),
            ("r-missing", "gone"),
        ]
        .map(|(r, l)| (r.to_owned(), l.to_owned()))
    );

    for principal in [None, Some(Principal::Direct), Some(reserved("phone"))] {
        f.bind(CALLER, principal, true);
        assert!(matches!(
            f.served(CALLER, SESSIONS, json!({"agent_id":agent})).await,
            HandlerOutcome::Response(_)
        ));
    }
    for (params, expected) in [
        (
            json!({"agent_id":"agent_ffffffffffffffff"}),
            "unknown_agent",
        ),
        (json!({"agent_id":"not-an-id"}), "unknown_agent"),
        (json!({"agent_id":agent,"limit":0}), "invalid_request"),
        (json!({"agent_id":agent,"limit":501}), "invalid_request"),
        (json!({"agent_id":agent,"cursor":"%%"}), "invalid_request"),
        (
            json!({"agent_id":agent,"cursor":"bm90IGEgY3Vyc29y"}),
            "invalid_request",
        ),
        (json!({"agent_id":agent,"extra":true}), "invalid_request"),
    ] {
        assert_eq!(
            code(f.sync(CALLER, SESSIONS, params.clone())),
            expected,
            "{params}"
        );
    }
    assert_eq!(
        sessions(&f, json!({"agent_id":agent,"limit":500}))["sessions"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
}

/// A reference moved in from another machine lists with no runner, no session
/// and `unknown` liveness until this machine's host registers it, which fills
/// all three. A retired agent still lists its rows.
#[tokio::test]
async fn moved_in_reference_lists_unknown_until_registered() {
    let f = Fixture::new("sessions-moved-in", true);
    let agent = f.create("Mover");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    let agent_id = agent.clone();
    store(&f)
        .apply_entry("fixture.moved_in", "{}", "fixture", None, move |tx| {
            // The row a move's activation inserts for an incoming reference.
            tx.execute(
                "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms)
                 VALUES('pi','r1',?1,NULL,NULL,'','move',5)",
                [&agent_id],
            )?;
            Ok(())
        })
        .unwrap();
    let row = sessions(&f, json!({"agent_id":agent}))["sessions"][0].clone();
    assert_eq!(
        row,
        json!({"runner":null,"session":null,"harness":null,"ref_kind":"pi","ref":"r1",
            "project_root":null,"registered_at_ms":5,"ended_at_ms":null,"liveness":"unknown",
            "network":"unknown"})
    );
    let mut params = registration(&agent, "r1", "broca", "s1");
    params["runner"] = json!("broca");
    result(f.register(EXECUTIVE, params).await);
    let row = sessions(&f, json!({"agent_id":agent}))["sessions"][0].clone();
    assert_eq!(row["runner"], "broca");
    assert_eq!(row["session"], "s1");
    assert_eq!(row["registered_at_ms"], NOW);

    f.sync_ok(
        EXECUTIVE,
        "agent.dispose",
        json!({"agent_id":agent,"request_key":"retire-mover"}),
    );
    assert_eq!(
        listed(&f, &agent).len(),
        1,
        "a retired agent lists its rows"
    );
}

/// A stamp that cannot be written is counted without blocking its producer.
#[tokio::test]
async fn a_failed_stamp_is_counted_without_blocking_the_producer() {
    let f = Fixture::new("upkeep-failure", true);
    let agent = f.create("Unlucky");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    result(
        f.register(EXECUTIVE, registration(&agent, "r1", "broca", "s1"))
            .await,
    );
    let held = f.handler.store.lock().unwrap().take();
    let failures = || {
        f.handler
            .session_upkeep
            .stamp_failures
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    f.handler.start_session_upkeep();
    f.handler
        .session_upkeep
        .push(vec![entorhinal_core::GoneSession {
            harness: "broca".into(),
            session_id: "s1".into(),
            runner: None,
            ended_at_ms: NOW,
            registration_revision: entorhinal_core::RegistryStore::session_registration_revision(),
        }]);
    until(&f, false, || failures() == 1).await;
    f.handler.stop_session_upkeep().await;
    *f.handler.store.lock().unwrap() = held;
    assert_eq!(ended_at(&f, &agent, "s1"), Value::Null);
}

/// Retention runs once shortly after the task starts and then hourly. It prunes
/// only expired delegated bindings. Stopping the task waits for its blocking
/// work, so the store can then be closed.
#[tokio::test]
async fn retention_runs_after_startup_then_hourly() {
    let f = Fixture::with_clock("upkeep-retention", true, || LATE);
    let agent = f.create("Retained");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    for (session_ref, session_id) in [
        ("r-old", "s-old"),
        ("r-edge", "s-edge"),
        ("r-open", "s-open"),
    ] {
        let mut params = registration(&agent, session_ref, "broca", session_id);
        params["role"] = json!("delegated");
        result(f.register(EXECUTIVE, params).await);
    }
    let s = store(&f);
    s.end_session(
        "broca",
        "s-old",
        None,
        false,
        LATE - SESSION_RETENTION_MS - 1,
    )
    .unwrap();
    s.end_session("broca", "s-edge", None, false, LATE - SESSION_RETENTION_MS)
        .unwrap();
    let present = |id: &str| listed(&f, &agent).iter().any(|(s, _, _)| s == id);
    let pruned = || {
        f.handler
            .session_upkeep
            .pruned
            .load(std::sync::atomic::Ordering::Relaxed)
    };

    tokio::time::pause();
    f.handler.start_session_upkeep();
    tokio::time::advance(RETENTION_FIRST_DELAY - Duration::from_millis(1)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(present("s-old"), "no pass before the first delay");
    tokio::time::advance(Duration::from_millis(1)).await;
    until(&f, true, || pruned() == 1).await;
    assert!(!present("s-old"));
    assert!(present("s-edge") && present("s-open"));

    s.end_session("broca", "s-open", None, false, 0).unwrap();
    tokio::time::advance(RETENTION_INTERVAL - Duration::from_millis(1)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(present("s-open"), "no second pass before an hour");
    tokio::time::advance(Duration::from_millis(1)).await;
    until(&f, true, || pruned() == 2).await;
    assert!(!present("s-open"));
    assert!(present("s-edge"));

    f.handler.stop_session_upkeep().await;
    assert!(f.handler.session_upkeep_task.lock().unwrap().is_none());
}

/// The end operation is a self-admitted mutation listed with the others, so
/// the central write gate and the flow refusal cover it; the list is a query.
#[test]
fn end_session_is_a_self_admitted_mutation_and_sessions_a_query() {
    assert!(crate::MUTATING_METHODS.contains(&END_SESSION));
    assert!(crate::SELF_ADMITTED_METHODS.contains(&END_SESSION));
    assert!(!crate::MUTATING_METHODS.contains(&SESSIONS));
    assert!(crate::sessions::READ_METHODS.contains(&SESSIONS));
}

/// A runner and session id resolve to their binding for any caller; an
/// unknown pair and a binding registered without a runner answer
/// `not_found` with no detail, as `agent.for_session` does; and a pair that
/// another reference already holds refuses a second registration.
#[tokio::test]
async fn session_for_runner_resolves_runner_rows_for_any_caller() {
    let f = Fixture::new("session-for-runner", true);
    let agent = f.create("Resolved");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    let mut hosted = registration(&agent, "r1", "broca", "s1");
    hosted["runner"] = json!("broca");
    result(f.register(EXECUTIVE, hosted).await);
    f.legacy_session(&agent, "r2", "pi", "s2");
    for principal in [None, Some(Principal::Direct), Some(reserved("thalamus"))] {
        f.bind(CALLER, principal, true);
        assert_eq!(
            result(
                f.served(
                    CALLER,
                    crate::sessions::SESSION_FOR_RUNNER,
                    json!({"runner":"broca","session":"s1"})
                )
                .await
            ),
            json!({"agent_id":agent,"runner":"broca","session":"s1","harness":"broca",
                "ref_kind":"pi","ref":"r1","project_root":"/project","ended_at_ms":null,
                "network":"unknown","network_history":[],
                "incarnation":"0123456789abcdef"})
        );
    }
    let missing = refusal(f.sync(
        CALLER,
        crate::sessions::SESSION_FOR_RUNNER,
        json!({"runner":"broca","session":"nobody"}),
    ));
    let for_session_missing = refusal(f.sync(
        CALLER,
        crate::sessions::FOR_SESSION,
        json!({"harness":"broca","session_id":"nobody"}),
    ));
    assert_eq!(missing, ("not_found".into(), None));
    assert_eq!(missing, for_session_missing);
    for params in [
        json!({"runner":"pi","session":"s2"}),
        json!({"runner":"broca","session":"s2"}),
    ] {
        assert_eq!(
            code(f.sync(CALLER, crate::sessions::SESSION_FOR_RUNNER, params)),
            "not_found"
        );
    }
    for params in [
        json!({"runner":"","session":"s1"}),
        json!({"runner":"broca"}),
        json!({"runner":"broca","session":"s1","harness":"broca"}),
    ] {
        assert_eq!(
            code(f.sync(CALLER, crate::sessions::SESSION_FOR_RUNNER, params.clone())),
            "invalid_request",
            "{params}"
        );
    }

    let mut taken = registration(&agent, "r3", "other", "s1");
    taken["runner"] = json!("broca");
    let (refused, detail) = refusal(f.register(EXECUTIVE, taken).await);
    assert_eq!(refused, "session_bound_elsewhere");
    assert_eq!(
        detail,
        Some(json!({"ref_kind":"pi","ref":"r1","agent_id":agent}))
    );
    assert_eq!(listed(&f, &agent).len(), 2);
}

#[tokio::test]
async fn session_for_harness_resolves_all_rows_for_any_caller() {
    use crate::sessions::{SESSION_FOR_HARNESS, SESSION_FOR_RUNNER};

    let f = Fixture::new("session-for-harness", true);
    let agent = f.create("Harness resolved");
    f.providers(provider(WRITER_MODULE), provider(WRITER_MODULE));
    let mut hosted = registration(&agent, "r1", "pi", "s1");
    hosted["runner"] = json!("broca");
    hosted["network"] = json!("no");
    result(f.register(EXECUTIVE, hosted).await);
    f.legacy_session(&agent, "r2", "opencode", "s2");
    store(&f).end_session("pi", "s1", None, false, NOW).unwrap();
    let calls = f.resolver.calls();
    for principal in [None, Some(Principal::Direct), Some(reserved("thalamus"))] {
        f.bind(CALLER, principal, true);
        let harness = f
            .served(
                CALLER,
                SESSION_FOR_HARNESS,
                json!({"harness":"pi","session":"s1"}),
            )
            .await;
        let runner = f
            .served(
                CALLER,
                SESSION_FOR_RUNNER,
                json!({"runner":"broca","session":"s1"}),
            )
            .await;
        match (&harness, &runner) {
            (HandlerOutcome::Response(a), HandlerOutcome::Response(b)) => assert_eq!(a, b),
            other => panic!("expected byte-identical success replies, got {other:?}"),
        }
        let reply = result(harness);
        assert_eq!(reply["network"], "no");
        assert_eq!(reply["network_history"].as_array().unwrap().len(), 1);
        assert_eq!(reply["ended_at_ms"], NOW);
        assert_eq!(
            result(
                f.served(
                    CALLER,
                    SESSION_FOR_HARNESS,
                    json!({"harness":"opencode","session":"s2"})
                )
                .await
            ),
            json!({"agent_id":agent,"runner":null,"session":"s2","harness":"opencode",
                "ref_kind":"pi","ref":"r2","project_root":"/project","ended_at_ms":null,
                "network":"unknown","network_history":[],"incarnation":"0123456789abcdef"})
        );
    }
    assert_eq!(f.resolver.calls(), calls, "reads resolve no providers");
    assert!(crate::sessions::READ_METHODS.contains(&SESSION_FOR_HARNESS));
    assert!(!crate::MUTATING_METHODS.contains(&SESSION_FOR_HARNESS));
    assert!(!crate::SELF_ADMITTED_METHODS.contains(&SESSION_FOR_HARNESS));
    for params in [
        json!({"harness":"opencode","session":"missing"}),
        json!({"harness":"broca","session":"s1"}),
    ] {
        assert_eq!(
            refusal(f.sync(CALLER, SESSION_FOR_HARNESS, params)),
            ("not_found".into(), None)
        );
    }
    for params in [
        json!({"session":"s1"}),
        json!({"harness":"pi"}),
        json!({"harness":null,"session":"s1"}),
        json!({"harness":"pi","session":7}),
        json!({"harness":"","session":"s1"}),
        json!({"harness":"pi","session":""}),
        json!({"harness":"x".repeat(33),"session":"s1"}),
        json!({"harness":"pi","session":"x".repeat(257)}),
        json!({"harness":"pi","session":"s1","session_id":"s1"}),
        json!({"harness":"pi","session":"s1","runner":"broca"}),
    ] {
        assert_eq!(
            code(f.sync(CALLER, SESSION_FOR_HARNESS, params.clone())),
            "invalid_request",
            "{params}"
        );
    }
}
