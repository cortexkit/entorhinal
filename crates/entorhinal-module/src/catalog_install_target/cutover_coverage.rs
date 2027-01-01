use super::*;
use crate::catalog_install_target::{GENERATION, SET};
use crate::fake_daemon::{DaemonCall, DaemonSnapshot, FakeDaemon, WireDaemon};
use crate::served_vectors::refusal;
use std::time::Duration;

#[path = "consumer_role_recovery.rs"]
mod consumer_role_recovery;

fn add(name: &str, key: &str) -> Value {
    json!({"add":[{"name":name,"version":"1.0.0"}],"request_key":key})
}

fn consumer_snapshot(generation: u64, roles: Vec<Value>) -> DaemonSnapshot {
    DaemonSnapshot::new(
        generation,
        vec![],
        vec![json!({
            "module_id":"basal","state":"running","ready":true,"roles":roles,"control_ops":[],
            "capabilities":{"provides":[catalog_consumer::FLOW],"requires":[]}
        })],
    )
}

#[tokio::test]
async fn catalog_target_missing_consumer_role_refuses_before_route_open() {
    let mut f = Fixture::flow().await;
    let daemon = FakeDaemon::new(consumer_snapshot(1, vec![]));
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-target-missing-role");
    let path = scratch.path().join("subc.json");
    let _wire = WireDaemon::start(daemon.clone(), &path).await;
    let connector =
        crate::log_client::SubcConnector::from_args(["--subc".into(), path.into_os_string()]);
    f.tools.handler.catalog_agent.consumers =
        Arc::new(catalog_consumer::SubcConsumers(Arc::new(connector)));

    let outcome = tokio::time::timeout(
        Duration::from_secs(2),
        f.op(Principal::Direct, SET, add(FLOW_NAME, "missing-role")),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "preparation kept waiting; daemon calls: {:?}",
            daemon.calls()
        )
    });
    let error = refusal(outcome);
    assert_eq!(error["code"], "consumer_unavailable");
    assert_eq!(
        error["detail"],
        json!({"module_id":"basal","reason":"role_not_provided"})
    );
    let calls = daemon.calls();
    assert!(calls.contains(&DaemonCall::CatalogList), "{calls:?}");
    assert!(
        !calls
            .iter()
            .any(|call| matches!(call, DaemonCall::Open { .. })),
        "{calls:?}"
    );
}

#[tokio::test]
async fn catalog_target_refuses_unavailable_consumers_and_invalid_card_facts() {
    let mut f = Fixture::new().await;
    for (available, ready, kind) in [
        (false, true, catalog_consumer::SKILL),
        (true, false, catalog_consumer::SKILL),
        (true, true, catalog_consumer::FLOW),
    ] {
        f.consumers.available.store(available, Ordering::SeqCst);
        f.consumers.ready.store(ready, Ordering::SeqCst);
        *f.consumers.capability.lock().unwrap() = kind.into();
        assert_eq!(
            error_code(
                f.op(Principal::Direct, SET, add(NAME, "consumer-unavailable"))
                    .await
            ),
            "consumer_unavailable"
        );
    }
    *f.consumers.capability.lock().unwrap() = catalog_consumer::SKILL.into();
    f.consumers.has_role.store(false, Ordering::SeqCst);
    let error = refusal(
        f.op(Principal::Direct, SET, add(NAME, "consumer-no-route"))
            .await,
    );
    assert_eq!(error["code"], "consumer_unavailable");
    f.consumers.has_role.store(true, Ordering::SeqCst);

    for (value, code, field) in [
        (
            json!({"ok":true,"card_section":" \t "}),
            "consumer_contract_violation",
            "card_section",
        ),
        (
            json!({"ok":true,"card_section":"Verified package","card_facts":[]}),
            "consumer_contract_violation",
            "card_facts",
        ),
        (
            json!({"ok":true,"card_section":"Verified package","card_facts":{"too_large":"é".repeat(400_000)}}),
            "card_facts_too_large",
            "card_facts",
        ),
    ] {
        *f.consumers.consumer.check_reply.lock().unwrap() = value;
        let error = refusal(
            f.op(Principal::Direct, SET, add(NAME, "consumer-invalid"))
                .await,
        );
        assert_eq!(error["code"], code);
        assert_eq!(error["detail"]["field"], field);
        assert_eq!(error["detail"]["module_id"], crate::WRITER_MODULE);
    }
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":false,"refusals":[{"name":NAME,"reason":"unsupported"}]});
    let error = refusal(
        f.op(Principal::Direct, SET, add(NAME, "consumer-refused"))
            .await,
    );
    assert_eq!(error["code"], "consumer_refused");
    assert_eq!(error["detail"]["module_id"], crate::WRITER_MODULE);
    assert_eq!(error["detail"]["refusals"][0]["name"], NAME);
    f.tools.handler.catalog_agent.capabilities = Arc::new(DaemonCapabilities::default());
    let error = refusal(
        f.op(Principal::Direct, SET, add(NAME, "consumer-missing-caps"))
            .await,
    );
    assert_eq!(error["code"], "no_matching_version");
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
}

#[tokio::test]
async fn catalog_proposal_checks_pick_bounds_and_refuses_unapproved_or_unsupported_choices() {
    let f = Fixture::flow().await;
    let check = card_picks_case("check_answer_with_picks")["reply"].clone();
    let mut cases: Vec<Value> = [
        "card_picks_too_many_sections",
        "card_picks_too_many_options",
    ]
    .iter()
    .map(|case| card_picks_case(case)["reply"].clone())
    .collect();
    for field in ["label", "reads"] {
        let mut reply = check.clone();
        reply["card_picks"]["sections"][0][field] = json!("é".repeat(101));
        cases.push(reply);
    }
    let mut reply = check.clone();
    reply["card_picks"]["sections"][0]["options"][0]["label"] = json!("é".repeat(101));
    cases.push(reply);
    let mut reply = check.clone();
    reply["card_picks"]["sections"][0]["options"][0]["id"] = json!("x".repeat(262_144));
    cases.push(reply);
    for reply in cases {
        *f.consumers.consumer.check_reply.lock().unwrap() = reply;
        let error = refusal(f.install_package(FLOW_NAME).await);
        assert_eq!(error["code"], "card_picks_too_large", "{error}");
        assert_eq!(error["detail"]["field"], "card_picks");
    }
    *f.consumers.consumer.check_reply.lock().unwrap() = check;
    assert_eq!(
        error_code(f.install_package(FLOW_NAME).await),
        "consent_picks_unsupported"
    );
    assert_eq!(f.cingulate.card_count(), 0);
    f.consumers.cingulate_picks.store(true, Ordering::SeqCst);
    f.cingulate.script("consent.await", Effect::Answer("deny"));
    assert_eq!(
        tool_result(f.install_package(FLOW_NAME).await)["state"],
        "declined"
    );
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
}

#[tokio::test]
async fn catalog_proposal_refuses_a_pick_note_for_the_consent_card() {
    // Only install review v2 shows a section note; Cingulate's card decoder
    // would refuse the unknown member, so the consent-card check refuses it.
    let f = Fixture::flow().await;
    let mut reply = card_picks_case("check_answer_with_picks")["reply"].clone();
    reply["card_picks"]["sections"][0]["note"] =
        json!("Fonsos that already use it keep their access.");
    *f.consumers.consumer.check_reply.lock().unwrap() = reply;
    let error = refusal(f.install_package(FLOW_NAME).await);
    assert_eq!(error["code"], "consumer_contract_violation", "{error}");
    assert_eq!(error["detail"]["field"], "note", "{error}");
    assert_eq!(f.cingulate.card_count(), 0);
}

#[tokio::test]
async fn catalog_target_prefetch_retries_refusals_and_requires_each_ack_without_network() {
    let f = Fixture::new().await;
    let consumer = fixture_consumers(&f.store()).consumer.clone();
    *f.consumers.extra.lock().unwrap() = Some(consumer.clone());
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(
        tool_result(f.install_package(NAME).await)["state"],
        "installed"
    );
    let work = f.tools.handler.install_work();
    assert!(f.store().catalog_install_generations().unwrap().is_empty());
    *consumer.prefetch_refusals.lock().unwrap() =
        Some(json!([{"name":NAME,"reason":"cannot prefetch"}]));
    let error = work
        .reconcile(|| Ok("not-ready".into()), clock())
        .await
        .unwrap_err();
    assert_eq!(error.code, "consumer_refused");
    assert!(
        work.record_build_failure(Some(error.code.clone()), Some(&error))
            .await
    );
    let expected =
        json!({"code":"consumer_refused","module_id":"zeta","package":format!("{NAME}@1.0.0")});
    for method in [
        crate::catalog_install_target::INSTALL_STATUS,
        crate::catalog_installed::METHOD,
    ] {
        let reply = result(f.op(Principal::Direct, method, json!({})).await);
        assert_eq!(reply["pending_error"], expected);
    }
    assert!(f.store().catalog_install_generations().unwrap().is_empty());
    *consumer.prefetch_refusals.lock().unwrap() = None;
    assert!(work
        .reconcile(|| Ok("ready-target".into()), clock())
        .await
        .unwrap());
    work.record_build_failure(None, None).await;
    let prefetches = consumer
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.prefetch")
        .count();
    assert_eq!(prefetches, 2);
    let reads = f.registry.calls.lock().unwrap().len();
    let req = json!({"target":"install","generation":"ready-target"});
    assert_eq!(
        result(
            f.op(
                crate::tests::reserved(crate::WRITER_MODULE),
                ACK_ACTIVATION,
                req.clone()
            )
            .await
        )["generation"]["state"],
        "ready"
    );
    assert_eq!(
        result(
            f.op(crate::tests::reserved("zeta"), ACK_ACTIVATION, req)
                .await
        )["generation"]["state"],
        "active"
    );
    let view = result(
        f.op(crate::tests::reserved("zeta"), GENERATION, json!({}))
            .await,
    );
    assert!(view["ready"].as_array().unwrap().is_empty());
    assert_eq!(view["active"]["generation_id"], "ready-target");
    assert_eq!(f.registry.calls.lock().unwrap().len(), reads);
}

#[tokio::test(start_paused = true)]
async fn catalog_target_prefetch_and_ack_sql_are_off_runtime_and_bounded() {
    use crate::catalog_sql::tests::{finish, poll, responsive, started, tracked, HeldSql};
    use std::{sync::mpsc, time::Duration};
    let f = finish(Fixture::new()).await;
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(
        tool_result(finish(f.install_package(NAME)).await)["state"],
        "installed"
    );
    let work = f.tools.handler.install_work();
    let generation = "bounded-target-generation";
    // Park the selection read itself: holding the writer cannot stop a WAL read.
    let store = f.store();
    let entered = Arc::new(tokio::sync::Notify::new());
    let (release, wait) = mpsc::channel::<()>();
    store.set_read_hook(Some(Arc::new({
        let entered = entered.clone();
        let wait = Mutex::new(wait);
        move || {
            entered.notify_one();
            let _ = wait.lock().unwrap().recv_timeout(Duration::from_secs(30));
        }
    })));
    let mut prefetch = Box::pin(work.reconcile(|| Ok(generation.into()), clock()));
    finish(async {
        tokio::select! {
            _ = entered.notified() => {},
            answer = &mut prefetch => panic!("prefetch returned before the selection read parked: {answer:?}"),
        }
    })
    .await;
    store.set_read_hook(None);
    responsive(&f.tools.handler).await;
    tokio::time::advance(Duration::from_millis(60_001)).await;
    let error = prefetch.await.expect_err("prefetch SQL should time out");
    assert_eq!(error.code, "catalog_timeout", "{error:?}");
    release.send(()).unwrap();
    f.tools.handler.catalog_sql.wait().await;
    finish(work.reconcile(|| Ok(generation.into()), clock()))
        .await
        .unwrap();

    let held = HeldSql::new(f.store()).await;
    let req = json!({"target":"install","generation":generation});
    let (ack, entered) = tracked(f.op(
        crate::tests::reserved(crate::WRITER_MODULE),
        ACK_ACTIVATION,
        req.clone(),
    ));
    let mut ack = Box::pin(ack);
    started(ack.as_mut(), &entered).await;
    assert!(poll(ack.as_mut()).is_pending());
    responsive(&f.tools.handler).await;
    tokio::time::advance(Duration::from_millis(25_001)).await;
    assert_eq!(error_code(ack.await), "catalog_timeout", "ack SQL timeout");
    held.finish().await;
    f.tools.handler.catalog_sql.wait().await;
    let active = result(
        finish(f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            ACK_ACTIVATION,
            req,
        ))
        .await,
    );
    assert_eq!(active["generation"]["state"], "active");
    assert_eq!(f.store().catalog_install_generations().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_target_blob_reads_refuse_only_tombstoned_bindings() {
    use crate::fake_daemon::{DaemonSnapshot, FakeDaemon};
    let mut f = Fixture::new().await;
    f.tools.handler.participant_discovery = Arc::new(FakeDaemon::new(DaemonSnapshot::new(
        1,
        vec![],
        vec![
            json!({"module_id":crate::WRITER_MODULE,"ready":true,"roles":[],"control_ops":[],
            "capabilities":{"provides":[catalog_consumer::SKILL],"requires":[]}}),
        ],
    )));
    f.cingulate
        .script("consent.await", Effect::AnswerWithPresence);
    assert_eq!(
        tool_result(f.install_package(NAME).await)["state"],
        "installed"
    );
    let store = f.store();
    let mut pin = store.catalog_install_selection().unwrap().closure.remove(0);
    let digests = [
        pin.source.catalog().unwrap().archive_sha256.clone(),
        pin.source.catalog().unwrap().manifest_sha256.clone(),
    ];
    let mut trust = (f.tools.handler.catalog_agent.sources)(store.clone(), "@example").unwrap();
    let read = |digest: String| {
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            crate::catalog_ops::READ_BLOB,
            json!({"sha256":digest,"offset":0,"length":1}),
        )
    };
    let mut status: Value =
        serde_json::from_str(&store.catalog_statuses(URL).unwrap()[0].canonical).unwrap();
    for (state, seq) in [("withdrawn", 2), ("tombstoned", 3)] {
        status["state"] = json!(state);
        status["sequence"] = json!(seq);
        status["reason"] = json!("registry security notice");
        if state == "tombstoned" {
            status["registry_key_id"] = json!("root-1");
        }
        let keys = vectors("status");
        let signer = status["registry_key_id"].as_str().unwrap();
        let signature = signed(status.clone(), &keys["registry_keys"][signer]);
        let next = store.catalog_feed_seq("@example").unwrap().unwrap();
        f.registry.serve(&format!("/v1/scopes/example/status?after={next}"), Reply::bytes(json!({
            "schema":"ck-status-feed/v1","scope":"example","feed_seq":seq,"records":[{
                "feed_seq":seq,"record":signature["record"],"signature":signature["signature"],
            }],
        }).to_string()));
        refresh(&mut trust).await.unwrap();
        for digest in &digests {
            let reply = read(digest.clone()).await;
            if state == "withdrawn" {
                assert!(result(reply)["total"].as_u64().unwrap() > 0);
            } else {
                let error = refusal(reply);
                assert_eq!(error["code"], "version_tombstoned");
                assert_eq!(error["detail"]["name"], NAME);
            }
        }
    }
    pin.name = "@example/healthy-shared".into();
    install_target::replace_pins(&store, vec![pin], "healthy-binding");
    for digest in &digests {
        assert!(
            result(read(digest.clone()).await)["total"]
                .as_u64()
                .unwrap()
                > 0
        );
    }
}
