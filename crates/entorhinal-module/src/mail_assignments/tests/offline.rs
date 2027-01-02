use super::*;

const FLEET: &str = "0123456789abcdef0123456789abcdef";

/// Sharing is on, this computer holds the Fonso, and `linked` says whether the
/// log's subscription is up.
pub(super) fn shared(f: &Fixture, linked: bool) -> Arc<Head> {
    let head = shared_log(f, linked);
    crate::hub_residence::install_observed_claim(&f.handler, AGENT, BOX);
    head
}

/// As `shared`, before the locations have been read.
fn shared_log(f: &Fixture, linked: bool) -> Arc<Head> {
    f.store()
        .apply_entry("fixture", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=7,last_seen_head=7",
                [],
            )?;
            tx.execute(
                "INSERT INTO registry_journal(op,payload_json,actor,created_at,origin,log_position,entry_id) VALUES('fixture','{}','fixture',700,'log',1,?1)",
                [FLEET],
            )?;
            Ok(())
        })
        .unwrap();
    let head = Arc::new(Head {
        checks: AtomicUsize::new(0),
        unreachable: AtomicBool::new(!linked),
        linked: AtomicBool::new(linked),
        started: Notify::new(),
        release: Semaphore::new(8),
    });
    *f.handler.hub_shared_log.lock().unwrap() = Some(head.clone());
    head
}

#[tokio::test]
async fn cached_mail_reads_are_offline_from_hub_loss_until_the_log_caught_up_again() {
    let f = Fixture::new("mail-offline");
    let head = shared(&f, true);
    let reads = [
        (PLEXUS, RESTRICTIONS, json!({})),
        (PREFRONTAL, ACTIVE, json!({})),
        (OPERATOR_APP, READ, json!({"agent_id":AGENT})),
        (CEREB, ACCESS, json!({"agent_id":AGENT})),
    ];
    for (linked, state) in [(true, "current"), (false, "offline"), (true, "current")] {
        head.linked.store(linked, Ordering::Release);
        for (route, method, params) in &reads {
            let reply = f.ok(*route, method, params.clone()).await;
            assert_eq!(reply["sync_state"], state, "{method} linked={linked}");
        }
    }
    let rows = f.ok(CEREB, RESTRICTIONS, json!({})).await;
    assert_eq!(rows["fleet_id"], FLEET);
}

#[tokio::test]
async fn a_start_without_the_known_hub_is_offline_and_fresh_access_is_refused() {
    let f = Fixture::new("mail-offline-start");
    shared(&f, false);
    let rows = f.ok(CEREB, RESTRICTIONS, json!({})).await;
    assert_eq!(rows["sync_state"], "offline");
    let fresh = f
        .request(CEREB, ACCESS, json!({"agent_id":AGENT,"fresh":true}))
        .await;
    assert_eq!(fresh["error"]["code"], "hub_not_ready");
}

#[tokio::test]
async fn a_live_head_check_answers_current_while_the_subscription_reconnects() {
    let f = Fixture::new("mail-offline-checked");
    let head = shared(&f, true);
    head.linked.store(false, Ordering::Release);
    let request = json!({"agent_id":AGENT,"fresh":true});
    assert_eq!(
        f.ok(CEREB, ACCESS, request.clone()).await["sync_state"],
        "current"
    );
    // A tail that stopped for good must not be excused by the live check.
    f.handler.health.log_state.store(6, Ordering::Release);
    assert_eq!(
        f.request(CEREB, ACCESS, request).await["error"]["code"],
        "hub_not_ready"
    );
}

#[tokio::test]
async fn a_list_agrees_with_the_last_live_check_while_the_connection_comes_and_goes() {
    let f = Fixture::new("mail-offline-flicker");
    let head = shared(&f, true);
    let fresh = json!({"agent_id":AGENT,"fresh":true});
    let list = || async { f.ok(CEREB, RESTRICTIONS, json!({})).await["sync_state"].clone() };
    assert_eq!(list().await, "current");

    // The subscription still counts as connected, but the live check fails.
    head.unreachable.store(true, Ordering::Release);
    assert_eq!(
        f.request(CEREB, ACCESS, fresh.clone()).await["error"]["code"],
        "hub_not_ready"
    );
    assert_eq!(list().await, "offline");

    // The check succeeds while the subscription is still reconnecting.
    head.unreachable.store(false, Ordering::Release);
    head.linked.store(false, Ordering::Release);
    assert_eq!(
        f.ok(CEREB, ACCESS, fresh.clone()).await["sync_state"],
        "current"
    );
    assert_eq!(list().await, "current");

    // A check of one connection says nothing about the next one.
    shared_log(&f, false);
    assert_eq!(list().await, "offline");
}

#[tokio::test(start_paused = true)]
async fn a_live_check_counts_only_for_a_moment_and_then_wakes_the_page() {
    let f = Fixture::new("mail-offline-check-ends");
    let head = shared(&f, true);
    head.unreachable.store(true, Ordering::Release);
    f.request(CEREB, ACCESS, json!({"agent_id":AGENT,"fresh":true}))
        .await;
    let list = || async { f.ok(CEREB, RESTRICTIONS, json!({})).await["sync_state"].clone() };
    assert_eq!(list().await, "offline");
    f.handler.commits.notified().await;
    assert_eq!(list().await, "current");
}

#[tokio::test]
async fn a_fresh_answer_refuses_while_the_location_has_not_caught_up() {
    let f = Fixture::new("mail-offline-location");
    shared_log(&f, true);
    let request = |fresh| json!({"agent_id":AGENT,"fresh":fresh});
    assert_eq!(
        f.ok(CEREB, ACCESS, request(false)).await["residence"],
        "unknown"
    );
    assert_eq!(
        f.request(CEREB, ACCESS, request(true)).await["error"]["code"],
        "hub_not_ready"
    );
}

#[tokio::test]
async fn the_page_is_current_while_the_last_entries_are_still_being_applied() {
    let f = Fixture::new("mail-offline-behind");
    shared(&f, true);
    f.store()
        .apply_entry("behind", "{}", "fixture", None, |tx| {
            tx.execute("UPDATE identity_log_state SET last_seen_head=9", [])?;
            Ok(())
        })
        .unwrap();
    let page = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(page["sync_state"], "current");
    let rows = f.ok(CEREB, RESTRICTIONS, json!({})).await;
    assert_eq!(rows["sync_state"], "stale");
}

#[tokio::test(start_paused = true)]
async fn a_refused_page_read_wakes_its_watch_again() {
    let f = Fixture::new("mail-refused-read");
    let (notices, mut incoming) = tokio::sync::mpsc::unbounded_channel();
    let sink = MailWatchSink {
        notices,
        closed: Notify::new(),
    };
    let params = json!({"agent_id":AGENT});
    let request = serde_json::to_vec(&json!({"method":WATCH,"params":params})).unwrap();
    let watch = f.handler.serve_watch(&sink, &request, OPERATOR_APP);
    let drive = async {
        incoming.recv().await.unwrap();
        // As in the first moments after a start, before the store is open.
        let store = f.handler.store.lock().unwrap().take();
        let refused = f.request(OPERATOR_APP, READ, params.clone()).await;
        assert!(refused["error"]["code"].is_string(), "{refused}");
        *f.handler.store.lock().unwrap() = store;
        let notice: Value = serde_json::from_slice(&incoming.recv().await.unwrap()).unwrap();
        assert_eq!(notice["kind"], "resync");
        f.ok(OPERATOR_APP, READ, params.clone()).await;
        sink.closed.notify_one();
    };
    let (outcome, ()) = timeout(Duration::from_secs(30), async {
        tokio::join!(watch, drive)
    })
    .await
    .unwrap();
    assert!(matches!(outcome, HandlerOutcome::Streamed));
}

/// Opens one watch of the page and returns the notices up to the one after a change.
async fn page_watch(f: &Fixture, params: Value, change: impl FnOnce()) -> Vec<Value> {
    let (notices, mut incoming) = tokio::sync::mpsc::unbounded_channel();
    let sink = MailWatchSink {
        notices,
        closed: Notify::new(),
    };
    let request = serde_json::to_vec(&json!({"method":WATCH,"params":params})).unwrap();
    let watch = f.handler.serve_watch(&sink, &request, OPERATOR_APP);
    let drive = async {
        let first = incoming.recv().await.unwrap();
        change();
        let second = incoming.recv().await.unwrap();
        sink.closed.notify_one();
        [first, second]
            .iter()
            .map(|notice| serde_json::from_slice(notice).unwrap())
            .collect()
    };
    let (outcome, notices) = timeout(Duration::from_secs(30), async {
        tokio::join!(watch, drive)
    })
    .await
    .unwrap();
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    notices
}

#[tokio::test(start_paused = true)]
async fn one_watch_without_a_fonso_hears_of_every_change() {
    let f = Fixture::new("mail-watch-all");
    let notices = page_watch(&f, json!({}), || f.handler.commits.notify_waiters()).await;
    for notice in &notices {
        assert_eq!(notice.as_object().unwrap().len(), 1, "{notice}");
        assert_eq!(notice["result"]["kind"], "resync");
        assert!(notice["result"].get("agent_id").is_none(), "{notice}");
    }
    assert_eq!(notices[1]["result"]["cursor"]["seq"], 1);
}

#[tokio::test]
async fn the_page_reads_every_fonsos_assignments_at_once() {
    let f = Fixture::new("mail-read-all");
    let empty = f.ok(OPERATOR_APP, READ, json!({})).await;
    assert_eq!(empty["assignments"], json!([]));
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "one")).await;
    let mut all = f.ok(OPERATOR_APP, READ, json!({})).await;
    let normalized = all["assignments"][0]
        .as_object_mut()
        .unwrap()
        .remove("normalized_address");
    assert_eq!(normalized, Some(json!("billing@example.com")));
    let one = f.ok(OPERATOR_APP, READ, json!({"agent_id":AGENT})).await;
    assert_eq!(all["assignments"], one["assignments"]);
    assert_eq!(all["assignments"][0]["state"], "pending");
    assert!(!all["assignments"][0]["waiting"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(all["sync_state"], one["sync_state"]);
}

#[tokio::test(start_paused = true)]
async fn a_malformed_page_read_wakes_no_watch() {
    let f = Fixture::new("mail-malformed-read");
    let reread = f.handler.mail.reread.notified();
    tokio::pin!(reread);
    reread.as_mut().enable();
    let refused = f
        .request(OPERATOR_APP, READ, json!({"agent_id":AGENT,"extra":1}))
        .await;
    assert_eq!(refused["error"]["code"], "invalid_params");
    // Paused time jumps over the delay after which another refusal would wake.
    assert!(timeout(Duration::from_secs(60), reread).await.is_err());
}

pub(super) async fn record_offline_and_unverified(records: &mut BTreeMap<&'static str, Value>) {
    let f = Fixture::new("mail-offline-vectors");
    let review = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    for (name, flag, cause) in [
        (
            "commit-not-verified-declined.json",
            &f.prompt.decline,
            "operator_declined",
        ),
        (
            "commit-not-verified-just-cancelled.json",
            &f.prompt.declined_recently,
            "operator_declined",
        ),
        (
            "commit-not-verified-not-shown.json",
            &f.prompt.unavailable,
            "operator_presence_unavailable",
        ),
    ] {
        flag.store(true, Ordering::Release);
        let reply = record(
            &f,
            records,
            name,
            OPERATOR_APP,
            COMMIT,
            commit(&review, "unverified"),
        )
        .await;
        flag.store(false, Ordering::Release);
        assert_eq!(reply["error"]["code"], "not_verified");
        assert_eq!(reply["error"]["detail"]["cause"], cause);
    }
    f.ok(OPERATOR_APP, COMMIT, commit(&review, "assign")).await;
    for (name, params) in [
        ("assignments-watch.json", json!({"agent_id":AGENT})),
        ("assignments-watch-all.json", json!({})),
    ] {
        let notices = page_watch(&f, params.clone(), || f.handler.commits.notify_waiters()).await;
        records.insert(
            name,
            json!({
                "caller":"direct","operator_app":crate::mail_assignments::OPERATOR_APP_ID,
                "request":{"method":WATCH,"params":params},"notices":notices,
            }),
        );
    }
    let head = shared(&f, true);
    record(
        &f,
        records,
        "restrictions-shared.json",
        CEREB,
        RESTRICTIONS,
        json!({}),
    )
    .await;
    head.linked.store(false, Ordering::Release);
    record(
        &f,
        records,
        "restrictions-offline.json",
        CEREB,
        RESTRICTIONS,
        json!({}),
    )
    .await;
}

/// Every change of an assignment as it finishes. Apps read these replies
/// strictly, and `mail.result` repeats them after a lost answer.
pub(super) async fn record_finished_changes(records: &mut BTreeMap<&'static str, Value>) {
    let f = Fixture::new("mail-finished-vectors");
    let first = f.prepare(OPERATOR_APP, AGENT, assign()).await;
    let first = f.ok(OPERATOR_APP, COMMIT, commit(&first, "assign")).await;

    let mut take = assign();
    take["kind"] = json!("move");
    take["assignment_id"] = first["assignment_id"].clone();
    take["expected_revision"] = json!("1");
    take["expected_owner"] = json!(AGENT);
    let review = f.prepare(OPERATOR_APP, OTHER, take).await;
    let moved = record(
        &f,
        records,
        "commit-move.json",
        OPERATOR_APP,
        COMMIT,
        commit(&review, "move"),
    )
    .await;
    let id = moved["assignment_id"].clone();

    let narrow = json!({"kind":"edit","assignment_id":id,"expected_revision":"1","rule":{"from":["partner@example.org"]}});
    let review = f.prepare(OPERATOR_APP, OTHER, narrow).await;
    let edited = record(
        &f,
        records,
        "commit-edit.json",
        OPERATOR_APP,
        COMMIT,
        commit(&review, "edit"),
    )
    .await;
    assert_eq!(edited["revision"], "2");

    let removal = json!({"kind":"unassign","assignment_id":id,"expected_revision":"2"});
    let review = f.prepare(OPERATOR_APP, OTHER, removal).await;
    let removed = record(
        &f,
        records,
        "commit-unassign.json",
        OPERATOR_APP,
        COMMIT,
        commit(&review, "unassign"),
    )
    .await;
    assert_eq!(
        removed,
        json!({"status":"done","change_kind":"unassign","assignment_id":id,"revision":"2",
            "state":"removed","removed":true,"restriction_revision":edited["restriction_revision"]})
    );
    assert_eq!(
        record(
            &f,
            records,
            "result-unassign-done.json",
            OPERATOR_APP,
            RESULT,
            json!({"request_id":"unassign"}),
        )
        .await,
        removed
    );
}
