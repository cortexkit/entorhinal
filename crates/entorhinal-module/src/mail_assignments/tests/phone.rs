use super::*;
use crate::{tests::device_stamp, ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::scope::{FederatedPeerClass, RemoteClaim};

const FIRST: &str = "11111111111111111111111111111111";
const SECOND: &str = "22222222222222222222222222222222";
const OTHER_PHONE: RouteKey = (30, 1);

pub(super) fn paired_phone(fingerprint: &str) -> ScopeStamp {
    let mut stamp = phone_stamp(None);
    let peer = stamp.attributes.federated.as_mut().unwrap();
    peer.peer_name = "Asking phone".into();
    peer.peer_fingerprint = fingerprint.into();
    stamp
}

pub(super) async fn bind(f: &Fixture, route: RouteKey, stamp: Option<ScopeStamp>, harness: &str) {
    let mut request = RouteBindRequest::new(
        RouteHandle::detached(route.0, route.1),
        subc_protocol::RouteTarget::ToolProvider {
            module_id: crate::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new("phone-fixture", harness),
    )
    .with_principal(reserved("callosum"));
    if let Some(stamp) = stamp {
        request = request.with_scope(stamp);
    }
    f.handler.on_bind(&request).await;
    assert!(f.handler.route_admissions().contains_key(&route));
}

async fn watch(f: &Fixture) -> Value {
    let params = json!({"agent_id":AGENT});
    let request = json!({"method":WATCH,"params":params});
    let body = serde_json::to_vec(&request).unwrap();
    let (notices, mut incoming) = tokio::sync::mpsc::unbounded_channel();
    let sink = MailWatchSink {
        notices,
        closed: Notify::new(),
    };
    let drive = async {
        let initial: Value = serde_json::from_slice(&incoming.recv().await.unwrap()).unwrap();
        assert_eq!(initial["kind"], "resync");
        assert_eq!(initial["agent_id"], AGENT);
        sink.closed.notify_one();
        initial
    };
    let (outcome, initial) = timeout(Duration::from_secs(3), async {
        tokio::join!(f.handler.serve_watch(&sink, &body, PHONE), drive)
    })
    .await
    .unwrap();
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    json!({"caller":"reserved:callosum","device":FIRST,"request":request,"frames":[initial]})
}

#[tokio::test]
async fn phone_can_reduce_mail_access_without_the_source_but_still_needs_the_hub() {
    let f = Fixture::new("phone-narrow-mail");
    bind(&f, PHONE, Some(paired_phone(FIRST)), "paired").await;
    let id = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    f.store()
        .with_principal("entorhinal")
        .apply_mail_mutation(
            MailMutation::Assign(AssignmentInput {
                assignment_id: id.into(),
                agent_id: AGENT.into(),
                source: MailSource::Gmail,
                module_id: "plexus".into(),
                computer_id: REMOTE_BOX.into(),
                address_id: "adr-1".into(),
                address: "billing@example.com".into(),
                rule_json: json!({"all_new":true}).to_string(),
                state: AssignmentState::Pending,
                effective_ms: None,
                updated_at_ms: 10,
            }),
            "test",
        )
        .unwrap();
    *f.source.discovery.lock().unwrap() = Ok(BTreeMap::new());
    let review = f.prepare(PHONE, AGENT, json!({"kind":"edit", "assignment_id":id,"expected_revision":"1","rule":{"subject_contains":"news"}})).await;
    assert_eq!(review["rule_change"], "narrower");
    assert_eq!(review["needs_presence"], false);
    let changed = f.ok(PHONE, COMMIT, commit(&review, "narrow")).await;
    assert_eq!(changed["revision"], "2");
    let review = f
        .prepare(
            PHONE,
            AGENT,
            json!({"kind":"unassign","assignment_id":id,"expected_revision":"2"}),
        )
        .await;
    super::offline::shared(&f, false);
    let refused = f.request(PHONE, COMMIT, commit(&review, "remove")).await;
    assert_eq!(refused["error"]["code"], "hub_not_ready");
    assert_eq!(
        f.store()
            .mail_assignments_for_agent(AGENT)
            .unwrap()
            .assignments
            .len(),
        1
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn phone_served_vectors() {
    let f = Fixture::new("paired-mail");
    bind(&f, PHONE, Some(paired_phone(FIRST)), "paired").await;
    bind(&f, OTHER_PHONE, Some(paired_phone(SECOND)), "paired").await;
    let mut records = BTreeMap::new();
    let review = sample(
        &f,
        &mut records,
        "prepare.json",
        PHONE,
        PREPARE,
        json!({"agent_id":AGENT,"change":assign()}),
    )
    .await;
    assert_eq!(review["needs_presence"], true);
    let request = commit(&review, "assign");
    for (route, name) in [
        (OPERATOR_APP, "commit-refused-desktop.json"),
        (OTHER_PHONE, "commit-refused-other-phone.json"),
    ] {
        let reply = sample(&f, &mut records, name, route, COMMIT, request.clone()).await;
        assert_eq!(reply["error"]["code"], "review_ended");
    }
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    for (flag, name, cause) in [
        (
            &f.prompt.decline,
            "commit-declined.json",
            "operator_declined",
        ),
        (
            &f.prompt.unavailable,
            "commit-impossible.json",
            "operator_presence_unavailable",
        ),
    ] {
        flag.store(true, Ordering::Release);
        let reply = sample(&f, &mut records, name, PHONE, COMMIT, request.clone()).await;
        flag.store(false, Ordering::Release);
        assert_eq!(reply["error"]["code"], "not_verified");
        assert_eq!(reply["error"]["detail"]["cause"], cause);
        assert!(f
            .store()
            .mail_assignments_for_agent(AGENT)
            .unwrap()
            .assignments
            .is_empty());
    }
    let applied = sample(
        &f,
        &mut records,
        "commit.json",
        PHONE,
        COMMIT,
        request.clone(),
    )
    .await;
    assert_eq!(applied["status"], "done");
    assert_eq!(f.ok(PHONE, COMMIT, request).await, applied);
    let text = "Let \"Mail owner\" read the mail of \"billing@example.com\" on \"computer 01010101\", and no other mail on any computer?";
    assert_eq!(
        f.prompt.words.lock().unwrap().as_ref().unwrap(),
        &json!({"module":"entorhinal","code":"ask_mail_assign_and_limit",
            "values":{"fonso":"Mail owner","address":"billing@example.com","computer":"computer 01010101"}})
    );
    assert_eq!(
        &*f.prompt.calls.lock().unwrap(),
        &[
            (PHONE, text.into()),
            (PHONE, text.into()),
            (PHONE, text.into())
        ]
    );

    for (route, name, status) in [
        (PHONE, "result.json", "done"),
        (OPERATOR_APP, "result-unknown-desktop.json", "unknown"),
        (OTHER_PHONE, "result-unknown-other-phone.json", "unknown"),
    ] {
        let result = sample(
            &f,
            &mut records,
            name,
            route,
            RESULT,
            json!({"request_id":"assign"}),
        )
        .await;
        assert_eq!(result["status"], status);
    }
    let rows = sample(
        &f,
        &mut records,
        "assignments-read.json",
        PHONE,
        READ,
        json!({"agent_id":AGENT}),
    )
    .await;
    assert_eq!(
        rows["assignments"][0]["assignment_id"],
        applied["assignment_id"]
    );
    records.insert("assignments-watch.json", watch(&f).await);

    let mut remote = assign();
    remote["computer_id"] = json!(REMOTE_BOX);
    let refusal = sample(
        &f,
        &mut records,
        "prepare-other-computer.json",
        PHONE,
        PREPARE,
        json!({"agent_id":OTHER,"change":remote}),
    )
    .await;
    assert_eq!(refusal["error"]["code"], "computer_unreachable");

    let mut takeover = assign();
    takeover["kind"] = json!("move");
    takeover["assignment_id"] = applied["assignment_id"].clone();
    takeover["expected_owner"] = json!(AGENT);
    takeover["expected_revision"] = json!("1");
    let takeover = f.prepare(PHONE, OTHER, takeover).await;
    let disconnected = f.handler.admission_for(PHONE).disconnected;
    *f.prompt.on_confirm.lock().unwrap() = Some(Box::new(move || disconnected.cancel()));
    let refused = sample(
        &f,
        &mut records,
        "commit-route-closed.json",
        PHONE,
        COMMIT,
        commit(&takeover, "takeover"),
    )
    .await;
    assert_eq!(refused["error"]["code"], "not_verified");
    assert_eq!(refused["error"]["detail"]["cause"], "route_closed");
    assert_eq!(
        f.store()
            .mail_assignments_for_agent(AGENT)
            .unwrap()
            .assignments
            .len(),
        1
    );

    for (i, stamp, harness, name) in [
        (
            40,
            Some(device_stamp(FederatedPeerClass::Unknown)),
            "pairing-pending",
            "unproven",
        ),
        (
            41,
            Some(device_stamp(FederatedPeerClass::Sim)),
            "sim",
            "simulator",
        ),
        (
            42,
            Some(app_stamp()),
            "paired-desktop",
            "paired-computer-app",
        ),
        (
            43,
            None,
            "fed-phone:11111111111111111111111111111111",
            "unstamped",
        ),
        (
            44,
            Some(phone_stamp(Some(RemoteClaim::agent(AGENT)))),
            "paired",
            "claimed",
        ),
    ] {
        let route = (i, 1);
        let scope = json!(stamp);
        bind(&f, route, stamp, harness).await;
        for method in [PREPARE, COMMIT, RESULT, READ] {
            let reply = f.request(route, method, json!({})).await;
            assert_eq!(
                reply["error"]["code"], "caller_forbidden",
                "{method} {name}"
            );
        }
        let reply = f.watch_request(route, json!({"agent_id":AGENT})).await;
        assert_eq!(reply["error"]["code"], "caller_forbidden", "{name}");
        let file = match name {
            "unproven" => "watch-refused-unproven.json",
            "simulator" => "watch-refused-simulator.json",
            "paired-computer-app" => "watch-refused-paired-computer-app.json",
            "unstamped" => "watch-refused-unstamped.json",
            _ => "watch-refused-claimed.json",
        };
        records.insert(
            file,
            json!({"caller":"reserved:callosum","harness":harness,"scope":scope,
            "request":{"method":WATCH,"params":{"agent_id":AGENT}},"reply":reply}),
        );
    }
    publish_vectors("mail-assignments-phone-v1", records);
}

async fn sample(
    f: &Fixture,
    records: &mut BTreeMap<&'static str, Value>,
    name: &'static str,
    route: RouteKey,
    method: &str,
    params: Value,
) -> Value {
    let reply = f.request(route, method, params.clone()).await;
    let request = json!({"method":method,"params":params});
    records.insert(name, match route {
        OPERATOR_APP => json!({"caller":"direct","operator_app":super::super::OPERATOR_APP_ID,"request":request,"reply":reply}),
        _ => json!({"caller":"reserved:callosum","device":if route == PHONE { FIRST } else { SECOND },"request":request,"reply":reply}),
    });
    reply.get("result").cloned().unwrap_or(reply)
}
