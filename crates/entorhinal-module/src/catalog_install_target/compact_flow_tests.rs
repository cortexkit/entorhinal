use super::*;

const SECTION: &str = "Verified flow section. Read the selected boards and send a summary.";

fn flow() -> Value {
    json!({
        "title":"Board summary",
        "purpose":"Keep up with project boards.",
        "explanation":"Summarizes recent board activity in a message.",
        "runs":"Every weekday at 9 a.m.",
        "can_read":["Selected project boards"],
        "can_change":[],
        "extra":[],
        "warnings":[],
        "source":{"language":"javascript","text":"export default async function run() {}\n"},
    })
}

fn entry(name: &str, flow: Value) -> Value {
    json!({"name":name,"version":"1.0.0","flow":flow})
}

fn check_reply() -> Value {
    json!({"ok":true,"card_section":SECTION,"card_facts":{"schedule":"weekdays"}})
}

fn send_flows(f: &Fixture, flows: Value) {
    let mut reply = check_reply();
    reply["flows"] = flows;
    *f.consumers.consumer.check_reply.lock().unwrap() = reply;
}

fn request(name: &str, key: &str) -> Value {
    json!({"request_key":key,"add":[{"name":name,"version":"1.0.0"}]})
}

#[tokio::test]
async fn catalog_install_compact_flow_review_vectors() {
    let f = Fixture::flow().await;
    let mut records = Vec::new();
    let input = request(FLOW_NAME, "compact-flow");
    let expected = flow();
    send_flows(&f, json!([entry(FLOW_NAME, expected.clone())]));
    let review = result(
        call(
            &f,
            &mut records,
            "initial",
            Principal::Direct,
            SET,
            input.clone(),
        )
        .await,
    );
    assert_eq!(review["state"], "review");
    assert_eq!(review["sections"][0]["flow"], expected);
    assert_eq!(review["sections"][0]["value"], SECTION);
    assert!(review["publisher"].get("first_party").is_none());

    let mut changed_flow = expected;
    changed_flow["runs"] = json!("Every weekday at 10 a.m.");
    send_flows(&f, json!([entry(FLOW_NAME, changed_flow.clone())]));
    assert_eq!(
        result(f.op(Principal::Direct, SET, input.clone()).await),
        review
    );

    let mut approve = input.clone();
    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let changed = call(&f, &mut records, "changed", Principal::Direct, SET, approve).await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        detail: replacement,
        ..
    } = changed
    else {
        panic!("expected a replacement review, got {changed:?}");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(replacement["review_digest"], review["review_digest"]);
    assert_eq!(replacement["sections"][0]["flow"], changed_flow);
    assert_eq!(replacement["sections"][0]["value"], SECTION);
    assert_eq!(
        result(f.op(Principal::Direct, SET, input).await),
        replacement
    );

    changed_flow["extra"] = json!([
        {"label":"Web","value":"May fetch https://boards.example.invalid"},
        {"label":"Secrets","value":"May use the Board API token"},
    ]);
    send_flows(&f, json!([entry(FLOW_NAME, changed_flow.clone())]));
    let extra = result(
        call(
            &f,
            &mut records,
            "extra-access",
            Principal::Direct,
            SET,
            request(FLOW_NAME, "compact-flow-extra"),
        )
        .await,
    );
    assert_eq!(extra["sections"][0]["flow"], changed_flow);
    publish(
        "compact-flow.json",
        "catalog-install-review-v1",
        records,
        &[
            &review["review_id"],
            &replacement["review_id"],
            &extra["review_id"],
        ],
    );
}

#[tokio::test]
async fn catalog_install_compact_flow_omits_absent_and_out_of_scope_data() {
    let mut f = Fixture::flow().await;
    f.tools.handler.install_platform_override = Some("macos");
    serve_ability(&f.registry);

    *f.consumers.consumer.check_reply.lock().unwrap() = check_reply();
    let no_flows = request(FLOW_NAME, "no-flows");
    let review = result(f.op(Principal::Direct, SET, no_flows).await);
    assert_eq!(review["subject"]["kind"], "flow");
    assert_eq!(review["sections"][0]["value"], SECTION);
    assert!(review["sections"][0].get("flow").is_none());

    let module = f.consumers.consumer.clone();
    f.tools.handler.catalog_agent.consumers = Arc::new(Consumers {
        plugin: module.clone(),
        skill: module.clone(),
        plugin_state: Mutex::new("disabled"),
        other_kinds: &[catalog_consumer::FLOW, catalog_consumer::ABILITY],
        catalog_read: tokio::sync::Notify::new(),
    });
    send_flows(&f, json!([entry(FLOW_NAME, flow())]));
    let mut multi = request(FLOW_NAME, "two-checked-packages");
    multi["add"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":ABILITY,"version":"1.0.0"}));
    let multi_review = result(f.op(Principal::Direct, SET, multi.clone()).await);
    assert_eq!(multi_review["subject"]["kind"], "flow");
    assert_eq!(multi_review["sections"][0]["value"], SECTION);
    assert!(multi_review["sections"][0].get("flow").is_none());
    assert_eq!(
        module.calls.lock().unwrap().last().unwrap().1["packages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    send_flows(&f, json!([entry(ABILITY, flow())]));
    let non_flow = request(ABILITY, "non-flow-subject");
    let review = result(f.op(Principal::Direct, SET, non_flow).await);
    assert_eq!(review["subject"]["kind"], "ability");
    assert_eq!(review["sections"][0]["value"], SECTION);
    assert!(review["sections"][0].get("flow").is_none());
    assert_eq!(
        module.calls.lock().unwrap().last().unwrap().1["packages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let mut changed = flow();
    changed["extra"] = json!([{"label":"Web","value":"Read a web page"}]);
    send_flows(&f, json!([entry(FLOW_NAME, changed)]));
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    multi["approve"] = json!({"review_digest":multi_review["review_digest"]});
    assert_eq!(
        result(f.op(Principal::Direct, SET, multi).await)["noop"],
        false
    );
}

#[tokio::test]
async fn catalog_install_compact_flow_does_not_trigger_a_review_by_itself() {
    let mut f = Fixture::flow().await;
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":SECTION,"flows":[entry(FLOW_NAME, flow())],
    });
    let reply = result(
        f.op(Principal::Direct, SET, request(FLOW_NAME, "flows-only"))
            .await,
    );
    assert_eq!(reply["noop"], false);
    assert!(reply.get("review_id").is_none());
}

async fn refuses_flows(f: &Fixture, name: &str, case: &str, flows: Value) {
    send_flows(f, flows);
    let response = f.op(Principal::Direct, SET, request(name, case)).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = response else {
        panic!("{case}: expected a contract violation, got {response:?}");
    };
    assert_eq!(code, "consumer_contract_violation", "{case}");
    assert_eq!(detail["module_id"], crate::WRITER_MODULE, "{case}");
    assert_eq!(detail["field"], "flows", "{case}");
}

#[tokio::test]
async fn catalog_install_compact_flow_refuses_invalid_consumer_replies() {
    let f = Fixture::flow().await;
    let valid = entry(FLOW_NAME, flow());
    let mut cases = vec![
        ("null-array", Value::Null),
        ("object-not-array", valid.clone()),
        ("invalid-entry", json!([42])),
        ("duplicate", json!([valid.clone(), valid.clone()])),
        (
            "unrequested-name",
            json!([entry("@example/unrequested-flow", flow())]),
        ),
    ];
    let mut wrong_version = valid.clone();
    wrong_version["version"] = json!("1.0.1");
    cases.push(("unrequested-version", json!([wrong_version])));
    for (case, field) in [
        ("missing-name", "name"),
        ("missing-version", "version"),
        ("missing-flow", "flow"),
    ] {
        let mut malformed = valid.clone();
        malformed.as_object_mut().unwrap().remove(field);
        cases.push((case, json!([malformed])));
    }
    for (case, field) in [
        ("extra-entry-member", "/"),
        ("extra-flow-member", "/flow"),
        ("extra-source-member", "/flow/source"),
        ("extra-access-member", "/flow/extra/0"),
    ] {
        let mut malformed = valid.clone();
        malformed["flow"]["extra"] = json!([{"label":"Web","value":"Read a web page"}]);
        let target = if field == "/" {
            &mut malformed
        } else {
            malformed.pointer_mut(field).unwrap()
        };
        target["unknown"] = json!(true);
        cases.push((case, json!([malformed])));
    }
    for (case, field, wrong) in [
        ("name-type", "/name", json!(123)),
        ("flow-type", "/flow", json!([])),
        ("title-type", "/flow/title", json!(7)),
        ("can-read-item-type", "/flow/can_read", json!([true])),
        (
            "access-type",
            "/flow/extra",
            json!([{"label":"Web","value":false}]),
        ),
        ("source-type", "/flow/source/language", json!({})),
    ] {
        let mut malformed = valid.clone();
        *malformed.pointer_mut(field).unwrap() = wrong;
        cases.push((case, json!([malformed])));
    }
    let mut unknown_flag = valid.clone();
    unknown_flag["flow"]["notifies_only_this_alfonso"] = json!(true);
    cases.push(("unknown-notifies", json!([unknown_flag])));
    let mut missing_purpose = valid.clone();
    missing_purpose["flow"]
        .as_object_mut()
        .unwrap()
        .remove("purpose");
    cases.push(("missing-purpose", json!([missing_purpose])));
    let mut missing_source_text = valid.clone();
    missing_source_text["flow"]["source"]
        .as_object_mut()
        .unwrap()
        .remove("text");
    cases.push(("missing-source-text", json!([missing_source_text])));

    let mut boundary = valid;
    boundary["flow"]["source"]["text"] = json!("");
    let overhead = entorhinal_catalog::jcs::to_string(&boundary).unwrap().len();
    boundary["flow"]["source"]["text"] = json!("a".repeat(16 * 1024 - overhead));
    send_flows(&f, json!([boundary.clone()]));
    let offered = result(
        f.op(Principal::Direct, SET, request(FLOW_NAME, "at-byte-limit"))
            .await,
    );
    assert_eq!(offered["state"], "review");
    boundary["flow"]["source"]["text"] = json!("a".repeat(16 * 1024 - overhead + 1));
    cases.push(("over-byte-limit", json!([boundary])));
    for (case, reply) in cases {
        refuses_flows(&f, FLOW_NAME, case, reply).await;
    }

    let skill = Fixture::new().await;
    refuses_flows(&skill, NAME, "undeclared-empty-flows", json!([])).await;
    refuses_flows(
        &skill,
        NAME,
        "undeclared-flows",
        json!([entry(NAME, flow())]),
    )
    .await;
}
