use super::*;

const OWNER: &str = "agent_1010101010101010";
const REPORT: &str = "agent_2020202020202020";
const PROJECT_HEAD: &str = "agent_3030303030303030";
const SET: &str = "agent.set_supervisor";

fn supervisor(agent: &str, supervisor: Option<&str>, key: &str) -> Value {
    json!({"agent_id":agent,"supervisor_agent_id":supervisor,"request_key":key})
}

async fn record(fixture: &Fixture, route: RouteKey, op: &str, request: Value) -> (String, Value) {
    let reply = match fixture.outcome(route, op, request.clone()).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        outcome => serde_json::to_string(&refusal(outcome)).unwrap(),
    };
    let principal = if route == DIRECT {
        json!({"kind":"direct"})
    } else {
        let module = if route == CORE {
            WRITER_MODULE
        } else {
            READER_MODULE
        };
        json!({"kind":"reserved","moduleId":module})
    };
    let decoded = serde_json::from_str(&reply).unwrap();
    (
        format!(
            "  {{\"op\":{},\"request\":{},\"principal\":{},\"reply\":{reply}}}",
            json!(op),
            request,
            principal
        ),
        decoded,
    )
}

#[tokio::test]
async fn agent_supervisor_served_vectors() {
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let fixture = Fixture::with_confirmer("agent-supervisor-vectors", confirmer.clone()).await;
    drop(fixture.snapshot());
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture
        .handler
        .with_store(|store| Ok(store.clone()))
        .unwrap();
    for (id, name) in [(OWNER, "CEO"), (REPORT, "CTO")] {
        store.with_principal("reserved:prefrontal").agent_mutation_with_id(
            "agent.create",
            json!({"role":"workspace_head","name":name,"tag":"Workspace lead","workspace_id":"served-workspace","request_key":name}),
            700,
            Some(id),
        ).unwrap();
    }
    store.with_principal("reserved:prefrontal").agent_mutation_with_id(
        "agent.create",
        json!({"role":"head","name":"Engineering","tag":"Project lead","project_id":"pj-vector-served-project","request_key":"engineering","supervisor_agent_id":OWNER}),
        700,
        Some(PROJECT_HEAD),
    ).unwrap();

    let cursor = fixture
        .success(
            READER,
            "agent.changes",
            json!({"incarnation":INCARNATION,"cursor":0,"wait":false}),
        )
        .await["cursor"]
        .clone();
    let mut records = Vec::new();
    let (set, reply) = record(
        &fixture,
        DIRECT,
        SET,
        supervisor(REPORT, Some(OWNER), "set"),
    )
    .await;
    assert_eq!(reply["result"]["supervisor_agent_id"], OWNER);
    records.push(set);
    let (cycle, reply) = record(
        &fixture,
        CORE,
        SET,
        supervisor(OWNER, Some(REPORT), "cycle"),
    )
    .await;
    assert_eq!(reply["code"], "supervisor_cycle");
    records.push(cycle);
    let (invalid, reply) = record(
        &fixture,
        CORE,
        SET,
        supervisor(OWNER, Some(PROJECT_HEAD), "invalid"),
    )
    .await;
    assert_eq!(reply["code"], "invalid_supervisor");
    records.push(invalid);
    let (retire, reply) = record(
        &fixture,
        CORE,
        "agent.dispose",
        json!({"agent_id":OWNER,"request_key":"retire-owner"}),
    )
    .await;
    assert_eq!(reply["code"], "has_reports");
    assert_eq!(reply["detail"]["reports"], json!([REPORT, PROJECT_HEAD]));
    records.push(retire);
    let (clear, reply) = record(&fixture, CORE, SET, supervisor(REPORT, None, "clear")).await;
    assert_eq!(
        reply["result"].get("supervisor_agent_id"),
        Some(&Value::Null)
    );
    records.push(clear);

    let (changes, reply) = record(
        &fixture,
        READER,
        "agent.changes",
        json!({"incarnation":INCARNATION,"cursor":cursor,"wait":false}),
    )
    .await;
    let entries = reply["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries
        .iter()
        .all(|entry| entry["op"] == SET && entry["agent_id"] == REPORT));
    assert_eq!(entries[0]["row"]["supervisor_agent_id"], OWNER);
    assert_eq!(
        entries[1]["row"].get("supervisor_agent_id"),
        Some(&Value::Null)
    );
    assert_eq!(confirmer.summaries.lock().unwrap().len(), 1);
    assert!(!crate::ROUTINE_CONFIRM_OPERATIONS.contains(&SET));
    published_file(
        "agent-identity-changes-v1",
        "agent-supervisor-changes.json",
        vec![changes],
    );
    published_file("agent-supervisor-v1", "agent-set-supervisor.json", records);
}
