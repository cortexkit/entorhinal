use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;

use super::{published_file, refusal, Fixture, READER};

const OP: &str = "agent.list";
const LIVE: &str = "agent_0000000000000701";
const ARCHIVED: &str = "agent_0000000000000702";
const RETIRED: &str = "agent_0000000000000703";
const MERGED: &str = "agent_0000000000000704";
const SURVIVOR: &str = "agent_0000000000000705";
const OREN: &str = "agent_0000000000000706";
const FENN: &str = "agent_0000000000000707";
const LIO: &str = "agent_0000000000000708";
const REMI: &str = "agent_0000000000000709";
const LIMIT: usize = 4;

#[tokio::test]
async fn include_gone_records_match_published_file() {
    let fixture = Fixture::new("served-agent-list-include-gone").await;
    drop(fixture.snapshot());
    let imported = fixture.import().await;
    let HandlerOutcome::Response(bytes) = imported else {
        panic!("list fixture import refused: {}", refusal(imported));
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["agents_imported"],
        0
    );
    seed_agents(&fixture);
    crate::hub_residence::install_observed_archive(&fixture.handler, ARCHIVED);
    let location = fixture
        .success(READER, "agent.where", json!({"agent_id":ARCHIVED}))
        .await;
    assert_eq!(location["status"], "archived");

    let mut records = Vec::new();
    let first = record_page(
        &fixture,
        &mut records,
        json!({"include_gone":true,"limit":LIMIT}),
        &[LIVE, ARCHIVED],
        Some(MERGED),
    )
    .await;
    assert_eq!(
        first["gone"],
        json!([
            {"agent_id":RETIRED,"gone":{"at":700,"reason":"deleted"}},
            {"agent_id":MERGED,"gone":{"at":700,"reason":"merged","into_agent_id":SURVIVOR}}
        ])
    );

    let second = record_page(
        &fixture,
        &mut records,
        json!({"include_gone":true,"limit":LIMIT,"cursor":first["next_cursor"]}),
        &[SURVIVOR, OREN, FENN, LIO],
        Some(LIO),
    )
    .await;
    assert!(second.get("gone").is_none());

    let last = record_page(
        &fixture,
        &mut records,
        json!({"include_gone":true,"limit":LIMIT,"cursor":second["next_cursor"]}),
        &[REMI],
        None,
    )
    .await;
    assert!(last.get("gone").is_none());

    let live_only = record_page(
        &fixture,
        &mut records,
        json!({"limit":LIMIT}),
        &[LIVE, ARCHIVED, SURVIVOR, OREN],
        Some(OREN),
    )
    .await;
    assert!(live_only.get("gone").is_none());

    for (request, code) in [
        (json!({"include_gone":true,"limit":0}), "invalid_cursor"),
        (json!({"include_gone":true,"limit":201}), "invalid_cursor"),
        (json!({"include_gone":true,"cursor":""}), "invalid_cursor"),
        (
            json!({"include_gone":true,"unknown":true}),
            "invalid_request",
        ),
    ] {
        let (record, reply) = fixture.record(OP, request).await;
        assert_eq!(reply["code"], code);
        records.push(record);
    }
    published_file(
        "agent-identity-reads-v1",
        "agent-list-include-gone.json",
        records,
    );
}

fn seed_agents(fixture: &Fixture) {
    let mut store = fixture.handler.store.lock().unwrap();
    let writer = store
        .as_mut()
        .unwrap()
        .with_principal("reserved:prefrontal");
    for (id, name) in [
        (LIVE, "Vela"),
        (ARCHIVED, "Tavi"),
        (RETIRED, "Nilo"),
        (MERGED, "Ila"),
        (SURVIVOR, "Seli"),
        (OREN, "Oren"),
        (FENN, "Fenn"),
        (LIO, "Lio"),
        (REMI, "Remi"),
    ] {
        writer
            .agent_mutation_with_id(
                "agent.create",
                json!({"role":"assistant","name":name,"tag":"Research assistant","request_key":format!("list-create-{name}")}),
                700,
                Some(id),
            )
            .unwrap();
    }
    writer
        .agent_mutation(
            "agent.dispose",
            json!({"agent_id":RETIRED,"request_key":"list-dispose"}),
            700,
        )
        .unwrap();
    writer
        .agent_mutation(
            "agent.merge",
            json!({"agent_id":MERGED,"into_agent_id":SURVIVOR,"request_key":"list-merge"}),
            700,
        )
        .unwrap();
}

async fn record_page(
    fixture: &Fixture,
    records: &mut Vec<String>,
    request: Value,
    agent_ids: &[&str],
    cursor: Option<&str>,
) -> Value {
    let (record, mut reply) = fixture.record(OP, request).await;
    let page = reply["result"].take();
    let listed_ids: Vec<_> = page["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|agent| agent["agent_id"].as_str().unwrap())
        .collect();
    assert_eq!(listed_ids, agent_ids);
    assert_eq!(
        page.get("next_cursor")
            .map(|cursor| cursor.as_str().unwrap()),
        cursor
    );
    records.push(record);
    page
}
