use super::*;
use crate::catalog_agent::tests::{fixture_consumers, removal_fixture_pin};
use crate::catalog_agent::{ACK_ACTIVATION, AGENT_GENERATION, REMOVE, REMOVE_PREVIEW};
use entorhinal_core::catalog_agent::PinWriteRequest;

async fn record(
    fixture: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    method: &str,
    params: Value,
    route: RouteKey,
) -> Value {
    let request = json!({"method":method,"params":params}).to_string();
    let outcome = fixture
        .handler
        .handle_served_request(request.as_bytes(), route)
        .await;
    let (kind, reply) = match outcome {
        HandlerOutcome::Response(bytes) => ("response", String::from_utf8(bytes).unwrap()),
        other => ("error", refusal(other).to_string()),
    };
    records.push(format!(
        "  {{\"case\":{},\"request_bytes\":{},\"outcome\":{},\"reply_bytes\":{}}}",
        json!(case),
        json!(request),
        json!(kind),
        json!(reply),
    ));
    serde_json::from_str(&reply).unwrap()
}

#[tokio::test]
async fn catalog_agent_remove_v1_records_match_published_files() {
    let mut fixture = Fixture::new("catalog-agent-remove-records").await;
    let source = fixture.snapshot();
    seed_agent(&source, ASSISTANT, "Catalog assistant", None, false, false);
    drop(source);
    assert!(matches!(
        fixture.import().await,
        HandlerOutcome::Response(_)
    ));
    let store = fixture.handler.with_store(|s| Ok(s.clone())).unwrap();
    fixture.handler.catalog_agent.consumers = fixture_consumers(&store);
    let single = "@example/single-skill";
    let root = "@example/root-skill";
    let dependency = "@example/dependency-skill";
    let installed = vec![
        removal_fixture_pin(&store, single, "1.1.0", true, &[]),
        removal_fixture_pin(&store, root, "1.2.0", true, &[dependency]),
        removal_fixture_pin(&store, dependency, "1.3.0", false, &[]),
    ];
    store
        .with_principal("direct")
        .catalog_set_pins(
            PinWriteRequest {
                agent_id: ASSISTANT.into(),
                pins: installed,
                request_key: None,
            },
            100,
        )
        .unwrap();
    let args = |package| json!({"agent_id":ASSISTANT,"package":package});
    let mut removal = Vec::new();
    let mut generation = Vec::new();
    let required = record(
        &fixture,
        &mut removal,
        "dependency_still_required",
        REMOVE_PREVIEW,
        args(dependency),
        DIRECT,
    )
    .await;
    assert_eq!(required["code"], "package_required");
    assert_eq!(required["detail"]["required_by"], json!([root]));
    let missing = record(
        &fixture,
        &mut removal,
        "package_not_installed",
        REMOVE_PREVIEW,
        args("@example/absent-skill"),
        DIRECT,
    )
    .await;
    assert_eq!(missing["code"], "package_not_installed");

    for (package, case, drops) in [(single, "one_package", 1), (root, "with_dependency", 2)] {
        if package == root {
            fixture.handler.clock = || 900;
        }
        let preview = record(
            &fixture,
            &mut removal,
            &format!("preview_{case}"),
            REMOVE_PREVIEW,
            args(package),
            DIRECT,
        )
        .await;
        assert_eq!(preview["result"]["drops"].as_array().unwrap().len(), drops);
        let reply = record(&fixture, &mut removal, &format!("remove_{case}"), REMOVE, json!({
            "agent_id":ASSISTANT,"package":package,"digest":preview["result"]["digest"],"request_key":case,
        }), DIRECT).await;
        let id = reply["result"]["generation_id"]
            .as_str()
            .expect("committed generation");
        let ack = record(
            &fixture,
            &mut generation,
            &format!("activate_{case}"),
            ACK_ACTIVATION,
            json!({"agent_id":ASSISTANT,"generation_id":id}),
            CORE,
        )
        .await;
        assert_eq!(ack["result"]["generation"]["state"], "active");
        let read = record(
            &fixture,
            &mut generation,
            &format!("generation_after_{case}"),
            AGENT_GENERATION,
            json!({"agent_id":ASSISTANT}),
            CORE,
        )
        .await;
        assert_eq!(read["result"]["active"]["generation_id"], id);
        assert_eq!(
            read["result"]["active"]["closure"]
                .as_array()
                .unwrap()
                .len(),
            if package == root { 0 } else { 2 }
        );
        assert_eq!(read["result"]["ready"], json!([]));
    }
    published_file(
        "catalog-generation-v1",
        "agent-remove-records.json",
        removal,
    );
    published_file(
        "catalog-generation-v1",
        "after-remove-generation-records.json",
        generation,
    );
}
