use super::*;
use crate::catalog_agent::tests::configure_fleet_target;
use crate::served_vectors::{project_pack_tests, published_file};
use crate::tool_provider::tests::{module_result, response_body};

const PROJECT: &str = "pj-legacy-memory";
const REPO: &[(&str, &str)] = &[("origin", "example/legacy-memory")];
const CONTEXT_PROJECT: &str = "context.project";
const CONTEXT_SESSION: &str = "context.session";
const GET_PACK: &str = "project.get_pack";

async fn capture(
    machine: &ArchiveMachine,
    records: &mut Vec<String>,
    phase: &str,
    folder: &str,
) -> [Value; 3] {
    let mut replies = Vec::new();
    for (op, mut request) in [
        (CONTEXT_PROJECT, json!({"folder":folder})),
        (CONTEXT_SESSION, json!({"agent_id":AGENT})),
        (GET_PACK, json!({"project_id":PROJECT})),
    ] {
        let reply = response_body(machine.call(DIRECT, op, request.clone()).await);
        let result = serde_json::from_slice::<Value>(&reply).unwrap()["result"].clone();
        let reply = String::from_utf8(reply)
            .unwrap()
            .replace(&machine.machine.handler.incarnation, "fixture-incarnation");
        if op == CONTEXT_PROJECT {
            request["folder"] = json!("/fixture/legacy-memory");
            assert_eq!(result["project_id"], PROJECT, "{phase}: {result}");
        }
        records.push(format!(
            "  {{\"phase\":{},\"computer\":{},\"op\":{},\"request\":{request},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}",
            json!(phase),
            json!(machine.box_id),
            json!(op),
        ));
        replies.push(result);
    }
    replies.try_into().unwrap()
}

fn assert_same_wire_shape(before: [Value; 3], after: [Value; 3], pack: &Value, writer: bool) {
    for (index, (mut expected, actual)) in before.into_iter().zip(after).enumerate() {
        if index < 2 {
            let stamp = &actual["stamp"];
            assert!(
                stamp["generation"].as_i64().unwrap()
                    > expected["stamp"]["generation"].as_i64().unwrap()
            );
            assert!(
                stamp["logPosition"].as_i64().unwrap()
                    > expected["stamp"]["logPosition"].as_i64().unwrap()
            );
            expected["stamp"]["generation"] = stamp["generation"].clone();
            expected["stamp"]["logPosition"] = stamp["logPosition"].clone();
        }
        if index == 1 {
            assert_eq!(actual["agent"]["generation"], actual["stamp"]["generation"]);
            expected["agent"]["generation"] = actual["agent"]["generation"].clone();
        }
        let entry = if index < 2 {
            &mut expected["project_pack"]
        } else {
            &mut expected
        };
        let mut identity = pack.clone();
        if index < 2 {
            identity["publisher"] = json!({"scope":"@example"});
        }
        assert_eq!(entry["state"], "set");
        assert_eq!(entry["project_id"], PROJECT);
        assert_eq!(entry["pack"], identity);
        assert_eq!(entry["local"], false);
        assert_eq!(entry.get("status"), Some(&Value::Null));
        assert!(entry.get("dependencies").is_none());
        if writer {
            // The writer verified the package while resolving the cutover. The
            // peer receives the lock, not the writer's local status or archive.
            entry["status"] = json!({"state":"available","blocked":false});
            if index == 2 {
                entry["local"] = json!(true);
            }
        }
        assert_eq!(actual, expected, "reader {index}, cutover writer {writer}");
    }
}

#[tokio::test]
async fn catalog_install_target_cutover_preserves_project_pack_reads() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let (registry, pack) = project_pack_tests::registry().await;
    let mut a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    let handler = a.machine.hub_handler();
    project_pack_tests::connect(handler, &registry);
    configure_fleet_target(handler, &registry);
    for machine in [&a, &b] {
        machine.enable_catalog_log();
        machine.publish_node().await;
    }

    let a_folder = a.machine.repo("legacy-memory", REPO);
    let b_folder = b.machine.repo("legacy-memory", REPO);
    let registered = module_result(
        a.call(
            DIRECT,
            "register",
            json!({"projectId":PROJECT,"name":"Legacy Memory","roots":[a_folder]}),
        )
        .await,
    );
    assert_eq!(registered["projectId"], PROJECT);
    a.append_catalog_fixture(
        "legacy-memory-pack",
        json!({"op":"project_pack.set","project_id":PROJECT,"pack":pack,"set_at_ms":700,"set_by":"direct"}),
    ).await;
    b.catch_up_catalog_log().await;
    let attached = module_result(
        b.call(
            DIRECT,
            "attach_root",
            json!({"path":b_folder,"actor":"operator"}),
        )
        .await,
    );
    assert_eq!(attached["projectId"], PROJECT);
    for machine in [&a, &b] {
        let store = machine.machine.store();
        assert_eq!(store.catalog_legacy_pack_count().unwrap(), 1);
        store
            .apply_entry("fixture.place_agent", "{}", "fixture", None, |tx| {
                assert_eq!(
                    tx.execute(
                        "UPDATE agent SET role='head',project_id=?1 WHERE agent_id=?2",
                        [PROJECT, AGENT]
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap();
    }

    let mut records = Vec::new();
    let a_before = capture(&a, &mut records, "before", &a_folder).await;
    let b_before = capture(&b, &mut records, "before", &b_folder).await;
    a.machine
        .handler
        .kind_default_work()
        .reconcile(Instant::now() + std::time::Duration::from_secs(15))
        .await
        .unwrap();
    b.catch_up_catalog_log().await;
    for machine in [&a, &b] {
        let store = machine.machine.store();
        assert_eq!(store.catalog_legacy_pack_count().unwrap(), 0);
        let selection = store.catalog_install_selection().unwrap();
        assert_eq!(selection.pins.len(), 1);
        assert_eq!(json!(selection.pins[0].name), pack["name"]);
    }
    let a_after = capture(&a, &mut records, "after", &a_folder).await;
    let b_after = capture(&b, &mut records, "after", &b_folder).await;
    assert_same_wire_shape(a_before, a_after, &pack, true);
    assert_same_wire_shape(b_before, b_after, &pack, false);
    published_file("memory-pack-v1", "cutover.json", records);
    ArchiveMachine::close_all([a, b]).await;
}
