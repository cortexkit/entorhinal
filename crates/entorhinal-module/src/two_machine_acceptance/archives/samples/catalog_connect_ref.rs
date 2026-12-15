use super::{project_unplace::advertise, *};
use crate::catalog_agent::tests::{fleet_connect_fixture, FakeConsumers};
use crate::catalog_install_target::GENERATION;
use crate::fake_registry::FakeRegistry;
use crate::served_vectors::{published_file, refusal};
use crate::tool_provider::tests::{module_result, response_body};
use entorhinal_core::catalog_install_target::{CUTOVER, INSTALL_SET, SET_OP};

const CONNECT_OP: &str = "catalog.install.connect_ref";
const OLD_OPS: &[&str] = &[CUTOVER, INSTALL_SET, SET_OP];
const NEW_OPS: &[&str] = &[CUTOVER, CONNECT_OP, INSTALL_SET, SET_OP];
const FLOW: &str = "@example/flow-with-service";
const PLAIN: &str = "@example/flow-without-service";

#[tokio::test]
async fn catalog_default_install_hub_gates_then_orders_concurrent_workers() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let mut a = world.machine(A, &[]);
    let mut b = world.machine(B, &[]);
    let registry = FakeRegistry::start().await;
    let name = "@cortexkit/persona-session";
    crate::served_vectors::serve_signed_install_fixture(&registry, &[name]);
    for machine in [&mut a, &mut b] {
        crate::served_vectors::load_signed_install_fixture(
            machine.machine.hub_handler(),
            &registry,
        )
        .await;
        machine.enable_catalog_log();
        machine.publish_node().await;
    }
    advertise(&world, &b, OLD_OPS).await;
    let a_work = a.machine.handler.kind_default_work();
    let b_work = b.machine.handler.kind_default_work();
    let start = a
        .machine
        .store()
        .identity_log_status()
        .unwrap()
        .last_applied_position;
    a_work.reconcile_signed_installs().await.unwrap();
    let blocked = a
        .machine
        .store()
        .catalog_install_generation_snapshot()
        .unwrap();
    assert!(blocked.selection.pins.is_empty());
    assert_eq!(blocked.default_errors[0].code, "peer_build_too_old");
    assert_eq!(
        a.machine
            .store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        start
    );

    b.publish_node().await;
    let (a_result, b_result) = tokio::join!(
        a_work.reconcile_signed_installs(),
        b_work.reconcile_signed_installs()
    );
    a_result.unwrap();
    b_result.unwrap();
    for machine in [&a, &b] {
        machine.catch_up_catalog_log().await;
        let store = machine.machine.store();
        let installed = store.catalog_install_generation_snapshot().unwrap();
        assert_eq!(
            installed.selection.pins.len(),
            1,
            "{:?}",
            installed.default_errors
        );
        assert_eq!(installed.selection.pins[0].name, name);
        assert!(installed.default_errors.is_empty());
        assert_eq!(
            store.identity_log_status().unwrap().last_applied_position,
            start + 1
        );
    }
    ArchiveMachine::close_all([a, b]).await;
}

struct Fleet {
    world: World,
    a: ArchiveMachine,
    b: ArchiveMachine,
    consumer: Arc<FakeConsumers>,
    _registries: [FakeRegistry; 2],
}

impl Fleet {
    async fn new() -> Self {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        let mut a = world.machine(A, &[]);
        let mut b = world.machine(B, &[]);
        let (source, consumer) =
            fleet_connect_fixture(a.machine.hub_handler(), [FLOW, PLAIN]).await;
        let (peer, _) = fleet_connect_fixture(b.machine.hub_handler(), [FLOW, PLAIN]).await;
        for machine in [&a, &b] {
            let store = machine.machine.store();
            // Remove the archive fixture's unjournaled seed before checking replay.
            store
                .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
                    tx.execute("DELETE FROM member_name WHERE author=?1", [A])?;
                    tx.execute("DELETE FROM agent WHERE agent_id=?1", [AGENT])?;
                    Ok(())
                })
                .unwrap();
            store
                .learn_verified_self_author(machine.box_id, 700)
                .unwrap();
            machine.enable_catalog_log();
            machine.publish_node().await;
            advertise(&world, machine, NEW_OPS).await;
        }
        assert_eq!(
            module_result(a.call(DIRECT, SET_OP, add(PLAIN)).await)["noop"],
            false
        );
        Self {
            world,
            a,
            b,
            consumer,
            _registries: [source, peer],
        }
    }

    async fn offer(&self) -> (Value, Value, Value) {
        self.consumer.set_connection_needs(true);
        let request = add(FLOW);
        let reply = wire_reply(self.a.call(DIRECT, SET_OP, request.clone()).await);
        let connect_ref = reply["result"]["needs"][0]["connect_ref"].as_str().unwrap();
        assert!(
            connect_ref.len() == 32
                && connect_ref
                    .bytes()
                    .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
        );
        let check = self.consumer.connection_check();
        assert_eq!(check["params"]["connect_ref"], connect_ref);
        assert_eq!(check["params"]["packages"].as_array().unwrap().len(), 1);
        assert_eq!(check["params"]["packages"][0]["name"], FLOW);
        assert_eq!(
            reply["result"]["needs"],
            json!([{"provider":"notion","consumer":WRITER_MODULE,"connect_ref":connect_ref}])
        );
        // Connecting before Approve can make the consumer stop asking for it.
        self.consumer.set_connection_needs(false);
        (request, reply, check)
    }

    async fn close(self) {
        ArchiveMachine::close_all([self.a, self.b]).await;
    }
}

fn add(name: &str) -> Value {
    json!({"request_key":name,"add":[{"name":name,"version":"1.0.0"}]})
}

fn approve(request: &Value, review: &Value) -> Value {
    let mut request = request.clone();
    request["approve"] = json!({"review_digest":review["result"]["review_digest"]});
    request
}

fn wire_reply(outcome: HandlerOutcome) -> Value {
    serde_json::from_slice(&response_body(outcome)).unwrap()
}

#[tokio::test]
async fn catalog_install_target_connect_ref_resource_review() {
    let fleet = Fleet::new().await;
    let first = "https://Mcp.example.com/team-a";
    let second = "https://Mcp.example.com/team-b";
    fleet.consumer.set_connection_needs_reply(Some(json!([
        {"provider":"mcp","resource":second},
        {"provider":"notion"},
        {"provider":"mcp","resource":first}
    ])));
    let request = add(FLOW);
    let reply = wire_reply(fleet.a.call(DIRECT, SET_OP, request.clone()).await);
    let review = &reply["result"];
    let connect_ref = review["needs"][0]["connect_ref"].as_str().unwrap();
    assert_eq!(
        review["needs"],
        json!([
            {"provider":"mcp","resource":first,"consumer":WRITER_MODULE,"connect_ref":connect_ref},
            {"provider":"mcp","resource":second,"consumer":WRITER_MODULE,"connect_ref":connect_ref},
            {"provider":"notion","consumer":WRITER_MODULE,"connect_ref":connect_ref}
        ])
    );

    let record = json!({"case":"review","request_bytes":json!({"method":SET_OP,"params":request}).to_string(),"response_bytes":reply.to_string()});
    let normalized = record
        .to_string()
        .replace(connect_ref, &"1".repeat(32))
        .replace(
            review["review_id"].as_str().unwrap(),
            &format!("review-{:032x}", 1),
        );
    published_file(
        "catalog-install-target-v1",
        "connect-ref-resource.json",
        vec![format!("  {normalized}")],
    );
    fleet.close().await;
}

#[tokio::test]
async fn catalog_install_target_approves_flow_with_real_node_advertisements() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let mut a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    let (_registry, consumer) = fleet_connect_fixture(a.machine.hub_handler(), [FLOW, PLAIN]).await;
    for machine in [&a, &b] {
        machine.enable_catalog_log();
        machine.publish_node().await;
    }

    let request = add(FLOW);
    consumer.set_connection_needs(true);
    let review = wire_reply(a.call(DIRECT, SET_OP, request.clone()).await);
    assert_eq!(review["result"]["state"], "review");
    consumer.set_connection_needs(false);
    let outcome = a.call(DIRECT, SET_OP, approve(&request, &review)).await;
    assert!(
        matches!(outcome, HandlerOutcome::Response(_)),
        "{}",
        refusal(outcome)
    );
    assert_eq!(module_result(outcome)["noop"], false);

    b.catch_up_catalog_log().await;
    let selection =
        |machine: &ArchiveMachine| machine.machine.store().catalog_install_selection().unwrap();
    let installed = selection(&a);
    assert_eq!(installed.pins.len(), 1);
    assert_eq!(installed.pins[0].name, FLOW);
    assert_eq!(installed.pins[0].kind, entorhinal_catalog::Kind::Flow);
    assert_eq!(selection(&b), installed);
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn catalog_install_target_connect_ref_refuses_old_peer() {
    let fleet = Fleet::new().await;
    advertise(&fleet.world, &fleet.b, OLD_OPS).await;
    let (request, review, _) = fleet.offer().await;
    let store = fleet.a.machine.store();
    let before = store.generation().unwrap();
    let denied = fleet
        .a
        .call(DIRECT, SET_OP, approve(&request, &review))
        .await;
    assert!(
        matches!(denied, HandlerOutcome::ErrorWithDetail { ref code, .. } if code == "peer_build_too_old"),
        "expected old peer refusal, got {denied:?}"
    );
    assert_eq!(
        refusal(denied)["detail"],
        json!({"op":CONNECT_OP,"computers":[B]})
    );
    assert_eq!(store.generation().unwrap(), before);
    drop(store);
    fleet.close().await;
}

#[tokio::test]
async fn catalog_install_target_connect_ref_round_trip() {
    let fleet = Fleet::new().await;
    let (request, review, check) = fleet.offer().await;
    let connect_ref = review["result"]["needs"][0]["connect_ref"]
        .as_str()
        .unwrap();
    let approve = approve(&request, &review);
    advertise(&fleet.world, &fleet.b, OLD_OPS).await;
    let denied = fleet.a.call(DIRECT, SET_OP, approve.clone()).await;
    advertise(&fleet.world, &fleet.b, NEW_OPS).await;
    module_result(fleet.a.call(DIRECT, SET_OP, approve.clone()).await);
    fleet.b.catch_up_catalog_log().await;
    // Publisher approval is machine-local and does not provide any connection data.
    install_readiness::approve(&fleet.b);

    let serve = |case, request: Value, reply: Value| json!({"case":case,"request_bytes":request.to_string(),"response_bytes":reply.to_string()});
    let mut records = vec![
        json!({"case":"consumer_check","request_bytes":check.to_string()}),
        serve(
            "review",
            json!({"method":SET_OP,"params":request}),
            review.clone(),
        ),
    ];
    let mut replacements = vec![
        (connect_ref.to_owned(), "1".repeat(32)),
        (
            review["result"]["review_id"].as_str().unwrap().to_owned(),
            format!("review-{:032x}", 1),
        ),
    ];
    for (machine, id, label) in [
        (&fleet.a, "local", "writer_generation"),
        (&fleet.b, "peer", "peer_generation"),
    ] {
        let store = machine.machine.store();
        let installed = store.catalog_install_selection().unwrap();
        assert!(store.verify().unwrap().replay.ok);
        assert!(store.rebuild().unwrap().replay.ok);
        assert_eq!(store.catalog_install_selection().unwrap(), installed);
        assert!(machine
            .machine
            .handler
            .install_work()
            .reconcile(|| Ok(id.into()), 700)
            .await
            .unwrap());
        crate::served_vectors::make_install_generation_legacy(&store, id);
        let reply = wire_reply(machine.call(CORE, GENERATION, json!({})).await);
        let closure = reply["result"]["ready"][0]["closure"].as_array().unwrap();
        assert_eq!(closure.len(), 2);
        assert_eq!(closure[0]["name"], FLOW);
        assert_eq!(closure[0]["connect_ref"], connect_ref, "{label}");
        assert_eq!(closure[1]["name"], PLAIN);
        assert!(closure[1].get("connect_ref").is_none());
        if label == "writer_generation" {
            for (i, package) in closure.iter().enumerate() {
                replacements.push((
                    package["incarnation"].as_str().unwrap().into(),
                    format!("{:032x}", i + 2),
                ));
            }
        }
        records.push(serve(
            label,
            json!({"method":GENERATION,"params":{}}),
            reply,
        ));
    }
    records.push(json!({"case":"older_peer","request_bytes":json!({"method":SET_OP,"params":approve}).to_string(),"error":refusal(denied)}));
    published_file(
        "catalog-install-target-v1",
        "connect-ref.json",
        records
            .into_iter()
            .map(|record| {
                let mut bytes = format!("  {record}");
                for (actual, normalized) in &replacements {
                    bytes = bytes.replace(actual, normalized);
                }
                bytes
            })
            .collect(),
    );
    fleet.close().await;
}
