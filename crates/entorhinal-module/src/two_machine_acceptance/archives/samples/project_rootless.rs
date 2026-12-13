use super::{project_unplace::advertise, *};
use crate::{hub_write::Transport, served_vectors::refusal, tool_provider::tests::response_body};
use entorhinal_core::PROJECT_ROOTLESS_OP;

pub(crate) async fn rootless_fleet_outcomes(
    params: Value,
) -> (HandlerOutcome, HandlerOutcome, HandlerOutcome) {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    for machine in [&a, &b] {
        let store = machine.machine.store();
        // The archive fixture's seeded agent and name are not journaled.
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
    }
    let source = a.machine.store();
    let generation = source.generation().unwrap();
    advertise(&world, &b, &[]).await;
    let gate = a.call(DIRECT, "register", params.clone()).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = &gate else {
        panic!("expected a fleet refusal, got {gate:?}");
    };
    assert_eq!(code, "peer_build_too_old");
    assert_eq!(detail["op"], PROJECT_ROOTLESS_OP);
    assert_eq!(detail["computers"].as_array().unwrap().len(), 1);
    assert_eq!(source.generation().unwrap(), generation);
    assert!(source.enumerate(None).unwrap().projects.is_empty());

    advertise(&world, &b, &[PROJECT_ROOTLESS_OP]).await;
    advertise(&world, &a, &[]).await;
    *world.broker.fail_fence.lock().unwrap() = Some((A, hub_moves::node_key(B)));
    let unavailable = a.call(DIRECT, "register", params.clone()).await;
    assert_eq!(source.generation().unwrap(), generation);
    assert!(source.enumerate(None).unwrap().projects.is_empty());

    advertise(&world, &a, &[PROJECT_ROOTLESS_OP]).await;
    let key = hub_moves::node_key(B);
    let transport = LinkTransport(world.broker.clone(), a.machine.handler.health.clone(), A);
    let current = transport
        .kv_entry(&key, Instant::now() + std::time::Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    let mut envelope: Value = serde_json::from_slice(&current.value.unwrap()).unwrap();
    envelope["sig"] = json!("0".repeat(128));
    world
        .broker
        .write(
            &key,
            current.revision,
            entorhinal_catalog::jcs::to_string(&envelope)
                .unwrap()
                .into_bytes(),
        )
        .unwrap();
    let bad_signature = refusal(a.call(DIRECT, "register", params.clone()).await);
    assert_eq!(bad_signature["code"], "hub_unavailable", "{bad_signature}");
    assert_eq!(bad_signature["detail"]["computers"], json!([B]));
    assert_eq!(source.generation().unwrap(), generation);

    advertise(&world, &b, &[PROJECT_ROOTLESS_OP]).await;
    let created: Value = serde_json::from_slice(&response_body(
        a.call(DIRECT, "register", params.clone()).await,
    ))
    .unwrap();
    let id = created["result"]["projectId"].as_str().unwrap();
    assert_eq!(created["result"]["rootless"], true);
    b.catch_up_catalog_log().await;
    let target = b.machine.store();
    for store in [&source, &target] {
        let rows = store.enumerate(None).unwrap().projects;
        assert_eq!(rows.len(), 1);
        assert!(rows[0].rootless);
        assert_eq!(rows[0].project_id, id);
        assert!(rows[0].roots.is_empty());
        assert!(store.verify().unwrap().ok);
        assert!(store.rebuild().unwrap().replay.ok);
        assert!(store.enumerate(None).unwrap().projects[0].rootless);
    }

    let generation = target.generation().unwrap();
    let repeat = b.call(DIRECT, "register", params.clone()).await;
    match &repeat {
        HandlerOutcome::Error { code, message } => {
            assert_eq!(code, "project_id_occupied");
            assert!(message.contains(id) && message.contains(params["name"].as_str().unwrap()));
        }
        _ => panic!("expected project_id_occupied, got {repeat:?}"),
    }
    assert_eq!(target.generation().unwrap(), generation);
    drop((source, target));
    ArchiveMachine::close_all([a, b]).await;
    (gate, unavailable, repeat)
}
