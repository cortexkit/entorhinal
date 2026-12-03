use super::*;

async fn join_after_target_claims_name(
    node: &Node,
    old: &IdentityRig,
    target: &mut IdentityRig,
    hub_tag: &str,
    generation: u64,
    name: &str,
    competitor_id: u64,
) -> (Value, String) {
    let keys = Arc::new(ScopedKeys {
        old: first_id(old).await,
        new: first_id(target).await,
        old_keys: old.keys.clone(),
        new_keys: target.keys.clone(),
        state: StdMutex::default(),
    });
    let leaf = chosen_leaf(target, &node.handler, "joining-agent-names").await;
    node.handler.stop_hub_tail().await;
    observe_hub(node, hub_tag, generation);
    activate_scoped(&node.handler, leaf, &keys);
    pending(node).await;

    let server = Box::pin(super::super::epochs::join_server(target)).await;
    let report = result(Box::pin(ready_report(&node.handler, &server)).await);
    let carried = report["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["name"] == name)
        .expect("the review must carry the agent");
    assert!(carried.get("renamed_to").is_none());
    let request = json!({"report_digest":report["report_digest"]});

    // Pause before adopting the target keys, after apply has saved the reviewed
    // plan. Resuming the saved plan must handle the new claim at append time.
    keys.state.lock().unwrap().interrupt_adopt = true;
    let interrupted = Box::pin(served(&node.handler, hub_join::APPLY, request.clone())).await;
    assert_eq!(code(interrupted), "vault_unavailable");
    assert_eq!(
        node.handler
            .with_store(|store| store.pending_hub_join())
            .unwrap()
            .map(|saved| saved.step),
        Some(0)
    );
    let competitor = add_agent(
        &target.b,
        competitor_id,
        name,
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await;
    let applied = result(Box::pin(served(&node.handler, hub_join::APPLY, request)).await);
    (applied, competitor)
}

#[tokio::test]
async fn hub_join_agent_name_served_vectors() {
    Box::pin(record_agent_name_vectors()).await;
}

async fn record_agent_name_vectors() {
    let Some(mut local) = IdentityRig::new().await else {
        assert_ne!(
            std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref(),
            Ok("1"),
            "nats-server is required to record these vectors"
        );
        return;
    };
    let mut studio = IdentityRig::new().await.unwrap();
    let mut gallery = IdentityRig::new().await.unwrap();
    start_on_old_hub(&local).await;
    seed_registry(&local.a, A, "Workshop", "Local notes").await;
    seed_registry(&studio.b, B, "Studio", "Studio notes").await;
    seed_registry(&gallery.b, B, "Gallery", "Gallery notes").await;

    let remote = "github.com/example/work";
    append(
        &local.a,
        project(OLD_PROJECT, "Local project", "Work", remote),
    )
    .await;
    for target in [&studio, &gallery] {
        append(
            &target.b,
            project(FLEET_PROJECT, "Fleet project", "Work", remote),
        )
        .await;
    }
    let old_head = add_agent(
        &local.a,
        10,
        "Local head",
        json!({"role":"head","project_id":OLD_PROJECT}),
    )
    .await;
    let fleet_head = add_agent(
        &studio.b,
        20,
        "Fleet head",
        json!({"role":"head","project_id":FLEET_PROJECT}),
    )
    .await;
    let robin = add_agent(
        &local.a,
        11,
        "Robin",
        json!({"role":"workspace_head","workspace_id":"Work"}),
    )
    .await;
    residence_on_old_hub(&local.a, &old_head, A, 1);
    residence_on_old_hub(&local.a, &robin, A, 2);
    // Use a fixed eight-byte incarnation, not the live rig's box ID.
    local.a.handler.incarnation = "0123456789abcdef".into();
    direct(&local.a.handler);
    confirm(&mut local.a.handler);
    let node = &local.a;

    let (first, studio_robin) = Box::pin(join_after_target_claims_name(
        node,
        &local,
        &mut studio,
        "cd",
        2,
        "Robin",
        21,
    ))
    .await;
    assert_eq!(
        first["id_changes"],
        json!([
            {"kind":"project","old_id":OLD_PROJECT,"new_id":FLEET_PROJECT},
            {"kind":"agent","old_id":old_head,"new_id":fleet_head},
            {"kind":"agent_name","agent_id":robin,"old_name":"Robin","new_name":"Robin-Workshop"}
        ])
    );
    let mut statuses = vec![];
    let first_status = sample(
        &node.handler,
        hub_join::STATUS,
        json!({}),
        None,
        &mut statuses,
    )
    .await;

    // The Studio agents stay there. Robin travels again, this time without a
    // project or agent ID remap.
    residence_on_old_hub(node, &fleet_head, B, 100);
    residence_on_old_hub(node, &studio_robin, B, 101);
    residence_on_old_hub(node, &robin, A, 102);
    let (second, _) = Box::pin(join_after_target_claims_name(
        node,
        &studio,
        &mut gallery,
        "ef",
        3,
        "Robin-Workshop",
        31,
    ))
    .await;
    assert_eq!(
        second["id_changes"],
        json!([
            {"kind":"agent_name","agent_id":robin,"old_name":"Robin-Workshop","new_name":"Robin-Workshop-Workshop"}
        ])
    );
    let second_status = sample(
        &node.handler,
        hub_join::STATUS,
        json!({}),
        None,
        &mut statuses,
    )
    .await;

    let mut histories = vec![];
    let history = sample(
        &node.handler,
        hub_join::HISTORY,
        json!({}),
        None,
        &mut histories,
    )
    .await;
    let joins = history["joins"].as_array().unwrap();
    assert_eq!(joins.len(), 2);
    for (index, (status, applied)) in [(first_status, first), (second_status, second)]
        .into_iter()
        .enumerate()
    {
        assert_eq!(status["state"], "done");
        assert_eq!(status["id_changes"], applied["id_changes"]);
        assert_eq!(
            joins[index],
            json!({
                "seq":index + 1,
                "hub_id":status["hub_id"],
                "done_at_ms":status["done_at_ms"],
                "id_changes":status["id_changes"]
            })
        );
    }

    crate::served_vectors::published_file("hub-join-v1", "join-status-agent-names.json", statuses);
    crate::served_vectors::published_file(
        "hub-join-v1",
        "join-history-agent-names.json",
        histories,
    );
}
