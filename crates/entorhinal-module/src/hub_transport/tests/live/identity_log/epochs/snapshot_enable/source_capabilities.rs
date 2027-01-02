use super::*;

#[tokio::test]
async fn paired_computer_outside_the_list_does_not_block_a_rootless_bootstrap() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    for node in [&rig.a, &rig.b] {
        let tail = node.handler.hub_tail_task.lock().unwrap().take().unwrap();
        tail.abort();
        let _ = tail.await;
    }
    let fleet = Arc::new(Fleet::default());
    roster(&fleet, &rig, &[A, B]);
    let (a, log, _) = bootstrap(
        &rig,
        // This fleet predates signed defaults; only rootless projects need a gate.
        existing_registry(store(&rig._processes, "gated-bootstrap")),
        rig.a.leaf.clone(),
        fleet.clone(),
        None,
        0,
    );
    let store = log.sql.test_store();
    let registered = a
        .handle_served_request(
            &body(
                "register",
                json!({
                    "name":"Personal", "roots":[], "workspaceId":"wk-personal"
                }),
            ),
            ROUTE,
        )
        .await;
    assert!(
        matches!(registered, crate::HandlerOutcome::Response(_)),
        "{registered:?}"
    );
    store.begin_hub_enable(&"6c".repeat(16), A).unwrap();
    let image = plan(&store);
    assert_eq!(image.tables["project"][0]["rootless"], 1);
    assert!(transfer(&log, Some(&image), deadline()).await.unwrap());
    assert!(store.enumerate(None).unwrap().projects[0].rootless);
    assert!(store.verify().unwrap().ok);
}

#[tokio::test]
async fn catalog_default_install_bootstrap_passes_an_unadvertised_peer() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    for node in [&rig.a, &rig.b] {
        let tail = node.handler.hub_tail_task.lock().unwrap().take().unwrap();
        tail.abort();
        let _ = tail.await;
    }
    let fleet = Arc::new(Fleet::default());
    roster(&fleet, &rig, &[A, B]);
    let (_handler, log, _) = bootstrap(
        &rig,
        store(&rig._processes, "gated-default-bootstrap"),
        rig.a.leaf.clone(),
        fleet.clone(),
        None,
        0,
    );
    let store = log.sql.test_store();
    store.begin_hub_enable(&"6d".repeat(16), A).unwrap();
    let image = plan(&store);
    assert!(image
        .tables
        .contains_key(entorhinal_core::catalog_default_install::FLEET_TABLE));
    assert!(transfer(&log, Some(&image), deadline()).await.unwrap());
    assert_eq!(store.installed_hub_snapshot().unwrap(), image);
}
