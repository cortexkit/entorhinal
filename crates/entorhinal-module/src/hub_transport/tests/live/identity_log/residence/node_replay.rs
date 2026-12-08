use super::*;

#[tokio::test]
async fn hub_residence_retries_a_late_starters_node_replay_on_membership_commit() {
    let Some(rig) = within_step("start node replay rig", IdentityRig::new()).await else {
        return;
    };
    let key = crate::hub_moves::node_key(B);
    let signed = within_step(
        "sign B's node record",
        fleet_record::prepare(
            &ClaustrumCredentialResolver::with_target(rig.keys.clone(), 0),
            rig.keys.as_ref(),
            &Header {
                kind: "node".into(),
                key: key.clone(),
                writer: B.into(),
                writer_ep: 0,
                entry_id: hub_write::new_op_id().unwrap(),
            },
            &json!(crate::hub_moves::Node {
                v: 1,
                box_id: B.into(),
                participants: vec![],
                engram_hub_cuts: true,
                shared_ops: None,
                install_pin_digest: None,
                install_incarnation_digest: None,
                install_trust_waiting: None,
                written_at: 700,
            }),
        ),
    )
    .await
    .unwrap();
    let revision = within_step(
        "publish B's node before A starts",
        rig.kv.put(&key, signed.into_bytes().into()),
    )
    .await
    .unwrap();

    // The bus client caches hub credentials process-wide by module id.
    let module = "entorhinal_node_replay";
    let (_issuer, connector) = within_step(
        "start the node replay credential issuer",
        super::super::super::watch_credentials::start_with_hub(
            &rig._processes.dir,
            rig.hub_port,
            A,
            module,
            None,
            None,
        ),
    )
    .await;
    let Node {
        handler: old,
        leaf,
        log,
    } = rig.a;
    within_step(
        "stop A's original identity tail",
        crate::tests::stop_catch_up(&old),
    )
    .await;
    drop((old, log));
    let a = handler(store(&rig._processes, "late-box-a"), A);
    let (entered, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *leaf.head_gate.lock().unwrap() = Some((entered, released));
    let log = activate(&a, leaf, &rig.keys);
    within_step("reach A's startup membership head gate", waiting)
        .await
        .unwrap();

    // The membership commit must re-drive the held node without a new KV
    // message or the periodic fallback retry.
    a.health
        .park_residence_periodic_retry
        .store(true, Ordering::Relaxed);
    let hub = Hub::new(connector, a.health.clone());
    hub.activate();
    within_step(
        "connect node replay test to its hub",
        hub.connect_hub(module),
    )
    .await
    .unwrap();
    let residence = a
        .activate_hub_residence(
            log.clone(),
            hub.residence_watch(),
            Arc::new(Image::default()),
        )
        .unwrap();
    within_step(
        "receive A's initial residence KV CaughtUp",
        residence.wait_for_kv_watch_caught_up(),
    )
    .await;
    assert!(!log.membership_ready());
    let row = store_of(&a).hub_kv_cached(&key).unwrap();
    assert!(
        residence.kv_delivery_held(&key),
        "A reached CaughtUp without holding B's replayed node {key}: {row:?}"
    );
    assert!(row.is_none());

    // Residence resyncs whereabouts after handling the ready membership
    // commit, even if none of its held deliveries were retried.
    let resynced = a.watches.where_resync_event().notified();
    tokio::pin!(resynced);
    resynced.as_mut().enable();
    release.send(()).unwrap();
    within_step("finish residence's membership-commit retry", resynced).await;
    let row = store_of(&a).hub_kv_cached(&key).unwrap();
    assert_eq!(
        row.and_then(|cached| cached.accepted_revision),
        Some(revision)
    );
    let node = within_step("read B's verified node", residence.watched_node(B))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(node.box_id, B);
    within_step("stop A's store tasks", crate::tests::stop_store_tasks(&a)).await;
    within_step(
        "stop B's store tasks",
        crate::tests::stop_store_tasks(&rig.b.handler),
    )
    .await;
}
