use super::*;

#[tokio::test]
async fn hub_residence_retries_a_late_starters_node_replay_on_membership_commit() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let key = crate::hub_moves::node_key(B);
    let signed = fleet_record::prepare(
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
            written_at: 700,
        }),
    )
    .await
    .unwrap();
    let revision = rig.kv.put(&key, signed.into_bytes().into()).await.unwrap();

    let (_issuer, connector) =
        super::super::super::watch_credentials::start(&rig._processes.dir, rig.hub_port, A).await;
    let Node {
        handler: old,
        leaf,
        log,
    } = rig.a;
    crate::tests::stop_catch_up(&old).await;
    drop((old, log));
    let a = handler(store(&rig._processes, "late-box-a"), A);
    let (entered, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *leaf.head_gate.lock().unwrap() = Some((entered, released));
    let log = activate(&a, leaf, &rig.keys);
    waiting.await.unwrap();

    // The membership commit must re-drive the held node without a new KV
    // message or the periodic fallback retry.
    a.health
        .park_residence_periodic_retry
        .store(true, Ordering::Relaxed);
    let hub = Hub::new(connector, a.health.clone());
    hub.activate();
    let (feed, node_processed) = observe_replayed_node(&hub);
    let residence = a
        .activate_hub_residence(log.clone(), feed, Arc::new(Image::default()))
        .unwrap();
    residence.wait_for_kv_watch_caught_up().await;
    node_processed.await.unwrap();
    assert!(!log.membership_ready());
    let row = store_of(&a).hub_kv_cached(&key).unwrap();
    assert!(
        residence.kv_delivery_held(&key),
        "node was not held: {row:?}"
    );
    assert!(row.is_none());

    // Residence resyncs whereabouts after handling the ready membership
    // commit, even if none of its held deliveries were retried.
    let resynced = a.watches.where_resync_event().notified();
    tokio::pin!(resynced);
    resynced.as_mut().enable();
    release.send(()).unwrap();
    resynced.await;
    let row = store_of(&a).hub_kv_cached(&key).unwrap();
    assert_eq!(
        row.and_then(|cached| cached.accepted_revision),
        Some(revision)
    );
    assert_eq!(residence.watched_node(B).await.unwrap().unwrap().box_id, B);
    crate::tests::stop_store_tasks(&a).await;
}

fn observe_replayed_node(hub: &Arc<Hub>) -> (Feed<KvDelivery>, oneshot::Receiver<()>) {
    let (processed, node_processed) = oneshot::channel();
    let mut source = Some(hub.residence_watch());
    let mut processed = Some(processed);
    let feed = crate::hub_transport::test_kv_feed(hub.health.clone(), move || {
        futures_util::stream::unfold(
            (source.take().unwrap(), processed.take(), false, false),
            |(mut source, mut processed, delivered_node, mut caught_up)| async move {
                // A snapshot marker is not a per-key barrier. Signal once the
                // watch asks for another event after handling the node itself.
                if let Some(processed) = processed.take_if(|_| delivered_node) {
                    if caught_up {
                        eprintln!(
                            "production residence snapshot marker preceded the existing node"
                        );
                    }
                    processed.send(()).unwrap();
                }
                let (revision, item) = loop {
                    match source.next_event().await {
                        FeedEvent::Connected => {}
                        FeedEvent::Item(item @ KvDelivery::CaughtUp) => {
                            caught_up = true;
                            break (0, item);
                        }
                        FeedEvent::Item(KvDelivery::Entry(entry)) => {
                            break (entry.revision, KvDelivery::Entry(entry));
                        }
                        _ => panic!("production residence feed disconnected during replay"),
                    }
                };
                let delivered_node = matches!(&item, KvDelivery::Entry(entry) if entry.key == crate::hub_moves::node_key(B));
                Some((
                    (revision, item),
                    (source, processed, delivered_node, caught_up),
                ))
            },
        )
    });
    (feed, node_processed)
}
