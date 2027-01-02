use super::*;

#[tokio::test]
async fn hub_join_first_place_after_readmission_repairs_only_the_missing_key() {
    Box::pin(first_places_after_readmission()).await;
}

async fn first_places_after_readmission() {
    let Some(rig) = IdentityRig::new().await else {
        return;
    };
    let missing = "agent_0000000000000051";
    let claimed = "agent_0000000000000052";
    // Both log entries landed, but the creating computer stopped before
    // publishing either residence. It returns under a new episode.
    for (number, name, sequence) in [(0x51, "Willow", 1), (0x52, "Moss", 2)] {
        AgentOperation::create(number, name.into())
            .plan(&rig.a)
            .append()
            .await
            .unwrap();
        for node in [&rig.a, &rig.b] {
            within(through(&node.handler, sequence)).await;
        }
    }
    readmit_reclaim_owner(&rig).await;

    let winner = record(B, B, 2, true);
    let winning_revision = put(&rig, claimed, 0, B, winner.clone()).await;
    for node in [&rig.a, &rig.b] {
        residence(node, Arc::new(Image(HashMap::new())));
    }

    let key = format!("residence.{missing}");
    let attempt = format!("auto_first_place:{missing}:2");
    let store = store_of(&rig.a.handler);
    tokio::time::timeout(
        Duration::from_secs(15),
        until(|| {
            store
                .hub_attempt(&attempt)
                .unwrap()
                .is_some_and(|attempt| attempt.outcome.is_some())
        }),
    )
    .await
    .expect("missing first residence was not repaired");
    assert_eq!(
        store.hub_attempt(&attempt).unwrap().unwrap().write.expected,
        0
    );
    let revision = rig.kv.entry(&key).await.unwrap().unwrap().revision;
    let accepted = applied(&rig.b, missing, revision).await;
    assert_eq!(accepted.accepted_revision, Some(revision));
    assert_eq!(
        accepted.body,
        Some(json!({"v":1,"holder":A,"holder_ep":2,"gen":2,"writer":A,"forced":true}))
    );
    assert_eq!(
        applied(&rig.a, claimed, winning_revision).await.body,
        Some(winner)
    );
    assert_eq!(
        rig.kv
            .entry(format!("residence.{claimed}"))
            .await
            .unwrap()
            .unwrap()
            .revision,
        winning_revision
    );
    assert!(store
        .hub_attempt(&format!("auto_first_place:{claimed}:2"))
        .unwrap()
        .is_none());
}
