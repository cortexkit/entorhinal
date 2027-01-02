use super::*;
use entorhinal_core::hub_join::JoinPlan;

#[tokio::test(start_paused = true)]
async fn hub_join_leaves_a_fonso_created_by_a_vouched_computer() {
    let world = World::unseeded();
    let (a, b) = fleet_before_vouches(&world).await;
    upgrade(&world, &b).await;
    eventually("A's vouch for B", async || {
        vouches(&world, &a).await.contains(&vouch(A, B))
    })
    .await;
    ArchiveMachine::close_all([b.machine]).await;
    a.register("pj-from-a").await;
    let c = Computer::new(&world, C, &[A]);
    c.machine.catch_up_catalog_log().await;
    let store = c.machine.machine.store();
    assert!(c.knows_fonso());
    assert!(store
        .hub_anchors()
        .unwrap()
        .iter()
        .all(|anchor| anchor.box_id != B));
    // The guest accepted the signed creation through A's vouch, not B's
    // separate residence delivery. The report must not carry B's Fonso.
    assert!(store
        .record_hub_kv(&format!("residence.{FONSO}"), 1, None, 700)
        .unwrap());
    let target_world = World::unseeded();
    let target = Computer::new(&target_world, A, &[]);
    let plan = JoinPlan::build(
        "target",
        store.capture_hub_join(true).unwrap(),
        target
            .machine
            .machine
            .store()
            .capture_hub_join(false)
            .unwrap(),
        C,
        "Guest",
        700,
    )
    .unwrap();
    assert_eq!(
        plan.report["staying"],
        json!([
            {"agent_id":FONSO,"name":"Bea","holder":B,"holder_name":"Studio B","place_from":"maker"}
        ])
    );
    assert!(plan.claims.is_empty());
    drop(store);
    ArchiveMachine::close_all([a.machine, c.machine, target.machine]).await;
}
