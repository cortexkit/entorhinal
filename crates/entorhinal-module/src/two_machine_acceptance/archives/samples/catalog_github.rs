use super::{project_unplace::advertise, *};
use crate::catalog_agent::tests::install_target::configure_github_skill_consumer;
use crate::served_vectors::published_file;
use crate::tool_provider::tests::module_result;
use entorhinal_core::catalog_install_target::{CUTOVER, INSTALL_SET, SET_OP};
use entorhinal_core::catalog_pin_source::SHARED_OP;

#[tokio::test]
async fn github_skills_shared_gate_refuses_then_replays() {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let mut a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    configure_github_skill_consumer(a.machine.hub_handler());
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
    let baseline_ops = [CUTOVER, INSTALL_SET, SET_OP];
    let new_ops = [CUTOVER, SHARED_OP, INSTALL_SET, SET_OP];
    advertise(&world, &a, &new_ops).await;
    advertise(&world, &b, &[SHARED_OP, INSTALL_SET, SET_OP]).await;
    let source = a.machine.store();
    let generation = source.generation().unwrap();
    let add = json!({"request_key":"github-gate","add":[{"name":"github:cortexkit/skills#board-usage","commit":"0123456789abcdef0123456789abcdef01234567","content_sha256":"abcdefff".repeat(8)}]});
    let review = module_result(a.call(DIRECT, SET_OP, add.clone()).await);
    assert_eq!(review["state"], "review");
    let mut approve = add;
    approve["approve"] = json!({"review_digest":review["review_digest"]});
    let before_cutover = a.call(DIRECT, SET_OP, approve.clone()).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = before_cutover else {
        panic!("expected a fleet cutover refusal, got {before_cutover:?}");
    };
    assert_eq!(code, "peer_build_too_old");
    assert_eq!(detail["op"], CUTOVER);
    assert_eq!(detail["computers"], json!([B]));
    assert_eq!(source.generation().unwrap(), generation);

    advertise(&world, &b, &baseline_ops).await;
    let gated = a.call(DIRECT, SET_OP, approve.clone()).await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        detail,
        message,
    } = gated
    else {
        panic!("expected a fleet refusal, got {gated:?}");
    };
    assert_eq!(code, "peer_build_too_old");
    assert_eq!(detail["op"], SHARED_OP);
    assert_eq!(detail["computers"].as_array().unwrap().len(), 1);
    assert_eq!(source.generation().unwrap(), generation);
    assert!(source
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
    published_file(
        "catalog-github-skills-v1",
        "fleet-gate.json",
        vec![format!(
            "  {}",
            json!({
                "case":"older_peer", "request_bytes":json!({"method":SET_OP,"params":approve}).to_string(),
                "error":{"code":code,"detail":detail,"message":message},
            })
        )],
    );

    advertise(&world, &b, &new_ops).await;
    assert!(matches!(
        a.call(DIRECT, SET_OP, approve).await,
        HandlerOutcome::Response(_)
    ));
    b.catch_up_catalog_log().await;
    let target = b.machine.store();
    let selected = source.catalog_install_selection().unwrap();
    assert_eq!(selected, target.catalog_install_selection().unwrap());
    for store in [&source, &target] {
        assert!(store.verify().unwrap().ok);
        assert!(store.rebuild().unwrap().replay.ok);
        assert_eq!(store.catalog_install_selection().unwrap(), selected);
    }
    drop((source, target));
    ArchiveMachine::close_all([a, b]).await;
}
