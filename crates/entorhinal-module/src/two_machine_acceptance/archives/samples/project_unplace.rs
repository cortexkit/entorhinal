use super::*;
use crate::{
    fleet_record::{self, Header, UnverifiedRecord},
    hub_write::Transport,
    served_vectors::refusal,
    tool_provider::tests::response_body,
};
use entorhinal_core::UNPLACE_PROJECT_OP;

const METHOD: &str = "assign_workspace";

pub(super) async fn advertise(world: &World, machine: &ArchiveMachine, ops: &[&str]) {
    let computer = machine.box_id;
    let key = hub_moves::node_key(computer);
    let transport = LinkTransport(
        world.broker.clone(),
        machine.machine.handler.health.clone(),
        computer,
    );
    let current = transport
        .kv_entry(&key, Instant::now() + std::time::Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    let record = UnverifiedRecord::parse(&key, &current.value.unwrap()).unwrap();
    let bytes = fleet_record::prepare(
        &signer(&world.keys),
        world.keys.as_ref(),
        &Header {
            kind: "node".into(),
            key: key.clone(),
            writer: computer.into(),
            writer_ep: record.header().writer_ep,
            entry_id: format!("{:032x}", current.revision + 1),
        },
        &json!(hub_moves::Node {
            v: 1,
            box_id: computer.into(),
            participants: vec![],
            engram_hub_cuts: false,
            shared_ops: Some(ops.iter().map(|op| (*op).into()).collect()),
            install_pin_digest: None,
            install_incarnation_digest: None,
            install_trust_waiting: None,
            written_at: 700,
        }),
    )
    .await
    .unwrap();
    world
        .broker
        .write(&key, current.revision, bytes.into_bytes())
        .unwrap();
}

/// Prove an older peer blocks the served write until it advertises support.
/// Return the older-peer refusal for the published sample.
pub(crate) async fn unplace_project_fleet_outcome(params: Value) -> HandlerOutcome {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    for machine in [&a, &b] {
        let store = machine.machine.store();
        // The archive fixture seeds these rows directly. Remove them so the
        // store can be rebuilt entirely from its journal.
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
    let project = params["projectId"].as_str().unwrap().to_owned();
    response_body(
        a.call(
            DIRECT,
            "placement.backfill",
            json!({"requestKey":"history"}),
        )
        .await,
    );
    response_body(a.call(DIRECT, "register", json!({"projectId":project,"name":"Field Notes","workspaceId":"wk-studio","requestKey":"place"})).await);
    b.catch_up_catalog_log().await;
    let a_store = a.machine.store();
    let b_store = b.machine.store();
    let generation = a_store.generation().unwrap();

    advertise(&world, &b, &[entorhinal_core::agent::SET_SUPERVISOR_OP]).await;
    let old_peer = a.call(DIRECT, METHOD, params.clone()).await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = &old_peer else {
        panic!("expected a fleet refusal, got {old_peer:?}");
    };
    assert_eq!(code, "fleet_not_ready", "{detail:?}");
    assert_eq!(detail["computers"].as_array().unwrap().len(), 1);
    assert_eq!(a_store.generation().unwrap(), generation);
    b.catch_up_catalog_log().await;
    for store in [&a_store, &b_store] {
        assert_eq!(
            store.enumerate(None).unwrap().projects[0]
                .workspace_id
                .as_deref(),
            Some("wk-studio")
        );
    }

    advertise(&world, &b, &[UNPLACE_PROJECT_OP]).await;
    let success = a.call(DIRECT, METHOD, params).await;
    if !matches!(success, HandlerOutcome::Response(_)) {
        panic!("the upgraded fleet refused: {}", refusal(success));
    }
    b.catch_up_catalog_log().await;
    for store in [&a_store, &b_store] {
        assert_eq!(
            store.enumerate(None).unwrap().projects[0].workspace_id,
            None
        );
        let facts = store
            .placement_read(Default::default(), "fixture")
            .unwrap()
            .facts;
        assert_eq!(facts.len(), 2);
        assert_eq!(facts[1].project_id, project);
        assert_eq!(facts[1].workspace_id, None);
        let journal = store.journal_tail(0, 100).unwrap();
        assert!(journal
            .entries
            .iter()
            .any(|row| row.op == UNPLACE_PROJECT_OP));
        let verified = store.verify().unwrap();
        assert!(verified.ok, "{verified:?}");
        let rebuilt = store.rebuild().unwrap();
        assert!(rebuilt.replay.ok, "{rebuilt:?}");
        assert_eq!(
            store.enumerate(None).unwrap().projects[0].workspace_id,
            None
        );
        assert_eq!(
            store
                .placement_read(Default::default(), "fixture")
                .unwrap()
                .facts,
            facts
        );
    }
    drop((a_store, b_store));
    ArchiveMachine::close_all([a, b]).await;
    old_peer
}
