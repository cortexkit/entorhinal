use super::*;
use crate::restore_cli::fleet_fixtures as test_support;
use cortexkit_restore::{
    answer::AnswerResult,
    call::{Call, CallKind},
    folder::Handoff,
};

#[tokio::test]
async fn joined_restore_own_snapshot_starts_at_its_saved_prefix_and_respects_removal() {
    let Some(mut rig) = IdentityRig::new_with_members(&[A, B]).await else {
        return;
    };
    configure(&rig, Arc::default()).await;
    let moved = append_create(&rig, &rig.a, AgentOperation::create(1, "Moved".into())).await;
    let retired = append_create(&rig, &rig.a, AgentOperation::create(2, "Retired".into())).await;
    let original_claim = claim(&rig, &moved, 0, A, record(A, A, 1, false)).await;
    let original = store_of(&rig.a.handler);
    assert_eq!(
        original.check_store_origin(Some(A), 10).unwrap().as_deref(),
        Some(A)
    );
    let root = original.store_folder().join("restore-test");
    let target = root.join("replacement-store");
    let folder = root.join("backup");
    let undo = root.join("undo");
    let mut step = test_support::snapshot_step(
        &folder,
        &undo,
        &target,
        &original.store_folder().join("store.db"),
        Some(A),
        Phase::Place,
    );
    let mut handoff = Handoff::open(&folder, crate::MODULE_ID).unwrap();
    handoff.this_computer = true;
    handoff.write(&folder).unwrap();
    step.document_sha256 = Some(
        Handoff::open(&folder, crate::MODULE_ID)
            .unwrap()
            .document_sha256()
            .unwrap(),
    );

    claim(&rig, &moved, original_claim, A, record(A, B, 2, false)).await;
    let retirement = AgentOperation {
        method: "agent.dispose",
        params: json!({"agent_id":retired, "request_key":"restore-own-retire"}),
        time: 750,
        new_id: None,
    };
    let end = retirement
        .plan(&rig.a)
        .append()
        .await
        .unwrap()
        .position
        .unwrap();
    within(through(&rig.b.handler, end)).await;
    let mut reply = fixtures::reply(RUN, step, None, true, vec![]);
    let plan = reply.plan.as_mut().unwrap();
    plan.here.machine_id = A.into();
    plan.this_computer = true;
    reply.plan_sha256 = Some(plan.canonical_digest().unwrap());
    let run = fixtures::TestRun(std::sync::Mutex::new(reply));
    let place = Call {
        kind: CallKind::TakeOver {
            folder,
            replace: false,
        },
        run: Some(RUN.into()),
        json: true,
    };
    let mut output = Vec::new();
    let exit = crate::restore_cli::write_call(&place, None, &run, None, &mut output)
        .await
        .unwrap();
    let placed = cortexkit_restore::answer::read_lines(output.as_slice(), &place, exit)
        .unwrap()
        .answer;
    assert_eq!(placed.result, AnswerResult::Placed, "{placed:?}");
    assert!(
        !target.join("restored.json").exists(),
        "this placement should use ordinary fleet startup"
    );
    let restored = RegistryStore::open(&test_support::descriptor_like(
        &original.store_folder().join("store.db"),
        &target,
    ))
    .unwrap();
    assert_eq!(
        restored.restore_fleet().unwrap().id,
        original.restore_fleet().unwrap().id
    );
    assert_eq!(restored.restore_fleet().unwrap().origin.as_deref(), Some(A));
    let initial = restored
        .identity_log_status()
        .unwrap()
        .last_applied_position;
    assert!(initial < BASE + end as i64);
    let restored_handler = ProjectsHandler::with_runtime(A.into(), || 800);
    *restored_handler.store.lock().unwrap() = Some(restored.clone());
    let log = activate_with_members(&restored_handler, rig.a.leaf.clone(), &rig.keys, &[A, B]);
    let restored_node = Node {
        handler: restored_handler,
        leaf: rig.a.leaf.clone(),
        log,
    };
    residence(&restored_node, Arc::default());
    within(through(&restored_node.handler, end)).await;
    until(|| restored_node.handler.residence().unwrap().ready()).await;
    let service = restored_node.handler.residence().unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);
    let (claim, _) = service
        .restore_claim(&moved, deadline)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.computer(), Some(B));
    assert!(restored
        .agent_row(&retired)
        .unwrap()
        .unwrap()
        .gone()
        .is_some());

    remove_lost_member(&rig).await;
    let end = rig.stream.info().await.unwrap().state.last_sequence;
    within(through(&restored_node.handler, end)).await;
    assert!(
        restored_node
            .log
            .writer_episode(Instant::now() + Duration::from_secs(5))
            .await
            .is_err(),
        "the restored computer must not silently rejoin after its removal"
    );
}
