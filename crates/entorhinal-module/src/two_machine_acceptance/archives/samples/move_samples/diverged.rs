use super::*;
use crate::{
    liveness_bus::tests::{put, reconcile},
    move_receiver::poll_hub,
    participant_client::{AgentRef, DivergedState},
};

pub(super) async fn run(state: &str, with_reason: bool) -> MoveRecords {
    let world = World::new().await;
    let a = world.machine(A, &["basal"]);
    let b = world.machine(B, &["basal"]);
    ready(&a, &b).await;
    let reference = AgentRef::new("agent", AGENT);
    let reason = "Automation 'Docs proposals' still exists here";
    let diverged = match state {
        "advanced" => DivergedState::Advanced,
        "unknown" => DivergedState::Unknown,
        _ => panic!("unsupported state {state}"),
    };
    if with_reason {
        b.participants["basal"].set_diverged_reason(reference, diverged, reason);
    } else {
        b.participants["basal"].set_diverged(reference, diverged);
    }
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move-for-diverged").await;
    a.drive_to(&cut, MoveStep::Published).await;
    b.participants["basal"].hold(AgentRef::new("agent", AGENT));
    let mut detail = json!({"module_id":"basal", "ref":AGENT, "state":state});
    if with_reason {
        detail["reason"] = json!(reason);
    }
    record_abort(&mut records, &a, &b, &cut, detail).await;
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn run_import_local_advanced(multiple_refs: bool) -> MoveRecords {
    const MESSAGE: &str =
        "The destination already has messages that aren't in the chat being moved.";
    const SESSION: &str = "session-1";
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let runner = &b.participants["runner"];
    let agent = AgentRef::new("agent", AGENT);
    runner.hold(agent.clone());
    runner.set_diverged(agent, DivergedState::AtCut);
    if multiple_refs {
        a.machine.store().apply_entry("fixture.bind", "{}", "fixture", None, |tx| {
            tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner) VALUES('session',?2,?1,'host',?2,'/project','host',700,'runner')", rusqlite::params![AGENT, SESSION])?;
            Ok(())
        }).unwrap();
        let session = AgentRef::new("session", SESSION);
        a.participants["runner"].hold(session.clone());
        runner.hold(session.clone());
        runner.set_diverged(session, DivergedState::AtCut);
        let mut liveness = a.machine.handler.liveness.lock().unwrap();
        reconcile(&mut liveness);
        liveness
            .bus
            .apply(put(SESSION, "host", SESSION, "idle"))
            .unwrap();
    }
    script(&b, "agent_data.import", "local_advanced", MESSAGE);

    let mut records = MoveRecords::default();
    let key = if multiple_refs {
        "move-for-import-local-advanced-no-ref"
    } else {
        "move-for-import-local-advanced"
    };
    let cut = start(&mut records, &a, key).await;
    a.drive_to(&cut, MoveStep::Published).await;
    let mut detail = json!({
        "module_id":"runner", "state":"advanced", "reason":MESSAGE,
        "op":"agent_data.import", "code":"local_advanced", "detail":null, "message":MESSAGE
    });
    if !multiple_refs {
        detail["ref"] = json!(AGENT);
    }
    record_abort(&mut records, &a, &b, &cut, detail).await;

    let calls = runner.wire_calls();
    let mut calls = calls
        .iter()
        .filter(|(op, _)| matches!(op.as_str(), "agent_data.diverged" | "agent_data.import"));
    assert_eq!(calls.next().unwrap().0, "agent_data.diverged");
    let (op, params) = calls.next().unwrap();
    assert_eq!(op, "agent_data.import");
    assert_eq!(
        params["refs"].as_array().unwrap().len(),
        if multiple_refs { 2 } else { 1 }
    );
    ArchiveMachine::close_all([a, b]).await;
    records
}

async fn record_abort(
    records: &mut MoveRecords,
    a: &ArchiveMachine,
    b: &ArchiveMachine,
    cut: &str,
    detail: Value,
) {
    progress::watched_move(b, cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(cut, MoveStep::Aborted).await;
    let receiver = status(
        records,
        "receiver-status-diverged",
        b,
        cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(receiver["reason"], "diverged");
    assert_eq!(receiver["detail"], detail);
    assert_eq!(receiver["side"], "receiver");
    listed(records, "receiver-moves-diverged", b, &receiver).await;

    progress::watched_move(a, cut, hub_moves::State::Aborted).await;
    a.drive_to(cut, MoveStep::Aborted).await;
    let source = status(records, "source-status-diverged", a, cut, MoveStep::Aborted).await;
    assert_eq!(source["reason"], "diverged");
    assert_eq!(source["detail"], detail);
    assert_eq!(source["side"], "source");
    listed(records, "source-moves-diverged", a, &source).await;
}
