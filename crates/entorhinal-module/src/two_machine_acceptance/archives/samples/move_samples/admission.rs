use super::*;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    fake_participant::FakeParticipant,
    liveness_bus::tests::{put, reconcile},
    participant_client::AgentRef,
};
use cortexkit_role_agent_data::busy::{BusyEntry, BusyState};

const SESSION: &str = "session-1";

struct BecameBusy(Arc<FakeParticipant>);

#[async_trait]
impl OperatorConfirmer for BecameBusy {
    async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
        self.0
            .set_busy(AgentRef::new("agent", AGENT), module_busy());
        Ok(())
    }
}

fn module_busy() -> BusyEntry {
    BusyEntry::new(BusyState::Busy).with_reason_code("delegated_work_open")
}

async fn refused(
    records: &mut MoveRecords,
    machine: &ArchiveMachine,
    to: &str,
    case: &str,
    code: &str,
) -> Value {
    let reply = records
        .call(case, machine, MOVE, move_request(to, case))
        .await;
    assert_eq!(reply["code"], code, "{case}: {reply}");
    reply
}

async fn busy(
    records: &mut MoveRecords,
    machine: &ArchiveMachine,
    case: &str,
    reason: &str,
) -> Value {
    let reply = refused(records, machine, B, case, "agent_busy").await;
    let refs = reply["detail"]["refs"].as_array().unwrap();
    assert_eq!(refs.len(), 1, "{reply}");
    assert_eq!(refs[0]["reason_code"], reason, "{reply}");
    refs[0].clone()
}

pub(super) async fn run() -> MoveRecords {
    let world = World::new().await;
    let mut a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let mut records = MoveRecords::default();

    let unknown = refused(
        &mut records,
        &a,
        "Unknown computer",
        "unknown-member",
        "unknown_member",
    )
    .await;
    assert_eq!(unknown["detail"]["to"], "Unknown computer");
    assert_eq!(unknown["detail"]["known"], json!(["Computer B"]));
    refused(
        &mut records,
        &a,
        A,
        "target-is-this-computer",
        "invalid_request",
    )
    .await;
    refused(&mut records, &b, A, "not-holder", "not_holder").await;

    let runner = a.participants["runner"].clone();
    let reference = AgentRef::new("session", SESSION);
    a.machine.store().apply_entry("fixture.bind", "{}", "fixture", None, |tx| {
        tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner) VALUES('session',?2,?1,'host',?2,'/project','host',700,'runner')", rusqlite::params![AGENT, SESSION])?;
        Ok(())
    }).unwrap();
    runner.hold(reference.clone());
    assert_eq!(
        busy(&mut records, &a, "liveness-unknown", "liveness_unknown").await["participant"],
        "agent.session_liveness"
    );
    {
        let mut liveness = a.machine.handler.liveness.lock().unwrap();
        reconcile(&mut liveness);
        liveness
            .bus
            .apply(put(SESSION, "host", SESSION, "active"))
            .unwrap();
    }
    assert_eq!(
        busy(&mut records, &a, "session-active", "session_active").await["participant"],
        "agent.session_liveness"
    );
    a.machine
        .handler
        .liveness
        .lock()
        .unwrap()
        .bus
        .apply(put(SESSION, "host", SESSION, "idle"))
        .unwrap();

    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/broca-busy-run-id-1201/running.json"
    ))
    .unwrap();
    let entry = fixture["result"]["refs"][0].clone();
    runner.set_busy(
        reference.clone(),
        serde_json::from_value(entry.clone()).unwrap(),
    );
    let running = busy(&mut records, &a, "participant-run-active", "run_active").await;
    assert_eq!(running["participant"], "runner");
    assert_eq!(running["detail"]["run_id"], entry["detail"]["run_id"]);
    runner.set_busy(reference.clone(), module_busy());
    assert_eq!(
        busy(
            &mut records,
            &a,
            "participant-custom-busy",
            "delegated_work_open"
        )
        .await["participant"],
        "runner"
    );
    runner.set_busy(reference, BusyEntry::new(BusyState::Idle));

    script(
        &a,
        "agent_data.describe",
        "unavailable",
        "Runner is not ready",
    );
    refused(
        &mut records,
        &a,
        B,
        "participant-unavailable",
        "participant_unavailable",
    )
    .await;
    for (error, case, code) in [
        (
            OperatorConfirmError::Declined,
            "operator-declined",
            "operator_declined",
        ),
        (
            OperatorConfirmError::PresenceUnavailable,
            "operator-presence-unavailable",
            "operator_presence_unavailable",
        ),
    ] {
        a.machine.handler.operator_confirmer =
            Arc::new(super::super::failures::Prompt::Refuse(error));
        refused(&mut records, &a, B, case, code).await;
    }
    a.machine.handler.operator_confirmer = Arc::new(BecameBusy(runner.clone()));
    assert_eq!(
        busy(
            &mut records,
            &a,
            "busy-after-confirmation",
            "delegated_work_open"
        )
        .await["participant"],
        "runner"
    );
    assert!(a.machine.store().list_agent_moves().unwrap().is_empty());
    assert!(b.machine.store().list_agent_moves().unwrap().is_empty());
    assert!(runner.frozen().is_empty());

    // Occupy all the other-agent slots without running unrelated transfers.
    a.machine.store().apply_entry("fixture.fill_move_slots", "{}", "fixture", None, |tx| {
        for n in 10..14 {
            tx.execute("INSERT INTO agent_move(cut_id,agent_id,side,peer,step,plan,record_version,seal_sent,attempts,created_at_ms,updated_at_ms) VALUES(?1,?2,'source',?3,'preparing','{}',0,0,0,700,700)", rusqlite::params![format!("{n:032x}"), format!("agent_{n:016x}"), B])?;
        }
        Ok(())
    }).unwrap();
    refused(&mut records, &a, B, "move-cap", "move_cap").await;
    assert_eq!(a.machine.store().list_agent_moves().unwrap().len(), 4);
    assert!(runner.frozen().is_empty());
    a.machine.handler.stop_hub_residence().await;
    refused(&mut records, &a, B, "hub-not-ready", "hub_not_ready").await;
    ArchiveMachine::close_all([a, b]).await;
    records
}
