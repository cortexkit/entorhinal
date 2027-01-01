use super::*;
use crate::fake_door::Effect as DoorEffect;
use crate::log_client::TransportError;

fn door_steps(machine: &ArchiveMachine, cut: &str) -> Vec<&'static str> {
    machine
        .door
        .calls()
        .iter()
        .filter(|call| call.author == A && call.request.cut_id() == cut)
        .map(|call| call.request.op())
        .filter(|op| matches!(*op, "cut.handoff" | "cut.abort" | "cut.release"))
        .collect()
}

async fn run(records: &mut MoveRecords, code: &str, restart_after_abort: bool, accepted: bool) {
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let cut = start(records, &a, code).await;
    a.drive_to(&cut, MoveStep::Published).await;
    progress::hand_over(&a, &b, &cut).await;
    b.drive_to(&cut, MoveStep::Done).await;
    progress::watched_move(&a, &cut, hub_moves::State::Activated).await;
    a.door
        .script("cut.handoff", DoorEffect::Refuse(code.into()));
    if restart_after_abort {
        a.door.script(
            "cut.release",
            DoorEffect::FailBefore(TransportError::Unavailable),
        );
        a.tick(&cut).await;
        assert_eq!(a.row(&cut).step, MoveStep::Releasing);
        assert_eq!(
            door_steps(&a, &cut),
            ["cut.handoff", "cut.abort", "cut.release"]
        );
        // Reopen the store before the new Source reads its checkpoint. The
        // door must see release again, not a second handoff or a second abort.
        let mut slot = a.machine.handler.store.lock().unwrap();
        drop(slot.take());
        *slot = Some(RegistryStore::open(&a.machine.descriptor).unwrap());
    }
    if accepted {
        a.drive_to(&cut, MoveStep::Released).await;
        let expected = if restart_after_abort {
            vec!["cut.handoff", "cut.abort", "cut.release", "cut.release"]
        } else {
            vec!["cut.handoff", "cut.abort", "cut.release"]
        };
        assert_eq!(door_steps(&a, &cut), expected);
        let view = status(
            records,
            "status-released-with-kept-copy",
            &a,
            &cut,
            MoveStep::Released,
        )
        .await;
        assert_eq!(view["kept_chat_copy"]["message"], "Archive me lives on Computer B now. Computer A kept its own copy of the chats, because it had changed.");
        listed(records, "moves-released-with-kept-copy", &a, &view).await;
        assert!(a.participants["runner"].frozen().is_empty());
        claim_ready(&b, "held_here").await;
    } else {
        a.door
            .script("cut.handoff", DoorEffect::Refuse(code.into()));
        a.tick(&cut).await;
        a.tick(&cut).await;
        assert_eq!(door_steps(&a, &cut), ["cut.handoff", "cut.handoff"]);
        assert_eq!(a.row(&cut).step, MoveStep::Releasing);
        assert!(a.row(&cut).plan["_source"].get("keep_copy").is_none());
    }
    ArchiveMachine::close_all([a, b]).await;
}

pub(super) async fn record() -> MoveRecords {
    let mut records = MoveRecords::default();
    Box::pin(run(&mut records, "cut_end_mismatch", true, true)).await;
    records
}

#[tokio::test]
async fn keep_copy_final_handoff_refusals_end_a_move_but_other_codes_retry() {
    let mut records = MoveRecords::default();
    for (code, restart) in [
        ("cut_end_mismatch", true),
        ("cut_digest_mismatch", false),
        ("cut_pending_handoff", false),
    ] {
        Box::pin(run(&mut records, code, restart, true)).await;
    }
    Box::pin(run(&mut records, "cut_stream_unknown", false, false)).await;
}
