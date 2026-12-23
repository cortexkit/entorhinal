use super::*;
use crate::{
    hub_moves,
    move_receiver::{poll_hub, Receiver},
    participant_client::AgentRef,
};
use entorhinal_core::move_store::{AgentMove, MoveSide};

pub(super) const CUT: &str = "11223344556677889900aabbccddeeff";

pub(super) struct ReapedMove {
    world: World,
    receiver: ArchiveMachine,
    staged_revision: u64,
}

impl ReapedMove {
    pub(super) async fn pick_up() -> (World, ArchiveMachine, ArchiveMachine) {
        let world = World::new().await;
        let source = world.machine(A, &["runner"]);
        let receiver = world.machine(B, &["runner"]);
        source.machine.store().insert_agent_move(&AgentMove {
            cut_id: CUT.into(), agent_id: AGENT.into(), side: MoveSide::Source, peer: B.into(),
            step: MoveStep::Preparing,
            plan: json!({"agent_id":AGENT,"from":A,"to":B,"claim_version":1,"hub_gen":1,
                "participants":[{"module_id":"runner","external":[],"refs":[{"ref_kind":"agent","ref":AGENT}]}]}),
            request_body: None, record_version: 0, claim_version: Some(1), claim_take_body: None,
            claim_take_version: None, claim_landed_version: None, seal_sent: false, abort_requested: None,
            hold: None, cut_accept: None, reason: None, detail: None, request_key: None,
            attempts: 0, activated_at_ms: None, created_at_ms: 700, updated_at_ms: 700,
            kind: None, archive_id: None, protection_ticket: None,
        }).unwrap();
        source.drive_to(CUT, MoveStep::Published).await;
        receiver.residence_caught_up().await;
        poll_hub(&receiver.worker(), &receiver.hub).await.unwrap();
        (world, source, receiver)
    }

    async fn new() -> Self {
        let (world, source, receiver) = Self::pick_up().await;
        receiver.drive_to(CUT, MoveStep::Staged).await;
        let staged = receiver
            .read_watched(CUT, || receiver.hub.watched_move(CUT))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(staged.body.state, hub_moves::State::Staged);

        receiver.machine.handler.stop_hub_residence().await;
        source
            .machine
            .store()
            .request_agent_move_abort(CUT, 700)
            .unwrap();
        source.drive_to(CUT, MoveStep::Aborted).await;
        let aborted = source
            .read_watched(CUT, || source.hub.watched_move(CUT))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(aborted.body.state, hub_moves::State::Aborted);
        source
            .hub
            .reap_move(&aborted, true, 700 + hub_moves::HOUR)
            .await
            .unwrap();
        source.residence_caught_up().await;
        let deleted = source
            .machine
            .store()
            .hub_kv_cached(&hub_moves::move_key(CUT))
            .unwrap()
            .unwrap();
        assert!(deleted.body.is_none() && !deleted.integrity_failed);

        let staged_revision = staged.revision;
        let result = Self {
            world,
            receiver,
            staged_revision,
        };
        result.assert_still_staged(MoveStep::Staged);
        ArchiveMachine::close_all([source]).await;
        result
    }

    async fn close(self) {
        ArchiveMachine::close_all([self.receiver]).await;
    }

    async fn reconnect(&mut self) {
        self.receiver.restart_residence_with_latest();
        self.receiver.residence_caught_up().await;
        let cached = self
            .receiver
            .machine
            .store()
            .hub_kv_cached(&hub_moves::move_key(CUT))
            .unwrap()
            .unwrap();
        // The latest-only replay delivered the tombstone, not the terminal Put.
        assert!(cached.integrity_failed);
        assert_eq!(cached.accepted_revision, Some(self.staged_revision));
        assert_eq!(cached.body.unwrap()["state"], "staged");
    }

    async fn tick(&self) {
        let handler = &self.receiver.machine.handler;
        Receiver::new(self.receiver.worker(), CUT.into(), handler.liveness.clone())
            .tick()
            .await
            .unwrap();
    }

    fn assert_still_staged(&self, step: MoveStep) {
        assert_eq!(self.receiver.row(CUT).step, step);
        let participant = &self.receiver.participants["runner"];
        assert!(participant
            .staged()
            .contains(&AgentRef::new("agent", AGENT)));
        assert!(!participant
            .wire_calls()
            .iter()
            .any(|(op, _)| op == "agent_data.abort"));
    }
}

#[tokio::test]
async fn move_record_gone_setup_waits_for_the_move_watch_after_a_hold() {
    let (world, source, receiver) = ReapedMove::pick_up().await;
    let key = hub_moves::move_key(CUT);
    let store = receiver.machine.store();
    let cached = store.hub_kv_cached(&key).unwrap().unwrap();
    let bytes = cached.value.unwrap();
    let revision = world.broker.head() as u64 + 1;
    // Let SQLite see the next revision of the published move before its watch does.
    assert!(store
        .record_hub_kv(&key, revision, Some((&bytes, cached.body.as_ref())), 700)
        .unwrap());
    drop(store);
    assert!(receiver.hub.ready());

    let (waiting, resume) = receiver.gates.hold("move.catch_up");
    let mut drive = Box::pin(receiver.drive_to(CUT, MoveStep::Staged));
    tokio::select! {
        () = &mut drive => panic!("receiver staged before its move watch caught up"),
        result = waiting => result.unwrap(),
    }
    let held = receiver.row(CUT);
    assert_eq!(held.step, MoveStep::PickedUp);
    assert_eq!(held.hold.unwrap()["code"], "hub_not_ready");

    resume.send(()).unwrap();
    assert_eq!(
        world.broker.write(&key, cached.revision, bytes).unwrap(),
        revision
    );
    drive.await;
    assert_eq!(receiver.row(CUT).step, MoveStep::Staged);
    ArchiveMachine::close_all([source, receiver]).await;
}

#[tokio::test]
async fn move_record_gone_reconnect_cleans_up_staging_after_a_refused_tombstone() {
    let mut f = ReapedMove::new().await;
    f.reconnect().await;
    f.tick().await;
    let row = f.receiver.row(CUT);
    assert_eq!(row.step, MoveStep::Aborted, "hold: {:?}", row.hold);
    assert_eq!(row.reason.as_deref(), Some("move_record_gone"));
    assert!(f.receiver.participants["runner"].staged().is_empty());
    assert!(f.receiver.door.calls().iter().any(|call| {
        call.author == B && call.request.op() == "cut.abort" && call.request.cut_id() == CUT
    }));
    f.close().await;
}

#[tokio::test]
async fn move_record_gone_holds_until_residence_catches_up() {
    let mut f = ReapedMove::new().await;
    let (entered, resume) = f.world.broker.caught_up_delivery.hold(B);
    f.receiver.restart_residence_with_latest();
    entered.await.unwrap();
    assert!(!f.receiver.hub.ready());
    f.tick().await;
    f.assert_still_staged(MoveStep::Staged);
    assert_eq!(f.receiver.row(CUT).hold.unwrap()["code"], "hub_not_ready");
    resume.send(()).unwrap();
    f.receiver.residence_caught_up().await;
    f.close().await;
}

#[tokio::test]
async fn move_record_gone_holds_at_claimed_even_with_residence_elsewhere() {
    let mut f = ReapedMove::new().await;
    let mut row = f.receiver.row(CUT);
    // Isolate the local claim checkpoint from the separate residence-holder guard.
    row.step = MoveStep::Claimed;
    f.receiver
        .machine
        .store()
        .checkpoint_agent_move(&row, false)
        .unwrap();
    f.reconnect().await;
    f.tick().await;
    f.assert_still_staged(MoveStep::Claimed);
    assert_eq!(f.receiver.row(CUT).hold.unwrap()["code"], "record_invalid");
    f.close().await;
}

#[tokio::test]
async fn move_record_gone_holds_when_this_computer_is_the_verified_holder() {
    let mut f = ReapedMove::new().await;
    f.world
        .broker
        .put_residence(
            &f.world.keys,
            1,
            json!({
                "v":1,"writer":A,"holder":B,"gen":2,"forced":false
            }),
        )
        .await;
    f.reconnect().await;
    assert_eq!(
        f.receiver
            .read_watched(AGENT, || f.receiver.hub.move_origin(AGENT))
            .await
            .unwrap(),
        (2, B.into())
    );
    f.tick().await;
    f.assert_still_staged(MoveStep::Staged);
    assert_eq!(f.receiver.row(CUT).hold.unwrap()["code"], "record_invalid");
    f.close().await;
}

#[tokio::test]
async fn move_record_gone_holds_when_a_leader_read_fails() {
    let mut f = ReapedMove::new().await;
    f.reconnect().await;
    let failure = &f.world.broker.fail_fence;
    *failure.lock().unwrap() = Some((B, format!("residence.{AGENT}")));
    f.tick().await;
    assert!(
        failure.lock().unwrap().is_none(),
        "leader fault was not reached"
    );
    f.assert_still_staged(MoveStep::Staged);
    assert_eq!(f.receiver.row(CUT).hold.unwrap()["code"], "record_invalid");
    f.close().await;
}
