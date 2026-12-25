use super::*;
use crate::{
    agent_ops::{tests::Yes, OperatorConfirmError},
    move_receiver::poll_hub,
    watches,
};
use std::{pin::Pin, time::Duration};

const HOLD_MESSAGE: &str = "Runner is still indexing the session";

struct WhereWire {
    sent: mpsc::UnboundedSender<Vec<u8>>,
    closed: tokio::sync::Notify,
}

#[async_trait]
impl WatchTransport for WhereWire {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        self.sent.send(body).unwrap();
        Ok(())
    }

    async fn ended(&self) {
        self.closed.notified().await;
    }
}

struct WhereWatch<'a> {
    task: Pin<Box<dyn Future<Output = HandlerOutcome> + 'a>>,
    sent: mpsc::UnboundedReceiver<Vec<u8>>,
    frames: Vec<Value>,
    last_seq: Option<u64>,
}

impl<'a> WhereWatch<'a> {
    fn new(
        machine: &'a ArchiveMachine,
        request: &'a [u8],
        wire: &'a WhereWire,
        sent: mpsc::UnboundedReceiver<Vec<u8>>,
    ) -> Self {
        Self {
            task: Box::pin(machine.machine.handler.serve_watch(wire, request, DIRECT)),
            sent,
            frames: vec![],
            last_seq: None,
        }
    }

    async fn observe(&mut self, checkpoint: &str) {
        // The driver and broker have settled at this checkpoint. Run the real
        // watch through its debounce before allowing another move transition.
        tokio::time::pause();
        assert!(futures_util::poll!(&mut self.task).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(futures_util::poll!(&mut self.task).is_pending());
        tokio::time::resume();

        while let Ok(bytes) = self.sent.try_recv() {
            let frame: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(frame["kind"], "resync", "{frame}");
            let seq = frame["cursor"]["seq"].as_u64().unwrap();
            assert!(self.last_seq.is_none_or(|last| seq > last), "{frame}");
            self.last_seq = Some(seq);
            // Cursor values are process-local. Keep the emitted body intact
            // except for its incarnation and sequence, preserving ordering.
            let incarnation = frame["cursor"]["incarnation"].as_str().unwrap();
            let bytes = String::from_utf8(bytes)
                .unwrap()
                .replace(incarnation, "0123456789abcdef");
            let bytes = bytes.replace(
                &format!("\"seq\":{seq}"),
                &format!("\"seq\":{}", self.frames.len()),
            );
            self.frames
                .push(json!({"checkpoint":checkpoint,"reply_bytes":bytes}));
        }
    }

    async fn close(mut self, wire: &WhereWire) -> Vec<Value> {
        wire.closed.notify_one();
        assert!(matches!(self.task.await, HandlerOutcome::Streamed));
        assert!(self.sent.try_recv().is_err());
        self.frames
    }
}

async fn where_row(records: &mut MoveRecords, machine: &ArchiveMachine, case: &str) -> Value {
    let reply = records
        .call(case, machine, WHERE, json!({"agent_id":AGENT}))
        .await;
    assert_eq!(reply["result"]["stale"], false, "{reply}");
    reply["result"].clone()
}

pub(super) async fn watched_move(machine: &ArchiveMachine, cut: &str, state: hub_moves::State) {
    let seen = machine
        .read_watched(cut, || machine.hub.watched_move(cut))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seen.body.state, state);
}

pub(super) async fn hand_over(a: &ArchiveMachine, b: &ArchiveMachine, cut: &str) {
    watched_move(b, cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();
    b.drive_to(cut, MoveStep::Staged).await;
    watched_move(a, cut, hub_moves::State::Staged).await;
    a.tick(cut).await;
    watched_move(b, cut, hub_moves::State::Handed).await;
}

pub(super) async fn run() -> MoveRecords {
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    a.participants["runner"].set_enforced(false);
    let mut records = MoveRecords::default();
    let request = body(watches::WHERE, json!({"agentIds":[AGENT]}));
    let (send, sent) = mpsc::unbounded_channel();
    let wire = WhereWire {
        sent: send,
        closed: tokio::sync::Notify::new(),
    };
    let mut watch = WhereWatch::new(&a, &request, &wire, sent);

    assert_eq!(
        where_row(&mut records, &a, "where-before").await["status"],
        "held_here"
    );
    watch.observe("before-move").await;
    let cut = start(&mut records, &a, "move-accepted").await;
    let replay = records
        .call("move-replay", &a, MOVE, move_request(B, "move-accepted"))
        .await;
    assert_eq!(replay["result"], json!({"cut_id":cut,"step":"preparing"}));
    let occupied = records
        .call(
            "move-in-progress",
            &a,
            MOVE,
            move_request(B, "another-move"),
        )
        .await;
    assert_eq!(occupied["code"], "move_in_progress");
    assert_eq!(occupied["detail"]["cut_id"], cut);
    assert!(a.participants["runner"].frozen().is_empty());
    let preparing = status(
        &mut records,
        "status-preparing",
        &a,
        &cut,
        MoveStep::Preparing,
    )
    .await;
    listed(&mut records, "moves-preparing", &a, &preparing).await;
    assert_eq!(
        where_row(&mut records, &a, "where-preparing").await["moving"]["step"],
        "preparing"
    );
    watch.observe("preparing").await;

    script(&a, "agent_data.export", "unavailable", HOLD_MESSAGE);
    a.tick(&cut).await;
    let held = status(
        &mut records,
        "status-preparing-held",
        &a,
        &cut,
        MoveStep::Preparing,
    )
    .await;
    assert_eq!(held["hold"]["message"], HOLD_MESSAGE);
    assert_eq!(
        where_row(&mut records, &a, "where-held").await["moving"]["hold"]["message"],
        HOLD_MESSAGE
    );
    watch.observe("preparing-held").await;

    for (step, case, observation) in [
        (MoveStep::Exported, "status-exported", "exported"),
        (MoveStep::Sealed, "status-sealed", "sealed"),
        (MoveStep::Published, "status-published", "published"),
    ] {
        a.drive_to(&cut, step).await;
        let view = status(&mut records, case, &a, &cut, step).await;
        if step == MoveStep::Published {
            listed(&mut records, "moves-published", &a, &view).await;
            assert_eq!(
                where_row(&mut records, &a, "where-published").await["moving"]["step"],
                "published"
            );
        }
        watch.observe(observation).await;
    }

    hand_over(&a, &b, &cut).await;
    assert_eq!(
        where_row(&mut records, &a, "where-handed").await["moving"]["step"],
        "published"
    );
    watch.observe("handed").await;
    b.drive_to(&cut, MoveStep::Done).await;
    watched_move(&a, &cut, hub_moves::State::Activated).await;
    gate(&a, &cut, "agent_data.release", async {
        status(
            &mut records,
            "status-releasing",
            &a,
            &cut,
            MoveStep::Releasing,
        )
        .await;
        let refused = abort(&mut records, "abort-after-boundary", &a, &cut).await;
        assert_eq!(refused["code"], "invalid_state");
        assert_eq!(refused["detail"]["step"], "releasing");
        assert_eq!(
            where_row(&mut records, &a, "where-releasing").await["moving"]["step"],
            "releasing"
        );
        watch.observe("releasing").await;
    })
    .await;
    let released = status(
        &mut records,
        "status-released-unenforced",
        &a,
        &cut,
        MoveStep::Released,
    )
    .await;
    assert_eq!(released["warnings"][0]["code"], "release_not_enforced");
    listed(&mut records, "moves-released-unenforced", &a, &released).await;
    let row = where_row(&mut records, &a, "where-released").await;
    assert_eq!(row["status"], "held_elsewhere");
    assert!(row.get("moving").is_none());
    assert_eq!(row["moveWarnings"][0]["code"], "release_not_enforced");
    watch.observe("released").await;
    records.push(
        "where-watch-during-move",
        (&a, DIRECT),
        request.clone(),
        "streamed",
        "frames",
        json!(watch.close(&wire).await),
    );
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn outcomes() -> MoveRecords {
    let mut records = MoveRecords::default();
    Box::pin(completed_with_losses(&mut records)).await;
    Box::pin(held_as_fork(&mut records)).await;
    Box::pin(abort_and_cleanup_failures(&mut records)).await;
    records
}

async fn completed_with_losses(records: &mut MoveRecords) {
    let world = World::new().await;
    let a = world.machine(A, &["runner", "optional"]);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    // Computers C and D publish no node record, so the fleet doesn't read
    // `waiting` yet and the optional module's data stays behind.
    let cut = start(records, &a, "move-with-optional-participant").await;
    a.drive_to(&cut, MoveStep::Published).await;
    hand_over(&a, &b, &cut).await;
    b.drive_to(&cut, MoveStep::Done).await;
    a.drive_to(&cut, MoveStep::Released).await;
    for (machine, step, status_case, list_case) in [
        (
            &a,
            MoveStep::Released,
            "status-released-with-losses",
            "moves-released-with-losses",
        ),
        (
            &b,
            MoveStep::Done,
            "status-done-with-losses",
            "moves-done-with-losses",
        ),
    ] {
        let view = status(records, status_case, machine, &cut, step).await;
        assert_eq!(view["losses"][0]["reason"], "optional_participant_absent");
        assert_eq!(view["losses"][0]["participant"], "optional");
        listed(records, list_case, machine, &view).await;
    }
    ArchiveMachine::close_all([a, b]).await;
}

async fn held_as_fork(records: &mut MoveRecords) {
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let cut = start(records, &a, "move-for-activation-failure").await;
    a.drive_to(&cut, MoveStep::Published).await;
    hand_over(&a, &b, &cut).await;
    script(
        &b,
        "agent_data.activate",
        "participant_failed",
        "Runner could not activate the import",
    );
    b.drive_to(&cut, MoveStep::Activating).await;
    b.tick(&cut).await;
    let view = status(
        records,
        "status-held-as-fork",
        &b,
        &cut,
        MoveStep::Activating,
    )
    .await;
    assert_eq!(view["status"], "held_as_fork");
    listed(records, "moves-held-as-fork", &b, &view).await;
    ArchiveMachine::close_all([a, b]).await;
}

async fn abort_and_cleanup_failures(records: &mut MoveRecords) {
    let world = World::new().await;
    let mut a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let cut = start(records, &a, "move-for-abort").await;
    a.drive_to(&cut, MoveStep::Exported).await;
    let accepted = abort(records, "abort-accepted", &a, &cut).await;
    assert_eq!(accepted["result"]["abort_requested"]["reason"], "operator");

    script(
        &a,
        "agent_data.abort",
        "digest_mismatch",
        "Runner cannot verify its frozen data",
    );
    a.tick(&cut).await;
    let stuck = status(records, "status-abort-stuck", &a, &cut, MoveStep::Exported).await;
    assert_eq!(stuck["status"], "abort_stuck");
    assert!(!a.participants["runner"].frozen().is_empty());
    listed(records, "moves-abort-stuck", &a, &stuck).await;

    a.machine.handler.operator_confirmer = Arc::new(super::super::failures::Prompt::Refuse(
        OperatorConfirmError::Declined,
    ));
    let declined = abort(records, "abort-retry-declined", &a, &cut).await;
    assert_eq!(declined["code"], "operator_declined");
    assert!(a.row(&cut).abort_stuck());
    assert!(a
        .row(&cut)
        .abort_requested
        .unwrap()
        .get("retry_pending")
        .is_none());

    a.machine.handler.operator_confirmer = Arc::new(Yes);
    let retry = abort(records, "abort-retry-refused-again", &a, &cut).await;
    assert_eq!(retry["result"]["abort_requested"]["retry_pending"], true);
    // The test drives one tick at a time; the background driver normally
    // consumes this durable retry request just before ticking.
    assert!(a.worker().consume_abort_retry(&cut).await.unwrap());
    let message = "Runner still cannot verify its frozen data";
    script(&a, "agent_data.abort", "digest_mismatch", message);
    a.tick(&cut).await;
    let stuck_again = status(
        records,
        "status-abort-stuck-again",
        &a,
        &cut,
        MoveStep::Exported,
    )
    .await;
    assert_eq!(stuck_again["status"], "abort_stuck");
    assert_eq!(stuck_again["hold"]["message"], message);
    assert!(!a.participants["runner"].frozen().is_empty());

    let retry = abort(records, "abort-retry-after-repair", &a, &cut).await;
    assert_eq!(retry["result"]["abort_requested"]["retry_pending"], true);
    assert!(a.worker().consume_abort_retry(&cut).await.unwrap());
    a.drive_to(&cut, MoveStep::Aborted).await;
    let aborted = status(records, "status-aborted", &a, &cut, MoveStep::Aborted).await;
    assert_eq!(
        abort(records, "abort-already-aborted", &a, &cut).await["result"],
        aborted
    );
    assert!(a.participants["runner"].frozen().is_empty());

    let cut = start(records, &a, "move-for-contract-violation").await;
    a.drive_to(&cut, MoveStep::Exported).await;
    assert_eq!(
        abort(records, "abort-before-contract-violation", &a, &cut).await["result"]
            ["abort_requested"]["reason"],
        "operator"
    );
    script(
        &a,
        "agent_data.abort",
        "unlisted_refusal",
        "Runner returned an unknown refusal",
    );
    a.tick(&cut).await;
    let violation = status(
        records,
        "status-contract-violation",
        &a,
        &cut,
        MoveStep::Exported,
    )
    .await;
    assert_eq!(violation["status"], "contract_violation");
    listed(records, "moves-contract-violation", &a, &violation).await;
    ArchiveMachine::close_all([a, b]).await;
}
