use super::*;
use crate::{
    claims::WHERE_MANY,
    door_client::{TakeoverProgress, TakeoverState},
    fake_door::Effect as DoorEffect,
    move_driver::publish_receiver_holds,
    move_receiver::poll_hub,
};
use std::time::Duration;
use tokio::task::JoinSet;

const CODE: &str = "receiver_disk_full";

async fn wait_for_holds(source: &ArchiveMachine, expected: Value) {
    let key = hub_moves::node_hold_key(B);
    let store = source.machine.store();
    let body = json!({"v":1,"box":B,"holds":expected});
    let mut changes = source.machine.handler.move_wake.subscribe();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            changes.handled();
            if store.hub_kv_cached(&key).unwrap().is_some_and(|row| {
                !row.integrity_failed
                    && row.accepted_revision == Some(row.revision)
                    && row.body.as_ref() == Some(&body)
            }) {
                return;
            }
            changes.notified().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "source did not accept {key} with holds {expected}; cached: {:?}",
            store.hub_kv_cached(&key).unwrap()
        )
    });
}

fn assert_published(view: &Value, cut: &str) {
    assert_eq!(view["cut_id"], cut, "{view}");
    assert_eq!(view["side"], "source", "{view}");
    assert_eq!(view["step"], "published", "{view}");
}

pub(super) async fn run() -> MoveRecords {
    let world = World::new().await;
    let a = world.machine(A, RUNNER);
    let b = world.machine(B, RUNNER);
    ready(&a, &b).await;
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move-for-receiver-hold").await;
    a.drive_to(&cut, MoveStep::Published).await;
    assert!(a.row(&cut).hold.is_none());
    progress::watched_move(&b, &cut, hub_moves::State::Published).await;
    poll_hub(&b.worker(), &b.hub).await.unwrap();

    b.door
        .script("cut.takeover", DoorEffect::Refuse(CODE.into()));
    b.tick(&cut).await;
    let receiver = b.row(&cut);
    assert_eq!(receiver.step, MoveStep::PickedUp);
    let hold = receiver.hold.expect("receiver must hold on disk-full");
    assert_eq!(hold["op"], "cut.takeover");
    assert_eq!(hold["code"], CODE);
    // Use the reader's clock for hold timestamps. Driver ticks advance a
    // separate clock to trigger retries; they must not expire the hold here.
    let mut publisher = b.worker();
    publisher.clock = a.machine.handler.clock;
    let mut tasks = JoinSet::new();
    tasks.spawn(publish_receiver_holds(publisher));
    wait_for_holds(
        &a,
        json!({(&cut):{"op":"cut.takeover","code":CODE,
            "updated_at":(a.machine.handler.clock)()}}),
    )
    .await;

    let where_held = records
        .call("where-receiver-held", &a, WHERE, json!({"agent_id":AGENT}))
        .await;
    let where_many = records
        .call(
            "where-many-receiver-held",
            &a,
            WHERE_MANY,
            json!({"agentIds":[AGENT]}),
        )
        .await;
    let held = status(
        &mut records,
        "status-receiver-held",
        &a,
        &cut,
        MoveStep::Published,
    )
    .await;
    let moves_held = records
        .call("moves-receiver-held", &a, MOVES, json!({}))
        .await;
    for view in [
        &where_held["result"]["moving"],
        &where_many["result"]["agents"][0]["moving"],
        &held,
        &moves_held["result"]["moves"][0],
    ] {
        assert_published(view, &cut);
        assert_eq!(
            view["hold"],
            json!({"module_id":"entorhinal","op":"cut.takeover","code":CODE})
        );
    }

    b.door.script(
        "cut.takeover",
        DoorEffect::Takeover(TakeoverProgress {
            state: TakeoverState::Taken,
            session_ref: None,
            code: None,
        }),
    );
    b.drive_to(&cut, MoveStep::Imported).await;
    assert!(b.row(&cut).hold.is_none());
    wait_for_holds(&a, json!({})).await;

    let where_cleared = records
        .call(
            "where-receiver-cleared",
            &a,
            WHERE,
            json!({"agent_id":AGENT}),
        )
        .await;
    let moving = &where_cleared["result"]["moving"];
    assert_published(moving, &cut);
    assert!(moving.get("hold").is_none(), "{moving}");
    let moves_cleared = records
        .call("moves-receiver-cleared", &a, MOVES, json!({}))
        .await;
    let listed = &moves_cleared["result"]["moves"][0];
    assert_published(listed, &cut);
    assert_eq!(listed.get("hold"), Some(&Value::Null), "{listed}");

    tasks.shutdown().await;
    ArchiveMachine::close_all([a, b]).await;
    records
}
