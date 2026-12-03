use super::*;

pub(super) async fn run() -> Vec<u8> {
    let world = World::new().await;
    let a = world.machine(A, SOURCE);
    let b = world.machine(B, TARGET);
    let c = world.machine(C, TARGET);
    claim_ready(&a, "held_here").await;
    a.publish_node().await;
    assert!(a.watched_node(A).await.is_some());
    let archive = archive_to_disk(&mut Records::default(), &a).await;
    let mut records = Records::default();
    records.alias(&archive, "11111111111111111111111111111111");
    claim_ready(&b, "archived").await;
    claim_ready(&c, "archived").await;

    let b_cut = admit(
        &mut records,
        &b,
        DIRECT,
        RESTORE,
        restore_request(&archive, "competing-restore"),
        "22222222222222222222222222222222",
    )
    .await;
    let c_cut = admit(
        &mut records,
        &c,
        DIRECT,
        RESTORE,
        restore_request(&archive, "competing-restore"),
        "33333333333333333333333333333333",
    )
    .await;
    for (machine, cut) in [(&b, &b_cut), (&c, &c_cut)] {
        for _ in 0..4 {
            machine.tick(cut).await;
        }
        status(&mut records, machine, RESTORE_STATUS, cut, "claiming").await;
        assert!(machine.row(cut).claim_take_body.is_some());
        assert!(!machine.participants["runner"].staged().is_empty());
    }
    let revision = b.row(&b_cut).claim_take_version.unwrap();
    assert_eq!(c.row(&c_cut).claim_take_version, Some(revision));
    world.broker.race(revision.try_into().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(b.tick(&b_cut), c.tick(&c_cut));
    })
    .await
    .expect("both receivers must reach the same residence CAS");

    assert_eq!(b.row(&b_cut).step, MoveStep::Claimed);
    claim_ready(&c, "held_elsewhere").await;
    if c.row(&c_cut).abort_requested.is_none() {
        c.tick(&c_cut).await;
    }
    let watch = Watch::start(&c, RESTORE_WATCH, &c_cut, "cancelling").await;
    c.tick(&c_cut).await;
    let failed = status(&mut records, &c, RESTORE_STATUS, &c_cut, "failed").await;
    assert_eq!(
        failed,
        json!({"kind":"failed","step":"claiming","code":"restore_lost","detail":{"holder":B}})
    );
    watch
        .finish(&mut records, &c, RESTORE_WATCH, &c_cut, "failed")
        .await;
    let loser = &c.participants["runner"];
    let calls = loser.wire_calls();
    let (_, aborted) = calls
        .iter()
        .find(|(method, _)| method == "agent_data.abort")
        .unwrap();
    assert_eq!(aborted["cutId"], c_cut.as_str());
    assert_eq!(aborted["sourceCutId"], archive.as_str());
    assert!(!calls
        .iter()
        .any(|(method, _)| method == "agent_data.activate"));
    assert!(loser.staged().is_empty());
    assert!(loser.held().is_empty());

    for _ in 0..3 {
        b.tick(&b_cut).await;
    }
    status(&mut records, &b, RESTORE_STATUS, &b_cut, "done").await;
    assert!(!b.participants["runner"].held().is_empty());
    for (machine, expected_status) in [
        (&a, "held_elsewhere"),
        (&b, "held_here"),
        (&c, "held_elsewhere"),
    ] {
        let observed = where_(&mut records, machine, expected_status).await;
        assert_eq!(observed["holder"], B);
        assert_eq!(observed["cut_id"], b_cut.as_str());
        assert_eq!(observed["epoch"], 3);
    }
    assert_no_ticket(&b, &b_cut);
    assert_no_ticket(&c, &c_cut);
    ArchiveMachine::close_all([a, b, c]).await;
    records.bytes()
}
