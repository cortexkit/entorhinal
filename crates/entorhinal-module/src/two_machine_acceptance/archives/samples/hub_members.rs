use super::*;
use crate::{
    fleet_record,
    hub_membership::METHOD,
    tests::{flow_stamp, reserved},
};
use entorhinal_core::hub_store::HubAttemptWrite;

mod vouch;

const HUB: &str = "fixture-hub";
const CALLOSUM: RouteKey = (99, 2);

async fn request(handler: &ProjectsHandler, route: RouteKey, params: Value) -> HandlerOutcome {
    Box::pin(handler.handle_served_request(&body(METHOD, params), route)).await
}

async fn read(handler: &ProjectsHandler, route: RouteKey) -> Vec<u8> {
    match request(handler, route, json!({})).await {
        HandlerOutcome::Response(bytes) => bytes,
        other => panic!("expected a hub.members reply, got {other:?}"),
    }
}

fn value(bytes: &[u8]) -> Value {
    serde_json::from_slice::<Value>(bytes).unwrap()["result"].clone()
}

fn install(machine: &ArchiveMachine) {
    let handler = &machine.machine.handler;
    handler
        .health
        .origin
        .set_daemon(Some(machine.box_id.into()));
    handler.route_admissions().insert(
        CALLOSUM,
        RouteAdmission::from_bind(Some(reserved("callosum")), None),
    );
    machine.machine.store().record_first_hub_id(HUB).unwrap();
    machine.enable_catalog_log();
}

pub(super) async fn append(
    world: &World,
    machine: &ArchiveMachine,
    keys: &Arc<TestKeys>,
    writer: &str,
    expected: u64,
    kind: &str,
    body: Value,
) {
    use crate::{
        fleet_record::{Header, LOG_KEY},
        hub_write::Transport,
    };

    let id = format!("{:032x}", expected + 1);
    let signed = fleet_record::prepare(
        &signer(keys),
        keys.as_ref(),
        &Header {
            kind: kind.into(),
            key: LOG_KEY.into(),
            writer: writer.into(),
            writer_ep: 0,
            entry_id: id.clone(),
        },
        &body,
    )
    .await
    .unwrap();
    let transport = LinkTransport(
        world.broker.clone(),
        machine.machine.handler.health.clone(),
        machine.box_id,
    );
    let write = HubAttemptWrite {
        request_key: id.clone(),
        params_digest: String::new(),
        step: kind.into(),
        key: LOG_KEY.into(),
        expected,
        value: signed.into_bytes(),
    };
    assert_eq!(
        transport.send(&write, &id, Instant::now()).await.unwrap(),
        Some(expected + 1)
    );
}

fn fixture_key(keys: &TestKeys) -> Value {
    json!({"pub":keys.public_hex(), "version":keys.key_version()})
}

#[tokio::test(start_paused = true)]
async fn hub_members_records_match_published_files() {
    drive(Box::pin(async {
        let world = World::unseeded();
        let c_keys = Arc::new(TestKeys::with_seed(43));
        let removed_history = [
            fixture_key(&TestKeys::with_seed(44)),
            fixture_key(&TestKeys::with_seed(45)),
        ];
        world.peers.0.send_replace(vec![
            anchor(B, &world.keys),
            anchor(C, &c_keys),
            anchor(A, &world.keys),
        ]);
        let mut a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        install(&a);
        install(&b);
        hang_guard("both hub member tails", async {
            tokio::join!(a.catch_up_catalog_log(), b.catch_up_catalog_log());
        })
        .await;

        let c_key = fixture_key(&c_keys);
        append(
            &world,
            &b,
            &c_keys,
            C,
            0,
            "member.key",
            json!({
                "box_id": C, "pub": c_key["pub"], "version": c_key["version"],
                "fingerprint": format!("fingerprint-{C}"), "history": [c_key]
            }),
        )
        .await;
        append(
            &world,
            &b,
            &world.keys,
            B,
            1,
            "member.removed",
            json!({
                "box_id": D, "epoch": 2, "key_history": removed_history,
            }),
        )
        .await;
        hang_guard("the signed membership entries", a.catch_up_catalog_log()).await;
        hang_guard(
            "hub membership barrier ready",
            a.wait_for_membership_ready(),
        )
        .await;
        world
            .peers
            .0
            .send_replace(vec![anchor(B, &world.keys), anchor(A, &world.keys)]);
        a.refresh_catalog_roster().await;

        let handler = &a.machine.handler;
        let current = read(handler, CALLOSUM).await;
        let result = value(&current);
        assert_eq!(result["stale"], false);
        assert_eq!(result["this_machine_id"], A);
        assert_eq!(result["installed_hub_id"], HUB);
        assert_eq!(result["verified_through"], 2);
        let members = result["members"].as_array().unwrap();
        assert_eq!(members.len(), 4);
        for (row, (id, on_roster, removed)) in members.iter().zip([
            (A, true, false),
            (B, true, false),
            (C, false, false),
            (D, false, true),
        ]) {
            assert_eq!(row["machine_id"], id);
            assert_eq!(row["on_roster"], on_roster);
            assert_eq!(row["removed"], removed);
            assert_eq!(row["writer_episode"], 0);
        }
        assert_eq!(members[2]["key"]["pub"], c_key["pub"]);
        assert_eq!(members[2]["key"]["version"], c_key["version"]);
        assert_eq!(members[2]["key"]["history"], json!([c_key]));
        let mut removed_history = removed_history.to_vec();
        removed_history.sort_by(|a, b| a["version"].as_str().cmp(&b["version"].as_str()));
        assert_eq!(members[3]["key"], json!({"history":removed_history}));
        assert!(members[3].get("removed_at_ms").is_none());
        assert_eq!(read(handler, DIRECT).await, current);

        handler.route_admissions().insert(
            SCOPED,
            RouteAdmission::from_bind(
                Some(reserved("callosum")),
                Some(&flow_stamp(Some("hub_members"))),
            ),
        );
        for (route, code) in [
            (CORE, "caller_forbidden"),
            (SCOPED, "flow_scope_not_admitted"),
        ] {
            assert!(
                matches!(request(handler, route, json!({"unknown":true})).await,
                HandlerOutcome::Error { code: actual, .. } if actual == code)
            );
        }
        assert!(
            matches!(request(handler, DIRECT, json!({"unknown":true})).await,
            HandlerOutcome::Error { code, .. } if code == "invalid_params")
        );

        let disabled = Machine::new("hub-members-disabled");
        disabled.handler.health.origin.set_daemon(Some(A.into()));
        let off = read(&disabled.handler, DIRECT).await;
        assert_eq!(
            value(&off),
            json!({"members":[],"stale":false,"this_machine_id":A})
        );
        disabled
            .store()
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(read(&disabled.handler, DIRECT).await, off);
        disabled.close().await;
        let stale = read_hub_members_before_writer_or_network_is_released(&world, &mut a).await;
        let mut expected = result;
        expected["stale"] = json!(true);
        for member in expected["members"].as_array_mut().unwrap() {
            member["on_roster"] = json!(false);
        }
        assert_eq!(value(&stale), expected);
        ArchiveMachine::close_all([a, b]).await;
        verify_in(
            "../../test-vectors/hub-members-v1",
            BTreeMap::from([
                ("current.json", current),
                ("sharing-disabled.json", off),
                ("stale.json", stale),
            ]),
        );
    }))
    .await;
}

async fn read_hub_members_before_writer_or_network_is_released(
    world: &World,
    a: &mut ArchiveMachine,
) -> Vec<u8> {
    let (at_hub, _resume_hub) = world.broker.log_head.hold(A);
    a.restart_catalog_log(&world.keys, world.peers.clone())
        .await;
    hang_guard("tail's initial hub head request", at_hub)
        .await
        .unwrap();
    let handler = &a.machine.handler;
    install(a);

    // Park both writer paths and leave the broker head request unresolved.
    // A second gate catches any attempt by the read to fetch its own head.
    let write_admission = handler.writer.lock().await;
    let (mut second_head, _resume_second_head) = world.broker.log_head.hold(A);
    let (parked, started) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let store = a.machine.store();
    let writer = tokio::task::spawn_blocking(move || {
        store
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET installed_hub_id='uncommitted-hub' WHERE id=1",
                    [],
                )?;
                parked.send(()).unwrap();
                // Bound the writer park even if the inline test handler stops
                // polling its runtime while trying to take the writer lock.
                let _ = wait.recv_timeout(Duration::from_secs(60));
                Err::<(), _>(rusqlite::Error::InvalidQuery)
            })
            .unwrap_err();
    });
    hang_guard("uncommitted membership writer", started)
        .await
        .unwrap();
    let bytes = hang_guard(
        "hub.members before releasing the writer or hub",
        read(handler, CALLOSUM),
    )
    .await;
    assert!(matches!(
        second_head.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    writer.await.unwrap();
    drop(write_admission);
    handler.stop_hub_tasks().await;
    bytes
}
