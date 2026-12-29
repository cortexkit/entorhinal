use super::*;
use crate::tests::reserved;
use crate::{
    catalog_use::{CLEAR, SET, SYNC, USED_BY},
    served_vectors::{published_file, refusal},
};
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_install_target::{InstallPin, InstallSelection, InstalledBy};

const OWNER: RouteKey = (103, 1);
const PLEXUS: RouteKey = (103, 2);
const PACKAGE: &str = "@example/catalog-use";
const PERSONA_A: &str = "@example/persona-a";
const PERSONA_B: &str = "@example/persona-b";

fn selection(stamp: Option<&str>) -> Value {
    let mut selection = InstallSelection::default();
    if let Some(stamp) = stamp {
        let pin = InstallPin {
            name: PACKAGE.into(),
            version: "1.0.0".into(),
            kind: Kind::Plugin,
            role: None,
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: "01".repeat(32),
                    archive_sha256: "02".repeat(32),
                    publisher_fingerprint: "03".repeat(32),
                },
            ),
            installed_by: InstalledBy::Person,
            card_id: None,
            set_at_ms: 100,
        };
        selection.closure.push(pin.exact_pin());
        for name in [PERSONA_A, PERSONA_B] {
            let mut dependency = pin.exact_pin();
            dependency.name = name.into();
            dependency.kind = Kind::Persona;
            dependency.root = false;
            dependency.range = None;
            selection.closure.push(dependency);
        }
        selection.pins.push(pin);
        selection.incarnations = selection
            .closure
            .iter()
            .map(|pin| (pin.name.clone(), stamp.into()))
            .collect();
    }
    json!({"op":"catalog.install_target_set","selection":selection})
}

fn agent() -> Value {
    json!({"kind":"agent","id":AGENT})
}
fn computer(id: &str) -> Value {
    json!({"kind":"computer","id":id})
}

fn set(key: &str, stamp: &str, user: Value) -> Value {
    json!({"request_key":key,"owner":"basal","package":PACKAGE,"incarnation":stamp,"user":user})
}

fn sync(key: &str, users: Vec<Value>, uses: Vec<Value>, stamp: &str) -> Value {
    json!({"request_key":key,"owner":"basal","users":users,"uses":uses,"seen":[{"package":PACKAGE,"incarnation":stamp}]})
}

fn report(package: &str, user: Value, stamp: &str) -> Value {
    json!({"package":package,"user":user,"incarnation":stamp})
}

fn route(machine: &ArchiveMachine) {
    machine.enable_catalog_log();
    machine.machine.handler.route_admissions().insert(
        OWNER,
        RouteAdmission::from_bind(Some(reserved("basal")), None),
    );
    machine.machine.handler.route_admissions().insert(
        PLEXUS,
        RouteAdmission::from_bind(Some(reserved("plexus")), None),
    );
}

async fn reply(machine: &ArchiveMachine, route: RouteKey, method: &str, params: Value) -> Value {
    serde_json::from_slice::<Value>(&crate::tool_provider::tests::response_body(
        machine.call(route, method, params).await,
    ))
    .unwrap()
}

async fn record(
    records: &mut Vec<String>,
    machine: &ArchiveMachine,
    case: &str,
    method: &str,
    params: Value,
    code: Option<&str>,
) -> Value {
    let (route, principal) = match (method, params["owner"].as_str()) {
        (USED_BY, _) => (DIRECT, Principal::Direct),
        (_, Some("plexus")) => (PLEXUS, reserved("plexus")),
        _ => (OWNER, reserved("basal")),
    };
    let response = machine.call(route, method, params.clone()).await;
    let request = json!({"method":method,"params":params});
    let mut record = json!({"case":case,"principal":principal,"request_bytes":request.to_string()});
    let result = if let Some(code) = code {
        let error = refusal(response);
        assert_eq!(error["code"], code, "{case}: {error}");
        record["outcome"] = json!("error");
        record["error"] = error.clone();
        error
    } else {
        let bytes = crate::tool_provider::tests::response_body(response);
        record["outcome"] = json!("response");
        record["reply_bytes"] = json!(std::str::from_utf8(&bytes)
            .unwrap()
            .replace(&machine.machine.handler.incarnation, "fixture-incarnation"));
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
    };
    records.push(format!("  {record}"));
    result
}

#[tokio::test(start_paused = true)]
async fn catalog_use_wire_and_disjoint_reports_replan() {
    drive(async {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace(vec![anchor(A, &world.keys)]);
        let mut a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        for machine in [&a, &b] {
            machine.machine.store().apply_entry("agent.cutover", "{}", "fixture", None, |tx| {
                tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Second holder','test','assistant',1,1)", [CATALOG_AGENT])?;
                Ok(())
            }).unwrap();
        }
        route(&a);
        route(&b);
        a.publish_node().await;
        a.append_catalog_fixture("install", selection(Some("initial")))
            .await;
        world.peers.0.send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        // B is a joined fleet member running an older build that has not
        // advertised `catalog.install_set` yet.
        b.publish_node().await;
        super::project_unplace::advertise(&world, &b, &[]).await;
        claim_ready(&a, "held_here").await;
        let mut records = Vec::new();
        let old_peer = record(&mut records, &a, "missing-capability", SET, set("gate", "initial", agent()), Some("peer_build_too_old")).await;
        assert_eq!(old_peer["detail"]["op"], "catalog.install_set");
        b.publish_node().await;
        world.broker.put_agent_residence(&world.keys, CATALOG_AGENT, B, 0,
            json!({"v":1,"writer":B,"holder":B,"gen":1,"forced":false,"seeded":true})).await;
        b.catch_up_catalog_log().await;
        claim_ready(&b, "held_elsewhere").await;

        let mut wrong = set("spoof", "initial", agent());
        wrong["owner"] = json!("prefrontal");
        record(
            &mut records,
            &a,
            "spoofed-owner",
            SET,
            wrong.clone(),
            Some("owner_mismatch"),
        )
        .await;
        wrong["owner"] = json!("entorhinal");
        record(
            &mut records,
            &a,
            "internal-owner",
            SET,
            wrong,
            Some("caller_forbidden"),
        )
        .await;

        let written = record(
            &mut records,
            &a,
            "write",
            SET,
            set("set", "initial", agent()),
            None,
        )
        .await;
        assert_eq!(written["noop"], false);
        b.catch_up_catalog_log().await;
        let read = record(
            &mut records,
            &b,
            "read-from-peer",
            USED_BY,
            json!({"package":PACKAGE}),
            None,
        )
        .await;
        assert_eq!(
            read["users"],
            json!([{"user":agent(),"owner":"basal","detach":"auto"}])
        );

        let held = report(PACKAGE, agent(), "initial");
        let no_op = sync("sync-noop", vec![agent()], vec![held.clone()], "initial");
        let generation = a.machine.store().generation().unwrap();
        let original = record(&mut records, &a, "noop", SYNC, no_op.clone(), None).await;
        assert_eq!(original["noop"], true);
        assert_eq!(a.machine.store().generation().unwrap(), generation);
        assert_eq!(
            record(
                &mut records,
                &b,
                "wrong-residence",
                SYNC,
                sync("remote", vec![agent()], vec![held.clone()], "initial"),
                Some("use_user_not_resident")
            )
            .await["detail"]["users"],
            json!([agent()])
        );
        record(
            &mut records,
            &a,
            "missing-package",
            SYNC,
            sync(
                "bad-package",
                vec![agent()],
                vec![report("@example/missing", agent(), "initial")],
                "initial",
            ),
            Some("package_not_installed"),
        )
        .await;
        record(
            &mut records,
            &a,
            "stale-incarnation",
            SYNC,
            sync(
                "stale",
                vec![agent()],
                vec![report(PACKAGE, agent(), "earlier")],
                "initial",
            ),
            Some("use_stale"),
        )
        .await;
        let unknown = json!({"kind":"agent","id":"agent_ffffffffffffffff"});
        record(
            &mut records,
            &a,
            "missing-user",
            SYNC,
            sync("unknown", vec![agent(), unknown], vec![], "initial"),
            Some("user_not_found"),
        )
        .await;
        record(
            &mut records,
            &a,
            "unlisted-user",
            SYNC,
            sync("unlisted", vec![], vec![held.clone()], "initial"),
            Some("use_user_unlisted"),
        )
        .await;
        record(
            &mut records,
            &a,
            "too-large",
            SYNC,
            sync("size", vec![agent()], vec![held; 257], "initial"),
            Some("use_sync_too_large"),
        )
        .await;
        record(
            &mut records,
            &a,
            "two-personas",
            SYNC,
            sync(
                "conflict",
                vec![agent()],
                vec![
                    report(PERSONA_A, agent(), "initial"),
                    report(PERSONA_B, agent(), "initial"),
                ],
                "initial",
            ),
            Some("use_conflict"),
        )
        .await;
        assert_eq!(a.machine.store().generation().unwrap(), generation);
        assert_eq!(
            reply(&a, OWNER, USED_BY, json!({"package":PACKAGE})).await["result"],
            read
        );

        assert_eq!(
            record(
                &mut records,
                &a,
                "clear",
                CLEAR,
                set("clear", "initial", agent()),
                None
            )
            .await["noop"],
            false
        );
        let report_a = sync(
            "a-sync",
            vec![agent()],
            vec![report(PACKAGE, agent(), "initial")],
            "initial",
        );
        let second = json!({"kind":"agent","id":CATALOG_AGENT});
        let report_b = sync(
            "b-sync",
            vec![second.clone(), computer(B)],
            vec![report(PACKAGE, second.clone(), "initial"), report(PACKAGE, computer(B), "initial")],
            "initial",
        );
        let (entered, resume) = world.broker.log_send.hold(A);
        let on_a = record(&mut records, &a, "replanned-sync", SYNC, report_a, None);
        let on_b = async {
            entered.await.unwrap();
            let result = reply(&b, OWNER, SYNC, report_b).await;
            assert_eq!(result["result"]["noop"], false);
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(on_a, on_b);
        assert_eq!(result["noop"], false);
        b.catch_up_catalog_log().await;
        let final_read = reply(&b, DIRECT, USED_BY, json!({"package":PACKAGE})).await;
        assert_eq!(
            final_read["result"]["users"],
            json!([
                {"user":agent(),"owner":"basal","detach":"auto"},
                {"user":second,"owner":"basal","detach":"auto"},
                {"user":computer(B),"owner":"basal","detach":"auto"}
            ])
        );
        assert_eq!(reply(&a, OWNER, SYNC, no_op).await["result"], original);

        reply(&a, OWNER, CLEAR, set("a-detach", "initial", agent())).await;
        reply(&b, OWNER, CLEAR, set("b-detach", "initial", second)).await;
        a.catch_up_catalog_log().await;
        world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
        a.refresh_catalog_roster().await;
        assert!(a.move_member(B).await.is_none());
        assert_eq!(reply(&a, DIRECT, USED_BY, json!({"package":PACKAGE})).await["result"]["users"], json!([]));
        a.append_catalog_fixture("remove", selection(None)).await;
        a.append_catalog_fixture("reinstall", selection(Some("reinstalled"))).await;
        world.peers.0.send_replace([A,B].map(|id| anchor(id, &world.keys)).to_vec());
        a.restart_catalog_log(&world.keys,world.peers.clone()).await;
        route(&a);
        claim_ready(&a,"held_here").await;
        assert!(a.move_member(B).await.is_some());
        assert_eq!(reply(&a, DIRECT, USED_BY, json!({"package":PACKAGE})).await["result"]["users"], json!([]));
        reply(&a, OWNER, SET, set("new-use", "reinstalled", agent())).await;
        assert_eq!(record(&mut records, &a, "delayed-clear", CLEAR, set("delayed-clear","initial",agent()),None).await["noop"], true);
        let delayed = sync("delayed-sync", vec![agent()], vec![report(PACKAGE,agent(),"initial")], "initial");
        assert_eq!(record(&mut records, &a, "delayed-sync", SYNC, delayed, Some("use_stale")).await["detail"]["packages"], json!([{"package":PACKAGE,"incarnation":"reinstalled"}]));
        assert_eq!(reply(&a, DIRECT, USED_BY, json!({"package":PACKAGE})).await["result"]["users"], read["users"]);
        let mut plexus = sync("plexus-remote", vec![agent()], vec![report(PACKAGE, agent(), "reinstalled")], "reinstalled");
        plexus["owner"] = json!("plexus");
        b.catch_up_catalog_log().await;
        claim_ready(&b, "held_elsewhere").await;
        assert_eq!(record(&mut records, &b, "plexus-remote-sync", SYNC, plexus, None).await["noop"], false);
        a.catch_up_catalog_log().await;
        assert_eq!(record(&mut records, &a, "plexus-remote-used-by", USED_BY, json!({"package":PACKAGE}), None).await["users"], json!([
            {"user":agent(),"owner":"basal","detach":"auto"},
            {"user":agent(),"owner":"plexus","detach":"auto"}
        ]));
        published_file("catalog-use-v1", "served.json", records);
        ArchiveMachine::close_all([a, b]).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn catalog_install_target_signed_replan_resumes_saved_edit_after_restart() {
    use crate::catalog_install_target::SET as EDIT;
    use crate::fleet_record::UnverifiedRecord;

    drive(async {
        let world = World::new().await;
        world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
        let mut a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        let registry = crate::catalog_agent::tests::target_for_fleet_test(a.machine.hub_handler()).await;
        route(&a);
        route(&b);
        a.publish_node().await;
        world.peers.0.send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        b.publish_node().await;
        claim_ready(&a, "held_here").await;

        let request_key = "saved-install";
        let mut edit = json!({"request_key":request_key,"add":[{"name":"@example/plugin-test","version":"1.0.0"}],"remove":[]});
        let review = reply(&a, DIRECT, EDIT, edit.clone()).await;
        if review["result"]["state"] == "review" {
            edit["approve"] = json!({"review_digest":review["result"]["review_digest"],"selections":{"alfonsos":["agent_a1f00001"]}});
        } else {
            panic!("expected a review, got {review}");
        }
        let (entered, _resume) = world.broker.log_send.hold(A);
        let mut submit = Box::pin(a.call(DIRECT, EDIT, edit.clone()));
        tokio::select! {
            early = &mut submit => panic!("edit did not reach the hub: {early:?}"),
            reached = entered => reached.unwrap(),
        }
        drop(submit);
        let stamp = |machine: &ArchiveMachine| {
            let attempt = machine.machine.store().hub_attempt(request_key).unwrap().unwrap();
            UnverifiedRecord::parse(&attempt.write.key, &attempt.write.value).unwrap().header().entry_id.clone()
        };
        let first = stamp(&a);
        assert!(a.machine.store().hub_install_continuation(request_key).unwrap().unwrap().install_replan.is_some());
        b.append_catalog_fixture("advance-while-offline", selection(None)).await;
        a.restart_catalog_log(&world.keys, world.peers.clone()).await;
        crate::catalog_agent::tests::configure_fleet_target(a.machine.hub_handler(), &registry);
        claim_ready(&a, "held_here").await;
        assert_eq!(reply(&a, DIRECT, EDIT, edit).await["result"]["noop"], false);

        let replanned = stamp(&a);
        assert_ne!(first, replanned);
        b.catch_up_catalog_log().await;
        for machine in [&a, &b] {
            let selected = machine.machine.store().catalog_install_selection().unwrap();
            assert_eq!(selected.incarnations.len(), 2);
            assert!(selected.incarnations.values().all(|value| value == &replanned));
        }
        let pending = a.machine.store().catalog_pending_install_card().unwrap().expect("picked review remains local after restart");
        assert!(b.machine.store().catalog_pending_install_card().unwrap().is_none());
        a.machine.store().catalog_set_install_error(Some("fixture_error"), Some(&pending)).unwrap();
        let mut update = json!({"request_key":"stale-update","update":{"name":"@example/plugin-test","version":"2.0.0"}});
        let review = reply(&a, DIRECT, EDIT, update.clone()).await;
        assert_eq!(review["result"]["update"]["used_by_total"], 0);
        update["approve"] = json!({"review_digest":review["result"]["review_digest"],"selections":{"alfonsos":["agent_a1f00001"]}});
        let (entered, resume) = world.broker.log_send.hold(A);
        let submit = a.call(DIRECT, EDIT, update);
        let use_package = async {
            entered.await.unwrap();
            let response = reply(&b, PLEXUS, SET, json!({"owner":"plexus","request_key":"added-after-confirm","package":"@example/plugin-test","user":agent(),"incarnation":replanned})).await;
            assert_eq!(response["result"]["noop"], false);
            resume.send(()).unwrap();
        };
        let (response, ()) = tokio::join!(submit, use_package);
        assert_eq!(refusal(response)["code"], "operator_approval_stale");
        assert_eq!(a.machine.store().catalog_install_selection().unwrap().pins[0].version, "1.0.0");

        let mut update = json!({"request_key":"fresh-update","update":{"name":"@example/plugin-test","version":"2.0.0"}});
        let review = reply(&a, DIRECT, EDIT, update.clone()).await;
        assert_eq!(review["result"]["update"]["used_by_total"], 1);
        update["approve"] = json!({"review_digest":review["result"]["review_digest"],"selections":{"alfonsos":["agent_a1f00001"]}});
        assert_eq!(reply(&a, DIRECT, EDIT, update).await["result"]["noop"], false);
        b.catch_up_catalog_log().await;
        let synced = reply(&b, PLEXUS, SYNC, json!({
            "owner":"plexus","request_key":"sync-before-update-incarnation","users":[agent()],
            "uses":[report("@example/plugin-test", agent(), &replanned)],
            "seen":[{"package":"@example/plugin-test","incarnation":replanned}],
        })).await;
        assert_eq!(synced["result"]["noop"], true);
        ArchiveMachine::close_all([a,b]).await;
    }).await;
}

#[tokio::test(start_paused = true)]
async fn catalog_use_move_waits_for_saved_delete_and_restarts_safely() {
    drive(async {
        for restart in [false, true] {
            move_with_saved_delete(restart).await;
        }
    })
    .await;
}

async fn move_with_saved_delete(restart: bool) {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let mut a = world.machine(A, &["runner"]);
    let b = world.machine(B, &["runner"]);
    for machine in [&a, &b] {
        route(machine);
        machine.publish_node().await;
    }
    a.append_catalog_fixture("install", selection(Some("initial")))
        .await;
    b.catch_up_catalog_log().await;
    super::install_readiness::approve(&b);
    super::install_readiness::stage(&b, "move-ready", None);
    b.publish_node().await;
    a.residence_caught_up().await;
    claim_ready(&a, "held_here").await;

    // Drop the noop reply, then attach the package. A retry must not delete it.
    let prune = |key| sync(key, vec![agent()], vec![], "initial");
    let noop = reply(&a, OWNER, SYNC, prune("noop")).await;
    assert_eq!(noop["result"]["noop"], true);
    reply(&a, OWNER, SET, set("set", "initial", agent())).await;

    *world.broker.drop_log_sends.lock().unwrap() = true;
    let uncertain = refusal(a.call(OWNER, SYNC, prune("delete")).await);
    assert_eq!(uncertain["code"], "hub_write_unsettled");
    assert_eq!(
        a.machine
            .store()
            .open_catalog_use_attempts(AGENT)
            .unwrap()
            .len(),
        1
    );

    let moving = reply(
        &a,
        RELAY,
        "agent.move",
        json!({"agent_id":AGENT,"to":B,"request_key":"move"}),
    )
    .await;
    let cut = moving["result"]["cut_id"].as_str().unwrap();
    let resident = sync(
        "new-during-move",
        vec![agent()],
        vec![report(PACKAGE, agent(), "initial")],
        "initial",
    );
    let error = refusal(a.call(OWNER, SYNC, resident).await);
    assert_eq!(error["code"], "use_user_not_resident");
    a.drive_to(cut, MoveStep::Published).await;
    b.residence_caught_up().await;
    crate::move_receiver::poll_hub(&b.worker(), &b.hub)
        .await
        .unwrap();
    b.drive_to(cut, MoveStep::Staged).await;
    a.tick(cut).await;
    let state = |record: Option<crate::hub_moves::SeenMove>| record.unwrap().body.state;
    assert_eq!(
        state(a.hub.watched_move(cut).await.unwrap()),
        hub_moves::State::Staged
    );

    if restart {
        a.restart_catalog_log(&world.keys, world.peers.clone())
            .await;
        route(&a);
        a.residence_caught_up().await;
        assert_eq!(reply(&a, OWNER, SYNC, prune("noop")).await, noop);
        assert_eq!(
            a.machine
                .store()
                .open_catalog_use_attempts(AGENT)
                .unwrap()
                .len(),
            1
        );
    }
    *world.broker.drop_log_sends.lock().unwrap() = false;
    if restart {
        // Force a replan while the source's move is open. The old deletion
        // must be refused rather than replaying the previously saved deletion.
        reply(&b, OWNER, SET, set("advance", "initial", computer(B))).await;
    }
    a.tick(cut).await;
    assert!(a
        .machine
        .store()
        .open_catalog_use_attempts(AGENT)
        .unwrap()
        .is_empty());
    b.residence_caught_up().await;
    assert_eq!(
        state(b.hub.watched_move(cut).await.unwrap()),
        hub_moves::State::Handed
    );
    b.drive_to(cut, MoveStep::Done).await;
    claim_ready(&b, "held_here").await;
    let next = sync(
        "receiver",
        vec![agent()],
        vec![report(PACKAGE, agent(), "initial")],
        "initial",
    );
    assert_eq!(
        reply(&b, OWNER, SYNC, next).await["result"]["noop"],
        restart
    );
    let old = sync(
        "old-holder",
        vec![agent()],
        vec![report(PACKAGE, agent(), "initial")],
        "initial",
    );
    assert_eq!(
        refusal(a.call(OWNER, SYNC, old).await)["code"],
        "use_user_not_resident"
    );
    assert_eq!(reply(&a, OWNER, SYNC, prune("noop")).await, noop);
    a.catch_up_catalog_log().await;
    let final_read = reply(&a, DIRECT, USED_BY, json!({"package":PACKAGE})).await;
    assert!(final_read["result"]["users"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["user"] == agent()));
    ArchiveMachine::close_all([a, b]).await;
}
