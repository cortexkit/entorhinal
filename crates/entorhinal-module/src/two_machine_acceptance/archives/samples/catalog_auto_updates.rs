use super::{project_unplace::advertise, *};
use crate::{
    catalog_agent::tests::app_install::record, fake_registry::FakeRegistry,
    served_vectors::refusal, tool_provider::tests::module_result,
};
use entorhinal_core::catalog_auto_updates::{AutomaticInstall, SET_OP};
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

const PACKAGE: &str = "@cortexkit/persona-session";

fn set(on: bool, position: i64, fleet: &str, key: &str) -> Value {
    json!({"on":on,"expect_log_position":position,"expect_fleet":fleet,"request_key":key})
}

fn enable_catalog(machine: &ArchiveMachine) {
    let store = machine.machine.store();
    // The archive fixture seeds rows outside the log. Start with only
    // journaled changes so both computers accept the same first entry.
    store
        .apply_entry("fixture.clear_archive_seed", "{}", "fixture", None, |tx| {
            tx.execute("DELETE FROM member_name WHERE author=?1", [A])?;
            tx.execute("DELETE FROM agent WHERE agent_id=?1", [AGENT])?;
            Ok(())
        })
        .unwrap();
    store
        .learn_verified_self_author(machine.box_id, 700)
        .unwrap();
    machine
        .machine
        .handler
        .health
        .origin
        .set_daemon(Some(machine.box_id.into()));
    machine.enable_catalog_log();
}

async fn exchange(
    machine: &ArchiveMachine,
    route: RouteKey,
    case: &str,
    method: &str,
    params: Value,
    records: &mut Vec<String>,
) -> Value {
    let outcome = machine.call(route, method, params.clone()).await;
    record(case, method, &params, outcome, records)
}

pub(crate) async fn fleet_switch_samples(records: &mut Vec<String>) {
    const READ: &str = crate::catalog_installed::METHOD;
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, &[]);
    let b = world.machine(B, &[]);
    for machine in [&a, &b] {
        enable_catalog(machine);
        machine.publish_node().await;
    }
    a.append_catalog_fixture(
        "fleet-first",
        json!({"op":"member.set_name","author":A,"display_name":"Computer A"}),
    )
    .await;
    for machine in [&a, &b] {
        machine.catch_up_catalog_log().await;
        machine.residence_caught_up().await;
    }
    let wire = a.machine.store().hub_log_wire(1).unwrap().unwrap();
    let fleet = crate::hub_identity_log::fleet_id(&wire).unwrap();
    assert_eq!(
        b.machine
            .store()
            .catalog_auto_updates()
            .unwrap()
            .fleet
            .as_ref(),
        Some(&fleet)
    );

    let handle = RouteHandle::detached(94, 1);
    b.machine
        .handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-device:012345", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(crate::tests::phone_stamp(None)),
        )
        .await;
    let phone = crate::route_key(&handle);
    let first = records.len();
    let off = json!({"on":false,"fleet":fleet,"log_position":0});
    for (machine, route, case) in [
        (&a, DIRECT, "terminal-fleet-read-off"),
        (&b, phone, "phone-fleet-read-off"),
    ] {
        let reply = exchange(machine, route, case, READ, json!({}), records).await;
        assert_eq!(reply["result"]["auto_updates"], off);
    }
    let old_fleet = "fc".repeat(16);
    for (case, params) in [
        ("phone-fleet-stale", set(true, 0, &old_fleet, "old-fleet")),
        (
            "phone-fleet-missing",
            json!({"on":true,"expect_log_position":0,"request_key":"missing-fleet"}),
        ),
    ] {
        let refused = exchange(&b, phone, case, SET_OP, params, records).await;
        assert_eq!(refused["code"], "setting_changed");
        assert_eq!(refused["detail"], off);
    }

    let (send, mut notices) = mpsc::unbounded_channel();
    let sink = Wire(send, Mutex::new(None));
    let request = body(crate::watches::CATALOG_INSTALLED, json!({}));
    let handler = &a.machine.handler;
    let client = async {
        let expected =
            |seq| json!({"kind":"resync","cursor":{"incarnation":handler.incarnation,"seq":seq}});
        assert_eq!(notices.recv().await.unwrap(), expected(0));
        let reply = exchange(
            &b,
            phone,
            "phone-fleet-set-on",
            SET_OP,
            set(true, 0, &fleet, "fleet-on"),
            records,
        )
        .await;
        let on = &reply["result"];
        assert_eq!(on["changed_on"], B);
        assert_eq!(on["fleet"], fleet);
        // A's read and watch have not fetched the shared log; B's commit must
        // reach A through the running tail and wake its installed watch.
        assert_eq!(notices.recv().await.unwrap(), expected(1));
        for (machine, route, case) in [
            (&a, DIRECT, "terminal-fleet-read-on"),
            (&b, phone, "phone-fleet-read-on"),
        ] {
            let reply = exchange(machine, route, case, READ, json!({}), records).await;
            assert_eq!(reply["result"]["auto_updates"], *on);
        }
        let refused = exchange(
            &b,
            phone,
            "phone-fleet-key-conflict",
            SET_OP,
            set(true, 0, &old_fleet, "fleet-on"),
            records,
        )
        .await;
        assert_eq!(refused["code"], "request_key_conflict");
        let reply = exchange(
            &a,
            DIRECT,
            "terminal-fleet-set-off",
            SET_OP,
            set(
                false,
                on["log_position"].as_i64().unwrap(),
                &fleet,
                "fleet-off",
            ),
            records,
        )
        .await;
        assert_eq!(reply["result"]["changed_on"], A);
        assert_eq!(reply["result"]["on"], false);
        assert_eq!(notices.recv().await.unwrap(), expected(2));
    };
    tokio::select! {
        result = tokio::time::timeout(std::time::Duration::from_secs(30), client) => {
            result.expect("the installed watch must report both switch-only changes");
        }
        outcome = handler.serve_watch(&sink, &request, DIRECT) => {
            panic!("installed watch closed early: {outcome:?}");
        }
    }
    // The signed fixture uses a fresh first entry ID on every run.
    for row in &mut records[first..] {
        *row = row.replace(&fleet, &"0f".repeat(16));
    }
    ArchiveMachine::close_all([a, b]).await;
}

async fn installed_fleet() -> (World, ArchiveMachine, ArchiveMachine, FakeRegistry) {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let mut a = world.machine(A, &[]);
    let mut b = world.machine(B, &[]);
    let registry = FakeRegistry::start().await;
    crate::served_vectors::serve_signed_install_fixture(&registry, &[PACKAGE]);
    for machine in [&mut a, &mut b] {
        crate::served_vectors::load_signed_install_fixture(
            machine.machine.hub_handler(),
            &registry,
        )
        .await;
        enable_catalog(machine);
        machine.publish_node().await;
    }
    a.machine
        .handler
        .kind_default_work()
        .reconcile_signed_installs()
        .await
        .unwrap();
    for machine in [&a, &b] {
        machine.catch_up_catalog_log().await;
        machine.residence_caught_up().await;
        assert_eq!(
            machine
                .machine
                .store()
                .catalog_install_selection()
                .unwrap()
                .pins[0]
                .name,
            PACKAGE
        );
    }
    (world, a, b, registry)
}

#[tokio::test]
async fn catalog_auto_updates_two_computers_commit_once() {
    let (world, a, b, _registry) = installed_fleet().await;
    advertise(
        &world,
        &b,
        &[entorhinal_core::catalog_install_target::SET_OP],
    )
    .await;
    let fleet = a
        .machine
        .store()
        .catalog_auto_updates()
        .unwrap()
        .fleet
        .unwrap();
    let blocked = refusal(
        a.call(
            DIRECT,
            SET_OP,
            set(true, 0, &fleet, "automatic-unsupported"),
        )
        .await,
    );
    assert_eq!(blocked["code"], "peer_build_too_old", "{blocked}");
    assert!(!a.machine.store().catalog_auto_updates().unwrap().on);
    b.publish_node().await;
    let setting = module_result(
        a.call(DIRECT, SET_OP, set(true, 0, &fleet, "automatic-switch-on"))
            .await,
    );
    assert_eq!(setting["on"], true);
    assert_eq!(setting["changed_on"], A);
    let on = setting["log_position"].as_i64().unwrap();
    for machine in [&a, &b] {
        machine.catch_up_catalog_log().await;
    }
    let mut next = a.machine.store().catalog_install_selection().unwrap();
    assert_eq!(next.pins[0].version, "1.0.1");
    next.pins[0].version = "1.1.0".into();
    *next
        .closure
        .iter_mut()
        .find(|pin| pin.name == PACKAGE)
        .unwrap() = next.pins[0].exact_pin();
    let proof = |machine: &ArchiveMachine| AutomaticInstall {
        switch_position: on,
        switch_fleet: Some(fleet.clone()),
        package: PACKAGE.into(),
        version: "1.1.0".into(),
        review_digest: "21".repeat(32),
        computer: machine.box_id.into(),
        first_party: [PACKAGE.into()].into(),
    };
    let edit = |key| {
        crate::catalog_install_target::Change::decode(json!({
            "request_key":key,"update":{"name":PACKAGE,"version":"1.1.0"}
        }))
        .unwrap()
    };
    let a_work = a.machine.handler.install_work();
    let b_work = b.machine.handler.install_work();
    let (entered, resume) = world.broker.log_send.hold(A);
    let first =
        a_work.commit_prepared_automatic_for_test(edit("auto-race-A"), next.clone(), proof(&a));
    tokio::pin!(first);
    tokio::select! {
        early = &mut first => panic!("the first update never reached the shared append: {early:?}"),
        reached = entered => reached.unwrap(),
    }
    let b_result = b_work
        .commit_prepared_automatic_for_test(edit("auto-race-B"), next, proof(&b))
        .await;
    resume.send(()).unwrap();
    let a_result = first.await;
    assert!(
        a_result.is_err() && b_result.is_ok(),
        "{a_result:?} {b_result:?}"
    );
    for machine in [&a, &b] {
        machine.catch_up_catalog_log().await;
        let store = machine.machine.store();
        assert_eq!(
            store.identity_log_status().unwrap().last_applied_position,
            on + 1
        );
        assert_eq!(
            store.catalog_install_selection().unwrap().pins[0].version,
            "1.1.0"
        );
        let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM catalog_auto_update_audit", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
            1
        );
    }
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn catalog_auto_updates_regression_late_tombstone() {
    let (world, a, b, _registry) = installed_fleet().await;
    let store = a.machine.store();
    let fleet = store.catalog_auto_updates().unwrap().fleet.unwrap();
    let on = module_result(
        a.call(DIRECT, SET_OP, set(true, 0, &fleet, "turn-on"))
            .await,
    )["log_position"]
        .as_i64()
        .unwrap();
    let mut next = store.catalog_install_selection().unwrap();
    next.pins[0].version = "1.1.0".into();
    *next
        .closure
        .iter_mut()
        .find(|pin| pin.name == PACKAGE)
        .unwrap() = next.pins[0].exact_pin();
    let candidate = next.closure.clone();
    let proof = AutomaticInstall {
        switch_position: on,
        switch_fleet: Some(fleet),
        package: PACKAGE.into(),
        version: "1.1.0".into(),
        review_digest: "21".repeat(32),
        computer: A.into(),
        first_party: [PACKAGE.into()].into(),
    };
    let change = crate::catalog_install_target::Change::decode(json!({
        "request_key":"auto-late-tombstone","update":{"name":PACKAGE,"version":"1.1.0"}
    }))
    .unwrap();
    let work = a.machine.handler.install_work();
    let (entered, resume) = world.broker.before_log_send.hold(A);
    let result = {
        let append = work.commit_prepared_automatic_for_test(change, next, proof);
        tokio::pin!(append);
        tokio::select! {
            early = &mut append => panic!("update did not reach pre-dispatch: {early:?}"),
            reached = entered => reached.unwrap(),
        }
        let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
        db.execute(
            "INSERT OR REPLACE INTO catalog_status VALUES(?1,'1.1.0',NULL,1,'','',0,?2,'')",
            rusqlite::params![
                PACKAGE,
                json!({"state":"tombstoned","name":PACKAGE,"version":"1.1.0"}).to_string()
            ],
        )
        .unwrap();
        assert!(store.catalog_blocked_pin(&candidate).unwrap().is_some());
        assert_eq!(
            store.identity_log_status().unwrap().last_applied_position,
            on
        );
        resume.send(()).unwrap();
        append.await
    };
    b.catch_up_catalog_log().await;
    assert_eq!(
        b.machine.store().catalog_install_selection().unwrap().pins[0].version,
        "1.0.1",
        "{result:?}"
    );
    assert_eq!(result.unwrap_err().code, "operator_approval_stale");
    drop(store);
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn catalog_auto_updates_manual_removal_respects_peer_capabilities() {
    use crate::catalog_install_target::remove::{PREVIEW, REMOVE};
    use entorhinal_core::{
        catalog_auto_updates::{AUDIT_OP, TRIED_OP},
        catalog_default_install::SHARED_OP as DEFAULTS,
        catalog_install_target::{CUTOVER, INSTALL_SET},
    };

    for supports_tried in [false, true] {
        let (world, a, b, _registry) = installed_fleet().await;
        let store = a.machine.store();
        let fleet = store.catalog_auto_updates().unwrap().fleet.unwrap();
        if !supports_tried {
            let mut capabilities = [CUTOVER, INSTALL_SET, SET_OP, AUDIT_OP, DEFAULTS];
            capabilities.sort_unstable();
            advertise(&world, &b, &capabilities).await;
            let refused = refusal(
                a.call(DIRECT, SET_OP, set(true, 0, &fleet, "turn-on"))
                    .await,
            );
            assert_eq!(refused["code"], "peer_build_too_old", "{refused}");
            assert_eq!(refused["detail"]["op"], TRIED_OP, "{refused}");
            assert!(!store.catalog_auto_updates().unwrap().on);
        }
        let plan = module_result(a.call(DIRECT, PREVIEW, json!({"package":PACKAGE})).await);
        let removed = module_result(a.call(DIRECT, REMOVE, json!({
            "package":PACKAGE,"plan_digest":plan["plan_digest"],"request_key":"manual-remove"
        })).await);
        assert_eq!(removed["noop"], false, "{removed}");
        b.catch_up_catalog_log().await;
        for machine in [&a, &b] {
            let store = machine.machine.store();
            assert!(!store
                .catalog_install_selection()
                .unwrap()
                .closure
                .iter()
                .any(|pin| pin.name == PACKAGE));
            let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
            use rusqlite::OptionalExtension;
            let reason: Option<String> = db.query_row(
                "SELECT reason FROM catalog_auto_update_tried WHERE package=?1 AND version='1.0.1'",
                [PACKAGE], |r| r.get(0),
            ).optional().unwrap();
            assert_eq!(reason.as_deref(), supports_tried.then_some("removed"));
        }
        drop(store);
        ArchiveMachine::close_all([a, b]).await;
    }
}
