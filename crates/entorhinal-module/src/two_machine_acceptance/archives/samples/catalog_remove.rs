use super::{project_unplace::advertise, *};
use crate::catalog_install_target::remove::{PREVIEW, REMOVE};
use crate::catalog_use::{SET, USED_BY};
use crate::fleet_record::{self, UnverifiedRecord};
use crate::hub_write::Transport;
use crate::served_vectors::{published_file, refusal};
use crate::tests::reserved;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_install_target::{
    InstallPin, InstallSelection, InstalledBy, CUTOVER, INSTALL_SET,
};
use std::sync::atomic::Ordering;

const PERSONA: &str = "@example/fleet-persona";
const STAMP: &str = "fixture-incarnation-1";
const PLEXUS: RouteKey = (105, 1);
const FIXTURE_OPS: &[&str] = &[CUTOVER, INSTALL_SET];

async fn advertise_without_cutover(world: &World, machine: &ArchiveMachine, deadline: Instant) {
    let computer = machine.box_id;
    let key = hub_moves::node_key(computer);
    let transport = LinkTransport(
        world.broker.clone(),
        machine.machine.handler.health.clone(),
        computer,
    );
    let current = transport.kv_entry(&key, deadline).await.unwrap().unwrap();
    let advertisement = UnverifiedRecord::parse(&key, &current.value.unwrap())
        .unwrap()
        .verify(&world.keys.public_hex())
        .unwrap();
    let mut node: hub_moves::Node =
        serde_json::from_slice(&advertisement.open(world.keys.as_ref()).await.unwrap()).unwrap();
    let ops = node.shared_ops.as_mut().unwrap();
    assert!(ops.iter().any(|op| op == CUTOVER));
    ops.retain(|op| op != CUTOVER);
    let mut header = advertisement.header().clone();
    header.entry_id = format!("{:032x}", current.revision + 1);
    let bytes = fleet_record::prepare(
        &signer(&world.keys),
        world.keys.as_ref(),
        &header,
        &json!(node),
    )
    .await
    .unwrap();
    world
        .broker
        .write(&key, current.revision, bytes.into_bytes())
        .unwrap();
}

fn selection_body() -> Value {
    let pin = InstallPin {
        name: PERSONA.into(),
        version: "1.0.0".into(),
        kind: Kind::Persona,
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
    let selection = InstallSelection {
        closure: vec![pin.exact_pin()],
        pins: vec![pin],
        incarnations: [(PERSONA.into(), STAMP.into())].into(),
        ..Default::default()
    };
    json!({"op":"catalog.install_target_set","selection":selection})
}

fn record(
    records: &mut Vec<String>,
    case: &str,
    op: &str,
    params: &Value,
    response: HandlerOutcome,
    err: Option<&str>,
) -> Value {
    let mut record = json!({"case":case,"principal":Principal::Direct,"request_bytes":json!({"method":op,"params":params}).to_string()});
    let value = if let Some(code) = err {
        let value = refusal(response);
        assert_eq!(value["code"], code, "{case}: {value}");
        record["outcome"] = json!("error");
        record["error"] = value.clone();
        value
    } else {
        let bytes = crate::tool_provider::tests::response_body(response);
        record["outcome"] = json!("response");
        record["reply_bytes"] = json!(std::str::from_utf8(&bytes).unwrap());
        serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
    };
    records.push(format!("  {record}"));
    value
}

async fn fleet_with_persona() -> (World, ArchiveMachine) {
    let world = World::new().await;
    world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
    let machine = world.machine(A, &[]);
    machine.enable_catalog_log();
    machine.publish_node().await;
    machine
        .append_catalog_fixture("persona", selection_body())
        .await;
    machine.wait_for_membership_ready().await;
    machine.residence_caught_up().await;
    (world, machine)
}

async fn catalog_read(machine: &ArchiveMachine, method: &str, params: &Value) -> HandlerOutcome {
    // ArchiveMachine::call waits until it can resolve which computer holds
    // each agent. These reads must answer even when that hub view is offline.
    Box::pin(
        machine
            .machine
            .handler
            .handle_served_request(&body(method, params.clone()), DIRECT),
    )
    .await
}

#[tokio::test]
async fn catalog_remove_from_all_preview_requires_reachable_ready_hub() {
    let (world, machine) = fleet_with_persona().await;
    let params = json!({"package":PERSONA});
    let mut records = Vec::new();
    let movement = &machine.machine.handler.health.hub.movement;

    world.broker.offline_log.send_replace(Some(A));
    record(
        &mut records,
        "hub_offline",
        PREVIEW,
        &params,
        catalog_read(&machine, PREVIEW, &params).await,
        Some("hub_unavailable"),
    );
    world.broker.offline_log.send_replace(None);

    movement.join_applying.store(true, Ordering::Release);
    record(
        &mut records,
        "join_applying",
        PREVIEW,
        &params,
        catalog_read(&machine, PREVIEW, &params).await,
        Some("hub_not_ready"),
    );
    movement.join_applying.store(false, Ordering::Release);

    let connection = movement.connection();
    let installed = movement.installed_id();
    let mut moving = connection.clone();
    moving.hub = Some(crate::hub_move::HubRef {
        id: "fixture-next-hub".into(),
        generation: 1,
    });
    movement.set_installed(Some("fixture-previous-hub".into()));
    movement.observe(moving);
    assert!(movement.seeding());
    record(
        &mut records,
        "seeding",
        PREVIEW,
        &params,
        catalog_read(&machine, PREVIEW, &params).await,
        Some("hub_not_ready"),
    );
    movement.observe(connection);
    movement.set_installed(installed);

    record(
        &mut records,
        "hub_recovered",
        PREVIEW,
        &params,
        catalog_read(&machine, PREVIEW, &params).await,
        None,
    );
    published_file("catalog-remove-v1", "preview-link.json", records);
    ArchiveMachine::close_all([machine]).await;
}

#[tokio::test]
async fn catalog_use_used_by_marks_the_disconnected_copy() {
    let (world, machine) = fleet_with_persona().await;
    let mut records = Vec::new();
    let params = json!({"package":PERSONA});
    let online = record(
        &mut records,
        "linked",
        USED_BY,
        &params,
        catalog_read(&machine, USED_BY, &params).await,
        None,
    );
    assert_eq!(online, json!({"package":PERSONA,"users":[]}));

    world.broker.offline_log.send_replace(Some(A));
    until(|| async {
        machine
            .machine
            .handler
            .health
            .hub_membership
            .load(Ordering::Acquire)
            != 2
    })
    .await;
    let offline = record(
        &mut records,
        "disconnected",
        USED_BY,
        &params,
        catalog_read(&machine, USED_BY, &params).await,
        None,
    );
    assert_eq!(
        offline,
        json!({"package":PERSONA,"users":[],"uses_behind":true})
    );

    published_file("catalog-use-v1", "used-by-link.json", records);
    ArchiveMachine::close_all([machine]).await;
}

#[tokio::test]
async fn catalog_installed_watch_notices_when_the_local_copy_goes_behind_and_recovers() {
    use crate::{catalog_installed::METHOD, watches::CATALOG_INSTALLED};

    let (world, machine) = fleet_with_persona().await;
    let handler = &machine.machine.handler;
    // Without agent residence tracking the auto-update setting is absent
    // throughout, so a change to that setting cannot mask a missing notice.
    handler.stop_hub_residence().await;
    let request = body(CATALOG_INSTALLED, json!({}));
    let (send, mut received) = mpsc::unbounded_channel();
    let wire = Wire(send, Mutex::new(None));
    let stream = handler.serve_watch(&wire, &request, DIRECT);
    let client = async {
        let mut records = Vec::new();
        let params = json!({});
        let mut inventories = Vec::new();
        for (seq, (case, offline)) in [
            ("linked", None),
            ("disconnected", Some(A)),
            ("reconnected", None),
        ]
        .into_iter()
        .enumerate()
        {
            world.broker.offline_log.send_replace(offline);
            let frame = received.recv().await.unwrap();
            assert_eq!(
                frame,
                json!({"kind":"resync","cursor":{"incarnation":handler.incarnation,"seq":seq}})
            );
            records.push(format!("  {}", json!({
                "case":case, "principal":Principal::Direct, "request_bytes":std::str::from_utf8(&request).unwrap(),
                "outcome":"notice", "notice": {"kind":"resync","cursor":{"incarnation":"fixture-incarnation","seq":seq}}
            })));
            let inventory = record(
                &mut records,
                case,
                METHOD,
                &params,
                catalog_read(&machine, METHOD, &params).await,
                None,
            );
            assert_eq!(
                inventory.get("uses_behind"),
                offline.map(|_| &Value::Bool(true))
            );
            inventories.push(inventory);
        }
        assert_eq!(inventories[0], inventories[2]);
        inventories[1]
            .as_object_mut()
            .unwrap()
            .remove("uses_behind");
        assert_eq!(inventories[0], inventories[1]);
        published_file("catalog-installed-v1", "uses-behind.json", records);
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::select! {
            () = client => {},
            outcome = stream => panic!("installed watch ended: {outcome:?}"),
        }
    })
    .await
    .expect("installed watch must notice both connection changes");
    ArchiveMachine::close_all([machine]).await;
}

#[tokio::test(start_paused = true)]
async fn catalog_remove_from_all_replans_at_head_and_peer_applies_the_after_image() {
    drive(async {
        let world = World::new().await;
        world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
        let a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        a.enable_catalog_log();
        b.enable_catalog_log();
        for machine in [&a, &b] {
            machine.machine.handler.route_admissions().insert(PLEXUS, RouteAdmission::from_bind(Some(reserved("plexus")), None));
        }
        a.publish_node().await;
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        advertise(&world, &a, FIXTURE_OPS).await;
        a.append_catalog_fixture("persona", selection_body()).await;
        world.peers.0.send_replace([A,B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        b.publish_node().await;
        advertise_without_cutover(&world, &b, deadline).await;
        b.catch_up_catalog_log().await;
        let params = json!({"package":PERSONA});
        let mut records = Vec::new();
        let before = record(&mut records,"preview",PREVIEW,&params,a.call(DIRECT,PREVIEW,params.clone()).await,None);
        assert_eq!(before["leaving"], json!([{"name":PERSONA,"version":"1.0.0","incarnation":STAMP}]));
        let old = json!({"package":PERSONA,"plan_digest":before["plan_digest"],"request_key":"old-peer"});
        let error = record(&mut records,"step_1_peer",REMOVE,&old,a.call(DIRECT,REMOVE,old.clone()).await,Some("peer_build_too_old"));
        assert_eq!(error["detail"]["op"], CUTOVER);
        b.publish_node().await;

        let (entered, resume) = world.broker.log_send.hold(A);
        let racing = json!({"package":PERSONA,"plan_digest":before["plan_digest"],"request_key":"racing-remove"});
        let mut remove = Box::pin(a.call(DIRECT, REMOVE, racing.clone()));
        tokio::select! {
            premature = &mut remove => panic!("confirmed removal did not reach the hub: {premature:?}"),
            reached = entered => reached.unwrap(),
        }
        {
            let reply = b.call(PLEXUS, SET, json!({"package":PERSONA,"incarnation":STAMP,"user":{"kind":"agent","id":AGENT},"owner":"plexus","request_key":"racing-use"})).await;
            assert!(matches!(reply, HandlerOutcome::Response(_)), "{}", refusal(reply));
            resume.send(()).unwrap();
        }
        let result = remove.await;
        record(&mut records,"stale_confirmation",REMOVE,&racing,result,Some("operator_approval_stale"));
        let after = record(&mut records,"preview_detach",PREVIEW,&params,a.call(DIRECT,PREVIEW,params.clone()).await,None);
        assert_eq!(after["uses"], json!([{"package":PERSONA,"user":{"kind":"agent","id":AGENT},"owner":"plexus","detach":"auto"}]));
        assert_ne!(before["plan_digest"],after["plan_digest"]);
        let fresh = json!({"package":PERSONA,"plan_digest":after["plan_digest"],"request_key":"fresh-remove"});
        let removed = record(&mut records,"removed",REMOVE,&fresh,a.call(DIRECT,REMOVE,fresh.clone()).await,None);
        assert_eq!(removed["noop"], false);
        b.catch_up_catalog_log().await;
        for machine in [&a,&b] {
            assert!(machine.machine.store().catalog_install_selection().unwrap().closure.is_empty());
            let uses = crate::tool_provider::tests::response_body(machine.call(DIRECT,USED_BY,params.clone()).await);
            assert_eq!(serde_json::from_slice::<Value>(&uses).unwrap()["result"]["users"], json!([]));
        }
        published_file("catalog-remove-v1","fleet.json",records);
        ArchiveMachine::close_all([a,b]).await;
    }).await;
}

#[tokio::test(start_paused = true)]
async fn kind_defaults_two_computers_replan_keeps_explicit_clear() {
    drive(async {
        use entorhinal_catalog::record::MemoryRole;
        const DOMAIN: &str = "@cortexkit/software";
        const PACK: &str = "@cortexkit/memory-swe";
        let world = World::new().await;
        world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
        let a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        a.enable_catalog_log();
        b.enable_catalog_log();
        a.publish_node().await;
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        advertise(&world, &a, FIXTURE_OPS).await;
        let pin = InstallPin {name:PACK.into(),version:"1.2.0".into(),kind:Kind::MemoryProfile,role:Some(MemoryRole::Project),
            source:entorhinal_core::catalog_pin_source::PinSource::Catalog(entorhinal_core::catalog_pin_source::CatalogDigests {manifest_sha256:"01".repeat(32),archive_sha256:"02".repeat(32),publisher_fingerprint:"03".repeat(32)}),
            installed_by:InstalledBy::Person,card_id:None,set_at_ms:700};
        let selection = InstallSelection {closure:vec![pin.exact_pin()],pins:vec![pin],incarnations:[(PACK.into(),STAMP.into())].into(),..Default::default()};
        a.append_catalog_fixture("pack",json!({"op":"catalog.install_target_set","selection":selection})).await;
        let domains = json!({(DOMAIN):PACK});
        a.append_catalog_fixture("statement",json!({"op":"project_pack.default_set","request":{"statement_seq":3,"domains":domains,"projects":{}},
            "statement":[3,domains],"selection":null,"projects":{},"set_at_ms":700,"uses":{"delete":[],"write":[{
                "key":{"package":PACK,"user":{"kind":"kind","id":DOMAIN},"owner":"entorhinal"},"incarnation":STAMP,"detach":"refuse"
            }]}})).await;
        world.peers.0.send_replace([A,B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        b.publish_node().await;
        advertise(&world, &b, FIXTURE_OPS).await;
        for id in ["pj-offline-project","pj-cleared-project"] {
            let root = a.machine.repo(id, &[]);
            let result = a.call(DIRECT,"register",json!({"projectId":id,"name":id,"roots":[root],"domain":DOMAIN})).await;
            assert!(matches!(result,HandlerOutcome::Response(_)),"{}",refusal(result));
            assert_eq!(a.machine.store().project_pack(id).unwrap()["state"],"unset");
        }
        b.catch_up_catalog_log().await;
        let before = [&a,&b].map(|machine| machine.machine.store().verify().unwrap().replay);
        let worker = b.machine.handler.kind_default_work();
        let (entered,resume) = world.broker.log_send.hold(B);
        let mut follow = Box::pin(worker.reconcile(deadline));
        tokio::select! {
            premature = &mut follow => panic!("default follow-up did not reach hub: {premature:?}"),
            reached = entered => reached.unwrap(),
        }
        let clear = a.call(DIRECT,"project.clear_pack",json!({"project_id":"pj-cleared-project","request_key":"clear-before-default"})).await;
        assert!(matches!(clear,HandlerOutcome::Response(_)),"{}",refusal(clear));
        resume.send(()).unwrap();
        follow.await.unwrap();
        a.catch_up_catalog_log().await;
        for (machine, baseline) in [&a,&b].into_iter().zip(before) {
            let store = machine.machine.store();
            assert_eq!(store.project_pack("pj-offline-project").unwrap()["pack"]["name"],PACK);
            assert_eq!(store.project_pack("pj-cleared-project").unwrap()["state"],"unset");
            // This stand-in seeds local agents before creating the signed log.
            // The follow-up must not add any discrepancies to that baseline.
            assert_eq!(store.verify().unwrap().replay,baseline);
        }
        ArchiveMachine::close_all([a,b]).await;
    }).await;
}

#[tokio::test(start_paused = true)]
async fn catalog_cutover_waits_for_peer_then_replays_on_both_computers() {
    use entorhinal_catalog::record::MemoryRole;
    use entorhinal_core::catalog_use::Membership;
    drive(async {
        const DOMAIN: &str = "@cortexkit/software";
        const PACK: &str = "@cortexkit/memory-swe";
        let world = World::new().await;
        world.peers.0.send_replace(vec![anchor(A, &world.keys)]);
        let a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        a.enable_catalog_log();
        b.enable_catalog_log();
        a.publish_node().await;
        let deadline = Instant::now() + std::time::Duration::from_secs(15);
        advertise(&world, &a, FIXTURE_OPS).await;
        let pin = InstallPin { name:PACK.into(),version:"1.2.0".into(),kind:Kind::MemoryProfile,role:Some(MemoryRole::Project),
            source:entorhinal_core::catalog_pin_source::PinSource::Catalog(entorhinal_core::catalog_pin_source::CatalogDigests {manifest_sha256:"a".repeat(64),archive_sha256:"b".repeat(64),publisher_fingerprint:"c".repeat(64)}),installed_by:InstalledBy::Person,card_id:None,set_at_ms:700 };
        let pack = json!({"name":PACK,"version":"1.2.0","manifest_sha256":pin.source.catalog().unwrap().manifest_sha256,"archive_sha256":pin.source.catalog().unwrap().archive_sha256,"publisher_fingerprint":pin.source.catalog().unwrap().publisher_fingerprint});
        let root = a.machine.repo("xurl", &[]);
        assert!(matches!(a.call(DIRECT,"register",json!({"projectId":"pj-xurl","name":"xurl","roots":[root]})).await, HandlerOutcome::Response(_)));
        a.append_catalog_fixture("legacy-assignment", json!({"op":"project_pack.set","project_id":"pj-xurl","pack":pack,"set_at_ms":700,"set_by":"direct"})).await;
        world.peers.0.send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        b.publish_node().await;
        advertise_without_cutover(&world, &b, deadline).await;
        b.catch_up_catalog_log().await;

        let body = json!({"op":CUTOVER,"selection":InstallSelection {closure:vec![pin.exact_pin()],pins:vec![pin],incarnations:[(PACK.into(),STAMP.into())].into(),..Default::default()},
            "packs":{"pj-xurl":pack},"statement":[1,{(DOMAIN):PACK}]});
        let error = a.try_append_catalog_fixture("cutover-before-peer-upgrade", body.clone()).await.unwrap_err();
        assert_eq!(error.code,"peer_build_too_old");
        assert_eq!(error.detail.unwrap()["op"], CUTOVER);
        for machine in [&a,&b] {
            let store = machine.machine.store();
            assert_eq!(store.project_pack("pj-xurl").unwrap()["pack"], pack);
            assert_eq!(store.catalog_legacy_pack_count().unwrap(),1);
        }
        let before = [&a,&b].map(|machine| machine.machine.store().verify().unwrap().replay);
        b.publish_node().await;
        a.append_catalog_fixture("cutover-after-peer-upgrade",body).await;
        b.catch_up_catalog_log().await;
        for (machine, baseline) in [&a,&b].into_iter().zip(before) {
            let store = machine.machine.store();
            assert_eq!(store.catalog_legacy_pack_count().unwrap(),0);
            assert_eq!(store.project_pack("pj-xurl").unwrap()["pack"],pack);
            assert_eq!(store.catalog_used_by(PACK, Membership::Local(None)).unwrap()["users"], json!([
                {"user":{"kind":"kind","id":DOMAIN},"owner":"entorhinal","detach":"refuse"},
                {"user":{"kind":"project","id":"pj-xurl"},"owner":"entorhinal","detach":"auto"},
            ]));
            assert_eq!(store.verify().unwrap().replay, baseline);
        }
        ArchiveMachine::close_all([a,b]).await;
    }).await;
}
