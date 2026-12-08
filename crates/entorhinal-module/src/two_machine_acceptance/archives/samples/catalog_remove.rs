use super::*;
use crate::catalog_install_target::remove::{PREVIEW, REMOVE};
use crate::catalog_use::{SET, USED_BY};
use crate::fleet_record::{self, Header, UnverifiedRecord};
use crate::hub_write::{KvEntry, Transport};
use crate::served_vectors::{published_file, refusal};
use crate::tests::reserved;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_install_target::{
    InstallPin, InstallSelection, InstalledBy, CUTOVER, INSTALL_SET,
};

const PERSONA: &str = "@example/fleet-persona";
const STAMP: &str = "fixture-incarnation-1";
const PLEXUS: RouteKey = (105, 1);

async fn advertise(world: &World, computer: &str, current: KvEntry) {
    let key = hub_moves::node_key(computer);
    let advertisement = UnverifiedRecord::parse(&key, &current.value.unwrap()).unwrap();
    let expected = current.revision;
    let bytes = fleet_record::prepare(
        &signer(&world.keys),
        world.keys.as_ref(),
        &Header {
            kind: "node".into(),
            key: key.clone(),
            writer: computer.into(),
            writer_ep: advertisement.header().writer_ep,
            entry_id: format!("{:032x}", expected + 1),
        },
        &json!(hub_moves::Node {
            v: 1,
            box_id: computer.into(),
            participants: vec![],
            engram_hub_cuts: false,
            shared_ops: Some(vec![CUTOVER.into(), INSTALL_SET.into()]),
            install_pin_digest: None,
            install_incarnation_digest: None,
            install_trust_waiting: None,
            written_at: 700
        }),
    )
    .await
    .unwrap();
    world
        .broker
        .write(&key, expected, bytes.into_bytes())
        .unwrap();
}

fn selection_body() -> Value {
    let pin = InstallPin {
        name: PERSONA.into(),
        version: "1.0.0".into(),
        kind: Kind::Persona,
        role: None,
        manifest_sha256: "01".repeat(32),
        archive_sha256: "02".repeat(32),
        publisher_fingerprint: "03".repeat(32),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    };
    let selection = InstallSelection {
        closure: vec![pin.exact_pin()],
        pins: vec![pin],
        incarnations: [(PERSONA.into(), STAMP.into())].into(),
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
        let a_transport = LinkTransport(world.broker.clone(), a.machine.handler.health.clone(), A);
        let a_node = a_transport.kv_entry(&hub_moves::node_key(A), deadline).await.unwrap().unwrap();
        advertise(&world, A, a_node).await;
        a.append_catalog_fixture("persona", selection_body()).await;
        world.peers.0.send_replace([A,B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        b.publish_node().await;
        let b_transport = LinkTransport(world.broker.clone(), b.machine.handler.health.clone(), B);
        let old_node = b_transport.kv_entry(&hub_moves::node_key(B), deadline).await.unwrap().unwrap();
        b.catch_up_catalog_log().await;
        let params = json!({"package":PERSONA});
        let mut records = Vec::new();
        let before = record(&mut records,"preview",PREVIEW,&params,a.call(DIRECT,PREVIEW,params.clone()).await,None);
        assert_eq!(before["leaving"], json!([{"name":PERSONA,"version":"1.0.0","incarnation":STAMP}]));
        let old = json!({"package":PERSONA,"plan_digest":before["plan_digest"],"request_key":"old-peer"});
        let error = record(&mut records,"step_1_peer",REMOVE,&old,a.call(DIRECT,REMOVE,old.clone()).await,Some("peer_build_too_old"));
        assert_eq!(error["detail"]["op"], CUTOVER);
        advertise(&world, B, old_node).await;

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
        let a_transport = LinkTransport(world.broker.clone(), a.machine.handler.health.clone(), A);
        advertise(&world,A,a_transport.kv_entry(&hub_moves::node_key(A),deadline).await.unwrap().unwrap()).await;
        let pin = InstallPin {name:PACK.into(),version:"1.2.0".into(),kind:Kind::MemoryProfile,role:Some(MemoryRole::Project),
            manifest_sha256:"01".repeat(32),archive_sha256:"02".repeat(32),publisher_fingerprint:"03".repeat(32),
            installed_by:InstalledBy::Person,card_id:None,set_at_ms:700};
        let selection = InstallSelection {closure:vec![pin.exact_pin()],pins:vec![pin],incarnations:[(PACK.into(),STAMP.into())].into()};
        a.append_catalog_fixture("pack",json!({"op":"catalog.install_target_set","selection":selection})).await;
        let domains = json!({(DOMAIN):PACK});
        a.append_catalog_fixture("statement",json!({"op":"project_pack.default_set","request":{"statement_seq":3,"domains":domains,"projects":{}},
            "statement":[3,domains],"selection":null,"projects":{},"set_at_ms":700,"uses":{"delete":[],"write":[{
                "key":{"package":PACK,"user":{"kind":"kind","id":DOMAIN},"owner":"entorhinal"},"incarnation":STAMP,"detach":"refuse"
            }]}})).await;
        world.peers.0.send_replace([A,B].map(|id| anchor(id, &world.keys)).to_vec());
        a.refresh_catalog_roster().await;
        b.publish_node().await;
        let b_transport = LinkTransport(world.broker.clone(),b.machine.handler.health.clone(),B);
        advertise(&world,B,b_transport.kv_entry(&hub_moves::node_key(B),deadline).await.unwrap().unwrap()).await;
        for id in ["offline-project","cleared-project"] {
            let result = a.call(DIRECT,"register",json!({"projectId":id,"name":id,"roots":[],"domain":DOMAIN})).await;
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
        let clear = a.call(DIRECT,"project.clear_pack",json!({"project_id":"cleared-project","request_key":"clear-before-default"})).await;
        assert!(matches!(clear,HandlerOutcome::Response(_)),"{}",refusal(clear));
        resume.send(()).unwrap();
        follow.await.unwrap();
        a.catch_up_catalog_log().await;
        for (machine, baseline) in [&a,&b].into_iter().zip(before) {
            let store = machine.machine.store();
            assert_eq!(store.project_pack("offline-project").unwrap()["pack"]["name"],PACK);
            assert_eq!(store.project_pack("cleared-project").unwrap()["state"],"unset");
            // This stand-in seeds local agents before creating the signed log.
            // The follow-up must not add any discrepancies to that baseline.
            assert_eq!(store.verify().unwrap().replay,baseline);
        }
        ArchiveMachine::close_all([a,b]).await;
    }).await;
}
