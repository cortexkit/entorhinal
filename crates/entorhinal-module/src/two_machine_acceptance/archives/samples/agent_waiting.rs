use super::*;
use crate::{
    claims::{WAITING_FOR, WHERE, WHERE_MANY},
    served_vectors::bus_changes_tests::{Published, KEYS},
    tests::reserved,
};
use entorhinal_core::{
    agent_waiting::{CarriedStream, WaitingModule},
    move_store::{AgentMove, MoveSide},
};

const CUT: &str = "11223344556677889900aabbccddeeff";
const UNKNOWN: &str = "agent_0000000000000099";
const MARKER: &str = "agent.waiting";
const AUTOMATION: &str = "automations";
const BROWSER: &str = "browser";
const PARTICIPANT: RouteKey = (705, 1);

fn stream(module: &str) -> WaitingModule {
    WaitingModule {
        module: module.into(),
        streams: vec![CarriedStream {
            session_ref: format!("0123456789abcdef0123456789abcdef:reserved:{module}"),
            floor: 12,
            end: 42,
            digest: "a".repeat(64),
        }],
    }
}

fn received_move() -> AgentMove {
    AgentMove {
        cut_id: CUT.into(),
        agent_id: AGENT.into(),
        side: MoveSide::Receiver,
        peer: B.into(),
        step: MoveStep::Activating,
        plan: json!({}),
        request_body: None,
        record_version: 0,
        claim_version: None,
        claim_take_body: None,
        claim_take_version: None,
        claim_landed_version: None,
        seal_sent: false,
        abort_requested: None,
        hold: None,
        cut_accept: None,
        reason: None,
        detail: None,
        request_key: None,
        attempts: 0,
        activated_at_ms: None,
        created_at_ms: 650,
        updated_at_ms: 680,
        kind: None,
        archive_id: None,
        protection_ticket: None,
    }
}

fn assert_where(result: &Value, waiting: &[&str]) {
    assert_eq!(result["status"], "held_here");
    if waiting.is_empty() {
        assert!(result.get("waiting_modules").is_none());
    } else {
        assert_eq!(result["waiting_modules"], json!(waiting));
    }
}

#[tokio::test]
async fn agent_waiting_records_match_published_files() {
    let world = World::new().await;
    let machine = world.machine(A, &[]);
    claim_ready(&machine, "held_here").await;
    let handler = &machine.machine.handler;
    handler.route_admissions().insert(
        PARTICIPANT,
        RouteAdmission::from_bind(Some(reserved(AUTOMATION)), None),
    );
    let store = machine.machine.store();
    let mut publisher = Published::start(handler, Arc::default());
    let initial = publisher.take(KEYS).await[MARKER].clone();
    publisher.idle().await;

    let mut waiting = Records::default();
    let mut locations = Records::default();
    let mut batches = Records::default();
    let mut markers = vec![json!({"key":MARKER,"value":initial})];

    let mut row = received_move();
    store.insert_agent_move(&row).unwrap();
    row.step = MoveStep::Activated;
    row.activated_at_ms = Some(690);
    let (mut row, _) = store
        .activate_agent_move_with_waiting(&row, &[], &[], &[stream(BROWSER), stream(AUTOMATION)])
        .unwrap();
    let value = publisher.take(&[MARKER]).await[MARKER].clone();
    markers.push(json!({"key":MARKER,"value":value}));

    let params = json!({"agent_id":AGENT});
    assert_eq!(
        call(
            &mut waiting,
            &machine,
            PARTICIPANT,
            WAITING_FOR,
            params.clone()
        )
        .await["result"],
        json!({"agent_id":AGENT,"waiting":true,"cut_id":CUT,"since_ms":690})
    );
    assert_eq!(
        call(&mut waiting, &machine, ENGRAM, WAITING_FOR, params.clone()).await["result"],
        json!({"agent_id":AGENT,"waiting":false})
    );
    assert_eq!(
        call(
            &mut waiting,
            &machine,
            PARTICIPANT,
            WAITING_FOR,
            json!({"agent_id":UNKNOWN})
        )
        .await["result"],
        json!({"agent_id":UNKNOWN,"waiting":false})
    );
    refuse(
        &mut waiting,
        &machine,
        DIRECT,
        WAITING_FOR,
        params.clone(),
        "caller_forbidden",
    )
    .await;

    row.step = MoveStep::Done;
    assert!(store.update_agent_move(&row).unwrap());
    for (generation, expected, remove) in [
        (3, &[AUTOMATION, BROWSER][..], BROWSER),
        (4, &[AUTOMATION][..], AUTOMATION),
        (4, &[][..], ""),
    ] {
        let single = call(&mut locations, &machine, DIRECT, WHERE, params.clone()).await;
        assert_where(&single["result"], expected);
        let batch = call(
            &mut batches,
            &machine,
            DIRECT,
            WHERE_MANY,
            json!({"agentIds":[AGENT,UNKNOWN]}),
        )
        .await;
        let agents = batch["result"]["agents"].as_array().unwrap();
        assert_eq!(agents.len(), 1);
        assert_eq!(agents[0]["agent_id"], AGENT);
        assert_where(&agents[0], expected);
        if !remove.is_empty() {
            assert!(store.remove_agent_waiting(AGENT, remove, CUT).unwrap());
            let value = publisher.take(&[MARKER]).await[MARKER].clone();
            assert_eq!(value["generation"], generation);
            markers.push(json!({"key":MARKER,"value":value}));
        }
    }
    assert_eq!(
        call(&mut waiting, &machine, PARTICIPANT, WAITING_FOR, params).await["result"],
        json!({"agent_id":AGENT,"waiting":false})
    );
    drop(store);
    ArchiveMachine::close_all([machine]).await;

    assert_eq!(
        markers[0]["value"],
        json!({"generation":0,"incarnation":"acceptance"})
    );
    assert_eq!(
        markers[1]["value"],
        json!({"generation":2,"incarnation":"acceptance"})
    );
    let mut marker_bytes = serde_json::to_vec_pretty(&markers).unwrap();
    marker_bytes.push(b'\n');
    verify_in(
        "../../test-vectors/agent-waiting-v1",
        BTreeMap::from([
            ("marker.json", marker_bytes),
            ("waiting-for.json", waiting.bytes()),
            ("where-many.json", batches.bytes()),
            ("where.json", locations.bytes()),
        ]),
    );
}
