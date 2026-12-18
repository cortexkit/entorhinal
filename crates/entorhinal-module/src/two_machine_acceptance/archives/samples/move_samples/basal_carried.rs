//! Replay Automations' carried-import exchanges at the real driver's participant boundary.

use super::{progress::hand_over, *};
use crate::{
    claims::WAITING_FOR,
    door_client::CutItem,
    late_import::LateImports,
    log_client::service_call_error,
    move_driver::participant_action,
    move_receiver::poll_hub,
    two_machine_acceptance::moves::basal_samples::{load_samples, Sample},
};
use cortexkit_role_agent_data::errors::{driver_action_for, DriverAction, RefusalCode};
use cortexkit_role_agent_data::{
    ops::{ABORT as ABORT_DATA, ACTIVATE, DESCRIBE, DIVERGED, IMPORT},
    Op,
};
use std::collections::BTreeMap;

const BASAL: &str = "basal";
const MODULES: &[&str] = &["runner", BASAL];
const LATE: &str = "late.json";
const MOVED: &str = "move.json";
const REFUSALS: &str = "refusals.json";
const ORIGINAL_REF: &str = "d5acbf637b6119cbd2a2b3f32cc6f140";
const END: u64 = 1351;
const DIGEST: &str = "2c0245271e1d44534fe23ddf0d15d7772654ce6a92aade145a390bf097597430";
const RECORDED_AGENT: &str = "agent_0123456789abcdef";
const WAITING_ROUTE: RouteKey = (901, 1);

fn samples() -> BTreeMap<&'static str, Vec<Sample>> {
    load_samples(
        "basal-agent-data-carried-v1",
        &["README.md", LATE, MOVED, REFUSALS],
        "9dfddfbecee9644eb0da2bcdeada37ec29111bbe01fe8eca678c7b0a46666743",
    )
}

fn refusal_effect(sample: &Sample) -> Effect {
    let error = serde_json::from_value(sample.error.clone().unwrap()).unwrap();
    Effect::FailBefore(service_call_error(subc_client_rs::CallError::Module(error)))
}

fn script_reply(machine: &ArchiveMachine, sample: &Sample) {
    let effect = match (&sample.reply, &sample.error) {
        (Some(reply), None) => Effect::Reply(reply["result"].clone()),
        (None, Some(_)) => refusal_effect(sample),
        _ => panic!("{}: expected one success or error", sample.name),
    };
    machine.participants[BASAL].script(&sample.request.method, effect);
}

fn assert_request(file: &str, sample: &Sample, cut: &str, method: &str, mut params: Value) {
    let at = format!("{file}[{}].request", sample.name);
    assert_eq!(method, sample.request.method, "{at}.method");
    // Rewrite only the scratch fleet's agent and cut IDs. In particular the
    // stream's original sessionRef, floor, end and digest must match unchanged.
    for (field, actual_id, recorded_id) in [
        (
            "/cutId",
            cut,
            sample.request.params["cutId"].as_str().unwrap_or(""),
        ),
        ("/refs/0/ref", AGENT, RECORDED_AGENT),
        ("/carried/agent_id", AGENT, RECORDED_AGENT),
    ] {
        if let Some(recorded) = sample.request.params.pointer(field) {
            assert_eq!(recorded, recorded_id, "{at}{field}: recorded ID");
            let actual = params
                .pointer_mut(field)
                .unwrap_or_else(|| panic!("{at}{field}: driver <missing>, recorded {recorded}"));
            assert_eq!(
                *actual, actual_id,
                "{at}{field}: scratch ID (recorded {recorded})"
            );
            *actual = json!(recorded_id);
        }
    }
    for field in [
        "/carried/kind",
        "/carried/streams/0/sessionRef",
        "/carried/streams/0/floor",
        "/carried/streams/0/end",
        "/carried/streams/0/digest",
    ] {
        assert_eq!(
            params.pointer(field),
            sample.request.params.pointer(field),
            "{at}{field}: driver (left), recording (right)"
        );
    }
    let actual = String::from_utf8(body(method, params)).unwrap();
    let expected =
        String::from_utf8(body(&sample.request.method, sample.request.params.clone())).unwrap();
    assert_eq!(
        actual, expected,
        "{at}: compact RPC body, driver (left), recording (right)"
    );
}

fn assert_calls(calls: &[(String, Value)], expected: &[(&str, &Sample)], cut: &str) {
    for ((method, params), (file, sample)) in calls.iter().zip(expected) {
        assert_request(file, sample, cut, method, params.clone());
    }
    let actual: Vec<_> = calls.iter().map(|(method, _)| method.as_str()).collect();
    let expected: Vec<_> = expected
        .iter()
        .map(|(_, sample)| sample.request.method.as_str())
        .collect();
    assert_eq!(
        actual, expected,
        "Basal request sequence: driver (left), replay (right)"
    );
}

fn stream(floor: u64) -> CutItem {
    CutItem {
        session_ref: ORIGINAL_REF.into(),
        stream: format!("reserved:{BASAL}"),
        end_offset: END,
        digest: DIGEST.into(),
        floor: (floor > 0).then_some(floor),
    }
}

async fn waiting_on_b(floor: u64) -> (ArchiveMachine, ArchiveMachine, String) {
    let world = World::new().await;
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, MODULES);
    let b = world.machine(B, MODULES);
    a.door.set_stream(stream(floor));
    a.participants[BASAL].set_prepare(
        serde_json::from_value(json!({
            "items":[{"ref_kind":"agent","ref":AGENT,"sessionRef":ORIGINAL_REF,
                "stream":"reserved:basal","endOffset":END,"digest":DIGEST,
                "format":"basal-flows/1","frozen":true}],"external":[]
        }))
        .unwrap(),
    );
    b.set_running(RUNNER);
    ready(&a, &b).await;
    advertise_without(&world, &b, &a, &[BASAL], &[]).await;
    until(|| async {
        a.watched_node(B)
            .await
            .is_some_and(|node| !node.participants.iter().any(|p| p.module == BASAL))
    })
    .await;
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "basal-waits").await;
    a.drive_to(&cut, MoveStep::Published).await;
    if floor > 0 {
        a.door.set_cut_floor(&cut, ORIGINAL_REF, floor);
    }
    hand_over(&a, &b, &cut).await;
    b.drive_to(&cut, MoveStep::Done).await;
    a.drive_to(&cut, MoveStep::Released).await;
    claim_ready(&b, "held_here").await;
    claim_ready(&a, "held_elsewhere").await;
    assert!(b.participants[BASAL].wire_calls().is_empty());
    (a, b, cut)
}

async fn waiting_for(b: &ArchiveMachine, cut: &str, expected: bool) {
    let outcome = b
        .call(WAITING_ROUTE, WAITING_FOR, json!({"agent_id":AGENT}))
        .await;
    let HandlerOutcome::Response(bytes) = outcome else {
        panic!("{LATE}[activate].{WAITING_FOR}: {outcome:?}");
    };
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        result["result"]["waiting"], expected,
        "{LATE}[activate].{WAITING_FOR}.waiting"
    );
    if expected {
        assert_eq!(
            result["result"]["cut_id"], cut,
            "{LATE}[activate].{WAITING_FOR}.cut_id"
        );
    }
}

async fn late_replay() {
    let samples = samples();
    let late = &samples[LATE];
    let (a, b, cut) = waiting_on_b(0).await;
    b.machine.handler.route_admissions().insert(
        WAITING_ROUTE,
        RouteAdmission::from_bind(Some(crate::tests::reserved(BASAL)), None),
    );
    waiting_for(&b, &cut, true).await;
    b.set_running(MODULES);
    for sample in late {
        script_reply(&b, sample);
    }
    let worker = b.worker();
    let mut imports = LateImports::default();
    let (entered, resume) = b.gates.hold(ACTIVATE);
    let mut pass = Box::pin(imports.pass(&worker));
    tokio::select! {
        observed = entered => observed.unwrap(),
        result = &mut pass => panic!("{LATE}[activate]: driver stopped before activate: {result:?}"),
    }
    // Import has succeeded, but the driver cannot see an activate reply yet.
    waiting_for(&b, &cut, true).await;
    resume.send(()).unwrap();
    assert_eq!(
        pass.await.unwrap(),
        None,
        "{LATE}[activate]: retry after OK"
    );
    let expected: Vec<_> = late.iter().map(|sample| (LATE, sample)).collect();
    assert_calls(&b.participants[BASAL].wire_calls(), &expected, &cut);
    waiting_for(&b, &cut, false).await;
    assert!(
        b.machine
            .store()
            .agent_waiting_rows(AGENT)
            .unwrap()
            .is_empty(),
        "{LATE}[activate]: waiting row after OK"
    );
    ArchiveMachine::close_all([a, b]).await;
}

fn assert_floor_action() {
    let code = RefusalCode::from_code("floor_unsupported");
    assert_eq!(
        driver_action_for(Op::Import, &code),
        DriverAction::Abort,
        "{REFUSALS}[trimmed-stream].error.code: contract action"
    );
    assert_eq!(
        participant_action(IMPORT, "floor_unsupported"),
        Some(DriverAction::Abort),
        "{REFUSALS}[trimmed-stream].error.code: driver action"
    );
}

async fn move_replay(floor: u64) {
    let samples = samples();
    let (a, b, first_cut) = waiting_on_b(floor).await;
    // The test door does not copy stream bytes between machines. Put the
    // accepted stream on B by its original name before the return move seals it.
    b.door.set_stream(stream(floor));
    let mut records = MoveRecords::default();
    let reply = records
        .call(
            "basal-carried-back",
            &b,
            MOVE,
            move_request(A, "basal-carried-back"),
        )
        .await;
    let cut = records.cut(&reply);
    assert_ne!(cut, first_cut);
    b.drive_to(&cut, MoveStep::Published).await;
    if floor > 0 {
        b.door.set_cut_floor(&cut, ORIGINAL_REF, floor);
    }

    let basal = &a.participants[BASAL];
    let before = basal.wire_calls().len();
    let describe = &samples[LATE][0];
    // The move checks the feature and then checks the declared ref kinds.
    let mut expected = vec![(LATE, describe), (LATE, describe)];
    if floor == 0 {
        expected.extend(samples[MOVED].iter().map(|sample| (MOVED, sample)));
    } else {
        expected.push((MOVED, &samples[MOVED][0]));
        expected.extend(samples[REFUSALS].iter().map(|sample| (REFUSALS, sample)));
    }
    for (_, sample) in &expected {
        script_reply(&a, sample);
    }

    if floor == 0 {
        hand_over(&b, &a, &cut).await;
        a.drive_to(&cut, MoveStep::Done).await;
        b.drive_to(&cut, MoveStep::Released).await;
        assert_calls(&basal.wire_calls()[before..], &expected, &cut);
        assert!(
            a.machine
                .store()
                .agent_waiting_rows(AGENT)
                .unwrap()
                .is_empty(),
            "{MOVED}[activate]: successful move must not leave data waiting"
        );
    } else {
        assert_floor_action();
        a.read_watched(&cut, || a.hub.watched_move(&cut))
            .await
            .unwrap()
            .unwrap();
        poll_hub(&a.worker(), &a.hub).await.unwrap();
        a.drive_to(&cut, MoveStep::Aborted).await;
        let calls = basal.wire_calls();
        let calls = &calls[before..];
        // Diverged on a trimmed stream and abort cleanup are not recorded.
        // Reuse the at-cut answer to reach the recorded import refusal.
        let methods: Vec<_> = calls.iter().map(|(method, _)| method.as_str()).collect();
        assert_eq!(
            methods,
            [DESCRIBE, DESCRIBE, DIVERGED, IMPORT, ABORT_DATA],
            "{REFUSALS}[trimmed-stream]: driver request sequence"
        );
        assert_calls(&calls[..2], &expected[..2], &cut);
        assert_calls(&calls[3..4], &expected[3..], &cut);
        let row = a.row(&cut);
        assert_eq!(
            row.reason.as_deref(),
            Some("participant_refused"),
            "{REFUSALS}[trimmed-stream].outcome.reason"
        );
        let detail = row.detail.unwrap();
        assert_eq!(
            detail["code"], "floor_unsupported",
            "{REFUSALS}[trimmed-stream].outcome.code"
        );
        assert_eq!(
            detail["op"], IMPORT,
            "{REFUSALS}[trimmed-stream].outcome.op"
        );
        assert_eq!(
            detail["module_id"], BASAL,
            "{REFUSALS}[trimmed-stream].outcome.module_id"
        );
    }
    ArchiveMachine::close_all([a, b]).await;
}

async fn late_refusal() {
    let samples = samples();
    let (a, b, cut) = waiting_on_b(1).await;
    b.set_running(MODULES);
    let describe = &samples[LATE][0];
    script_reply(&b, describe);
    // The recorded refusal's request is a move. Reuse just the ERROR body
    // to see what the late-import driver does with the same refusal code.
    let trimmed = &samples[REFUSALS][0];
    let basal = &b.participants[BASAL];
    basal.script(IMPORT, refusal_effect(trimmed));
    assert_floor_action();
    let worker = b.worker();
    let mut imports = LateImports::default();
    assert_eq!(imports.pass(&worker).await.unwrap(), None);
    assert_eq!(imports.pass(&worker).await.unwrap(), None);
    let calls = basal.wire_calls();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        [DESCRIBE, IMPORT],
        "{REFUSALS}[trimmed-stream]: late import must not retry or activate"
    );
    assert_calls(&calls[..1], &[(LATE, describe)], &cut);
    let mut records = MoveRecords::default();
    let status = records
        .call("basal-refused-late", &b, WHERE, json!({"agent_id":AGENT}))
        .await;
    let row = &status["result"]["waiting_modules"][0];
    assert_eq!(
        row["module"], BASAL,
        "{REFUSALS}[trimmed-stream].late.module"
    );
    assert_eq!(
        row["reason"], "import_failed",
        "{REFUSALS}[trimmed-stream].late.reason"
    );
    let error = trimmed.error.as_ref().unwrap();
    assert_eq!(
        row["detail"]["code"], error["code"],
        "{REFUSALS}[trimmed-stream].late.code"
    );
    assert_eq!(
        row["detail"]["message"], error["message"],
        "{REFUSALS}[trimmed-stream].late.message"
    );
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test(start_paused = true)]
async fn basal_carried_late_exchanges() {
    drive(Box::pin(late_replay())).await;
}

#[tokio::test(start_paused = true)]
async fn basal_carried_move_exchanges() {
    drive(Box::pin(move_replay(0))).await;
}

#[tokio::test(start_paused = true)]
async fn basal_carried_move_refusal() {
    drive(Box::pin(move_replay(1))).await;
}

#[tokio::test(start_paused = true)]
async fn basal_carried_late_refusal() {
    drive(Box::pin(late_refusal())).await;
}
