//! Data references that no session runs, set by the orchestrator and carried
//! between two computers by a move, an archive and a restore, and what each
//! participant's `prepare` hears about the rest of the cut.

use super::{
    progress::{hand_over, watched_move},
    *,
};
use crate::{
    agent_ops::OperatorConfirmError,
    hub_moves::Formats,
    liveness_bus::tests::{put, reconcile},
    log_client::TransportError,
    participant_client::AgentRef,
    two_machine_acceptance::archives::samples::{self as archive_samples, failures::Prompt},
};
use cortexkit_role_agent_data::{
    busy::{BusyEntry, BusyState},
    describe::PREPARE_RECEIVER_READS,
};
use entorhinal_core::move_record::MoveRef;

const SET: &str = "agent.set_data_refs";
const SESSION: &str = "session-1";
const HARNESS: &str = "harness";
const OPTIONAL: &str = "optional";
const MODULES: &[&str] = &["entorhinal", HARNESS, OPTIONAL, "runner"];
/// The runner and the harness ask for the rest of the cut; the optional module
/// stands for one built before that existed.
const ASKING: [&str; 2] = [HARNESS, "runner"];
const PARTS: [(&str, &str); 3] = [
    ("harness-part", "h-1"),
    ("runner-part", "p-1"),
    ("runner-part", "p-2"),
];

fn kinds(module: &str) -> &'static [&'static str] {
    match module {
        "entorhinal" => &["session-bindings"],
        HARNESS => &["agent", "harness-part"],
        "runner" => &["agent", "runner-part", "session"],
        _ => &["agent"],
    }
}

fn formats(module: &str) -> Formats {
    let owned = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    if module == "entorhinal" {
        return Formats {
            writes: [("session-bindings".into(), "session-bindings/v2".into())].into(),
            reads: owned(&[
                "session-bindings/v1",
                "session-bindings/v2",
                "session-bindings/v3",
            ]),
        };
    }
    Formats {
        writes: kinds(module)
            .iter()
            .map(|kind| ((*kind).into(), "test/v1".into()))
            .collect(),
        reads: owned(&["test/v1"]),
    }
}

/// Publish `machine`'s node record with `edit` applied, and wait until
/// `observer` reads it.
async fn advertise(
    machine: &ArchiveMachine,
    observer: &ArchiveMachine,
    edit: impl FnOnce(&mut Vec<Participant>),
) {
    let mut participants: Vec<_> = MODULES
        .iter()
        .map(|&module| Participant {
            module: module.into(),
            ref_kinds: kinds(module).iter().map(|kind| (*kind).into()).collect(),
            optional: module == OPTIONAL,
            formats: Some(formats(module)),
        })
        .collect();
    edit(&mut participants);
    machine.advertise_node(participants.clone()).await;
    until(|| async {
        observer
            .watched_node(machine.box_id)
            .await
            .is_some_and(|node| node.participants == participants)
    })
    .await;
}

async fn computers(world: &World) -> (ArchiveMachine, ArchiveMachine) {
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, MODULES);
    let b = world.machine(B, MODULES);
    for machine in [&a, &b] {
        for (&module, participant) in &machine.participants {
            participant.set_ref_kinds(kinds(module));
            let formats = formats(module);
            participant.set_formats(cortexkit_role_agent_data::describe::Formats::new(
                formats.writes,
                formats.reads,
            ));
            if ASKING.contains(&module) {
                participant.set_features(&["prepare_others"]);
            }
        }
    }
    ready(&a, &b).await;
    advertise(&a, &b, |_| {}).await;
    advertise(&b, &a, |_| {}).await;
    (a, b)
}

/// Bind one idle session of the Fonso on `machine`.
fn bind_session(machine: &ArchiveMachine) {
    machine.machine.store().apply_entry("fixture.bind", "{}", "fixture", None, |tx| {
        tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner) VALUES('session',?2,?1,'host',?2,'/project','host',700,'runner')", rusqlite::params![AGENT, SESSION])?;
        Ok(())
    }).unwrap();
    machine.participants["runner"].hold(AgentRef::new("session", SESSION));
    let mut liveness = machine.machine.handler.liveness.lock().unwrap();
    reconcile(&mut liveness);
    liveness
        .bus
        .apply(put(SESSION, "host", SESSION, "idle"))
        .unwrap();
}

fn refs_json(parts: &[(&str, &str)]) -> Value {
    parts
        .iter()
        .map(|(kind, name)| json!({"ref_kind":kind,"ref":name}))
        .collect()
}

fn set_request(parts: &[(&str, &str)]) -> Value {
    json!({"agent_id":AGENT,"refs":refs_json(parts)})
}

/// Set the Fonso's data references through the served operation.
async fn set_parts(machine: &ArchiveMachine, parts: &[(&str, &str)]) {
    for (kind, name) in parts {
        let owner = kind.strip_suffix("-part").unwrap();
        machine.participants[owner].hold(AgentRef::new(*kind, *name));
    }
    let reply = machine.call(RELAY, SET, set_request(parts)).await;
    assert!(matches!(reply, HandlerOutcome::Response(_)), "{reply:?}");
}

fn stored_parts(machine: &ArchiveMachine) -> Vec<(String, String)> {
    machine
        .machine
        .store()
        .agent_data_refs(AGENT)
        .unwrap()
        .into_iter()
        .map(
            |MoveRef {
                 ref_kind,
                 reference,
             }| (ref_kind, reference),
        )
        .collect()
}

fn owned(parts: &[(&str, &str)]) -> Vec<(String, String)> {
    parts
        .iter()
        .map(|(kind, name)| ((*kind).into(), (*name).into()))
        .collect()
}

/// Every session binding row on `machine`, whatever its state.
fn bound(machine: &ArchiveMachine) -> Vec<Vec<Cell>> {
    machine
        .machine
        .query("SELECT ref_kind, ref FROM session_binding")
}

fn only_the_session() -> Vec<Vec<Cell>> {
    vec![vec![
        Cell::Text("session".into()),
        Cell::Text(SESSION.into()),
    ]]
}

fn calls(machine: &ArchiveMachine, module: &str, method: &str) -> Vec<Value> {
    machine.participants[module]
        .wire_calls()
        .into_iter()
        .filter(|(called, _)| called == method)
        .map(|(_, params)| params)
        .collect()
}

/// Every `prepare` that `machine`'s participants got: the ones that asked name
/// the rest of the cut, the other one doesn't, and no other operation does.
fn assert_others(machine: &ArchiveMachine) {
    let session = ("session", SESSION);
    for (module, expected) in [
        (HARNESS, Some(refs_json(&[PARTS[1], PARTS[2], session]))),
        ("runner", Some(refs_json(&[PARTS[0]]))),
        (OPTIONAL, None),
    ] {
        let prepared = calls(machine, module, "agent_data.prepare");
        assert!(!prepared.is_empty(), "{module}");
        for request in prepared {
            assert_eq!(request.get("others"), expected.as_ref(), "{module}");
        }
        for (method, params) in machine.participants[module].wire_calls() {
            if method != "agent_data.prepare" {
                assert!(params.get("others").is_none(), "{module} {method}");
            }
        }
    }
}

#[tokio::test]
async fn data_refs_move_between_computers_without_becoming_sessions() {
    let world = World::new().await;
    let (a, b) = computers(&world).await;
    bind_session(&a);
    set_parts(&a, &PARTS).await;

    // A data reference has no liveness to ask about, but the module that
    // holds it can still say that something is writing it.
    let runner = &a.participants["runner"];
    let part = AgentRef::new(PARTS[1].0, PARTS[1].1);
    runner.set_busy(part.clone(), BusyEntry::new(BusyState::Busy));
    let mut records = MoveRecords::default();
    let refused = records
        .call("busy", &a, MOVE, move_request(B, "busy"))
        .await;
    assert_eq!(refused["code"], "agent_busy", "{refused}");
    let busy = refused["detail"]["refs"].as_array().unwrap();
    assert_eq!(busy.len(), 1, "{refused}");
    assert_eq!(busy[0]["ref"], PARTS[1].1);
    assert_eq!(busy[0]["participant"], "runner");
    runner.set_busy(part, BusyEntry::new(BusyState::Idle));

    let cut = start(&mut records, &a, "move").await;
    assert_eq!(a.row(&cut).plan["prepare_others"], json!(ASKING));
    a.drive_to(&cut, MoveStep::Published).await;
    assert_others(&a);
    watched_move(&b, &cut, hub_moves::State::Published).await;
    let seen = b.hub.watched_move(&cut).await.unwrap().unwrap();
    let published = json!(seen.body);
    assert!(
        !published.to_string().contains("prepare_others"),
        "older computers refuse a move record with an unknown member: {published}"
    );

    hand_over(&a, &b, &cut).await;
    b.drive_to(&cut, MoveStep::Done).await;
    a.drive_to(&cut, MoveStep::Released).await;
    assert_eq!(stored_parts(&b), owned(&PARTS));
    assert_eq!(bound(&b), only_the_session());
    assert!(stored_parts(&a).is_empty(), "the source keeps no stale set");
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn data_refs_archive_and_restore_on_another_computer() {
    let world = World::new().await;
    let (a, b) = computers(&world).await;
    bind_session(&a);
    set_parts(&a, &PARTS).await;
    let mut records = Records::default();
    let target_b = |reply: Value| {
        reply["result"]["targets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|target| target["box"] == B)
            .unwrap()
            .clone()
    };
    let request = json!({"agent_id":AGENT});
    advertise(&b, &a, |participants| {
        participants[0].formats.as_mut().unwrap().reads.pop();
        participants[1].ref_kinds.pop();
    })
    .await;
    let unable = [
        json!({"kind":"version_pair_untested","module":"entorhinal","ref_kind":"session-bindings",
            "writes":"session-bindings/v3","reads":["session-bindings/v1","session-bindings/v2"]}),
        json!({"kind":"missing_ref_kind","module":HARNESS,"ref_kind":"harness-part"}),
    ];
    let live =
        target_b(archive_samples::call(&mut records, &a, DIRECT, TARGETS, request.clone()).await);
    assert_eq!(live["can_take"], false);
    assert_eq!(live["reasons"], json!(unable));

    let archive = archive_samples::admit(
        &mut records,
        &a,
        RELAY,
        ARCHIVE,
        archive_request("archive"),
        "11111111111111111111111111111111",
    )
    .await;
    assert_eq!(
        a.row(&archive).plan["formats"]["entorhinal"],
        json!({"session-bindings":"session-bindings/v3"})
    );
    a.drive_to(&archive, MoveStep::Done).await;
    assert_others(&a);
    assert!(stored_parts(&a).is_empty());
    claim_ready(&a, "archived").await;
    let archived =
        target_b(archive_samples::call(&mut records, &a, DIRECT, TARGETS, request.clone()).await);
    assert_eq!(archived["reasons"], json!(unable));
    advertise(&b, &a, |_| {}).await;
    let able = target_b(archive_samples::call(&mut records, &a, DIRECT, TARGETS, request).await);
    assert_eq!(able["can_take"], true, "{able}");
    assert_eq!(able["reasons"], json!([]));

    claim_ready(&b, "archived").await;
    let restore = archive_samples::admit(
        &mut records,
        &b,
        RELAY,
        RESTORE,
        restore_request(&archive, "restore"),
        "22222222222222222222222222222222",
    )
    .await;
    b.drive_to(&restore, MoveStep::Done).await;
    assert_eq!(stored_parts(&b), owned(&PARTS));
    assert_eq!(bound(&b), only_the_session());
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn data_refs_unsupported_receiver_refuses_before_anyone_is_asked() {
    let world = World::new().await;
    let (mut a, b) = computers(&world).await;
    bind_session(&a);
    set_parts(&a, &PARTS).await;
    // Reaching the prompt answers `operator_declined` instead.
    a.machine.handler.operator_confirmer = Arc::new(Prompt::Refuse(OperatorConfirmError::Declined));
    let mut records = MoveRecords::default();

    advertise(&b, &a, |participants| {
        participants[1].ref_kinds.pop();
    })
    .await;
    let reply = records
        .call("kind", &a, MOVE, move_request(B, "kind"))
        .await;
    assert_eq!(reply["code"], "participant_unavailable", "{reply}");
    assert_eq!(
        reply["detail"],
        json!({"module":HARNESS,"ref_kind":"harness-part","receiver":true})
    );

    let without_v3 = |participants: &mut Vec<Participant>| {
        participants[0].formats.as_mut().unwrap().reads.pop();
    };
    advertise(&b, &a, without_v3).await;
    let reply = records
        .call("format", &a, MOVE, move_request(B, "format"))
        .await;
    assert_eq!(reply["code"], "receiver_format_unsupported", "{reply}");
    assert_eq!(
        reply["detail"],
        json!({"module":"entorhinal","ref_kind":"session-bindings","format":"session-bindings/v3"})
    );

    // Without data references the same older receiver takes the Fonso, and an
    // optional module that lacks a kind there never stops a move.
    set_parts(&a, &[]).await;
    advertise(&b, &a, |participants| {
        without_v3(participants);
        participants[2].ref_kinds = vec!["other".into()];
    })
    .await;
    let reply = records
        .call("plain", &a, MOVE, move_request(B, "plain"))
        .await;
    assert_eq!(reply["code"], "operator_declined", "{reply}");
    assert!(a.machine.store().list_agent_moves().unwrap().is_empty());
    for participant in a.participants.values() {
        assert!(participant.frozen().is_empty());
        assert!(participant
            .wire_calls()
            .iter()
            .all(|(method, _)| method != "agent_data.prepare"));
    }
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn data_refs_move_replays_snapshotted_receiver_reads_and_keeps_them_off_hub() {
    let world = World::new().await;
    let (a, b) = computers(&world).await;
    bind_session(&a);
    set_parts(&a, &PARTS).await;
    for module in [HARNESS, OPTIONAL] {
        a.participants[module].set_features(&[PREPARE_RECEIVER_READS]);
    }
    a.participants[OPTIONAL].set_formats(cortexkit_role_agent_data::describe::Formats::new(
        Default::default(),
        vec!["test/v1".into()],
    ));
    advertise(&b, &a, |participants| {
        for participant in participants {
            let reads = &mut participant.formats.as_mut().unwrap().reads;
            match participant.module.as_str() {
                HARNESS => reads.insert(0, "test/v1+floor".into()),
                OPTIONAL => reads.clear(),
                _ => {}
            }
        }
    })
    .await;
    let cut = start(&mut MoveRecords::default(), &a, "receiver-reads").await;
    let expected = json!({"harness":["test/v1+floor","test/v1"],"optional":[]});
    assert_eq!(a.row(&cut).plan["prepare_receiver_reads"], expected);
    a.participants[HARNESS].script(
        "agent_data.prepare",
        Effect::LoseReply(TransportError::NoReply),
    );
    a.participants[HARNESS].script(
        "agent_data.status",
        Effect::FailBefore(TransportError::NoReply),
    );
    a.tick(&cut).await;
    assert_eq!(a.row(&cut).plan["_source"]["pending"]["module_id"], HARNESS);
    let before_restart = calls(&a, HARNESS, "agent_data.prepare");
    assert_eq!(before_restart.len(), 1);

    advertise(&b, &a, |_| {}).await;
    a.drive_to(&cut, MoveStep::Published).await;
    let harness = calls(&a, HARNESS, "agent_data.prepare");
    assert!(harness.len() > before_restart.len());
    assert!(harness.iter().all(|request| request == &before_restart[0]));
    for module in [HARNESS, OPTIONAL, "runner"] {
        let prepared = calls(&a, module, "agent_data.prepare");
        assert!(!prepared.is_empty(), "{module}");
        for params in prepared {
            assert_eq!(
                params.get("receiver_reads"),
                expected.get(module),
                "{module}"
            );
        }
        for (op, params) in a.participants[module].wire_calls() {
            if op != "agent_data.prepare" {
                assert!(params.get("receiver_reads").is_none(), "{module} {op}");
            }
        }
    }
    watched_move(&b, &cut, hub_moves::State::Published).await;
    let published = json!(b.hub.watched_move(&cut).await.unwrap().unwrap().body);
    assert!(
        !published.to_string().contains("receiver_reads"),
        "{published}"
    );
    ArchiveMachine::close_all([a, b]).await;
}

#[tokio::test]
async fn data_refs_unknown_prepare_repeats_the_same_others_before_the_abort() {
    let world = World::new().await;
    let (a, b) = computers(&world).await;
    bind_session(&a);
    set_parts(&a, &PARTS).await;
    let harness = &a.participants[HARNESS];
    harness.set_features(&["prepare_others", PREPARE_RECEIVER_READS]);
    let mut records = MoveRecords::default();
    let cut = start(&mut records, &a, "move").await;
    harness.script(
        "agent_data.prepare",
        Effect::LoseReply(TransportError::NoReply),
    );
    harness.script(
        "agent_data.status",
        Effect::FailBefore(TransportError::NoReply),
    );
    a.tick(&cut).await;
    assert_eq!(a.row(&cut).plan["_source"]["pending"]["module_id"], HARNESS);
    abort(&mut records, "abort", &a, &cut).await;
    // The participant refuses a repeated `prepare` that differs from the first.
    a.drive_to(&cut, MoveStep::Aborted).await;
    let prepared = calls(&a, HARNESS, "agent_data.prepare");
    assert_eq!(prepared.len(), 2);
    assert_eq!(prepared[0], prepared[1]);
    assert!(prepared[0].get("others").is_some());
    assert_eq!(prepared[0].get("receiver_reads"), Some(&json!(["test/v1"])));
    for (op, params) in harness.wire_calls() {
        if op != "agent_data.prepare" {
            assert!(params.get("receiver_reads").is_none(), "{op}");
        }
    }
    assert_eq!(
        stored_parts(&a),
        owned(&PARTS),
        "an aborted move keeps them"
    );
    ArchiveMachine::close_all([a, b]).await;
}

/// `agent.set_data_refs` as served to the orchestrator, on the computer that
/// holds the Fonso and on one that doesn't.
async fn set_samples() -> MoveRecords {
    let world = World::new().await;
    let (a, b) = computers(&world).await;
    let mut records = MoveRecords::default();
    let provides: Vec<_> = serde_json::to_value(crate::manifest()).unwrap()["capabilities"]
        ["provides"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|name| name.as_str().unwrap().starts_with("agent-data-refs/"))
        .cloned()
        .collect();
    assert_eq!(provides, [json!("agent-data-refs/v1")]);
    records
        .entries
        .push(json!({"case":"capability","capabilities":{"provides":provides}}));

    let set =
        async |records: &mut MoveRecords, case: &str, machine: &ArchiveMachine, params: Value| {
            records.call_on(case, machine, RELAY, SET, params).await
        };
    let first = set(&mut records, "set", &a, set_request(&PARTS)).await;
    assert_eq!(
        first,
        json!({"result":{"agent_id":AGENT,"count":3,"changed":true}})
    );
    let repeated = set(&mut records, "set-again", &a, set_request(&PARTS)).await;
    assert_eq!(repeated["result"]["changed"], false);
    let mut unknown = set_request(&PARTS);
    unknown["agent_id"] = json!("agent_00000000000000ff");
    let unknown = set(&mut records, "unknown-agent", &a, unknown).await;
    assert_eq!(unknown["code"], "unknown_agent", "{unknown}");
    let elsewhere = set(&mut records, "held-elsewhere", &b, set_request(&PARTS)).await;
    assert_eq!(elsewhere["code"], "agent_held_elsewhere", "{elsewhere}");
    assert_eq!(
        elsewhere["detail"],
        json!({"agent_id":AGENT,"status":"held_elsewhere","holder":A,
            "holder_name":"Computer A","epoch":1})
    );
    assert!(stored_parts(&b).is_empty());
    // Everyone but the orchestrator is refused, the operator included.
    for route in [DIRECT, ENGRAM, SCOPED] {
        let reply = a.call(route, SET, set_request(&[])).await;
        let (HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. }) =
            reply
        else {
            panic!("{route:?}: {reply:?}");
        };
        assert_eq!(
            code,
            if route == SCOPED {
                "flow_scope_not_admitted"
            } else {
                "caller_forbidden"
            },
            "{route:?}"
        );
    }
    assert_eq!(stored_parts(&a), owned(&PARTS));

    for (kind, name) in PARTS {
        a.participants[kind.strip_suffix("-part").unwrap()].hold(AgentRef::new(kind, name));
    }
    let admitted = a.call(RELAY, MOVE, move_request(B, "move")).await;
    let HandlerOutcome::Response(bytes) = admitted else {
        panic!("{admitted:?}");
    };
    let cut = records.cut(&serde_json::from_slice(&bytes).unwrap());
    let moving = set(&mut records, "move-in-progress", &a, set_request(&[])).await;
    assert_eq!(moving["code"], "move_in_progress", "{moving}");
    assert_eq!(
        moving["detail"],
        json!({"cut_id":cut,"side":"source","step":"preparing"})
    );
    let aborted = a
        .call(RELAY, ABORT, json!({"cut_id":cut,"request_key":"abort"}))
        .await;
    assert!(
        matches!(aborted, HandlerOutcome::Response(_)),
        "{aborted:?}"
    );
    a.drive_to(&cut, MoveStep::Aborted).await;
    let cleared = set(&mut records, "clear", &a, set_request(&[])).await;
    assert_eq!(
        cleared,
        json!({"result":{"agent_id":AGENT,"count":0,"changed":true}})
    );
    ArchiveMachine::close_all([a, b]).await;

    // While the Fonso is archived no computer holds it, so no holder is named.
    let world = World::new().await;
    let (a, b) = computers(&world).await;
    let mut discarded = Records::default();
    let archive = archive_samples::admit(
        &mut discarded,
        &a,
        RELAY,
        ARCHIVE,
        archive_request("archive"),
        "11111111111111111111111111111111",
    )
    .await;
    a.drive_to(&archive, MoveStep::Done).await;
    claim_ready(&a, "archived").await;
    let archived = set(&mut records, "archived", &a, set_request(&PARTS)).await;
    assert_eq!(archived["code"], "agent_held_elsewhere", "{archived}");
    assert_eq!(
        archived["detail"],
        json!({"agent_id":AGENT,"status":"archived","epoch":2})
    );
    // Not knowing where the Fonso is must not read as holding it.
    a.machine.handler.stop_hub_residence().await;
    let unknown = set(&mut records, "hub-not-ready", &a, set_request(&PARTS)).await;
    assert_eq!(unknown["code"], "hub_not_ready", "{unknown}");
    assert!(stored_parts(&a).is_empty());
    ArchiveMachine::close_all([a, b]).await;
    records
}

/// The `prepare` requests participants get: with the rest of the cut, with an
/// empty rest, and without it for a participant that didn't ask.
async fn prepare_samples() -> MoveRecords {
    let mut records = MoveRecords::default();
    let mut samples = Vec::new();
    for (case, parts, modules) in [
        ("whole-cut", &PARTS[..], &[HARNESS, "runner", OPTIONAL][..]),
        ("nothing-else", &PARTS[1..], &["runner"][..]),
    ] {
        let world = World::new().await;
        let (a, b) = computers(&world).await;
        if case == "whole-cut" {
            bind_session(&a);
        }
        set_parts(&a, parts).await;
        let cut = start(&mut records, &a, case).await;
        a.drive_to(&cut, MoveStep::Published).await;
        if case == "whole-cut" {
            assert_others(&a);
        }
        for &module in modules {
            let requests = calls(&a, module, "agent_data.prepare");
            // The source checks its first `prepare` by repeating it.
            assert!(requests.iter().all(|request| *request == requests[0]));
            if case == "nothing-else" {
                assert_eq!(requests[0]["others"], json!([]));
            }
            let asks = ASKING.contains(&module);
            samples.push(json!({
                "case":format!("{case}-{module}"), "participant":module,
                "features":if asks { json!(["prepare_others"]) } else { Value::Null },
                "op":"agent_data.prepare", "request":requests[0],
            }));
        }
        ArchiveMachine::close_all([a, b]).await;
    }
    records.entries = samples;
    records
}

#[tokio::test]
async fn served_agent_data_refs_v1_records_match_published_files() {
    let set = Box::pin(set_samples()).await;
    let prepare = Box::pin(prepare_samples()).await;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-data-refs-v1");
    let refresh = std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    let check = |file: &str, bytes: Vec<u8>| {
        let path = root.join(file);
        if refresh {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(&path, bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                String::from_utf8(bytes).unwrap(),
                "{}",
                path.display()
            );
        }
    };
    let mut sums = String::new();
    for (file, records) in [
        ("prepare-others.json", prepare),
        ("set-data-refs.json", set),
    ] {
        let (sum, bytes) = records.publish(file);
        sums.push_str(&sum);
        check(file, bytes);
    }
    check("SHA256SUMS", sums.into_bytes());
}
