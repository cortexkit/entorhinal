//! A move to a computer without some of the Fonso's modules: their data
//! waits there, is imported once the module runs, travels on with a later
//! move, and is discarded when the Fonso is retired.

use super::{progress::hand_over, *};
use crate::{
    door_client::{CutItem, DISCARD_WAITING},
    fake_door::Effect as DoorEffect,
    hub_moves::MOVE_WAITING_OP,
    late_import::LateImports,
};
use entorhinal_core::agent_waiting::LateClaim;

mod archive;

const BROWSER: &str = "browser";
const OPTIONAL: &str = "optional";
const MODULES: &[&str] = &["runner", BROWSER, OPTIONAL];

fn refusal(code: &str, message: &str) -> Effect {
    Effect::Refuse(Refusal {
        code: code.into(),
        message: Some(message.into()),
        detail: None,
    })
}

async fn where_row(records: &mut MoveRecords, machine: &ArchiveMachine, case: &str) -> Value {
    records
        .call(case, machine, WHERE, json!({"agent_id":AGENT}))
        .await["result"]
        .clone()
}

/// The hub move record as the computer's watch holds it.
async fn hub_record(
    records: &mut MoveRecords,
    case: &str,
    machine: &ArchiveMachine,
    cut: &str,
) -> Value {
    let seen = machine
        .read_watched(cut, || machine.hub.watched_move(cut))
        .await
        .unwrap()
        .unwrap();
    let body = json!(seen.body);
    records.push(
        case,
        (machine, DIRECT),
        Vec::new(),
        "hub_record",
        "record",
        body.clone(),
    );
    body
}

fn calls(machine: &ArchiveMachine, module: &str, method: &str) -> Vec<Value> {
    machine.participants[module]
        .wire_calls()
        .into_iter()
        .filter(|(called, _)| called == method)
        .map(|(_, params)| params)
        .collect()
}

/// Two computers running `MODULES`, where B neither runs nor advertises the
/// browser and optional modules. `ops` are dropped from B's node record.
async fn computers(world: &World, ops: &[&str]) -> (ArchiveMachine, ArchiveMachine) {
    // Only A and B are fleet members, so their node records decide whether
    // every computer reads `waiting`.
    world
        .peers
        .0
        .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
    let a = world.machine(A, MODULES);
    let b = world.machine(B, MODULES);
    b.set_running(&["runner"]);
    ready(&a, &b).await;
    advertise_without(world, &b, &a, &[BROWSER, OPTIONAL], ops).await;
    until(|| async {
        a.watched_node(B).await.is_some_and(|node| {
            !node.participants.iter().any(|p| p.module == BROWSER)
                && node.advertises(MOVE_WAITING_OP) == ops.is_empty()
        })
    })
    .await;
    (a, b)
}

/// Move the Fonso from A to B, leaving the browser and optional modules'
/// data waiting on B.
async fn waiting_move(
    records: &mut MoveRecords,
    world: &World,
) -> (ArchiveMachine, ArchiveMachine, String) {
    let (a, b) = computers(world, &[]).await;
    let cut = start(records, &a, "move-with-waiting-modules").await;
    a.drive_to(&cut, MoveStep::Published).await;
    // The browser stream was trimmed before the move: the manifest's floor
    // is 6. Once B accepts the cut its copy starts at 9 (it held a higher
    // floor already), and only that floor goes into the waiting row.
    let browser_ref = format!("{:032x}", 17);
    a.door.set_cut_floor(&cut, &browser_ref, 6);
    a.door.set_accepted_floor(&cut, &browser_ref, 9);
    let record = hub_record(records, "hub-move-with-waiting", &a, &cut).await;
    assert_eq!(record["waiting"], json!([BROWSER, OPTIONAL]));
    assert!(record.get("skipped").is_none());
    hand_over(&a, &b, &cut).await;
    b.drive_to(&cut, MoveStep::Done).await;
    let manifest_floor = b.row(&cut).plan["_receiver"]["hub_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["sessionRef"] == browser_ref)
        .unwrap()["floor"]
        .clone();
    assert_eq!(manifest_floor, 6, "read before accept");
    let waiting = b.machine.store().agent_waiting_rows(AGENT).unwrap();
    assert_eq!(waiting[0].module, BROWSER);
    assert_eq!(waiting[0].streams[0].floor, 9, "read after accept");
    a.drive_to(&cut, MoveStep::Released).await;
    // B never calls a module whose data waits; A released both.
    for module in [BROWSER, OPTIONAL] {
        assert!(b.participants[module].wire_calls().is_empty(), "{module}");
        assert_eq!(calls(&a, module, "agent_data.release").len(), 1, "{module}");
    }
    let done = status(
        records,
        "status-done-with-waiting",
        &b,
        &cut,
        MoveStep::Done,
    )
    .await;
    assert_eq!(
        done["waiting_modules"],
        json!([
            {"module":BROWSER,"since_ms":done["waiting_modules"][0]["since_ms"],"reason":"not_installed"},
            {"module":OPTIONAL,"since_ms":done["waiting_modules"][1]["since_ms"],"reason":"not_installed"},
        ])
    );
    let row = where_row(records, &b, "where-waiting").await;
    assert_eq!(row["status"], "held_here");
    assert_eq!(row["waiting_modules"], done["waiting_modules"]);
    (a, b, cut)
}

pub(super) async fn run() -> MoveRecords {
    let world = World::new().await;
    let mut records = MoveRecords::default();
    let (a, b, _) = waiting_move(&mut records, &world).await;
    ArchiveMachine::close_all([a, b]).await;

    // Until every computer reads `waiting`, a missing module stops the move.
    let world = World::new().await;
    let (a, b) = computers(&world, &[MOVE_WAITING_OP]).await;
    let cut = start(&mut records, &a, "move-to-older-computer").await;
    a.drive_to(&cut, MoveStep::Aborted).await;
    let aborted = status(
        &mut records,
        "status-older-computer",
        &a,
        &cut,
        MoveStep::Aborted,
    )
    .await;
    assert_eq!(aborted["reason"], "participant_unavailable_on_target");
    assert_eq!(aborted["detail"]["detail"]["module"], BROWSER);
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn late_import() -> MoveRecords {
    let world = World::new().await;
    let mut records = MoveRecords::default();
    let (a, b, cut) = waiting_move(&mut records, &world).await;
    let worker = b.worker();
    let mut imports = LateImports::default();
    let reason = |row: &Value| row["waiting_modules"][0]["reason"].clone();

    // Installed, but it can't take carried streams yet: nothing is sent.
    b.set_running(&["runner", BROWSER]);
    imports.catalog_changed();
    imports.pass(&worker).await.unwrap();
    let row = where_row(&mut records, &b, "where-format-unreadable").await;
    assert_eq!(reason(&row), "format_unreadable");
    assert!(calls(&b, BROWSER, "agent_data.import").is_empty());

    // Nothing polls: without a catalog change an hour of passes asks the
    // module nothing and schedules no retry, and a catalog change that
    // leaves the module's entry alone asks nothing either.
    let asked = b.participants[BROWSER].wire_calls().len();
    advance_driver_clock(60 * 60_000);
    assert_eq!(imports.pass(&worker).await.unwrap(), None);
    imports.catalog_changed();
    assert_eq!(imports.pass(&worker).await.unwrap(), None);
    assert_eq!(b.participants[BROWSER].wire_calls().len(), asked);
    // A new build is described exactly once.
    b.set_running_build(&["runner", BROWSER], "2");
    imports.catalog_changed();
    imports.pass(&worker).await.unwrap();
    let new_calls = b.participants[BROWSER].wire_calls()[asked..].to_vec();
    assert_eq!(
        new_calls
            .iter()
            .map(|(m, _)| m.as_str())
            .collect::<Vec<_>>(),
        ["agent_data.describe"]
    );

    // A later build takes them, but refuses this one.
    b.participants[BROWSER].set_features(&["carried_import"]);
    b.set_running_build(&["runner", BROWSER], "3");
    imports.catalog_changed();
    b.participants[BROWSER].script(
        "agent_data.import",
        refusal("floor_unsupported", "this module reads whole streams"),
    );
    imports.pass(&worker).await.unwrap();
    let row = where_row(&mut records, &b, "where-import-failed").await;
    assert_eq!(reason(&row), "import_failed");
    assert_eq!(
        row["waiting_modules"][0]["detail"]["code"],
        "floor_unsupported"
    );
    // The same build is not asked again.
    imports.pass(&worker).await.unwrap();
    assert_eq!(calls(&b, BROWSER, "agent_data.import").len(), 1);

    // A crash mid-import leaves the move slot held; a move waits for it.
    b.participants[BROWSER].set_features(&["carried_import", "newer_build"]);
    let store = b.machine.store();
    assert_eq!(
        b.hub
            .with_context(|context| store.claim_late_import(AGENT, BROWSER, &cut, context))
            .unwrap(),
        LateClaim::Claimed
    );
    claim_ready(&b, "held_here").await;
    claim_ready(&a, "held_elsewhere").await;
    let refused = records
        .call(
            "move-during-late-import",
            &b,
            MOVE,
            move_request(A, "move-during-late-import"),
        )
        .await;
    assert_eq!(refused["code"], "move_in_progress");
    assert_eq!(refused["detail"]["late_import"], BROWSER);

    // The restarted driver resumes the same import and activates.
    let mut restarted = LateImports::default();
    restarted.pass(&worker).await.unwrap();
    let imported = calls(&b, BROWSER, "agent_data.import");
    let activated = calls(&b, BROWSER, "agent_data.activate");
    assert_eq!((imported.len(), activated.len()), (2, 1));
    let rows = store.agent_waiting_rows(AGENT).unwrap();
    let carried = json!({"kind":"late","agent_id":AGENT,"streams":[{
        "sessionRef":format!("{:032x}", 17),"floor":9,"end":42,"digest":"a".repeat(64)}]});
    assert_eq!(imported[1]["carried"], carried);
    assert_eq!(imported[1]["cutId"], cut);
    assert_eq!(activated[0], imported[1]);
    records.push(
        "late-import-requests",
        (&b, DIRECT),
        Vec::new(),
        "participant_calls",
        "calls",
        json!([
            {"method":"agent_data.import","params":imported[1]},
            {"method":"agent_data.activate","params":activated[0]},
        ]),
    );
    assert_eq!(
        rows.iter().map(|r| r.module.as_str()).collect::<Vec<_>>(),
        [OPTIONAL]
    );
    let row = where_row(&mut records, &b, "where-imported").await;
    assert_eq!(row["waiting_modules"][0]["module"], OPTIONAL);
    drop(store);
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn carried() -> MoveRecords {
    let world = World::new().await;
    let mut records = MoveRecords::default();
    let (a, b, _) = waiting_move(&mut records, &world).await;
    claim_ready(&b, "held_here").await;
    claim_ready(&a, "held_elsewhere").await;
    for module in [BROWSER, OPTIONAL] {
        a.participants[module].set_features(&["carried_import"]);
    }
    let store = b.machine.store();
    // Backup and Restore keeps a received cut's streams on B; the fake door
    // models that import here so B can seal them again.
    for row in store.agent_waiting_rows(AGENT).unwrap() {
        for stream in row.streams {
            b.door.set_stream(CutItem {
                session_ref: stream.session_ref,
                stream: format!("reserved:{}", row.module),
                end_offset: stream.end,
                digest: stream.digest,
                floor: None,
            });
        }
    }
    // The browser now runs on B, but its data still waits there.
    b.set_running(&["runner", BROWSER]);
    b.participants[BROWSER].set_features(&["carried_import"]);
    let reply = records
        .call("second-move", &b, MOVE, move_request(A, "second-move"))
        .await;
    let cut = records.cut(&reply);
    // No late import starts for the older cut while the move is open.
    LateImports::default().pass(&b.worker()).await.unwrap();
    assert!(calls(&b, BROWSER, "agent_data.import").is_empty());

    b.drive_to(&cut, MoveStep::Published).await;
    assert!(calls(&b, BROWSER, "agent_data.prepare").is_empty());
    let record = hub_record(&mut records, "hub-move-carried", &b, &cut).await;
    let carried: Vec<_> = record["participants"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["carried"] == true)
        .map(|p| p["module_id"].clone())
        .collect();
    assert_eq!(carried, [json!(BROWSER), json!(OPTIONAL)]);
    assert!(record.get("waiting").is_none());
    hand_over(&b, &a, &cut).await;
    a.drive_to(&cut, MoveStep::Done).await;
    b.drive_to(&cut, MoveStep::Released).await;
    for module in [BROWSER, OPTIONAL] {
        let imported = calls(&a, module, "agent_data.import");
        let last = imported.last().unwrap();
        assert_eq!(last["cutId"], cut, "{module}");
        assert_eq!(last["carried"]["kind"], "move", "{module}");
        assert_eq!(
            calls(&a, module, "agent_data.activate").last().unwrap()["carried"],
            last["carried"]
        );
    }
    // B forgot the carried data; A imported it and keeps nothing waiting.
    assert!(store.agent_waiting_rows(AGENT).unwrap().is_empty());
    assert!(a
        .machine
        .store()
        .agent_waiting_rows(AGENT)
        .unwrap()
        .is_empty());
    let done = status(
        &mut records,
        "status-done-carried",
        &a,
        &cut,
        MoveStep::Done,
    )
    .await;
    assert!(done.get("waiting_modules").is_none());
    drop(store);
    ArchiveMachine::close_all([a, b]).await;
    records
}

pub(super) async fn retire() -> MoveRecords {
    let world = World::new().await;
    let mut records = MoveRecords::default();
    let (a, b, _) = waiting_move(&mut records, &world).await;
    let store = b.machine.store();
    let rows = store.agent_waiting_rows(AGENT).unwrap();
    let browser = rows[0].streams[0].session_ref.clone();
    // Backup and Restore holds the browser stream as waiting; the optional
    // module's stream is unknown there, so its discard ends at once.
    b.door.set_waiting_stream(BROWSER, &browser, 0);
    b.door.script(
        DISCARD_WAITING,
        DoorEffect::Refuse("trim_cut_reserved".into()),
    );
    store
        .apply_entry("fixture.retire", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE agent SET terminal_reason='retired',terminal_at_ms=800 WHERE agent_id=?1",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    let worker = b.worker();
    let mut imports = LateImports::default();
    imports.pass(&worker).await.unwrap();
    // The reserved stream retries; the unknown one is done with its row.
    let left = store.agent_waiting_rows(AGENT).unwrap();
    assert_eq!(
        left.iter().map(|r| r.module.as_str()).collect::<Vec<_>>(),
        [BROWSER]
    );
    imports.pass(&worker).await.unwrap();
    assert_eq!(b.door.discard_calls().len(), 2, "backoff holds the retry");
    advance_driver_clock(10 * 60_000);
    imports.pass(&worker).await.unwrap();
    assert!(store.agent_waiting_rows(AGENT).unwrap().is_empty());
    assert!(!b.door.waiting_stream(BROWSER, &browser));
    let discards = b.door.discard_calls();
    assert_eq!(
        discards,
        [
            json!({"module":BROWSER,"sessionRef":browser}),
            json!({"module":OPTIONAL,"sessionRef":rows[1].streams[0].session_ref}),
            json!({"module":BROWSER,"sessionRef":browser}),
        ]
    );
    records.push(
        "retire-discard-requests",
        (&b, DIRECT),
        Vec::new(),
        "door_calls",
        "calls",
        json!(discards
            .into_iter()
            .map(|params| json!({"method":DISCARD_WAITING,"params":params}))
            .collect::<Vec<_>>()),
    );
    drop(store);
    ArchiveMachine::close_all([a, b]).await;
    records
}

/// A retire that lands while a late import runs: the module imported the
/// data, but a retired Fonso's data is never activated. The row is
/// discarded instead.
#[tokio::test(start_paused = true)]
async fn a_fonso_retired_during_a_late_import_is_discarded_not_activated() {
    drive(Box::pin(async {
        let world = World::new().await;
        let mut records = MoveRecords::default();
        let (a, b, _) = waiting_move(&mut records, &world).await;
        let store = b.machine.store();
        let browser = store.agent_waiting_rows(AGENT).unwrap()[0].streams[0]
            .session_ref
            .clone();
        b.door.set_waiting_stream(BROWSER, &browser, 0);
        b.set_running(&["runner", BROWSER]);
        b.participants[BROWSER].set_features(&["carried_import"]);
        let retiring = store.clone();
        b.participants[BROWSER].after("agent_data.import", move || {
            retiring
                .apply_entry("fixture.retire", "{}", "fixture", None, |tx| {
                    tx.execute(
                        "UPDATE agent SET terminal_reason='retired',terminal_at_ms=800 WHERE agent_id=?1",
                        [AGENT],
                    )?;
                    Ok(())
                })
                .unwrap();
        });
        let worker = b.worker();
        let mut imports = LateImports::default();
        imports.pass(&worker).await.unwrap();
        assert_eq!(calls(&b, BROWSER, "agent_data.import").len(), 1);
        assert!(calls(&b, BROWSER, "agent_data.activate").is_empty());
        let rows = store.agent_waiting_rows(AGENT).unwrap();
        let row = rows.iter().find(|r| r.module == BROWSER).unwrap();
        assert!(row.retired && !row.importing);
        // The next pass takes the discard path.
        imports.pass(&worker).await.unwrap();
        assert!(calls(&b, BROWSER, "agent_data.activate").is_empty());
        assert!(!b.door.waiting_stream(BROWSER, &browser));
        assert!(store.agent_waiting_rows(AGENT).unwrap().is_empty());
        drop(store);
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
}

/// Only a module the destination doesn't run leaves its data waiting there.
/// A destination that runs it but lacks a planned ref kind could never import
/// it, so the move stops as before the waiting rows existed: at admission when
/// its record already says so, or before the seal when the record changed
/// after the move was admitted.
#[tokio::test(start_paused = true)]
async fn a_destination_running_the_module_without_its_ref_kind_stops_the_move() {
    drive(Box::pin(async {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        let a = world.machine(A, MODULES);
        let b = world.machine(B, MODULES);
        ready(&a, &b).await;
        let advertise_kind = async |kind: &str| {
            advertise_edited(&world, &b, &a, |node| {
                for participant in node["participants"].as_array_mut().unwrap() {
                    if participant["module"] == BROWSER {
                        participant["ref_kinds"] = json!([kind]);
                    }
                }
            })
            .await;
            until(|| async {
                a.watched_node(B).await.is_some_and(|node| {
                    node.advertises(MOVE_WAITING_OP)
                        && node
                            .participants
                            .iter()
                            .any(|p| p.module == BROWSER && p.ref_kinds == [kind])
                })
            })
            .await;
        };
        let mut records = MoveRecords::default();
        advertise_kind("no_such_kind").await;
        let request = move_request(B, "refused-without-ref-kind");
        let refused = records.call("refused", &a, MOVE, request).await;
        assert_eq!(refused["code"], "participant_unavailable", "{refused}");
        assert_eq!(
            refused["detail"],
            json!({"module":BROWSER,"ref_kind":"agent","receiver":true})
        );

        advertise_kind("agent").await;
        let cut = start(&mut records, &a, "move-without-ref-kind").await;
        advertise_kind("no_such_kind").await;
        a.drive_to(&cut, MoveStep::Aborted).await;
        let aborted = status(&mut records, "status", &a, &cut, MoveStep::Aborted).await;
        assert_eq!(aborted["reason"], "participant_unavailable_on_target");
        assert_eq!(aborted["detail"]["detail"]["module"], BROWSER);
        assert!(b
            .machine
            .store()
            .agent_waiting_rows(AGENT)
            .unwrap()
            .is_empty());
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
}

/// A module that can never read the cut settles its row with that refusal
/// after 15 minutes instead of being asked forever. The data stays waiting,
/// and a new build of the module is asked again.
#[tokio::test(start_paused = true)]
async fn a_late_import_whose_cut_stays_unreadable_fails_after_fifteen_minutes() {
    const DEADLINE: i64 = 900_000;
    drive(Box::pin(async {
        let world = World::new().await;
        let mut records = MoveRecords::default();
        let (a, b, cut) = waiting_move(&mut records, &world).await;
        let worker = b.worker();
        let store = b.machine.store();
        let browser_row = || {
            store
                .agent_waiting_rows(AGENT)
                .unwrap()
                .into_iter()
                .find(|row| row.module == BROWSER)
                .unwrap()
        };
        let streams = browser_row().streams;
        let browser = &b.participants[BROWSER];
        browser.set_features(&["carried_import"]);
        let refuse = |code: &str, message: Option<&str>| {
            browser.script(
                "agent_data.import",
                Effect::Refuse(Refusal {
                    code: code.into(),
                    message: message.map(Into::into),
                    detail: None,
                }),
            );
        };
        let mut imports = LateImports::default();
        // `other_at` is the attempt refused for another reason, after which
        // the wait for the cut starts again.
        for (build, code, message, shown, other_at) in [
            ("1", "cut_not_ready", Some("not synced"), "not synced", None),
            (
                "2",
                "cut_import_pending",
                None,
                "cut was not ready within 15 minutes",
                Some(9),
            ),
        ] {
            b.set_running_build(&["runner", BROWSER], build);
            imports.catalog_changed();
            let asked = calls(&b, BROWSER, "agent_data.import").len();
            let mut elapsed = 0;
            let mut started = 0;
            for attempt in 0.. {
                let other = other_at == Some(attempt);
                if other {
                    refuse("unavailable", None);
                } else {
                    refuse(code, message);
                }
                let before = browser_row().reason;
                let retry = imports.pass(&worker).await.unwrap();
                let row = browser_row();
                assert_eq!(row.streams, streams, "{code}");
                assert!(!row.importing, "{code}");
                let waited = elapsed - started;
                let Some(retry) = retry else {
                    assert!(waited >= DEADLINE, "{code}: failed after {waited}");
                    assert!(attempt > 5, "{code}: {attempt} retries");
                    assert_eq!(
                        serde_json::to_value(&row.reason).unwrap(),
                        json!({"reason":"import_failed","detail":{"code":code,"message":shown}}),
                    );
                    assert_eq!(
                        calls(&b, BROWSER, "agent_data.import").len(),
                        asked + attempt + 1
                    );
                    break;
                };
                assert!(waited < DEADLINE, "{code}: still retrying after {waited}");
                assert_eq!(row.reason, before, "{code}");
                let retry = retry.as_millis() as i64;
                elapsed += retry;
                if other {
                    started = elapsed;
                }
                advance_driver_clock(retry);
            }
            if other_at.is_some() {
                assert!(started > 0, "{code}: the other refusal was reached");
            }
            // The settled row is left alone until the module changes.
            assert_eq!(imports.pass(&worker).await.unwrap(), None);
        }

        b.set_running_build(&["runner", BROWSER], "3");
        imports.catalog_changed();
        imports.pass(&worker).await.unwrap();
        let imported = calls(&b, BROWSER, "agent_data.import");
        assert_eq!(imported.last().unwrap()["cutId"], cut);
        assert!(store
            .agent_waiting_rows(AGENT)
            .unwrap()
            .iter()
            .all(|row| row.module != BROWSER));
        drop(store);
        ArchiveMachine::close_all([a, b]).await;
    }))
    .await;
}
