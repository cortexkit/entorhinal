use super::{
    fleet_fixtures::{fleet_fixture, snapshot_step},
    test_support::*,
    *,
};
use crate::restore_ops::{
    fixtures::{reply, TestRun},
    UnavailableRestoreRunClient,
};
use cortexkit_restore::{
    answer::{read_lines, ReadOutput},
    plan::{LostComputer, LostHere},
    run::RunState,
};
use cortexkit_test_support::ScratchDir;
use entorhinal_core::RegistryStore;
use std::sync::Mutex;

const RUN: &str = "rr_synthetic_restore";

mod project_folders;

#[tokio::test]
async fn restore_cli_own_backup_in_the_same_fleet_is_a_no_op() {
    let scratch = ScratchDir::new("restore-cli-own-current-fleet");
    let root = scratch.path();
    let data = root.join("destination");
    let source = root.join("source");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let members = [
        ("synthetic-replacement", None, false),
        ("peer", Some("Kitchen table"), false),
    ];
    for path in [&source, &data] {
        drop(fleet_fixture(
            path,
            "synthetic-replacement",
            "fleet-shared",
            &members,
        ));
    }
    let before = fs::read(data.join("store.db")).unwrap();
    let step = snapshot_step(
        &folder,
        &undo,
        &data,
        &source.join("store.db"),
        None,
        Phase::Check,
    );
    let client = TestRun(Mutex::new(reply(RUN, step, None, true, vec![])));
    for (phase, kind) in [
        (
            Phase::Check,
            CallKind::Check {
                folder: folder.clone(),
            },
        ),
        (
            Phase::Place,
            CallKind::TakeOver {
                folder,
                replace: false,
            },
        ),
    ] {
        client.0.lock().unwrap().step.as_mut().unwrap().phase = phase;
        let answer = run_json(&call(kind, true), &client, None).await.answer;
        assert_eq!(
            json!(answer),
            json!({"result":"nothing", "code":"nothing",
            "sentence":"The Fonsos and projects on this computer are already up to date with your other computers."})
        );
        assert_eq!(fs::read(data.join("store.db")).unwrap(), before);
        assert!(!data.join("restored.json").exists());
        assert!(!data.join("restore-takeover.json").exists());
    }
}

#[tokio::test]
async fn restore_cli_compares_fleets_before_writing_and_names_only_living_peers() {
    let scratch = ScratchDir::new("restore-cli-fleet-refusals");
    let root = scratch.path();
    let data = root.join("destination");
    let source = root.join("source");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    drop(fleet_fixture(
        &data,
        "synthetic-replacement",
        "fleet-here",
        &[
            ("synthetic-replacement", None, false),
            ("other-here", Some("Studio"), false),
        ],
    ));
    let before = fs::read(data.join("store.db")).unwrap();

    for (with_peers, expected) in [(true, "connect_first"), (false, "other_group")] {
        if source.exists() {
            fs::remove_dir_all(&source).unwrap();
        }
        if folder.exists() {
            fs::remove_dir_all(&folder).unwrap();
        }
        drop(fleet_fixture(
            &source,
            "synthetic-lost",
            "fleet-lost",
            &[
                ("synthetic-lost", Some("Lost laptop"), false),
                ("peer", Some("Kitchen table"), !with_peers),
                ("dead", Some("Removed computer"), true),
            ],
        ));
        let step = snapshot_step(
            &folder,
            &undo,
            &data,
            &source.join("store.db"),
            None,
            Phase::Check,
        );
        let backup_before = fs::read(folder.join("store-entry/snapshot.sqlite")).unwrap();
        let client = TestRun(Mutex::new(reply(RUN, step, None, false, vec![])));
        let expected = if expected == "connect_first" {
            json!({
                "result":"refused", "code":"connect_first",
                "sentence":"First connect this computer with ‹Kitchen table›. Then start the restore again.",
                "causes":[{"code":"connect_first", "group":"other", "values":{"computer":"Kitchen table"}}],
                "values":{"names":["Kitchen table"], "ids":["peer"]},
            })
        } else {
            json!({
                "result":"refused", "code":"other_group",
                "sentence":"This computer shares with other computers, so this backup can't take its place here. Restore it on a computer that shares with no other.",
                "causes":[{"code":"other_group", "group":"other"}],
            })
        };
        for kind in [
            CallKind::Check {
                folder: folder.clone(),
            },
            CallKind::TakeOver {
                folder: folder.clone(),
                replace: false,
            },
        ] {
            if matches!(kind, CallKind::TakeOver { .. }) {
                client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Place;
            }
            let answer = run_json(&call(kind, true), &client, None).await.answer;
            assert_eq!(json!(answer), expected);
            assert_eq!(fs::read(data.join("store.db")).unwrap(), before);
            assert_eq!(
                fs::read(folder.join("store-entry/snapshot.sqlite")).unwrap(),
                backup_before
            );
            assert!(!data.join("restored.json").exists());
            assert!(!data.join("restore-takeover.json").exists());
            assert_eq!(fs::read_dir(&undo).unwrap().count(), 0);
        }
    }
}

#[tokio::test]
async fn restore_cli_same_fleet_uses_origin_and_leaves_the_store_in_place() {
    let scratch = ScratchDir::new("restore-cli-same-fleet");
    let root = scratch.path();
    let data = root.join("destination");
    let source = root.join("source");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let members = [
        ("synthetic-replacement", None, false),
        ("synthetic-lost", Some("Lost laptop"), false),
        ("peer", Some("Kitchen table"), false),
    ];
    drop(fleet_fixture(
        &data,
        "synthetic-replacement",
        "fleet-shared",
        &members,
    ));
    drop(fleet_fixture(
        &source,
        "synthetic-lost",
        "fleet-shared",
        &members,
    ));
    let before = fs::read(data.join("store.db")).unwrap();
    let step = snapshot_step(
        &folder,
        &undo,
        &data,
        &source.join("store.db"),
        None,
        Phase::Check,
    );
    let client = TestRun(Mutex::new(reply(RUN, step, None, false, vec![])));
    let checked = run_json(
        &call(
            CallKind::Check {
                folder: folder.clone(),
            },
            true,
        ),
        &client,
        None,
    )
    .await
    .answer;
    assert_eq!(checked.result, AnswerResult::WouldPlace);
    assert!(checked.sentence.contains("‹Lost laptop›"));
    assert!(!data.join("restored.json").exists());
    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Place;
    let place = call(
        CallKind::TakeOver {
            folder,
            replace: false,
        },
        true,
    );
    let placed = run_json(&place, &client, None).await.answer;
    assert_eq!(placed.result, AnswerResult::Placed);
    assert!(placed.pending_start());
    assert_eq!(placed.todo[0].code, "fonsos_waiting_for_fleet");
    assert_eq!(
        placed.sentence,
        "Your Fonsos of ‹Lost laptop› come back when this computer reaches ‹Kitchen table›."
    );
    let marker = fs::read(data.join("restored.json")).unwrap();
    assert_eq!(run_json(&place, &client, None).await.answer, placed);
    assert_eq!(fs::read(data.join("restored.json")).unwrap(), marker);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), before);

    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Undo;
    let undo = run_json(&call(CallKind::Undo { folder: undo }, true), &client, None)
        .await
        .answer;
    assert_eq!(undo.result, AnswerResult::Undone);
    assert!(!data.join("restored.json").exists());
    assert_eq!(fs::read(data.join("store.db")).unwrap(), before);
}

fn call(kind: CallKind, has_run: bool) -> Call {
    Call {
        kind,
        run: has_run.then(|| RUN.into()),
        json: true,
    }
}

async fn run_json(
    call: &Call,
    run_client: &dyn RestoreRunClient,
    data: Option<&Path>,
) -> ReadOutput {
    let mut output = Vec::new();
    let code = write_call(
        call,
        None,
        run_client,
        data.map(Path::to_owned),
        &mut output,
    )
    .await
    .unwrap();
    read_lines(output.as_slice(), call, code).unwrap()
}

#[tokio::test]
async fn restore_cli_offline_run_binds_storage_step_folders_digest_and_inventory() {
    let scratch = ScratchDir::new("restore-cli-offline-run");
    let root = scratch.path();
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let data = root.join("run-store");
    let original = handoff(&folder, &undo, &root.join("old-project"));
    let storage = descriptor(&data);
    let valid = Step {
        module: MODULE_ID.into(),
        phase: Phase::Check,
        storage: Some(json!(storage)),
        folder: Some(folder.canonicalize().unwrap()),
        undo: Some(undo.canonicalize().unwrap()),
        document_sha256: Some(original.document_sha256().unwrap()),
        ..Default::default()
    };
    let client = TestRun(Mutex::new(reply(
        RUN,
        valid.clone(),
        Some(LostComputer {
            machine_id: "synthetic-lost".into(),
            ..Default::default()
        }),
        false,
        vec![],
    )));
    let check = call(
        CallKind::Check {
            folder: folder.clone(),
        },
        true,
    );
    let check_answer = run_json(&check, &client, None).await.answer;
    assert_eq!(check_answer.result, AnswerResult::WouldPlace);
    assert_eq!(
        check_answer.needs_bytes,
        Some(
            fs::metadata(folder.join("store-entry/snapshot.sqlite"))
                .unwrap()
                .len()
                * 2
        )
    );
    assert!(!data.exists());
    assert!(fs::read_dir(&undo).unwrap().next().is_none());

    for (step, code) in [
        (
            Step {
                phase: Phase::Place,
                ..valid.clone()
            },
            codes::RUN_UNKNOWN,
        ),
        (
            Step {
                undo: None,
                ..valid.clone()
            },
            codes::RUN_UNKNOWN,
        ),
        (
            Step {
                storage: None,
                ..valid.clone()
            },
            codes::NO_DESTINATION,
        ),
        (
            Step {
                folder: Some(undo.clone()),
                ..valid.clone()
            },
            codes::FOLDER_UNREADABLE,
        ),
        (
            Step {
                undo: Some(folder.clone()),
                ..valid.clone()
            },
            codes::FOLDER_UNREADABLE,
        ),
        (
            Step {
                document_sha256: Some("1".repeat(64)),
                ..valid.clone()
            },
            codes::FOLDER_UNREADABLE,
        ),
    ] {
        client.0.lock().unwrap().step = Some(step);
        assert_eq!(run_json(&check, &client, None).await.answer.code, code);
    }
    client.0.lock().unwrap().step = Some(valid.clone());
    client.0.lock().unwrap().state = RunState::Expired;
    assert_eq!(
        run_json(&check, &client, None).await.answer.code,
        codes::RUN_UNKNOWN
    );
    client.0.lock().unwrap().state = RunState::Running;
    let store = RegistryStore::open(&storage).unwrap();
    assert_eq!(
        run_json(&check, &client, None).await.answer.code,
        codes::IN_USE
    );

    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Here;
    let here = call(CallKind::Here, true);
    assert_eq!(
        run_json(&here, &client, None).await.answer.result,
        AnswerResult::Nothing
    );
    drop(store);
    fs::write(data.join("store.db"), [0; 128]).unwrap();
    assert_eq!(
        run_json(&here, &client, None).await.answer.here_now,
        [HereNow::unreadable_store()]
    );
    client.0.lock().unwrap().step = Some(valid.clone());
    assert_eq!(
        run_json(&check, &client, None).await.answer.code,
        codes::PLAN_CHANGED
    );
    let mut newer = original.clone();
    newer.entries[0]
        .formats
        .insert("store.db".into(), u64::from(SCHEMA_VERSION) + 1);
    newer.write(&folder).unwrap();
    client
        .0
        .lock()
        .unwrap()
        .step
        .as_mut()
        .unwrap()
        .document_sha256 = Some(newer.document_sha256().unwrap());
    assert_eq!(
        run_json(&check, &client, None).await.answer.code,
        codes::UPDATE_REQUIRED
    );
    original.write(&folder).unwrap();

    *client.0.lock().unwrap() = reply(
        RUN,
        Step {
            phase: Phase::Place,
            ..valid.clone()
        },
        Some(LostComputer {
            machine_id: "synthetic-lost".into(),
            ..Default::default()
        }),
        false,
        vec![LostHere::unreadable_store()],
    );
    let place = call(
        CallKind::TakeOver {
            folder: folder.clone(),
            replace: false,
        },
        true,
    );
    assert_eq!(
        run_json(&place, &client, None).await.answer.result,
        AnswerResult::Placed
    );
    assert!(RegistryStore::open(&storage).unwrap().verify().unwrap().ok);
    client.0.lock().unwrap().step = Some(Step {
        phase: Phase::Undo,
        ..valid
    });
    let undo_call = call(CallKind::Undo { folder: undo }, true);
    assert_eq!(
        run_json(&undo_call, &client, None).await.answer.result,
        AnswerResult::Undone
    );
    assert_eq!(fs::read(data.join("store.db")).unwrap(), [0; 128]);
}

#[tokio::test]
async fn restore_cli_manual_replace_and_undo_preserve_newer_files_and_allow_retries() {
    let scratch = ScratchDir::new("restore-cli-manual");
    let root = scratch.path();
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let data = root.join("data");
    handoff(&folder, &undo, &root.join("old-project"));
    let client = UnavailableRestoreRunClient;
    let invoke = |kind| async {
        run_json(&call(kind, false), &client, Some(&data))
            .await
            .answer
    };
    let undo_call = CallKind::Undo {
        folder: undo.clone(),
    };
    assert_eq!(invoke(undo_call.clone()).await.result, AnswerResult::Undone);
    assert!(!data.exists());
    assert!(invoke(CallKind::Here).await.here_now.is_empty());
    assert_eq!(
        invoke(CallKind::Check {
            folder: folder.clone()
        })
        .await
        .result,
        AnswerResult::WouldPlace
    );
    let store = RegistryStore::open(&descriptor(&data)).unwrap();
    register(
        &store,
        "pj-0123456789abcd02",
        &root.join("original-project"),
    );
    drop(store);
    let before = fs::read(data.join("store.db")).unwrap();
    assert_eq!(
        invoke(CallKind::TakeOver {
            folder: folder.clone(),
            replace: false
        })
        .await
        .code,
        codes::WOULD_DELETE
    );
    assert_eq!(fs::read(data.join("store.db")).unwrap(), before);
    assert_eq!(
        invoke(CallKind::TakeOver {
            folder,
            replace: true
        })
        .await
        .result,
        AnswerResult::Placed
    );
    let store = RegistryStore::open(&descriptor(&data)).unwrap();
    register(&store, "pj-0123456789abcd03", &root.join("newer-project"));
    drop(store);
    let newer = fs::read(data.join("store.db")).unwrap();
    for _ in 0..2 {
        assert_eq!(invoke(undo_call.clone()).await.result, AnswerResult::Undone);
        assert_eq!(fs::read(data.join("store.db")).unwrap(), before);
        assert_eq!(fs::read(undo.join("taken-back/store.db")).unwrap(), newer);
    }

    let partial = root.join("half-filled");
    fs::create_dir(&partial).unwrap();
    fs::rename(data.join("store.db"), partial.join("store.db")).unwrap();
    fs::write(data.join("engram-catalog.json"), b"unmoved").unwrap();
    assert_eq!(
        invoke(CallKind::Undo { folder: partial }).await.result,
        AnswerResult::Undone
    );
    assert_eq!(fs::read(data.join("store.db")).unwrap(), before);
    assert_eq!(
        fs::read(data.join("engram-catalog.json")).unwrap(),
        b"unmoved"
    );
}

#[tokio::test]
async fn restore_cli_offline_source_identity_matches_confirmed_plan_and_allows_unknown_source() {
    let scratch = ScratchDir::new("restore-cli-missing-id");
    let root = scratch.path();

    // Source in handoff, none in plan -> folder_unreadable.
    let named_folder = root.join("handoff-named");
    let named_undo = root.join("undo-named");
    let named_data = root.join("store-named");
    let named = handoff_with_source(
        &named_folder,
        &named_undo,
        &root.join("old-named"),
        Some("synthetic-lost"),
    );
    let named_step = Step {
        module: MODULE_ID.into(),
        phase: Phase::Check,
        storage: Some(json!(descriptor(&named_data))),
        folder: Some(named_folder.canonicalize().unwrap()),
        undo: Some(named_undo.canonicalize().unwrap()),
        document_sha256: Some(named.document_sha256().unwrap()),
        ..Default::default()
    };
    let check_named = call(
        CallKind::Check {
            folder: named_folder.clone(),
        },
        true,
    );
    for wrong_lost in [
        None,
        Some(LostComputer {
            machine_id: "other-lost".into(),
            ..Default::default()
        }),
    ] {
        let client = TestRun(Mutex::new(reply(
            RUN,
            named_step.clone(),
            wrong_lost,
            false,
            vec![],
        )));
        let answer = run_json(&check_named, &client, None).await.answer;
        assert_eq!(answer.result, AnswerResult::Refused);
        assert_eq!(answer.code, codes::FOLDER_UNREADABLE);
    }

    // No source in handoff, named source in plan -> folder_unreadable.
    let anon_folder = root.join("handoff-anon");
    let anon_undo = root.join("undo-anon");
    let anon_data = root.join("store-anon");
    let anon = handoff_with_source(&anon_folder, &anon_undo, &root.join("old-anon"), None);
    let anon_step = Step {
        module: MODULE_ID.into(),
        phase: Phase::Check,
        storage: Some(json!(descriptor(&anon_data))),
        folder: Some(anon_folder.canonicalize().unwrap()),
        undo: Some(anon_undo.canonicalize().unwrap()),
        document_sha256: Some(anon.document_sha256().unwrap()),
        ..Default::default()
    };
    let check_anon = call(
        CallKind::Check {
            folder: anon_folder.clone(),
        },
        true,
    );
    let client_mismatch = TestRun(Mutex::new(reply(
        RUN,
        anon_step.clone(),
        Some(LostComputer {
            machine_id: "synthetic-lost".into(),
            ..Default::default()
        }),
        false,
        vec![],
    )));
    let mismatch_answer = run_json(&check_anon, &client_mismatch, None).await.answer;
    assert_eq!(mismatch_answer.result, AnswerResult::Refused);
    assert_eq!(mismatch_answer.code, codes::FOLDER_UNREADABLE);

    // Neither handoff nor plan names a source (`this_computer: false`) -> succeeds.
    let client_anon = TestRun(Mutex::new(reply(
        RUN,
        anon_step.clone(),
        None,
        false,
        vec![],
    )));
    let checked = run_json(&check_anon, &client_anon, None).await.answer;
    assert_eq!(checked.result, AnswerResult::WouldPlace);
    client_anon.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Place;
    let placed = run_json(
        &call(
            CallKind::TakeOver {
                folder: anon_folder,
                replace: false,
            },
            true,
        ),
        &client_anon,
        None,
    )
    .await
    .answer;
    assert_eq!(placed.result, AnswerResult::Placed);
    let restored = RegistryStore::open(&descriptor(&anon_data)).unwrap();
    let enumerated = restored.enumerate(None).unwrap();
    assert_eq!(enumerated.projects.len(), 1);
    assert!(enumerated.projects[0].roots.is_empty());

    // Restoring this computer's own backup names this computer in the handoff
    // even when `plan.lost` is absent, so `this_computer: true` succeeds while
    // a `this_computer` mismatch still refuses `folder_unreadable`.
    let own_folder = root.join("handoff-own");
    let own_undo = root.join("undo-own");
    let own_data = root.join("store-own");
    let mut own = handoff_with_source(
        &own_folder,
        &own_undo,
        &root.join("old-own"),
        Some("synthetic-here"),
    );
    own.this_computer = true;
    own.write(&own_folder).unwrap();
    let own_step = Step {
        module: MODULE_ID.into(),
        phase: Phase::Check,
        storage: Some(json!(descriptor(&own_data))),
        folder: Some(own_folder.canonicalize().unwrap()),
        undo: Some(own_undo.canonicalize().unwrap()),
        document_sha256: Some(own.document_sha256().unwrap()),
        ..Default::default()
    };
    let check_own = call(
        CallKind::Check {
            folder: own_folder.clone(),
        },
        true,
    );
    let mut own_reply = reply(RUN, own_step.clone(), None, false, vec![]);
    own_reply.plan.as_mut().unwrap().this_computer = true;
    own_reply.plan_sha256 = Some(own_reply.plan.as_ref().unwrap().canonical_digest().unwrap());
    let client_own = TestRun(Mutex::new(own_reply));
    assert_eq!(
        run_json(&check_own, &client_own, None).await.answer.result,
        AnswerResult::WouldPlace
    );
    let client_wrong_flag = TestRun(Mutex::new(reply(RUN, own_step, None, false, vec![])));
    let wrong_flag = run_json(&check_own, &client_wrong_flag, None).await.answer;
    assert_eq!(wrong_flag.result, AnswerResult::Refused);
    assert_eq!(wrong_flag.code, codes::FOLDER_UNREADABLE);
}
