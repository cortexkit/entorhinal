use super::{test_support::*, *};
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
const LOCAL: &str = "agent_0123456789abcdef";

#[derive(Default)]
struct Joined {
    calls: Mutex<Vec<Phase>>,
    refused: Option<&'static str>,
    unknown_source: bool,
}

#[async_trait::async_trait]
impl JoinedRestoreRpc for Joined {
    async fn restore_here(&self) -> Decision<HereReply> {
        self.calls.lock().unwrap().push(Phase::Here);
        Ok(if let Some(code) = self.refused {
            HereReply::refused(
                code,
                [
                    ("ids".into(), json!([LOCAL])),
                    ("names".into(), json!(["Local"])),
                ]
                .into(),
            )
        } else {
            HereReply::rows(vec![HereNow::counted(What::FONSOS, 1)])
        })
    }

    async fn restore_take_check(&self, run: &str) -> Decision<JoinedTakeReply> {
        assert_eq!(run, RUN);
        self.calls.lock().unwrap().push(Phase::Check);
        if let Some(code) = self.refused {
            return Err(joined_refusal(code, None));
        }
        Ok(take_reply(vec![], self.unknown_source))
    }

    async fn restore_take_all(&self, run: &str) -> Decision<JoinedTakeReply> {
        assert_eq!(run, RUN);
        self.calls.lock().unwrap().push(Phase::Place);
        if let Some(code) = self.refused {
            return Err(joined_refusal(code, None));
        }
        Ok(take_reply(
            if self.unknown_source {
                vec![]
            } else {
                vec![LOCAL.into()]
            },
            self.unknown_source,
        ))
    }
}

fn take_reply(taken: Vec<String>, unknown_source: bool) -> JoinedTakeReply {
    JoinedTakeReply {
        comes_back: if unknown_source {
            vec![]
        } else {
            comes_back_fonsos(1)
        },
        here_now: vec![],
        skipped_archived: if unknown_source {
            vec![]
        } else {
            vec!["agent_0123456789abcde0".into()]
        },
        retired: vec![],
        taken,
        already_here: vec![],
        unknown_source,
    }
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
    rpc: &Joined,
    data: Option<&Path>,
) -> ReadOutput {
    let mut output = Vec::new();
    let code = write_call(call, run_client, rpc, data.map(Path::to_owned), &mut output)
        .await
        .unwrap();
    read_lines(output.as_slice(), call, code).unwrap()
}

#[tokio::test]
async fn restore_cli_routes_verified_joined_phases_and_preserves_refusal_codes() {
    let dir = PathBuf::from("unused-folder");
    let joined = Joined::default();
    let kind = [
        (CallKind::Here, Phase::Here, AnswerResult::Nothing),
        (
            CallKind::Check {
                folder: dir.clone(),
            },
            Phase::Check,
            AnswerResult::WouldPlace,
        ),
        (
            CallKind::TakeOver {
                folder: dir.clone(),
                replace: false,
            },
            Phase::Place,
            AnswerResult::Placed,
        ),
        (
            CallKind::Undo {
                folder: dir.clone(),
            },
            Phase::Undo,
            AnswerResult::Nothing,
        ),
    ];
    for (kind, phase, expected) in kind {
        let client = TestRun(Mutex::new(reply(
            RUN,
            Step {
                module: MODULE_ID.into(),
                phase,
                ..Default::default()
            },
            Some(LostComputer {
                machine_id: "synthetic-lost".into(),
                ..Default::default()
            }),
            true,
            vec![],
        )));
        let output = run_json(&call(kind, true), &client, &joined, None).await;
        assert_eq!(output.answer.result, expected);
        assert_eq!(output.progress.len(), usize::from(phase == Phase::Place));
    }
    assert_eq!(
        *joined.calls.lock().unwrap(),
        [Phase::Here, Phase::Check, Phase::Place]
    );

    let client = TestRun(Mutex::new(reply(
        RUN,
        Step {
            module: MODULE_ID.into(),
            phase: Phase::Here,
            ..Default::default()
        },
        None,
        true,
        vec![],
    )));
    let refused = Joined {
        refused: Some(ORIGIN_REFUSAL),
        ..Default::default()
    };
    let answer = run_json(&call(CallKind::Here, true), &client, &refused, None)
        .await
        .answer;
    assert_eq!(answer.code, ORIGIN_REFUSAL);
    assert_eq!(answer.extra["ids"], json!([LOCAL]));
    assert_eq!(answer.extra["names"], json!(["Local"]));
    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Place;
    for code in [
        codes::PLAN_CHANGED,
        "hub_not_ready",
        codes::RUN_UNKNOWN,
        "computer_replaced",
    ] {
        let refused = Joined {
            refused: Some(code),
            ..Default::default()
        };
        let output = run_json(
            &call(
                CallKind::TakeOver {
                    folder: dir.clone(),
                    replace: false,
                },
                true,
            ),
            &client,
            &refused,
            None,
        )
        .await;
        assert_eq!(output.answer.code, code);
        assert!(output.progress.is_empty());
    }
}

#[tokio::test]
async fn restore_cli_offline_run_binds_storage_step_folders_digest_and_inventory() {
    let scratch = ScratchDir::new("restore-cli-offline-run");
    let root = scratch.path();
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let data = root.join("run-store");
    let original = handoff(&folder, &undo, &root.join("old-project"));
    let joined = Joined::default();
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
    let check_answer = run_json(&check, &client, &joined, None).await.answer;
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
        assert_eq!(
            run_json(&check, &client, &joined, None).await.answer.code,
            code
        );
    }
    client.0.lock().unwrap().step = Some(valid.clone());
    client.0.lock().unwrap().state = RunState::Expired;
    assert_eq!(
        run_json(&check, &client, &joined, None).await.answer.code,
        codes::RUN_UNKNOWN
    );
    client.0.lock().unwrap().state = RunState::Running;
    let store = RegistryStore::open(&storage).unwrap();
    assert_eq!(
        run_json(&check, &client, &joined, None).await.answer.code,
        codes::IN_USE
    );

    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Here;
    let here = call(CallKind::Here, true);
    assert_eq!(
        run_json(&here, &client, &joined, None).await.answer.result,
        AnswerResult::Nothing
    );
    drop(store);
    fs::write(data.join("store.db"), [0; 128]).unwrap();
    assert_eq!(
        run_json(&here, &client, &joined, None)
            .await
            .answer
            .here_now,
        [HereNow::unreadable_store()]
    );
    client.0.lock().unwrap().step = Some(valid.clone());
    assert_eq!(
        run_json(&check, &client, &joined, None).await.answer.code,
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
        run_json(&check, &client, &joined, None).await.answer.code,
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
        run_json(&place, &client, &joined, None).await.answer.result,
        AnswerResult::Placed
    );
    assert!(RegistryStore::open(&storage).unwrap().verify().unwrap().ok);
    client.0.lock().unwrap().step = Some(Step {
        phase: Phase::Undo,
        ..valid
    });
    let undo_call = call(CallKind::Undo { folder: undo }, true);
    assert_eq!(
        run_json(&undo_call, &client, &joined, None)
            .await
            .answer
            .result,
        AnswerResult::Undone
    );
    assert_eq!(fs::read(data.join("store.db")).unwrap(), [0; 128]);
    assert!(joined.calls.lock().unwrap().is_empty());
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
    let joined = Joined::default();
    let invoke = |kind| async {
        run_json(&call(kind, false), &client, &joined, Some(&data))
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
    assert!(joined.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn restore_cli_offline_source_identity_matches_confirmed_plan_and_allows_unknown_source() {
    let scratch = ScratchDir::new("restore-cli-missing-id");
    let root = scratch.path();
    let joined = Joined::default();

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
        let answer = run_json(&check_named, &client, &joined, None).await.answer;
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
    let mismatch_answer = run_json(&check_anon, &client_mismatch, &joined, None)
        .await
        .answer;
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
    let checked = run_json(&check_anon, &client_anon, &joined, None)
        .await
        .answer;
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
        &joined,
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
        run_json(&check_own, &client_own, &joined, None)
            .await
            .answer
            .result,
        AnswerResult::WouldPlace
    );
    let client_wrong_flag = TestRun(Mutex::new(reply(RUN, own_step, None, false, vec![])));
    let wrong_flag = run_json(&check_own, &client_wrong_flag, &joined, None)
        .await
        .answer;
    assert_eq!(wrong_flag.result, AnswerResult::Refused);
    assert_eq!(wrong_flag.code, codes::FOLDER_UNREADABLE);
}

#[tokio::test]
async fn restore_cli_joined_without_lost_computer_succeeds_with_fonsos_not_taken_over_todo() {
    let dir = PathBuf::from("unused-folder");
    let joined = Joined {
        unknown_source: true,
        ..Default::default()
    };
    let client = TestRun(Mutex::new(reply(
        RUN,
        Step {
            module: MODULE_ID.into(),
            phase: Phase::Check,
            ..Default::default()
        },
        None,
        true,
        vec![],
    )));
    let checked = run_json(
        &call(
            CallKind::Check {
                folder: dir.clone(),
            },
            true,
        ),
        &client,
        &joined,
        None,
    )
    .await;
    assert_eq!(checked.answer.result, AnswerResult::Nothing);
    assert!(checked.answer.todo.is_empty());
    assert!(checked.answer.comes_back.is_empty());
    assert!(checked.answer.here_now.is_empty());

    client.0.lock().unwrap().step.as_mut().unwrap().phase = Phase::Place;
    let placed = run_json(
        &call(
            CallKind::TakeOver {
                folder: dir,
                replace: false,
            },
            true,
        ),
        &client,
        &joined,
        None,
    )
    .await;
    assert_eq!(placed.answer.result, AnswerResult::Nothing);
    assert_eq!(placed.answer.exit_code(), 0);
    assert_eq!(placed.answer.todo.len(), 1);
    assert_eq!(placed.answer.todo[0].code, FONSOS_NOT_TAKEN_OVER);
    assert_eq!(placed.answer.todo[0].group.as_str(), Group::OTHER);
    assert!(placed.answer.todo[0].module.is_none());
    assert!(placed.answer.todo[0].started.is_none());
    assert!(placed.answer.sentence.contains("Under Computers"));
    assert!(placed.progress.is_empty());
}
