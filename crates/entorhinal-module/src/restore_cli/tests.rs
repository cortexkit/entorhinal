use super::{test_support::*, *};
use crate::restore_ops::{
    fixtures::{reply, TestRun},
    UnavailableRestoreRunClient,
};
use cortexkit_restore::{
    answer::{read_lines, ReadOutput},
    plan::LostHere,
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
        Ok(take_reply(vec![]))
    }

    async fn restore_take_all(&self, run: &str) -> Decision<JoinedTakeReply> {
        assert_eq!(run, RUN);
        self.calls.lock().unwrap().push(Phase::Place);
        if let Some(code) = self.refused {
            return Err(joined_refusal(code, None));
        }
        Ok(take_reply(vec![LOCAL.into()]))
    }
}

fn take_reply(taken: Vec<String>) -> JoinedTakeReply {
    JoinedTakeReply {
        comes_back: comes_back_fonsos(1),
        here_now: vec![],
        skipped_archived: vec!["agent_0123456789abcde0".into()],
        retired: vec![],
        taken,
        already_here: vec![],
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
            None,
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
    let client = TestRun(Mutex::new(reply(RUN, valid.clone(), None, false, vec![])));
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
        None,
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
