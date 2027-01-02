use std::{
    ffi::OsString,
    fs,
    path::Path,
    process::{Command, Output, Stdio},
};

use cortexkit_restore::{
    answer::{codes, read_lines, Answer, AnswerResult, HereNow, ReadOutput},
    call::Call,
    What,
};
use cortexkit_test_support::{ckdev_binary, ScratchDir};
use entorhinal_core::RegistryStore;

#[path = "restore_cli/restored_joins.rs"]
mod restored_joins;
#[path = "../src/restore_cli/test_support.rs"]
mod support;

fn child(xdg: &Path) -> Command {
    let mut child = Command::new(ckdev_binary(env!("CARGO_BIN_EXE_ck-entorhinal")));
    child.env_clear().env("XDG_DATA_HOME", xdg).arg("restore");
    #[cfg(windows)]
    for name in ["SYSTEMROOT", "PATH", "TEMP", "TMP"] {
        if let Some(value) = std::env::var_os(name) {
            child.env(name, value);
        }
    }
    child
}

fn invoke_with_conn<const N: usize>(
    xdg: &Path,
    conn_file: Option<&Path>,
    args: [OsString; N],
) -> (Output, ReadOutput) {
    let mut cmd = child(xdg);
    if let Some(conn) = conn_file {
        cmd.env("SUBC_CONNECTION_FILE", conn);
    }
    let output = cmd.args(&args).output().unwrap();
    let call = Call::parse(&args).unwrap();
    let decoded = read_lines(
        output.stdout.as_slice(),
        &call,
        output.status.code().unwrap(),
    )
    .unwrap_or_else(|error| panic!("{error}: {output:?}"));
    (output, decoded)
}

fn invoke<const N: usize>(xdg: &Path, args: [OsString; N]) -> (Output, ReadOutput) {
    invoke_with_conn(xdg, None, args)
}

#[test]
fn restore_cli_binary_wrong_arguments_print_only_usage_on_stderr() {
    let scratch = ScratchDir::new("restore-cli-wrong-call");
    let output = child(scratch.path())
        .args(["--here", "--replace", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}

#[test]
fn restore_cli_binary_here_reads_empty_running_and_unreadable_stores() {
    let scratch = ScratchDir::new("restore-cli-live-here");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    let read = || invoke(root, ["--here".into(), "--json".into()]).1.answer;
    let empty = read();
    assert_eq!(empty.result, AnswerResult::Nothing);
    assert!(empty.here_now.is_empty());
    assert!(!data.exists());
    let store = RegistryStore::open(&support::descriptor(&data)).unwrap();
    support::register(&store, "pj-0123456789abcd02", &root.join("live-project"));
    assert_eq!(read().here_now, [HereNow::counted(What::PROJECTS, 1)]);
    drop(store);
    fs::write(data.join("store.db"), [0; 128]).unwrap();
    assert_eq!(read().here_now, [HereNow::unreadable_store()]);
}

const HERE_GROUP: &str = "00000000000000000000000000000010";
const BACKUP_GROUP: &str = "00000000000000000000000000000011";
const THIS_BOX: &str = "00000000000000000000000000000001";
const PEER_BOX: &str = "00000000000000000000000000000002";
const BACKUP_PEER: &str = "00000000000000000000000000000003";

fn here_with_facts(xdg: &Path, facts: &str) -> Answer {
    let output = child(xdg)
        .args(["--here", "--facts", facts, "--json"])
        .output()
        .unwrap();
    let (call, _) = Call::parse_with_extras(["--here", "--facts", facts, "--json"]).unwrap();
    read_lines(
        output.stdout.as_slice(),
        &call,
        output.status.code().unwrap(),
    )
    .unwrap_or_else(|error| panic!("{error}: {output:?}"))
    .answer
}

#[test]
fn restore_cli_binary_here_plan_facts_same_group_keeps_normal_inventory() {
    let scratch = ScratchDir::new("restore-facts-same");
    let root = scratch.path();
    let store = support::fleet_fixture(
        &root.join("cortexkit/entorhinal"),
        THIS_BOX,
        HERE_GROUP,
        &[(THIS_BOX, None, false), (PEER_BOX, None, false)],
    );
    let facts = serde_json::json!({"v":1,"group":HERE_GROUP,"computers":[{"id":BACKUP_PEER,"name":"Fixture remote"}]});
    assert_eq!(
        here_with_facts(root, &facts.to_string()),
        invoke(root, ["--here".into(), "--json".into()]).1.answer
    );
    drop(store);
}

#[test]
fn restore_cli_binary_here_plan_facts_names_the_computer_to_connect_with() {
    let scratch = ScratchDir::new("restore-facts-connect");
    let facts = serde_json::json!({"v":1,"group":BACKUP_GROUP,"computers":[{"id":BACKUP_PEER,"name":"Fixture remote"}]});
    let answer = here_with_facts(scratch.path(), &facts.to_string());
    assert_eq!(answer.result, AnswerResult::Refused);
    assert_eq!(answer.code, "connect_first");
    assert!(answer.sentence.contains("Fixture remote"));
    assert_eq!(
        answer.extra["causes"][0]["values"]["computer"],
        "Fixture remote"
    );
}

#[test]
fn restore_cli_binary_here_plan_facts_refuses_to_replace_a_different_group_with_peers() {
    let scratch = ScratchDir::new("restore-facts-other");
    let root = scratch.path();
    let store = support::fleet_fixture(
        &root.join("cortexkit/entorhinal"),
        THIS_BOX,
        HERE_GROUP,
        &[(THIS_BOX, None, false), (PEER_BOX, None, false)],
    );
    let facts = serde_json::json!({"v":1,"group":BACKUP_GROUP,"computers":[]});
    let answer = here_with_facts(root, &facts.to_string());
    assert_eq!(answer.result, AnswerResult::Refused);
    assert_eq!(answer.code, "other_group");
    drop(store);
}

#[test]
fn restore_cli_binary_here_plan_facts_bad_missing_oversized_and_newer_are_ignored() {
    let scratch = ScratchDir::new("restore-facts-unreadable");
    let root = scratch.path();
    let store =
        RegistryStore::open(&support::descriptor(&root.join("cortexkit/entorhinal"))).unwrap();
    support::register(&store, "pj-0123456789abcd02", &root.join("fixture-project"));
    let newer = serde_json::json!({"v":2,"group":BACKUP_GROUP,"computers":[{"id":BACKUP_PEER}]});
    let oversized = serde_json::json!({"v":1,"group":BACKUP_GROUP,"computers":[{"id":BACKUP_PEER}],"padding":"x".repeat(1024)});
    for facts in [
        "{}",
        r#"{"v":1}"#,
        &oversized.to_string(),
        &newer.to_string(),
    ] {
        let answer = here_with_facts(root, facts);
        assert_eq!(answer.result, AnswerResult::Nothing);
        assert_eq!(answer.here_now, [HereNow::counted(What::PROJECTS, 1)]);
    }
    drop(store);
}

#[test]
fn restore_cli_binary_places_store_with_closed_stdout() {
    for json in [false, true] {
        let scratch = ScratchDir::new("restore-cli-closed-stdout");
        let root = scratch.path();
        let folder = root.join("handoff");
        support::handoff(&folder, &root.join("undo"), &root.join("old-project"));
        let data = root.join("cortexkit/entorhinal");
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let mut cmd = child(root);
        if json {
            cmd.arg("--json");
        }
        let output = cmd
            .arg(folder)
            .stdout(Stdio::from(writer))
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(i32::from(json)), "{output:?}");
        assert!(data.join("store.db").is_file(), "the restore must finish");
        let store = RegistryStore::open(&support::descriptor(&data)).unwrap();
        let restored = store.enumerate(None).unwrap();
        assert_eq!(restored.projects[0].project_id, "pj-0123456789abcd01");
    }
}

#[test]
fn restore_cli_binary_check_replace_verify_and_undo_preserve_newer_store() {
    let scratch = ScratchDir::new("restore-cli-place-undo");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let old_root = root.join("old-computer-path");
    support::handoff(&folder, &undo, &old_root);
    let folder_arg = folder.as_os_str().to_owned();
    let (output, check) = invoke(
        root,
        [folder_arg.clone(), "--check".into(), "--json".into()],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(check.answer.result, AnswerResult::WouldPlace);
    assert!(!data.exists());

    let descriptor = support::descriptor(&data);
    let live = RegistryStore::open(&descriptor).unwrap();
    support::register(&live, "pj-0123456789abcd02", &root.join("original-project"));
    drop(live);
    let original = fs::read(data.join("store.db")).unwrap();
    // Manual --check previews what would be replaced without refusing would_delete.
    let (output, check_nonempty) = invoke(
        root,
        [folder_arg.clone(), "--check".into(), "--json".into()],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(check_nonempty.answer.result, AnswerResult::WouldPlace);
    assert_eq!(
        check_nonempty.answer.here_now,
        [HereNow::counted(What::PROJECTS, 1)]
    );
    assert!(check_nonempty.answer.needs_bytes.unwrap_or_default() > 0);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    let (output, refused) = invoke(root, [folder_arg.clone(), "--json".into()]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(refused.answer.code, codes::WOULD_DELETE);
    assert_eq!(
        refused.answer.here_now,
        [HereNow::counted(What::PROJECTS, 1)]
    );
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    let (output, placed) = invoke(root, [folder_arg, "--replace".into(), "--json".into()]);
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(placed.answer.result, AnswerResult::Placed);
    let replaced = RegistryStore::open(&descriptor).unwrap();
    assert!(replaced.verify().unwrap().ok);
    let restored = replaced.enumerate(None).unwrap();
    assert_eq!(restored.projects.len(), 1);
    assert_eq!(restored.projects[0].project_id, "pj-0123456789abcd01");
    assert!(restored.projects[0].roots.is_empty());
    support::register(
        &replaced,
        "pj-0123456789abcd03",
        &root.join("newer-project"),
    );
    drop(replaced);
    let newer = fs::read(data.join("store.db")).unwrap();
    let (output, undone) = invoke(
        root,
        ["--undo".into(), undo.into_os_string(), "--json".into()],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(undone.answer.result, AnswerResult::Undone);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);
    let taken_back = root.join("undo/taken-back");
    assert_eq!(fs::read(taken_back.join("store.db")).unwrap(), newer);
}

#[test]
fn restore_cli_binary_run_refuses_when_service_is_unreachable() {
    let scratch = ScratchDir::new("rcli-unreach");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let missing_conn = root.join("missing-subc.json");
    support::handoff(&folder, &undo, &root.join("old-computer-path"));

    let live = RegistryStore::open(&support::descriptor(&data)).unwrap();
    support::register(&live, "pj-0123456789abcd02", &root.join("original-project"));
    drop(live);
    let original = fs::read(data.join("store.db")).unwrap();

    for args in [
        vec![
            folder.as_os_str().to_owned(),
            "--check".into(),
            "--run".into(),
            "rr_unreachable".into(),
            "--json".into(),
        ],
        vec![
            folder.as_os_str().to_owned(),
            "--run".into(),
            "rr_unreachable".into(),
            "--json".into(),
        ],
    ] {
        let mut cmd = child(root);
        cmd.env("SUBC_CONNECTION_FILE", &missing_conn).args(&args);
        let output = cmd.output().unwrap();
        let call = Call::parse(&args).unwrap();
        let decoded = read_lines(
            output.stdout.as_slice(),
            &call,
            output.status.code().unwrap(),
        )
        .unwrap_or_else(|error| panic!("{error}: {output:?}"));
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(decoded.answer.code, codes::RUN_UNKNOWN);
        assert_eq!(fs::read(data.join("store.db")).unwrap(), original);
    }
}

#[cfg(unix)]
#[test]
fn restore_cli_binary_run_authorizes_check_place_and_undo_over_local_socket() {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use cortexkit_restore::{
        plan::{HereComputer, LostHere, Plan, PlanBackup, PlanModule},
        run::{Phase, RestoreRunReply, RunState, Step},
    };
    use serde_json::{json, Value};
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{
        authenticate_server, generate_daemon_id, generate_key, read_frame,
        write_atomic_with_local_endpoint, write_frame, ConnectionInfo, Endpoint, LocalEndpoint,
        SCHEMA_VERSION,
    };
    use tokio::io::AsyncWriteExt;

    let scratch = ScratchDir::new("rcli-run");
    let root = scratch.path();
    let data = root.join("cortexkit/entorhinal");
    let folder = root.join("handoff");
    let undo = root.join("undo");
    let original_doc = support::handoff(&folder, &undo, &root.join("old-computer-path"));

    let descriptor = support::descriptor(&data);
    let live = RegistryStore::open(&descriptor).unwrap();
    live.apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    live.with_principal("direct")
        .agent_mutation_with_id(
            "agent.create",
            json!({
                "role": "assistant",
                "name": "Local",
                "tag": "local",
                "request_key": "rcli-run-local"
            }),
            10,
            Some("agent_0123456789abcdef"),
        )
        .unwrap();
    support::register(&live, "pj-0123456789abcd02", &root.join("original-project"));
    drop(live);
    let original = fs::read(data.join("store.db")).unwrap();

    // Use the per-process scratch root directly to fit macOS's Unix socket path limit.
    let sock_path = cortexkit_test_support::scratch_root().join("r");
    let conn_path = root.join("subc.json");
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        // connect_default_local must use local_endpoint, never this unreachable TCP port.
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: 1,
        }],
        key: generate_key().unwrap(),
        daemon_id: generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.25.51".into(),
    };
    write_atomic_with_local_endpoint(
        &conn_path,
        &info,
        Some(&LocalEndpoint::Unix {
            path: sock_path.to_str().unwrap().into(),
        }),
    )
    .unwrap();

    let valid_step = |phase: Phase| Step {
        module: "entorhinal".into(),
        phase,
        storage: Some(json!(descriptor)),
        folder: Some(folder.canonicalize().unwrap()),
        undo: Some(undo.canonicalize().unwrap()),
        document_sha256: Some(original_doc.document_sha256().unwrap()),
        ..Default::default()
    };
    let build_reply = |run: &str, phase: Phase, lost_here: Vec<LostHere>| {
        let mut plan = Plan::default();
        plan.lost = Some(cortexkit_restore::plan::LostComputer {
            machine_id: "synthetic-lost".into(),
            ..Default::default()
        });
        plan.here = HereComputer {
            machine_id: "synthetic-replacement".into(),
            ..Default::default()
        };
        plan.backup = PlanBackup {
            account_id: "synthetic-account".into(),
            device: "synthetic-backup-device".into(),
            manifest_id: "synthetic-manifest".into(),
            commit_hash: "0".repeat(64),
            ..Default::default()
        };
        plan.modules.push(PlanModule {
            module: "entorhinal".into(),
            version: "0.1.0".into(),
            lost_here,
            ..Default::default()
        });
        RestoreRunReply {
            op: RestoreRunReply::OP.into(),
            run: run.into(),
            state: RunState::Running,
            confirmed_at_ms: Some(100),
            plan_sha256: Some(plan.canonical_digest().unwrap()),
            plan: Some(plan),
            step: Some(valid_step(phase)),
            extra: BTreeMap::new(),
        }
    };

    let current_response: Arc<Mutex<(FrameType, Value)>> = Arc::new(Mutex::new((
        FrameType::Response,
        serde_json::to_value(build_reply("rr_local_ok", Phase::Check, vec![])).unwrap(),
    )));
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server_response = current_response.clone();
    let server_sock = sock_path.clone();
    let server_thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = tokio::net::UnixListener::bind(&server_sock).unwrap();
            ready_tx.send(()).unwrap();
            loop {
                let accept = tokio::select! {
                    _ = &mut stop_rx => break,
                    res = listener.accept() => res,
                };
                let (mut stream, _) = accept.unwrap();
                let key = info.key.clone();
                let daemon_id = info.daemon_id;
                let daemon_ver = info.daemon_ver.clone();
                let resp = server_response.clone();
                tokio::spawn(async move {
                    if authenticate_server(
                        &mut stream,
                        &key,
                        &daemon_id,
                        &daemon_ver,
                        Duration::from_secs(2),
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                    while let Ok(Some(frame)) = read_frame(&mut stream).await {
                        if frame.header.ty == FrameType::Goodbye {
                            break;
                        }
                        let (ty, body) = if frame.header.ty == FrameType::Ping {
                            (FrameType::Pong, vec![])
                        } else if frame.header.ty == FrameType::Request && frame.header.channel == 0
                        {
                            let req: Value = serde_json::from_slice(&frame.body).unwrap();
                            match req["op"].as_str().unwrap() {
                                "server.describe" => (
                                    FrameType::Response,
                                    serde_json::to_vec(&json!({
                                        "op": "server.describe",
                                        "protocol_ver": subc_protocol::PROTOCOL_VERSION,
                                        "subc_ops": ["restore.run"],
                                        "capabilities": [],
                                        "connected_clients": 1,
                                    }))
                                    .unwrap(),
                                ),
                                "restore.run" => {
                                    let (reply_ty, reply_val) = resp.lock().unwrap().clone();
                                    (reply_ty, serde_json::to_vec(&reply_val).unwrap())
                                }
                                other => panic!("unexpected op: {other}"),
                            }
                        } else {
                            break;
                        };
                        let response = Frame::build_with_version(
                            frame.header.ver,
                            ty,
                            Flags::new(false, Priority::Interactive, false),
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            body,
                        )
                        .unwrap();
                        if write_frame(&mut stream, &response).await.is_err() {
                            break;
                        }
                        let _ = stream.flush().await;
                    }
                });
            }
        });
    });
    ready_rx.recv().unwrap();

    // 1. --check --run refuses `plan_changed` if a local Fonso is missing from `lost_here`.
    let folder_arg = folder.as_os_str().to_owned();
    let (output, plan_changed) = invoke_with_conn(
        root,
        Some(&conn_path),
        [
            folder_arg.clone(),
            "--check".into(),
            "--run".into(),
            "rr_local_ok".into(),
            "--json".into(),
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(plan_changed.answer.code, codes::PLAN_CHANGED);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    let local_loss = LostHere::from_all(
        What::FONSOS,
        vec!["agent_0123456789abcdef".into()],
        Some(vec!["Local".into()]),
    )
    .unwrap();

    // 2. --check --run succeeds over the local Unix socket once the plan includes the Fonso.
    *current_response.lock().unwrap() = (
        FrameType::Response,
        serde_json::to_value(build_reply(
            "rr_local_ok",
            Phase::Check,
            vec![local_loss.clone()],
        ))
        .unwrap(),
    );
    let (output, checked) = invoke_with_conn(
        root,
        Some(&conn_path),
        [
            folder_arg.clone(),
            "--check".into(),
            "--run".into(),
            "rr_local_ok".into(),
            "--json".into(),
        ],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(checked.answer.result, AnswerResult::WouldPlace);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    // 3. Place with --run authorizes replacing the local Fonso and project solely
    // from the confirmed plan's `lost_here` (no --replace flag).
    *current_response.lock().unwrap() = (
        FrameType::Response,
        serde_json::to_value(build_reply("rr_local_ok", Phase::Place, vec![local_loss])).unwrap(),
    );
    let (output, placed) = invoke_with_conn(
        root,
        Some(&conn_path),
        [
            folder_arg.clone(),
            "--run".into(),
            "rr_local_ok".into(),
            "--json".into(),
        ],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(placed.answer.result, AnswerResult::Placed);
    let replaced = RegistryStore::open(&descriptor).unwrap();
    assert_eq!(
        replaced.enumerate(None).unwrap().projects[0].project_id,
        "pj-0123456789abcd01"
    );
    drop(replaced);

    // 4. --undo --run restores the original store once authorized on Phase::Undo.
    *current_response.lock().unwrap() = (
        FrameType::Response,
        serde_json::to_value(build_reply("rr_local_ok", Phase::Undo, vec![])).unwrap(),
    );
    let (output, undone) = invoke_with_conn(
        root,
        Some(&conn_path),
        [
            "--undo".into(),
            undo.as_os_str().into(),
            "--run".into(),
            "rr_local_ok".into(),
            "--json".into(),
        ],
    );
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(undone.answer.result, AnswerResult::Undone);
    assert_eq!(fs::read(data.join("store.db")).unwrap(), original);

    // 5. Older service answering `unknown_control_op` refuses `run_unknown`.
    *current_response.lock().unwrap() = (
        FrameType::Error,
        json!({"code": "unknown_control_op", "message": "unknown client control op"}),
    );
    let (output, old_service) = invoke_with_conn(
        root,
        Some(&conn_path),
        [
            folder_arg,
            "--check".into(),
            "--run".into(),
            "rr_old_svc".into(),
            "--json".into(),
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(old_service.answer.code, codes::RUN_UNKNOWN);

    restored_joins::verified_group_restores(root, &conn_path, |step, own| {
        let mut reply = build_reply("rr_join_history", step.phase, vec![]);
        reply.step = Some(step);
        let plan = reply.plan.as_mut().unwrap();
        plan.here.machine_id = THIS_BOX.into();
        plan.this_computer = own;
        plan.lost = (!own).then(|| cortexkit_restore::plan::LostComputer {
            machine_id: PEER_BOX.into(),
            ..Default::default()
        });
        reply.plan_sha256 = Some(plan.canonical_digest().unwrap());
        *current_response.lock().unwrap() = (FrameType::Response, json!(reply));
    });

    let _ = stop_tx.send(());
    server_thread.join().unwrap();
    fs::remove_file(sock_path).unwrap();
}
