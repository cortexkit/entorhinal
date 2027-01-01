use super::*;
use crate::{
    tests::{flow_stamp, scratch_descriptor},
    HandlerOutcome,
};
use entorhinal_core::{RegisterRequest, RegistryStore};

const DIRECT: RouteKey = (202, 1);
const RESERVED: RouteKey = (202, 2);
const FLOW: RouteKey = (202, 3);
const SCOPED: RouteKey = (202, 4);
const LOCAL: &str = "agent_0123456789abcdef";

#[tokio::test]
async fn restore_take_fleet_refusals_precede_every_write() {
    use crate::restore_cli::fleet_fixtures::{fleet_fixture, snapshot_step};
    use cortexkit_restore::plan::LostComputer;

    let (dir, _) = scratch_descriptor("restore-fleet-served");
    let _cleanup = Cleanup(dir.clone());
    let mut handler = ProjectsHandler::with_runtime("restore-fleet-test".into(), || 700);
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    for (i, own_peer, source_peer, expected) in [
        (0, true, true, "connect_first"),
        (1, true, false, "other_group"),
        (2, false, false, "in_use"),
    ] {
        let data = dir.join(format!("data-{i}"));
        let source = dir.join(format!("source-{i}"));
        let folder = dir.join(format!("handoff-{i}"));
        let undo = dir.join(format!("undo-{i}"));
        *handler.store.lock().unwrap() = Some(fleet_fixture(
            &data,
            "synthetic-replacement",
            "fleet-here",
            &[
                ("synthetic-replacement", None, false),
                ("other-here", None, !own_peer),
            ],
        ));
        drop(fleet_fixture(
            &source,
            "synthetic-lost",
            "fleet-lost",
            &[
                ("synthetic-lost", None, false),
                ("peer", Some("Kitchen table"), !source_peer),
                ("removed", Some("Don't name me"), true),
            ],
        ));
        let before = std::fs::read(data.join("store.db-wal")).unwrap();
        let mut step = snapshot_step(
            &folder,
            &undo,
            &data,
            &source.join("store.db"),
            Some("synthetic-lost"),
            Phase::Check,
        );
        let client = Arc::new(fixtures::TestRun(std::sync::Mutex::new(fixtures::reply(
            "rr_fleet",
            step.clone(),
            Some(LostComputer {
                machine_id: "synthetic-lost".into(),
                ..Default::default()
            }),
            true,
            vec![],
        ))));
        handler.with_restore_run_client(client.clone());
        for (method, phase) in [(TAKE_CHECK, Phase::Check), (TAKE_ALL, Phase::Place)] {
            step.phase = phase;
            client.0.lock().unwrap().step = Some(step.clone());
            let outcome = handler
                .handle_served_request(
                    &serde_json::to_vec(
                        &json!({"method":method,"params":{"restore_run":"rr_fleet"}}),
                    )
                    .unwrap(),
                    DIRECT,
                )
                .await;
            match outcome {
                HandlerOutcome::ErrorWithDetail { code, detail, .. } => {
                    assert_eq!(code, expected);
                    if code == "connect_first" {
                        assert_eq!(
                            detail["values"],
                            json!({"names":["Kitchen table"],"ids":["peer"]})
                        );
                        assert_eq!(
                            detail["causes"],
                            json!([{"code":"connect_first", "group":"other", "values":{"computer":"Kitchen table"}}])
                        );
                    }
                }
                HandlerOutcome::Error { code, .. } => assert_eq!(code, expected),
                other => panic!("expected a refusal, got {other:?}"),
            }
            assert_eq!(std::fs::read(data.join("store.db-wal")).unwrap(), before);
            assert!(!data.join("restored.json").exists());
        }
    }
}

struct Cleanup(std::path::PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn here(handler: &ProjectsHandler, route: RouteKey, params: Value) -> HandlerOutcome {
    handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":HERE,"params":params})).unwrap(),
            route,
        )
        .await
}

fn reply(outcome: HandlerOutcome) -> Value {
    let HandlerOutcome::Response(bytes) = outcome else {
        panic!("expected a restore inventory, got {outcome:?}")
    };
    let decoded = HereReply::read(&bytes).unwrap();
    let raw = serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone();
    assert_eq!(serde_json::to_value(decoded).unwrap(), raw);
    raw
}

const HERE_GROUP: &str = "00000000000000000000000000000010";
const BACKUP_GROUP: &str = "00000000000000000000000000000011";
const THIS_BOX: &str = "00000000000000000000000000000001";
const PEER_BOX: &str = "00000000000000000000000000000002";
const BACKUP_PEER: &str = "00000000000000000000000000000003";

fn facts_handler(data: &std::path::Path, joined: bool) -> ProjectsHandler {
    use crate::restore_cli::fleet_fixtures::{descriptor, fleet_fixture};

    let handler = ProjectsHandler::with_runtime("restore-facts-test".into(), || 700);
    let store = if joined {
        fleet_fixture(
            data,
            THIS_BOX,
            HERE_GROUP,
            &[(THIS_BOX, None, false), (PEER_BOX, None, false)],
        )
    } else {
        RegistryStore::open(&descriptor(data)).unwrap()
    };
    *handler.store.lock().unwrap() = Some(store);
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    handler
}

#[tokio::test]
async fn restore_here_plan_facts_same_group_keeps_normal_inventory_path() {
    let (dir, _) = scratch_descriptor("restore-facts-same-group");
    let _cleanup = Cleanup(dir.clone());
    let handler = facts_handler(&dir, true);
    // Nothing in the backup hint supplies the live residence view required by
    // an ordinary joined inventory query.
    for params in [
        json!({}),
        json!({"facts":{
            "v":1,"group":HERE_GROUP,"computers":[{"id":BACKUP_PEER,"name":"Fixture remote"}],
        }}),
    ] {
        let outcome = here(&handler, DIRECT, params).await;
        assert!(
            matches!(outcome, HandlerOutcome::Error { ref code, .. } if code == "hub_not_ready"),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn restore_here_plan_facts_names_the_computer_to_connect_with() {
    let (dir, _) = scratch_descriptor("restore-facts-connect-first");
    let _cleanup = Cleanup(dir.clone());
    let handler = facts_handler(&dir, false);
    let answer = reply(here(&handler, DIRECT, json!({"facts":{
        "v":1,"group":BACKUP_GROUP,"computers":[{"id":BACKUP_PEER,"name":"Fixture remote","future":true}],"future":"ignored",
    }})).await);
    assert_eq!(answer["here_now"], json!([]));
    assert_eq!(
        answer["refused"],
        json!({"code":"connect_first","values":{
            "ids":[BACKUP_PEER],"names":["Fixture remote"],
        }})
    );
    assert_eq!(answer["causes"][0]["values"]["computer"], "Fixture remote");
}

#[tokio::test]
async fn restore_here_plan_facts_refuses_to_replace_a_different_group_with_peers() {
    let (dir, _) = scratch_descriptor("restore-facts-other-group");
    let _cleanup = Cleanup(dir.clone());
    let handler = facts_handler(&dir, true);
    let answer = reply(
        here(
            &handler,
            DIRECT,
            json!({"facts":{
                "v":1,"group":BACKUP_GROUP,"computers":[],
            }}),
        )
        .await,
    );
    assert_eq!(answer["here_now"], json!([]));
    assert_eq!(answer["refused"]["code"], "other_group");
    assert_eq!(answer["causes"][0]["code"], "other_group");
}

#[tokio::test]
async fn restore_here_plan_facts_bad_missing_oversized_and_newer_are_ignored() {
    let (dir, _) = scratch_descriptor("restore-facts-unreadable");
    let _cleanup = Cleanup(dir.clone());
    let handler = facts_handler(&dir, false);
    for facts in [
        json!("not a facts object"),
        json!({"v":1,"computers":[{"id":BACKUP_PEER}]}),
        json!({"v":1,"group":"not a group","computers":[{"id":BACKUP_PEER}]}),
        json!({"v":1,"group":BACKUP_GROUP,"computers":[{"id":BACKUP_PEER}],"padding":"x".repeat(1024)}),
        json!({"v":2,"group":BACKUP_GROUP,"computers":[{"id":BACKUP_PEER}]}),
    ] {
        assert_eq!(
            reply(here(&handler, DIRECT, json!({"facts":facts})).await),
            json!({"here_now":[]})
        );
    }
}

#[tokio::test]
async fn restore_here_is_direct_only_and_never_prompts() {
    let (dir, descriptor) = scratch_descriptor("restore-here-admission");
    let _cleanup = Cleanup(dir);
    let handler = ProjectsHandler::with_runtime("restore-test".into(), || 700);
    *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    for (route, principal, flow) in [
        (DIRECT, Principal::Direct, None),
        (
            RESERVED,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            None,
        ),
        (
            FLOW,
            Principal::Direct,
            Some(flow_stamp(Some("fl_restore"))),
        ),
        (SCOPED, Principal::Direct, Some(flow_stamp(None))),
    ] {
        handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(principal), flow.as_ref()),
        );
    }
    assert_eq!(
        reply(here(&handler, DIRECT, json!({})).await),
        json!({"here_now":[]})
    );
    for (route, params, expected) in [
        (RESERVED, json!({}), "caller_forbidden"),
        (FLOW, json!({}), "flow_scope_not_admitted"),
        (SCOPED, json!({}), "caller_forbidden"),
        (DIRECT, json!({"restore_run":"test-run"}), "invalid_request"),
        (DIRECT, Value::Null, "invalid_request"),
        (DIRECT, json!([]), "invalid_request"),
    ] {
        let outcome = here(&handler, route, params).await;
        assert!(
            matches!(outcome, HandlerOutcome::Error{ref code,..} if code == expected),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn restore_here_lists_local_entities_and_refuses_adopted_fonsos() {
    let (dir, descriptor) = scratch_descriptor("restore-here-local");
    let _cleanup = Cleanup(dir.clone());
    let store = RegistryStore::open(&descriptor).unwrap();
    store
        .apply_entry("agent.cutover", "{}", "test", None, |_| Ok(()))
        .unwrap();
    store
        .with_principal("direct")
        .agent_mutation_with_id(
            "agent.create",
            json!({
                "role":"assistant","name":"Local","tag":"test","request_key":"restore-here-create"
            }),
            10,
            Some(LOCAL),
        )
        .unwrap();
    let workspace = "ws-0123456789abcdef";
    store
        .with_principal("test")
        .create_workspace_at(
            entorhinal_core::CreateWorkspaceRequest {
                workspace_id: workspace.into(),
                name: "Workspace".into(),
            },
            11,
        )
        .unwrap();
    store
        .register(RegisterRequest {
            project_id: Some("pj-0123456789abcdef".into()),
            name: "Project".into(),
            workspace_id: Some(workspace.into()),
            roots: vec![RegistryStore::canonical_mutation_root(dir.to_str().unwrap()).unwrap()],
            ..Default::default()
        })
        .unwrap();
    store.apply_entry("fixture.pin", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO catalog_install_pin(name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,set_at_ms)
            VALUES('@example/restore', '1.0.0', 'plugin', ?1, ?1, ?1, 'person', 12)", ["a".repeat(64)])?;
        Ok(())
    }).unwrap();
    let handler = ProjectsHandler::with_runtime("restore-test".into(), || 700);
    *handler.store.lock().unwrap() = Some(store.clone());
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    assert_eq!(
        reply(here(&handler, DIRECT, json!({})).await),
        json!({"here_now":[
            {"what":"fonsos","count":1,"ids":[LOCAL],"names":["Local"]},
            {"what":"projects","count":1}, {"what":"workspaces","count":1}, {"what":"packages","count":1}
        ]})
    );
    store
        .apply_replacement_restore("synthetic-computer", "test-run", false, 13)
        .unwrap();
    assert_eq!(
        reply(here(&handler, DIRECT, json!({})).await),
        json!({"here_now":[],"refused":{
            "code":"fonso_not_made_here","values":{"ids":[LOCAL],"names":["Local"]}
        }})
    );
}

#[test]
fn restore_here_report_truncates_pairs_and_hashes_every_sorted_id_with_a_newline() {
    let fonsos: Vec<_> = (0..201)
        .map(|i| LiveFonso {
            agent_id: format!("agent_{i:016x}"),
            name: format!("Fonso {i}"),
        })
        .collect();
    let short = &here_now_rows(&fonsos[..200], None).unwrap()[0];
    assert!(short.ids_sha256.is_none());
    let mut unsorted = fonsos.clone();
    unsorted.reverse();
    let rows = here_now_rows(&unsorted, None).unwrap();
    assert_eq!(
        serde_json::to_value(rows).unwrap(),
        json!([{"what":"fonsos","count":201,
            "ids": fonsos[..200].iter().map(|f| &f.agent_id).collect::<Vec<_>>(),
            "names": fonsos[..200].iter().map(|f| &f.name).collect::<Vec<_>>(),
            "ids_sha256":"3834b9d4d1a6e1cbe3189b3f81fb0efe1a8ba9a2b115e442b220858915cca17d",
        }])
    );
}

#[tokio::test]
async fn restore_take_rejects_unconfirmed_steps_and_payload_authority() {
    use cortexkit_restore::run::{RunState, Step};

    let (dir, descriptor) = scratch_descriptor("restore-take-admission");
    let _cleanup = Cleanup(dir);
    let mut handler = ProjectsHandler::with_runtime("restore-test".into(), || 700);
    *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    for (route, principal, flow) in [
        (DIRECT, Principal::Direct, None),
        (
            RESERVED,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            None,
        ),
        (
            FLOW,
            Principal::Direct,
            Some(flow_stamp(Some("fl_restore"))),
        ),
        (SCOPED, Principal::Direct, Some(flow_stamp(None))),
    ] {
        handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(principal), flow.as_ref()),
        );
    }
    async fn assert_error(
        handler: &ProjectsHandler,
        method: &str,
        route: RouteKey,
        params: Value,
        expected: &str,
    ) {
        let outcome = handler
            .handle_served_request(
                &json!({"method": method, "params": params})
                    .to_string()
                    .into_bytes(),
                route,
            )
            .await;
        assert!(
            matches!(outcome, HandlerOutcome::Error { ref code, .. } if code == expected),
            "{outcome:?}"
        );
    }
    let valid = json!({"restore_run": "rr_test"});
    for method in [TAKE_CHECK, TAKE_ALL] {
        assert_error(&handler, method, DIRECT, valid.clone(), codes::RUN_UNKNOWN).await;
        assert_error(
            &handler,
            method,
            FLOW,
            valid.clone(),
            "flow_scope_not_admitted",
        )
        .await;
        assert_error(&handler, method, SCOPED, valid.clone(), "caller_forbidden").await;
        assert_error(
            &handler,
            method,
            RESERVED,
            valid.clone(),
            if method == TAKE_ALL {
                "write_not_permitted"
            } else {
                "caller_forbidden"
            },
        )
        .await;
        for invalid in [
            json!({}),
            json!({"restore_run":""}),
            json!(["rr_test"]),
            json!({"restore_run":"rr_test", "lost_machine_id":"synthetic-lost"}),
            json!({"restore_run":"rr_test", "confirmed_retire_ids": [LOCAL]}),
        ] {
            assert_error(&handler, method, DIRECT, invalid, "invalid_request").await;
        }
    }
    let step = |phase| Step {
        module: crate::MODULE_ID.into(),
        phase,
        ..Default::default()
    };
    let lost = cortexkit_restore::plan::LostComputer {
        machine_id: "synthetic-lost".into(),
        ..Default::default()
    };
    let mut stopped = fixtures::reply(
        "rr_test",
        step(Phase::Check),
        Some(lost.clone()),
        true,
        vec![],
    );
    stopped.state = RunState::Stopped;
    let mut invalid_digest = fixtures::reply(
        "rr_test",
        step(Phase::Check),
        Some(lost.clone()),
        true,
        vec![],
    );
    invalid_digest.plan_sha256 = Some("f".repeat(64));
    for refusal in [
        stopped,
        invalid_digest,
        fixtures::reply(
            "rr_test",
            step(Phase::Place),
            Some(lost.clone()),
            true,
            vec![],
        ),
        fixtures::reply("rr_test", step(Phase::Check), Some(lost), false, vec![]),
    ] {
        handler
            .with_restore_run_client(Arc::new(fixtures::TestRun(std::sync::Mutex::new(refusal))));
        assert_error(
            &handler,
            TAKE_CHECK,
            DIRECT,
            valid.clone(),
            codes::RUN_UNKNOWN,
        )
        .await;
    }
}

/// Real wire test for `SubcRestoreRunClient`: authenticates against an
/// in-process service stand-in, sends `restore.run` on channel 0, and verifies
/// both authorization of a valid run and fail-closed `run_unknown` on older
/// services (`unknown_control_op`), unknown runs, malformed replies, and
/// unreachable connection files.
#[tokio::test]
async fn subc_restore_run_client_queries_service_and_fails_closed() {
    use crate::restore_cli::fleet_fixtures as test_support;
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{
        authenticate_server, generate_daemon_id, generate_key, read_frame, write_atomic,
        write_frame, ConnectionInfo, Endpoint, SCHEMA_VERSION,
    };
    use tokio::io::AsyncWriteExt;

    let (dir, descriptor) = scratch_descriptor("restore-run-wire");
    let _cleanup = Cleanup(dir.clone());
    let conn_path = dir.join("subc.json");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: generate_key().unwrap(),
        daemon_id: generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.25.51".into(),
    };
    write_atomic(&conn_path, &info).unwrap();

    let lost = cortexkit_restore::plan::LostComputer {
        machine_id: "synthetic-lost".into(),
        ..Default::default()
    };
    let valid_reply = fixtures::reply(
        "rr_wire_ok",
        {
            let source = dir.join("standalone");
            drop(RegistryStore::open(&test_support::descriptor(&source)).unwrap());
            test_support::snapshot_step(
                &dir.join("handoff"),
                &dir.join("undo"),
                &dir,
                &source.join("store.db"),
                Some("synthetic-lost"),
                Phase::Check,
            )
        },
        Some(lost),
        true,
        vec![],
    );
    let mut valid_json = serde_json::to_value(&valid_reply).unwrap();
    valid_json["op"] = json!("restore.run");
    let scripted: Arc<std::sync::Mutex<std::collections::VecDeque<(FrameType, Value)>>> =
        Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from([
            (FrameType::Response, valid_json.clone()),
            (
                FrameType::Error,
                json!({"code":"unknown_control_op","message":"unknown client control op"}),
            ),
            (
                FrameType::Error,
                json!({"code":"run_unknown","message":"no such restore run"}),
            ),
            (
                FrameType::Response,
                json!({"op":"restore.run","run":"rr_bad","state":"bogus"}),
            ),
        ])));
    let seen_ops: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let server_scripted = scripted.clone();
    let server_seen = seen_ops.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut stream,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        while let Some(frame) = read_frame(&mut stream).await.unwrap() {
            if frame.header.ty == FrameType::Goodbye {
                break;
            }
            let (ty, body) = if frame.header.ty == FrameType::Ping {
                (FrameType::Pong, vec![])
            } else if frame.header.ty == FrameType::Request && frame.header.channel == 0 {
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
                        server_seen.lock().unwrap().push(req);
                        let (reply_ty, reply_val) = server_scripted
                            .lock()
                            .unwrap()
                            .pop_front()
                            .expect("scripted restore.run response");
                        (reply_ty, serde_json::to_vec(&reply_val).unwrap())
                    }
                    other => panic!("unexpected control op: {other}"),
                }
            } else {
                panic!("unexpected frame: {:?}", frame.header);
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
            write_frame(&mut stream, &response).await.unwrap();
            stream.flush().await.unwrap();
        }
    });

    let connector = Arc::new(crate::log_client::SubcConnector::from_args([
        "ck-entorhinal".into(),
        "--subc".into(),
        conn_path.to_str().unwrap().into(),
    ]));
    let client = Arc::new(SubcRestoreRunClient::new(connector));

    // 1. Valid reply authorizes `agent.restore_take_check` (never returns `run_unknown`).
    let mut handler = ProjectsHandler::with_runtime("restore-wire-test".into(), || 700);
    *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
    handler.with_restore_run_client(client.clone());
    handler.route_admissions().insert(
        DIRECT,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    let outcome = handler
        .handle_served_request(
            &serde_json::to_vec(
                &json!({"method": TAKE_CHECK, "params": {"restore_run": "rr_wire_ok"}}),
            )
            .unwrap(),
            DIRECT,
        )
        .await;
    // Both stores are standalone, so the verified backup must use stopped placement.
    assert!(
        matches!(outcome, HandlerOutcome::Error { ref code, .. } if code == codes::IN_USE),
        "valid restore.run must pass run authorization instead of run_unknown: {outcome:?}"
    );

    // 2. Older service (`unknown_control_op`), unknown run, and malformed JSON
    // all fail closed with `RunUnknown`.
    for (run_id, expected_substring) in [
        ("rr_old_service", "does not support restore.run"),
        ("rr_missing", "could not confirm restore run"),
        ("rr_bad", "reply was invalid"),
    ] {
        let err = client.fetch_restore_run(run_id).await.unwrap_err();
        let RestoreRunFetchError::RunUnknown(message) = err;
        assert!(
            message.contains(expected_substring),
            "run={run_id}: expected `{expected_substring}` in `{message}`"
        );
    }

    let seen = seen_ops.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![
            json!({"op": "restore.run", "run": "rr_wire_ok"}),
            json!({"op": "restore.run", "run": "rr_old_service"}),
            json!({"op": "restore.run", "run": "rr_missing"}),
            json!({"op": "restore.run", "run": "rr_bad"}),
        ]
    );
    server.abort();

    // 3. Unreachable connection file fails closed with `RunUnknown`.
    let dead_connector = Arc::new(crate::log_client::SubcConnector::from_args([
        "ck-entorhinal".into(),
        "--subc".into(),
        dir.join("missing.json").to_str().unwrap().into(),
    ]));
    let dead_client = SubcRestoreRunClient::new(dead_connector);
    assert!(matches!(
        dead_client.fetch_restore_run("rr_unreachable").await,
        Err(RestoreRunFetchError::RunUnknown(_))
    ));
}
