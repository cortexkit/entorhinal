use super::*;
use crate::{
    fake_cingulate::{sign_picks, Effect, FakeCingulate},
    tests::scratch_descriptor,
};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{
    authenticate_server, generate_daemon_id, generate_key, read_frame, write_atomic, write_frame,
    ConnectionInfo, Endpoint, SCHEMA_VERSION,
};
use tokio::io::AsyncWriteExt;

/// A daemon connection that passes one Cingulate route to the stand-in.
struct Wire {
    root: std::path::PathBuf,
    client: SubcCingulate,
    server: tokio::task::JoinHandle<()>,
    observed: Arc<std::sync::Mutex<Vec<Value>>>,
}

/// Serves until the client closes its route. The route must carry the scope of
/// `stamp`, or no scope at all without one.
async fn wire(label: &str, fake: FakeCingulate, expected_stamp: Option<ScopeStamp>) -> Wire {
    let (root, _) = scratch_descriptor(label);
    let path = root.join("subc.json");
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
        // The SDK only sends project-free binds to compatible daemon versions.
        daemon_ver: "0.39.0".into(),
    };
    write_atomic(&path, &info).unwrap();
    let observed = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seen = observed.clone();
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
        let mut route = None;
        while let Some(frame) = read_frame(&mut stream).await.unwrap() {
            if frame.header.ty == FrameType::Goodbye {
                seen.lock()
                    .unwrap()
                    .push(json!({"goodbye_channel":frame.header.channel}));
                break;
            }
            let (ty, body) = if frame.header.ty == FrameType::Ping {
                (FrameType::Pong, vec![])
            } else if frame.header.ty == FrameType::Request {
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                seen.lock().unwrap().push(body.clone());
                let result = if frame.header.channel == 0 {
                    match body["op"].as_str().unwrap() {
                        "server.describe" => {
                            json!({"op":"server.describe", "protocol_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "capabilities":[], "connected_clients":1})
                        }
                        "route.open" => {
                            let identity = body["identity"].as_object().unwrap();
                            assert_eq!(identity["harness"], "ck-entorhinal");
                            assert!(!identity.contains_key("project_root"));
                            assert!(!identity.contains_key("project_id"));
                            assert_eq!(
                                body["target"],
                                json!({"kind":"management_surface", "module_id":"cingulate"})
                            );
                            let deadline = Instant::now() + CALL_BUDGET;
                            let opened = if let Some(stamp) = &expected_stamp {
                                assert_eq!(body["scope"]["owner"], json!(stamp.owner));
                                assert_eq!(body["scope"]["ref"], stamp.scope_ref);
                                assert_eq!(body["scope"]["scope_epoch"], stamp.scope_epoch);
                                fake.open(stamp, deadline).await
                            } else {
                                assert!(body.get("scope").is_none_or(Value::is_null), "{body}");
                                fake.open_unscoped(deadline).await
                            };
                            route = Some(opened.unwrap());
                            json!({"op":"route.open", "route_channel":41, "route_epoch":1})
                        }
                        op => panic!("unexpected daemon op {op}"),
                    }
                } else {
                    assert_eq!(frame.header.channel, 41);
                    let result = route
                        .as_ref()
                        .unwrap()
                        .call(
                            body["method"].as_str().unwrap(),
                            body["params"].clone(),
                            Instant::now() + CALL_BUDGET,
                        )
                        .await
                        .unwrap();
                    json!({"result":result})
                };
                (FrameType::Response, serde_json::to_vec(&result).unwrap())
            } else {
                continue;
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
    let connector = Arc::new(SubcConnector::from_args([
        std::ffi::OsString::from("--subc"),
        path.into_os_string(),
    ]));
    Wire {
        root,
        client: SubcCingulate { connector },
        server,
        observed,
    }
}

impl Wire {
    /// Waits for the server to end and returns what it received.
    async fn finish(self) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(2), self.server)
            .await
            .unwrap()
            .unwrap();
        let observed = self.observed.lock().unwrap().clone();
        let consumer = self.client.connector.consumer().await.unwrap();
        consumer.close().await;
        std::fs::remove_dir_all(self.root).unwrap();
        observed
    }
}

#[tokio::test]
async fn production_client_opens_scoped_cingulate_target_sends_envelope_and_closes() {
    let stamp: ScopeStamp = serde_json::from_value(json!({"owner":{"kind":"reserved", "module_id":"prefrontal"}, "ref":"head:alf", "scope_epoch":7, "kind":"head", "attributes":{"agent_id":"agent-a"}, "owner_authorized":true})).unwrap();
    let wire = wire("cingulate-wire", FakeCingulate::new(), Some(stamp.clone())).await;
    let route = wire
        .client
        .open(&stamp, Instant::now() + CALL_BUDGET)
        .await
        .unwrap();
    let params = json!({"since":0});
    assert_eq!(
        bounded_call(
            route.as_ref(),
            "consent.answers",
            params.clone(),
            Instant::now() + CALL_BUDGET
        )
        .await
        .unwrap(),
        json!({"records":[], "cursor":0})
    );
    route.close().await;
    let observed = wire.finish().await;
    assert!(observed.contains(&json!({"method":"consent.answers", "params":params})));
    assert_eq!(observed.last().unwrap(), &json!({"goodbye_channel":41}));
}

/// A signed permission for `agent` under `grant_id`, as `device` signs it.
fn container(grant_id: &str, agent: &str, issued_at_ms: i64, device: u8) -> String {
    let picks = json!({"sections":[{"key":"notes","grant":{
        "issuer":"plexus","fleet_id":"12".repeat(16),"computers":["10".repeat(16)],
        "issued_at_ms":issued_at_ms,"deliver_until_ms":90_000,"expires_at_ms":null,
        "access":[{"subject":{"kind":"package","id":"notes"},"actions":[{"id":"list",
            "definition_digest":"ab".repeat(32),"label":"List notes","effect":"read"}]}],
        "records":[{"grant_id":grant_id,
            "holders":{"ada":{"holder":{"kind":"agent","agent_id":agent}}}}],
    }}]});
    let signed = sign_picks(&picks, &json!({"notes":["ada"]}), device);
    signed[0]["container_b64url"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn fleet_record_publish_sends_containers_on_the_modules_own_route() {
    let sent = [container(&"01".repeat(16), "agent-ada", 1_000, 1)];
    let wire = wire("cingulate-publish-wire", FakeCingulate::new(), None).await;
    let client = ConsentClient {
        connector: &wire.client,
        deadline: Instant::now() + CALL_BUDGET,
    };
    let records = client.fleet_record_publish(&sent, None).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].id, "01".repeat(16));
    let observed = wire.finish().await;
    assert!(observed
        .contains(&json!({"method":"fleet.record_publish","params":{"containers_b64url":sent}})));
    assert_eq!(observed.last().unwrap(), &json!({"goodbye_channel":41}));
}

#[tokio::test]
async fn fleet_record_publish_reads_states_winning_containers_and_refusals() {
    let fake = FakeCingulate::new();
    let client = ConsentClient {
        connector: &fake,
        deadline: Instant::now() + CALL_BUDGET,
    };
    assert_eq!(client.fleet_record_publish(&[], None).await, Ok(vec![]));
    assert!(fake.calls().is_empty());

    let (one, two) = ("01".repeat(16), "02".repeat(16));
    let first = [
        container(&one, "agent-ada", 1_000, 1),
        container(&two, "agent-ada", 1_000, 1),
    ];
    let queued = client.fleet_record_publish(&first, None).await.unwrap();
    assert_eq!(
        queued.iter().map(|record| &record.id).collect::<Vec<_>>(),
        [&one, &two]
    );
    for record in &queued {
        assert_eq!(record.state, PublishState::Queued);
        assert_eq!(record.record_digest.len(), 64);
        assert_eq!(record.stays_b64url, None);
    }

    // The same permission from another device doesn't replace the first.
    fake.finish_publishing(&one);
    let later = [container(&one, "agent-ada", 2_000, 2)];
    assert_ne!(later[0], first[0]);
    let kept = client.fleet_record_publish(&later, None).await.unwrap();
    assert_eq!(kept[0].state, PublishState::Published);
    assert_eq!(kept[0].record_digest, queued[0].record_digest);
    assert_eq!(kept[0].stays_b64url.as_ref(), Some(&first[0]));

    let other = [container(&two, "agent-grace", 1_000, 1)];
    assert_eq!(
        client.fleet_record_publish(&other, None).await,
        Err(ConsentError::Refused("elicitation_request_conflict".into()))
    );

    for reply in [
        json!({"records":[]}),
        json!({"records":[{"id":one,"record_digest":"ab","state":"lost"}]}),
        json!({}),
    ] {
        fake.script("fleet.record_publish", Effect::Record(reply));
        assert_eq!(
            client.fleet_record_publish(&first[..1], None).await,
            Err(ConsentError::InvalidReply)
        );
    }
    // Names go along only when there are any: older Approvals refuse the member.
    let names = BTreeMap::from([("notes".to_owned(), "My notes".to_owned())]);
    for (sent, member) in [
        (None, None),
        (Some(&BTreeMap::new()), None),
        (Some(&names), Some(json!({"notes":"My notes"}))),
    ] {
        client.fleet_record_publish(&first, sent).await.unwrap();
        let params = fake.calls().last().unwrap().params.clone();
        assert_eq!(params["containers_b64url"], json!(first));
        assert_eq!(params.get("subject_names"), member.as_ref());
    }

    let (opened, closed) = fake.routes();
    assert_eq!((opened.len(), closed), (0, 9), "every own route was closed");
}
