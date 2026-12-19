//! The module's vault resolver goes through the SDK consumer connection, the one
//! that authenticates with a registration-channel self-claim when the daemon
//! hands the module one, instead of opening its own connection that presents
//! the launch nonce.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use cortexkit_claustrum_client::CredentialResolver;
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{
    authenticate_server, generate_daemon_id, generate_key, read_frame, write_atomic, write_frame,
    ConnectionInfo, Endpoint, SCHEMA_VERSION,
};
use tokio::{io::AsyncWriteExt, net::TcpListener};

use super::module_resolver;
use crate::log_client::SubcConnector;

/// A daemon that records every channel-0 request and refuses each route open,
/// so the test sees what the resolver asked for without a vault behind it.
async fn recording_daemon(
    dir: &std::path::Path,
) -> (
    tokio::task::JoinHandle<()>,
    Arc<Mutex<Vec<Value>>>,
    SubcConnector,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
        daemon_ver: "0.39.0".into(),
    };
    let path = dir.join("vault-daemon.json");
    write_atomic(&path, &info).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            if authenticate_server(
                &mut stream,
                &info.key,
                &info.daemon_id,
                &info.daemon_ver,
                Duration::from_secs(2),
            )
            .await
            .is_err()
            {
                continue;
            }
            while let Ok(Some(frame)) = read_frame(&mut stream).await {
                let (ty, body) = match frame.header.ty {
                    FrameType::Ping => (FrameType::Pong, Vec::new()),
                    FrameType::Request => {
                        let request: Value =
                            serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
                        seen.lock().unwrap().push(request.clone());
                        match request["op"].as_str() {
                            Some("server.describe") => (
                                FrameType::Response,
                                serde_json::to_vec(&json!({
                                    "op": "server.describe",
                                    "protocol_ver": subc_protocol::PROTOCOL_VERSION,
                                    "subc_ops": [], "capabilities": [], "connected_clients": 1,
                                }))
                                .unwrap(),
                            ),
                            _ => (
                                FrameType::Error,
                                serde_json::to_vec(&json!({
                                    "code": "access_denied",
                                    "message": "the recording daemon admits no routes",
                                }))
                                .unwrap(),
                            ),
                        }
                    }
                    _ => continue,
                };
                let reply = Frame::build_with_version(
                    frame.header.ver,
                    ty,
                    Flags::new(false, Priority::Interactive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    body,
                )
                .unwrap();
                if write_frame(&mut stream, &reply).await.is_err() || stream.flush().await.is_err()
                {
                    break;
                }
            }
        }
    });
    let connector = SubcConnector::from_args(["--subc".into(), path.into_os_string()]);
    (task, requests, connector)
}

#[tokio::test]
async fn module_vault_resolver_opens_the_vault_route_through_the_sdk_consumer() {
    let (dir, _) = crate::tests::scratch_descriptor("vault-resolver");
    let (daemon, requests, connector) = recording_daemon(&dir).await;
    let resolver = module_resolver(&connector).await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        resolver.public_key(crate::fleet_record::CREDENTIAL_ID),
    )
    .await
    .expect("the vault call finished");
    daemon.abort();

    // The test process was not launched by a daemon, so it has no launch
    // nonce. A resolver that presents the nonce itself refuses locally before
    // any route open; one on the SDK consumer reaches the daemon.
    let error = result.expect_err("the recording daemon refuses every route");
    assert!(
        !error.to_string().contains("launch nonce"),
        "the vault call failed locally on the launch nonce: {error}"
    );
    let opens: Vec<Value> = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["op"] == "route.open")
        .cloned()
        .collect();
    assert!(!opens.is_empty(), "no route.open reached the daemon");
    for open in &opens {
        assert_eq!(
            open["target"],
            json!({"kind": "management_surface", "module_id": "claustrum"})
        );
    }
}
