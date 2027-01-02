//! Scripted daemon discovery and service admission for tests only.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use subc_client_rs::{CatalogList, SupervisorEntry, SupervisorListResponse};
use subc_protocol::{manifest::ProviderRole, RouteTarget};

use super::log_client::{LogTransport, TransportError};
use super::participant_discovery::{participant_target, ParticipantDiscovery};

#[derive(Clone)]
pub(crate) struct DaemonSnapshot {
    pub(crate) supervisor: SupervisorListResponse,
    pub(crate) catalog: CatalogList,
}

impl DaemonSnapshot {
    pub(crate) fn new(generation: u64, configured: Vec<Value>, catalog: Vec<Value>) -> Self {
        Self {
            supervisor: SupervisorListResponse {
                generation,
                modules: configured
                    .into_iter()
                    .map(|value| serde_json::from_value::<SupervisorEntry>(value).unwrap())
                    .collect(),
                daemon: None,
                agent_commands: None,
            },
            catalog: serde_json::from_value(json!({
                "generation": generation, "modules": catalog, "subc_ops": [],
            }))
            .unwrap(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DaemonCall {
    SupervisorList,
    CatalogList,
    CatalogWatch,
    Open {
        target: RouteTarget,
        principal: String,
    },
    Request {
        target: RouteTarget,
        principal: String,
        body: Value,
    },
}

#[derive(Clone)]
pub(crate) struct FakeDaemon {
    snapshot: Arc<Mutex<DaemonSnapshot>>,
    calls: Arc<Mutex<Vec<DaemonCall>>>,
    participant: Option<Arc<crate::fake_participant::FakeParticipant>>,
    request_bytes: Arc<Mutex<Vec<Vec<u8>>>>,
    catalog_notices: tokio::sync::broadcast::Sender<Option<u64>>,
    catalog_changes: tokio::sync::watch::Sender<Option<u64>>,
    refuse_ckbus: bool,
}

impl FakeDaemon {
    pub(crate) fn new(snapshot: DaemonSnapshot) -> Self {
        Self {
            snapshot: Arc::new(Mutex::new(snapshot)),
            calls: Arc::new(Mutex::new(Vec::new())),
            participant: None,
            request_bytes: Arc::default(),
            catalog_notices: tokio::sync::broadcast::channel(16).0,
            catalog_changes: tokio::sync::watch::channel(None).0,
            refuse_ckbus: false,
        }
    }

    pub(crate) fn with_participant(
        mut self,
        participant: Arc<crate::fake_participant::FakeParticipant>,
    ) -> Self {
        self.participant = Some(participant);
        self
    }

    pub(crate) fn with_ckbus_disabled(mut self) -> Self {
        self.refuse_ckbus = true;
        self
    }

    pub(crate) fn request_bytes(&self) -> Vec<Vec<u8>> {
        self.request_bytes.lock().unwrap().clone()
    }

    pub(crate) fn restart(&self, snapshot: DaemonSnapshot) {
        *self.snapshot.lock().unwrap() = snapshot;
    }

    pub(crate) fn calls(&self) -> Vec<DaemonCall> {
        self.calls.lock().unwrap().clone()
    }

    pub(crate) fn raw_catalog(&self) -> CatalogList {
        self.calls.lock().unwrap().push(DaemonCall::CatalogList);
        self.snapshot.lock().unwrap().catalog.clone()
    }

    /// `None` ends open catalog subscriptions; a generation sends a notice.
    pub(crate) fn catalog_notice(&self, generation: Option<u64>) {
        let delivered = self.catalog_notices.send(generation).is_ok();
        assert!(delivered || self.catalog_changes.receiver_count() != 0);
        if generation.is_some() {
            self.catalog_changes.send_replace(generation);
        }
    }

    fn admit(&self, target: &RouteTarget, principal: &str) -> Result<(), TransportError> {
        self.calls.lock().unwrap().push(DaemonCall::Open {
            target: target.clone(),
            principal: principal.into(),
        });
        if self.refuse_ckbus
            && matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == "ckbus")
        {
            return Err(TransportError::Refusal {
                code: subc_protocol::error_codes::TARGET_UNAVAILABLE.into(),
                detail: Some(json!({"state": "disabled", "expected_back": false})),
                message: None,
            });
        }
        let RouteTarget::InternalService {
            module_id,
            service_id,
        } = target
        else {
            return Err(TransportError::Refusal {
                code: "invalid_target".into(),
                detail: None,
                message: None,
            });
        };
        let snapshot = self.snapshot.lock().unwrap();
        let entry = snapshot
            .catalog
            .modules
            .iter()
            .find(|entry| &entry.module_id == module_id)
            .ok_or_else(|| TransportError::Refusal {
                code: "module_not_found".into(),
                detail: None,
                message: None,
            })?;
        if !entry.roles.iter().any(|role| {
            matches!(role,
                ProviderRole::InternalService { service_id: declared, .. } if declared == service_id
            )
        }) {
            if service_id == crate::catalog_consumer::SERVICE {
                return Err(TransportError::Refusal {
                    code: subc_protocol::error_codes::TARGET_UNAVAILABLE.into(),
                    detail: None,
                    message: Some(format!(
                        "module_id '{module_id}' does not provide the requested target"
                    )),
                });
            }
            return Err(TransportError::Refusal {
                code: "service_not_provided".into(),
                detail: Some(json!({"module_id": module_id, "service_id": service_id})),
                message: None,
            });
        }
        if !entry.ready {
            return Err(TransportError::Refusal {
                code: "module_warming".into(),
                detail: serde_json::to_value(&entry.not_ready).ok(),
                message: None,
            });
        }
        if principal != "reserved:entorhinal" {
            return Err(TransportError::Refusal {
                code: "forbidden".into(),
                detail: None,
                message: None,
            });
        }
        Ok(())
    }

    fn request(&self, target: RouteTarget, principal: String, body: Value) -> Vec<u8> {
        self.calls.lock().unwrap().push(DaemonCall::Request {
            target,
            principal,
            body,
        });
        serde_json::to_vec(&json!({"result": {}})).unwrap()
    }
}

#[async_trait]
impl crate::sessions::ProviderResolver for FakeDaemon {
    async fn resolve_provider(&self, _: &str) -> crate::sessions::ProviderResolution {
        crate::sessions::ProviderResolution::Unprovided
    }

    fn catalog_changes(&self) -> Option<tokio::sync::watch::Receiver<Option<u64>>> {
        Some(self.catalog_changes.subscribe())
    }
}

#[async_trait]
impl ParticipantDiscovery for FakeDaemon {
    async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
        self.calls.lock().unwrap().push(DaemonCall::SupervisorList);
        Ok(self.snapshot.lock().unwrap().supervisor.clone())
    }

    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(
            self.raw_catalog(),
        ))
    }

    async fn open_participant(
        &self,
        module_id: &str,
    ) -> Result<Arc<dyn LogTransport>, TransportError> {
        let target = participant_target(module_id);
        self.admit(&target, "reserved:entorhinal")?;
        Ok(Arc::new(FakeTransport {
            daemon: self.clone(),
            target,
        }))
    }
}

struct FakeTransport {
    daemon: FakeDaemon,
    target: RouteTarget,
}

#[async_trait]
impl LogTransport for FakeTransport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        Ok(self.daemon.request(
            self.target.clone(),
            "reserved:entorhinal".into(),
            json!({"method": method, "params": params}),
        ))
    }
}

/// A loopback peer for exercising the real consumer adapter and its wire identity.
pub(crate) struct WireDaemon {
    task: tokio::task::JoinHandle<()>,
}

impl WireDaemon {
    pub(crate) async fn start(daemon: FakeDaemon, connection_file: &std::path::Path) -> Self {
        use subc_transport::{
            generate_daemon_id, generate_key, write_atomic, ConnectionInfo, Endpoint,
            SCHEMA_VERSION,
        };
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
        write_atomic(connection_file, &info).unwrap();
        let task = tokio::spawn(async move {
            let mut peers = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    peer = peers.join_next(), if !peers.is_empty() => { peer.unwrap().unwrap(); },
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        if daemon.refuse_ckbus {
                            stream.set_nodelay(true).unwrap();
                        }
                        peers.spawn(serve_wire(daemon.clone(), info.clone(), stream));
                    },
                }
            }
        });
        Self { task }
    }
}

impl Drop for WireDaemon {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve_wire(
    daemon: FakeDaemon,
    info: subc_transport::ConnectionInfo,
    mut stream: tokio::net::TcpStream,
) {
    use std::collections::BTreeMap;
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{authenticate_server, read_frame, write_frame};
    use tokio::io::AsyncWriteExt;

    authenticate_server(
        &mut stream,
        &info.key,
        &info.daemon_id,
        &info.daemon_ver,
        std::time::Duration::from_secs(2),
    )
    .await
    .unwrap();
    let (mut reader, mut writer) = stream.into_split();
    let mut routes = BTreeMap::new();
    let mut catalog_notices = daemon.catalog_notices.subscribe();
    let mut catalog_watches: Vec<subc_protocol::EnvelopeHeader> = Vec::new();
    'frames: loop {
        let next_frame = read_frame(&mut reader);
        tokio::pin!(next_frame);
        let frame = loop {
            tokio::select! {
            frame = &mut next_frame => match frame {
                Ok(Some(frame)) => break frame,
                _ => break 'frames,
            },
            notice = catalog_notices.recv(), if !catalog_watches.is_empty() => {
                let notice = notice.unwrap();
                for header in &catalog_watches {
                    let (ty, body) = match notice {
                        Some(generation) => (FrameType::StreamData, json!({"op":"catalog.watch", "generation":generation})),
                        None => (FrameType::StreamEnd, json!({})),
                    };
                    let reply = Frame::build_with_version(
                        header.ver, ty, Flags::new(false, Priority::Interactive, false),
                        header.channel, header.epoch, header.corr, serde_json::to_vec(&body).unwrap(),
                    ).unwrap();
                    if write_frame(&mut writer, &reply).await.is_err() || writer.flush().await.is_err() {
                        return;
                    }
                }
                if notice.is_none() { catalog_watches.clear(); }
                continue;
            },
            }
        };
        let (ty, body) = if frame.header.ty == FrameType::Ping {
            (FrameType::Pong, vec![])
        } else if frame.header.ty != FrameType::Request {
            continue;
        } else if frame.header.channel == 0 {
            let request: Value = serde_json::from_slice(&frame.body).unwrap();
            let result = match request["op"].as_str().unwrap() {
                "supervisor.list" => {
                    let list = daemon.supervisor_list().await.unwrap();
                    Ok(
                        json!({"op": "supervisor.list", "generation": list.generation, "modules": list.modules}),
                    )
                }
                "catalog.list" => {
                    let list = daemon.raw_catalog();
                    Ok(
                        json!({"op": "catalog.list", "generation": list.generation, "modules": list.modules, "subc_ops": []}),
                    )
                }
                "catalog.watch" => {
                    daemon.calls.lock().unwrap().push(DaemonCall::CatalogWatch);
                    catalog_watches.push(frame.header);
                    let generation = daemon.snapshot.lock().unwrap().catalog.generation;
                    let reply = Frame::build_with_version(
                        frame.header.ver,
                        FrameType::StreamData,
                        Flags::new(false, Priority::Interactive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&json!({"op":"catalog.watch", "generation":generation}))
                            .unwrap(),
                    )
                    .unwrap();
                    if write_frame(&mut writer, &reply).await.is_err()
                        || writer.flush().await.is_err()
                    {
                        break;
                    }
                    continue;
                }
                "route.open" => {
                    let identity = request["identity"].as_object().unwrap();
                    let target: RouteTarget =
                        serde_json::from_value(request["target"].clone()).unwrap();
                    let harness = if matches!(&target,
                        RouteTarget::ManagementSurface { module_id } if module_id == "ckbus")
                    {
                        "bus-client"
                    } else {
                        "ck-entorhinal"
                    };
                    assert_eq!(identity["harness"], harness);
                    assert!(!identity.contains_key("project_root"));
                    assert!(!identity.contains_key("project_id"));
                    // The fake authenticates the launch identity just as the daemon
                    // does; a missing or substituted secret is never a module caller.
                    let principal = if request["consumer_identity"]
                        == json!({
                            "module_id": "entorhinal", "launch_nonce": "fake-launch-secret",
                        }) {
                        "reserved:entorhinal"
                    } else {
                        "anonymous"
                    };
                    assert!(
                        request.get("scope").is_none_or(Value::is_null),
                        "participant route must be unscoped"
                    );
                    daemon.admit(&target, principal).map(|()| {
                        let channel = 41 + u16::try_from(routes.len()).unwrap();
                        routes.insert(channel, (target, principal.to_string()));
                        json!({"op": "route.open", "route_channel": channel, "route_epoch": 1})
                    })
                }
                "server.describe" => Ok(json!({
                    "op": "server.describe", "protocol_ver": subc_protocol::PROTOCOL_VERSION,
                    "subc_ops": [], "capabilities": [], "connected_clients": 1,
                })),
                op => panic!("unexpected consumer op: {op}"),
            };
            match result {
                Ok(body) => (FrameType::Response, serde_json::to_vec(&body).unwrap()),
                Err(TransportError::Refusal {
                    code,
                    detail,
                    message,
                }) => (
                    FrameType::Error,
                    serde_json::to_vec(&json!({
                        "code": code, "message": message.as_deref().unwrap_or("fake route refusal"),
                        "detail": detail,
                    }))
                    .unwrap(),
                ),
                Err(error) => panic!("unexpected fake transport error: {error:?}"),
            }
        } else {
            let (target, principal) = routes.get(&frame.header.channel).unwrap().clone();
            // Record the received body before parsing so vectors pin the real
            // consumer serializer, including whitespace and object-key order.
            daemon
                .request_bytes
                .lock()
                .unwrap()
                .push(frame.body.clone());
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            let reply = daemon.request(target, principal.clone(), body.clone());
            match &daemon.participant {
                Some(participant) => match participant.handle(
                    &principal,
                    body["method"].as_str().unwrap(),
                    body["params"].clone(),
                ) {
                    Ok(reply) => (FrameType::Response, reply),
                    Err(TransportError::Refusal {
                        code,
                        detail,
                        message,
                    }) => (
                        FrameType::Error,
                        serde_json::to_vec(&json!({"code":code,"detail":detail,"message":message}))
                            .unwrap(),
                    ),
                    Err(error) => panic!("unexpected participant error: {error:?}"),
                },
                None => (FrameType::Response, reply),
            }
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
        if write_frame(&mut writer, &reply).await.is_err() || writer.flush().await.is_err() {
            break;
        }
    }
}
