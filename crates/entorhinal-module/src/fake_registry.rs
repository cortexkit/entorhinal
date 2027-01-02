//! Loopback-only HTTP registry for transport tests. It never has a production constructor.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(crate) struct FixedClock(tokio::task::JoinHandle<()>);

impl Drop for FixedClock {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) fn hold_paused_clock() -> FixedClock {
    // OS socket readiness is not a timer. Prevent Tokio from auto-advancing a
    // paused clock while loopback I/O is pending.
    FixedClock(tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    }))
}

#[derive(Clone)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub chunked: bool,
    pub release: Option<Arc<tokio::sync::Notify>>,
    pub entered: Option<Arc<tokio::sync::Notify>>,
}
impl Reply {
    pub fn bytes(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            headers: vec![],
            body: body.into(),
            chunked: false,
            release: None,
            entered: None,
        }
    }
    pub fn redirect(url: &str) -> Self {
        Self {
            status: 302,
            headers: vec![("Location".into(), url.into())],
            ..Self::bytes(vec![])
        }
    }
}
/// A published version whose status the fake changes on a valid signed request.
#[derive(Clone)]
pub struct StatusVersion {
    pub record: serde_json::Value,
    pub signer: ed25519_dalek::SigningKey,
    pub publisher_keys: Vec<entorhinal_catalog::statements::ScopeKey>,
}
#[derive(Clone, Debug)]
pub struct StatusWrite {
    pub path: String,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}
pub struct FakeRegistry {
    pub url: String,
    pub status_writes: Arc<Mutex<Vec<StatusWrite>>>,
    statuses: Arc<Mutex<BTreeMap<String, StatusVersion>>>,
    pub replies: Arc<Mutex<BTreeMap<String, Reply>>>,
    pub calls: Arc<Mutex<Vec<String>>>,
    pub requests: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}
impl FakeRegistry {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let replies = Arc::new(Mutex::new(BTreeMap::<String, Reply>::new()));
        let calls = Arc::new(Mutex::new(vec![]));
        let request_texts = Arc::new(Mutex::new(vec![]));
        let received = request_texts.clone();
        let (routes, requests) = (replies.clone(), calls.clone());
        let status_writes = Arc::new(Mutex::new(vec![]));
        let statuses = Arc::new(Mutex::new(BTreeMap::new()));
        let (writes, versions) = (status_writes.clone(), statuses.clone());
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let routes = routes.clone();
                let requests = requests.clone();
                let received = received.clone();
                let writes = writes.clone();
                let versions = versions.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    loop {
                        let mut buffer = [0; 1024];
                        let Ok(n) = socket.read(&mut buffer).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..n]);
                        if request.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                        if request.len() > 8192 {
                            return;
                        }
                    }
                    let write = if request.starts_with(b"POST ") {
                        let Some(write) = read_status_write(&mut socket, &mut request).await else {
                            return;
                        };
                        writes.lock().unwrap().push(write.clone());
                        Some(write)
                    } else {
                        None
                    };
                    let text = String::from_utf8_lossy(&request);
                    received.lock().unwrap().push(text.to_string());
                    let path = text.split_whitespace().nth(1).unwrap_or("/").to_string();
                    requests.lock().unwrap().push(path.clone());
                    let served = routes.lock().unwrap().get(&path).cloned();
                    let reply = served.unwrap_or_else(|| match write {
                        Some(write) => apply_status_write(&write, &versions, &routes),
                        None => Reply {
                            status: 404,
                            ..Reply::bytes(vec![])
                        },
                    });
                    if let Some(entered) = &reply.entered {
                        entered.notify_one();
                    }
                    if let Some(release) = &reply.release {
                        release.notified().await;
                    }
                    let mut header =
                        format!("HTTP/1.1 {} Fake\r\nConnection: close\r\n", reply.status);
                    for (key, value) in &reply.headers {
                        header.push_str(&format!("{key}: {value}\r\n"));
                    }
                    if reply.chunked {
                        header.push_str("Transfer-Encoding: chunked\r\n\r\n");
                    } else if reply
                        .headers
                        .iter()
                        .any(|(key, _)| key.eq_ignore_ascii_case("Content-Length"))
                    {
                        header.push_str("\r\n");
                    } else {
                        header.push_str(&format!("Content-Length: {}\r\n\r\n", reply.body.len()));
                    }
                    if socket.write_all(header.as_bytes()).await.is_err() {
                        return;
                    }
                    let body = if reply.chunked {
                        let mut bytes = format!("{:x}\r\n", reply.body.len()).into_bytes();
                        bytes.extend_from_slice(&reply.body);
                        bytes.extend_from_slice(b"\r\n0\r\n\r\n");
                        bytes
                    } else {
                        reply.body
                    };
                    let _ = socket.write_all(&body).await;
                });
            }
        });
        Self {
            url,
            replies,
            calls,
            requests: request_texts,
            status_writes,
            statuses,
            task,
        }
    }
    /// Serve one version's signed status and accept valid requests to change
    /// it. A reply registered for the request's path is served instead.
    pub fn serve_status(&self, version: StatusVersion) {
        let (package, path) = status_paths(&version.record);
        self.serve(&package, versions_reply(&version));
        self.statuses.lock().unwrap().insert(path, version);
    }
    pub fn serve(&self, path: &str, reply: Reply) {
        self.replies.lock().unwrap().insert(path.into(), reply);
    }
}
impl Drop for FakeRegistry {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FakeRegistry {
    pub fn serve_vectors(&self) {
        use base64::Engine;
        use serde_json::{json, Value};
        let records: Value = serde_json::from_str(include_str!(
            "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/record.json"
        ))
        .unwrap();
        let status: Value = serde_json::from_str(include_str!(
            "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/status.json"
        ))
        .unwrap();
        for (kind, package_name) in [("skill", "hello-skill"), ("flow", "hello-flow")] {
            let package = &records["packages"][kind];
            let record = records["valid"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["record"]["name"] == format!("@example/{package_name}"))
                .unwrap();
            let latest = status["records"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["record"]["name"] == record["record"]["name"])
                .unwrap();
            let reply = json!({"name":record["record"]["name"],"versions":[{"version":"1.0.0","record":record["record"],"signature":record["signature"],"status":{"record":latest["record"],"signature":latest["signature"]}}]});
            self.serve(
                &format!("/v1/packages/example/{package_name}"),
                Reply::bytes(serde_json::to_vec(&reply).unwrap()),
            );
            self.serve(
                &format!("/v1/packages/example/{package_name}/1.0.0/ck.json"),
                Reply::bytes(
                    package["manifest_text"]
                        .as_str()
                        .unwrap()
                        .as_bytes()
                        .to_vec(),
                ),
            );
            self.serve(
                &format!(
                    "/v1/archives/{}",
                    package["archive_sha256"].as_str().unwrap()
                ),
                Reply::bytes(
                    base64::engine::general_purpose::STANDARD
                        .decode(package["archive_base64"].as_str().unwrap())
                        .unwrap(),
                ),
            );
        }
        for view in status["feed"]["views"].as_array().unwrap() {
            let path = view["request"]
                .as_str()
                .unwrap()
                .strip_prefix("GET ")
                .unwrap();
            let expected = &view["expect"];
            if expected["status"] == 410 {
                self.serve(
                    path,
                    Reply {
                        status: 410,
                        ..Reply::bytes(
                            serde_json::to_vec(&json!({"error":{"code":"feed_after_unavailable"}}))
                                .unwrap(),
                        )
                    },
                );
                continue;
            }
            let entries = expected["records"].as_array().unwrap().iter().map(|entry| {
                let document = status["records"].as_array().unwrap().iter().find(|s| s["id"] == entry["id"]).unwrap();
                json!({"feed_seq":entry["feed_seq"],"record":document["record"],"signature":document["signature"]})
            }).collect::<Vec<_>>();
            self.serve(path,Reply::bytes(serde_json::to_vec(&json!({"schema":"ck-status-feed/v1","scope":"example","feed_seq":expected["feed_seq"],"records":entries})).unwrap()));
        }
        let url = "https://registry.example.invalid";
        let keys = ["test-registry-1", "test-registry-2"].map(|id| {
            registry_key(
                url,
                id,
                status["registry_keys"][id]["public_key_hex"]
                    .as_str()
                    .unwrap(),
                None,
            )
        });
        self.serve(
            "/v1/registry/keys",
            Reply::bytes(key_list(url, &keys).to_string()),
        );
        self.serve(
            "/v1/scopes/example",
            Reply::bytes(
                serde_json::to_vec(&json!({"scope":"example","visibility":"public","verified_by":"invitation","keys":[{
                    "public_key":records["keys"]["trusted"]["public_key_hex"],
                    "fingerprint":records["keys"]["trusted"]["fingerprint"],
                    "valid_from":"2026-01-01T00:00:00Z","valid_until":null,"revocation":null,"rotation":null,"cert":null
                }]}))
                    .unwrap(),
            ),
        );
    }
}

/// The versions path of a status record's package, and the path of its version.
fn status_paths(record: &serde_json::Value) -> (String, String) {
    let name = record["name"].as_str().unwrap().strip_prefix('@').unwrap();
    let package = format!("/v1/packages/{name}");
    let version = format!("{package}/{}", record["version"].as_str().unwrap());
    (package, version)
}

pub(crate) fn signed_status(
    record: &serde_json::Value,
    signer: &ed25519_dalek::SigningKey,
) -> serde_json::Value {
    use ed25519_dalek::Signer;
    let canonical = entorhinal_catalog::jcs::to_string(record).unwrap();
    let signature = signer.sign(&entorhinal_catalog::signing_input(
        "ck-status/v1",
        &canonical,
    ));
    serde_json::json!({"record":record,"signature":entorhinal_catalog::hex(&signature.to_bytes())})
}

fn versions_reply(version: &StatusVersion) -> Reply {
    Reply::bytes(
        serde_json::json!({"name":version.record["name"],"versions":[{
            "version":version.record["version"],
            "status":signed_status(&version.record, &version.signer),
        }]})
        .to_string(),
    )
}

pub(crate) fn refusal(status: u16, code: &str, message: &str) -> Reply {
    Reply {
        status,
        ..Reply::bytes(
            serde_json::json!({"error":{"code":code,"message":message,"detail":{}}}).to_string(),
        )
    }
}

/// Read the rest of a POST whose headers are already in `request`.
async fn read_status_write(
    socket: &mut tokio::net::TcpStream,
    request: &mut Vec<u8>,
) -> Option<StatusWrite> {
    let headers = request.windows(4).position(|w| w == b"\r\n\r\n")? + 4;
    let head = String::from_utf8(request[..headers].to_vec()).ok()?;
    let field = |name: &str| {
        head.lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_owned())
    };
    let length: usize = field("content-length")?.parse().ok()?;
    let held = request.len();
    request.resize(headers + length, 0);
    if held < request.len() {
        socket.read_exact(&mut request[held..]).await.ok()?;
    }
    Some(StatusWrite {
        path: head.split_whitespace().nth(1)?.into(),
        content_type: field("content-type"),
        body: request[headers..].to_vec(),
    })
}

/// Apply a withdraw or unwithdraw request with the catalog crate's own rules,
/// so a test passes only if the statement, key and signature are exact.
fn apply_status_write(
    write: &StatusWrite,
    versions: &Mutex<BTreeMap<String, StatusVersion>>,
    routes: &Mutex<BTreeMap<String, Reply>>,
) -> Reply {
    use entorhinal_catalog::{
        statements::{apply_status_request, Action, RequestPath, VersionStatus},
        RefusalCode,
    };
    const NOW: &str = "2026-06-01T00:00:00Z";
    let malformed = || refusal(422, "statement_invalid", "malformed status request");
    let Some((path, action)) = write.path.rsplit_once('/') else {
        return malformed();
    };
    let action = match action {
        "withdraw" => Action::Withdraw,
        "unwithdraw" => Action::Unwithdraw,
        _ => return malformed(),
    };
    let body = std::str::from_utf8(&write.body)
        .ok()
        .and_then(|text| entorhinal_catalog::jcs::parse_signed(text).ok());
    let Some(body) = body.filter(|body| {
        write.content_type.as_deref() == Some("application/json")
            && body.as_object().is_some_and(|body| body.len() == 3)
            && body["statement"].is_object()
    }) else {
        return malformed();
    };
    let (Some(public_key), Some(signature)) =
        (body["public_key"].as_str(), body["signature"].as_str())
    else {
        return malformed();
    };
    let mut versions = versions.lock().unwrap();
    let Some(version) = versions.get_mut(path) else {
        return refusal(404, "not_found", "no such version");
    };
    let held: VersionStatus = serde_json::from_value(version.record.clone()).unwrap();
    let request = RequestPath {
        action,
        name: version.record["name"].as_str().unwrap().into(),
        version: version.record["version"].as_str().unwrap().into(),
    };
    let next = match apply_status_request(
        &request,
        &body["statement"].to_string(),
        public_key,
        signature,
        &held,
        &version.publisher_keys,
        NOW,
    ) {
        Ok(next) => next,
        Err(e) => {
            let status = match e.code {
                RefusalCode::StatusSequenceConflict | RefusalCode::ActionNotAllowed => 409,
                RefusalCode::SignatureInvalid
                | RefusalCode::KeyUnknown
                | RefusalCode::KeyRevoked
                | RefusalCode::KeyNotValid => 403,
                _ => 422,
            };
            return refusal(status, e.code.as_str(), &e.to_string());
        }
    };
    version.record["sequence"] = next.sequence.into();
    version.record["state"] = serde_json::to_value(next.state).unwrap();
    version.record["reason"] = body["statement"]["reason"].clone();
    version.record["changed_at"] = NOW.into();
    let (package, _) = status_paths(&version.record);
    routes
        .lock()
        .unwrap()
        .insert(package, versions_reply(version));
    Reply::bytes(
        serde_json::json!({"status":signed_status(&version.record, &version.signer)}).to_string(),
    )
}

pub(crate) fn key_list(registry: &str, keys: &[serde_json::Value]) -> serde_json::Value {
    serde_json::json!({"schema":entorhinal_catalog::registry::KEYS_SCHEMA,"registry":registry,"keys":keys})
}

pub(crate) fn root() -> entorhinal_catalog::registry::RegistryRoot {
    let vectors = crate::catalog_trust::tests::vectors("status");
    serde_json::from_value(vectors["trust"]["pinned_roots"][0].clone()).unwrap()
}

pub(crate) fn registry_key(
    registry: &str,
    id: &str,
    public_key: &str,
    compromise: Option<&str>,
) -> serde_json::Value {
    use crate::catalog_trust::tests::{signed, vectors};
    use serde_json::json;
    let root = &vectors("status")["registry_keys"]["root-1"];
    let mut statement = json!({
        "schema":entorhinal_catalog::registry::KEY_DOMAIN,
        "registry":registry,"root_id":"root-1","key_id":id,"public_key":public_key,
        "valid_from":"2026-10-14T09:00:00Z"
    });
    if let Some(at) = compromise {
        statement["compromised_from"] = at.into();
    }
    let doc = signed(statement, root);
    json!({"statement":doc["record"],"signature":doc["signature"]})
}

pub(crate) trait CatalogTestStore {
    fn catalog_registry_add_test(
        &self,
        url: &str,
        scopes: &[String],
        default: bool,
        key_id: &str,
        public_key: &str,
        now: i64,
    ) -> Result<(), entorhinal_core::catalog::CatalogWriteError>;
}

impl CatalogTestStore for entorhinal_core::RegistryStore {
    fn catalog_registry_add_test(
        &self,
        url: &str,
        scopes: &[String],
        default: bool,
        key_id: &str,
        public_key: &str,
        now: i64,
    ) -> Result<(), entorhinal_core::catalog::CatalogWriteError> {
        use entorhinal_core::{
            catalog::{CatalogWriteError, RegistryKey},
            catalog_trust::TrustWrite,
        };
        self.catalog_registry_add(url, scopes, default, &[root()], now)?;
        if !entorhinal_catalog::is_hex(public_key, 64) {
            return Ok(());
        }
        let link = registry_key(url, key_id, public_key, None);
        let scope = scopes.first().map_or("@test", String::as_str);
        self.catalog_trust_transaction::<_, CatalogWriteError>(scope, |row, _, _| {
            assert_eq!(row.url, url);
            let mut keys = entorhinal_catalog::registry::RegistryKeys {
                registry: row.url.clone(),
                pinned_roots: row.roots.clone(),
                held_statements: vec![],
            };
            entorhinal_catalog::registry::apply_registry_key(
                &mut keys,
                &link["statement"].to_string(),
                link["signature"].as_str().unwrap(),
            )
            .unwrap();
            Ok((
                (),
                TrustWrite {
                    keys: Some(vec![RegistryKey {
                        signer_index: row.keys.len(),
                        key_id: key_id.into(),
                        public_key: public_key.into(),
                        root_active: None,
                        statements: keys.held_statements,
                    }]),
                    ..Default::default()
                },
            ))
        })
    }
}
