use super::*;
use crate::fake_registry::CatalogTestStore as _;
use crate::{
    agent_ops::{OperatorConfirmError, OperatorConfirmer},
    tests::{flow_stamp, scratch_descriptor},
    RouteAdmission,
};
use async_trait::async_trait;
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialGetTarget,
    CredentialResolverFuture,
};
use ed25519_dalek::{Signer, SigningKey};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};
use subc_protocol::Principal;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

const ROUTE: RouteKey = (1801, 1);
const REGISTRY: &str = "https://registry.example";
const EXAMPLE_CREDENTIAL_ID: &str = "signing:catalog-publisher:example";
fn vectors() -> Value {
    serde_json::from_str(include_str!(
        "../../../entorhinal-catalog/tests/vectors/ck-catalog-v1/record.json"
    ))
    .unwrap()
}

/// Front-matter `name` for a package: its slug without an optional `skill-` prefix.
/// The value is double-quoted so numeric-looking slugs such as `00` stay YAML strings.
fn skill_markdown(package_name: &str) -> String {
    let slug = package_name
        .rsplit_once('/')
        .map_or(package_name, |(_, slug)| slug);
    let skill_name = slug.strip_prefix("skill-").unwrap_or(slug);
    format!(
        "---\nname: {}\ndescription: \"A concise skill description.\"\n---\n\n# {slug}\n\nRead me.\n",
        serde_json::to_string(skill_name).unwrap()
    )
}

fn write_skill_md_and_entry(dir: &Path, manifest: &mut Value, package_name: &str) {
    let skill = skill_markdown(package_name);
    let entry = json!({
        "path": "SKILL.md",
        "sha256": catalog::sha256_hex(skill.as_bytes()),
        "bytes": skill.len(),
    });
    let files = manifest["files"].as_array_mut().unwrap();
    if let Some(existing) = files.iter_mut().find(|file| file["path"] == "SKILL.md") {
        *existing = entry;
    } else {
        files.push(entry);
    }
    std::fs::write(dir.join("SKILL.md"), skill).unwrap();
}

/// Rename a staged skill package and keep `SKILL.md` front matter and `files` in sync.
fn set_skill_package_name(dir: &Path, name: &str) {
    let manifest_path = dir.join("ck.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["name"] = json!(name);
    write_skill_md_and_entry(dir, &mut manifest, name);
    std::fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
}

/// Write a skill package that satisfies the current skill publish rules.
fn write_skill_package(dir: &Path, name: &str) {
    std::fs::create_dir_all(dir).unwrap();
    let v = vectors();
    let upstream = v["packages"]["skill"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["path"] == "ck.json")
        .unwrap();
    let mut manifest: Value = serde_json::from_str(upstream["content"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(name);
    manifest["body"]["entry"] = json!("SKILL.md");
    manifest["body"]["scripts"] = json!([]);
    manifest["requires"]["packages"] = json!({});
    manifest["files"] = json!([]);
    write_skill_md_and_entry(dir, &mut manifest, name);
    std::fs::write(dir.join("ck.json"), serde_json::to_vec(&manifest).unwrap()).unwrap();
}
struct FakeVault {
    key: SigningKey,
    caller: String,
    nonce: Option<String>,
    credential_ids: Vec<&'static str>,
    list_only_ids: Vec<&'static str>,
    list_down: bool,
    public_key_errors: AtomicUsize,
    calls: Mutex<Vec<(&'static str, String)>>,
    missing_sign_attempt: Option<usize>,
    attempts: AtomicUsize,
    audited: Mutex<Vec<Vec<u8>>>,
    errors: AtomicUsize,
    pause_after_first: std::sync::atomic::AtomicBool,
    paused: tokio::sync::Notify,
    bad_signature: bool,
    bad_id: bool,
}
impl FakeVault {
    fn new() -> Self {
        let seed =
            catalog::decode_hex::<32>(vectors()["keys"]["trusted"]["seed_hex"].as_str().unwrap())
                .unwrap();
        Self {
            key: SigningKey::from_bytes(&seed),
            caller: "reserved:entorhinal".into(),
            nonce: Some("launch-secret".into()),
            credential_ids: vec!["signing:cortexkit-publish:1", EXAMPLE_CREDENTIAL_ID],
            list_only_ids: vec![],
            list_down: false,
            public_key_errors: AtomicUsize::new(0),
            calls: Mutex::default(),
            missing_sign_attempt: None,
            attempts: AtomicUsize::new(0),
            audited: Mutex::new(vec![]),
            errors: AtomicUsize::new(0),
            pause_after_first: std::sync::atomic::AtomicBool::new(false),
            paused: tokio::sync::Notify::new(),
            bad_signature: false,
            bad_id: false,
        }
    }
    /// The resolver refuses a public key whose id isn't derived from it.
    fn key_id(&self) -> String {
        catalog::sha256_hex(self.key.verifying_key().as_bytes())[..16].to_owned()
    }
    fn not_found() -> CredentialResolverError {
        CredentialResolverError::new(CredentialErrorClass::CredentialAbsent, "not_found")
    }
    fn admit(&self, method: &'static str, id: &str) -> Result<(), CredentialResolverError> {
        self.calls.lock().unwrap().push((method, id.into()));
        if self.caller != "reserved:entorhinal"
            || self.nonce.is_none()
            || !self.credential_ids.contains(&id)
        {
            return Err(Self::not_found());
        }
        Ok(())
    }
    fn resolver(self: &Arc<Self>) -> Arc<dyn CredentialResolver> {
        Arc::new(ClaustrumCredentialResolver::with_target(self.clone(), 2))
    }
}
impl CredentialGetTarget for FakeVault {
    fn credential_list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(("list_scoped", String::new()));
            if self.list_down {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::Permanent,
                    "vault unavailable",
                ));
            }
            let credentials = self
                .credential_ids
                .iter()
                .map(|id| (id, "sign"))
                .chain(self.list_only_ids.iter().map(|id| (id, "list")))
                .map(|(id, op)| {
                    json!({"id": id, "categories": [], "type": "signing", "serves": [],
                    "state": "active", "record_version": 1, "operations": [op]})
                })
                .collect::<Vec<_>>();
            Ok(
                json!({"credentials": credentials, "grants": 0, "grant_tuples": [], "view": "test-view"}),
            )
        })
    }

    fn credential_get<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async { panic!("publisher must never request private key material") })
    }
    fn credential_public_key<'a>(
        &'a self,
        id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            self.admit("public_key", id)?;
            if self
                .public_key_errors
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(Self::not_found());
            }
            Ok(
                json!({"algorithm":"ed25519", "key_id":self.key_id(), "public_key_hex":catalog::hex(self.key.verifying_key().as_bytes())}),
            )
        })
    }
    fn credential_sign<'a>(
        &'a self,
        id: &'a str,
        payload: &'a [u8],
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            self.admit("sign", id)?;
            if payload.len() > 1_048_576 {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::Permanent,
                    "payload exceeds 1 MiB",
                ));
            }
            if self.attempts.load(Ordering::SeqCst) == 1
                && self.pause_after_first.swap(false, Ordering::SeqCst)
            {
                self.paused.notify_one();
                std::future::pending::<()>().await;
            }
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if self.missing_sign_attempt == Some(attempt) {
                return Err(Self::not_found());
            }
            if self
                .errors
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(CredentialResolverError::new(
                    CredentialErrorClass::Transient,
                    "store_error",
                ));
            }
            self.audited.lock().unwrap().push(payload.to_vec());
            let signature = if self.bad_signature {
                [0; 64]
            } else {
                self.key.sign(payload).to_bytes()
            };
            let key_id = if self.bad_id {
                "fedcba9876543210".to_owned()
            } else {
                self.key_id()
            };
            Ok(json!({"signature_b64": STANDARD.encode(signature), "key_id": key_id}))
        })
    }
}
struct Prompt {
    answer: Result<(), OperatorConfirmError>,
    calls: Mutex<Vec<(RouteKey, String)>>,
}
#[async_trait]
impl OperatorConfirmer for Prompt {
    async fn confirm_operator(
        &self,
        summary: &str,
        route: RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        self.calls.lock().unwrap().push((route, summary.into()));
        self.answer
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: RouteKey,
        _: &str,
    ) -> Result<(), OperatorConfirmError> {
        panic!("publishing must not use a confirmation that lets trusted Desktop skip presence")
    }
}
struct Fixture {
    root: PathBuf,
    package: PathBuf,
    handler: ProjectsHandler,
    vault: Arc<FakeVault>,
    prompt: Arc<Prompt>,
}
impl Fixture {
    fn new(vault: FakeVault, answer: Result<(), OperatorConfirmError>) -> Self {
        let (root, descriptor) = scratch_descriptor("catalog-publish");
        let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
        store
            .catalog_registry_add_test(
                REGISTRY,
                &["@example".into()],
                false,
                "status-1",
                &catalog::hex(SigningKey::from_bytes(&[7; 32]).verifying_key().as_bytes()),
                0,
            )
            .unwrap();
        let package = root.join("package");
        write_skill_package(&package, "@example/hello-skill");
        let package = PathBuf::from(
            entorhinal_core::RegistryStore::canonical_mutation_root(package.to_str().unwrap())
                .unwrap(),
        );
        let mut handler =
            ProjectsHandler::with_runtime("publish-test".into(), || 1_767_225_600_000);
        *handler.store.lock().unwrap() = Some(store);
        handler.route_admissions().insert(
            ROUTE,
            RouteAdmission::from_bind(Some(Principal::Direct), None),
        );
        let vault = Arc::new(vault);
        handler.catalog_publish.vault = Some(vault.resolver());
        let prompt = Arc::new(Prompt {
            answer,
            calls: Mutex::new(vec![]),
        });
        handler.operator_confirmer = prompt.clone();
        Self {
            root,
            package,
            handler,
            vault,
            prompt,
        }
    }
    fn params(&self) -> Value {
        json!({"package_dir": self.package, "registry":REGISTRY, "scope":"@example"})
    }
    async fn call(&self) -> Result<Value, HandlerError> {
        let bytes = self
            .handler
            .catalog_publish(self.params(), ROUTE, Instant::now())
            .await?;
        Ok(serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone())
    }
    fn no_sign(&self) {
        assert_eq!(self.vault.attempts.load(Ordering::SeqCst), 0);
    }
    fn edit_manifest(&self, edit: impl FnOnce(&mut Value)) {
        let path = self.package.join("ck.json");
        let mut manifest = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        edit(&mut manifest);
        std::fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    }
    async fn registry(&mut self, responses: Vec<Response>) -> Registry {
        self.registry_with_lookup(responses, Lookup::Existing).await
    }
    async fn registry_with_lookup(&mut self, responses: Vec<Response>, lookup: Lookup) -> Registry {
        let registry = Registry::with_lookup(responses, lookup).await;
        self.handler.catalog_publish.client =
            Some(Arc::new(crate::catalog_network::RegistryClient::loopback(
                &registry.url,
                std::slice::from_ref(&registry.url),
                crate::catalog_network::Limits::MODULE,
            )));
        registry
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
#[derive(Clone)]
enum Response {
    Success,
    AlreadyPublished,
    Unavailable,
    Lost,
    Hold(tokio::sync::mpsc::Sender<TcpStream>),
    VersionTaken,
    Malformed,
    BadStatus,
    WrongReply,
    Redirect(String),
    Refused(String),
    Conflict(String),
    RateLimited {
        retry_after: Option<&'static str>,
        body: &'static str,
    },
}
enum Lookup {
    Existing,
    Missing,
    Unavailable,
    ScopeReplies(std::collections::BTreeMap<&'static str, (u16, Value)>),
}
#[derive(Clone, Debug, PartialEq)]
struct Upload {
    path: String,
    record: String,
    signature: String,
    body: Vec<u8>,
    content_type: String,
}
struct Registry {
    url: String,
    uploads: Arc<Mutex<Vec<Upload>>>,
    lookups: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Registry {
    async fn new(responses: Vec<Response>) -> Self {
        Self::with_lookup(responses, Lookup::Existing).await
    }
    async fn with_lookup(responses: Vec<Response>, lookup: Lookup) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let uploads = Arc::new(Mutex::new(vec![]));
        let seen = uploads.clone();
        let lookups = Arc::new(Mutex::new(vec![]));
        let looked_up = lookups.clone();
        let task = tokio::spawn(async move {
            let mut responses = responses.into_iter();
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let header = read_headers(&mut socket).await;
                let request = header.lines().next().unwrap();
                if let Some(path) = request
                    .strip_prefix("GET ")
                    .and_then(|r| r.split_once(' '))
                    .map(|(path, _)| path)
                {
                    looked_up.lock().unwrap().push(path.into());
                    let (status, body) = match &lookup {
                         Lookup::Existing => (
                             200,
                             json!({"name":format!("@{}", path.split_once("/v1/packages/").unwrap().1),"versions":[{"version":"0.9.0"}]}).to_string(),
                         ),
                         Lookup::Missing => (404, "{}".into()),
                         Lookup::Unavailable => (503, "{}".into()),
                         Lookup::ScopeReplies(replies) => replies.get(path)
                             .map(|(status, body)| (*status, body.to_string()))
                             .unwrap_or_else(|| (500, "unexpected scope request".into())),
                    };
                    write_reply(&mut socket, status, "", &body).await;
                    continue;
                }
                let upload = read_upload(&mut socket, &header).await;
                seen.lock().unwrap().push(upload.clone());
                let Some(response) = responses.next() else {
                    write_reply(&mut socket, 500, "", "unexpected upload").await;
                    continue;
                };
                let (status, headers, body) = match response {
                    Response::Lost => continue,
                    Response::Hold(held) => {
                        held.send(socket).await.unwrap();
                        continue;
                    },
                    Response::Unavailable => (503, "Retry-After: 0\r\n".into(), json!({"error":{"code":"publish_unavailable", "message":"busy", "detail":{}}}).to_string()),
                    Response::VersionTaken => (409, "".into(), json!({"error":{"code":"version_exists","message":"taken","detail":{}}}).to_string()),
                    Response::Malformed => (201, "".into(), "{}".into()),
                    Response::BadStatus => {
                        let mut reply = success(&upload); reply["status"]["signature"] = json!("00".repeat(64));
                        (201, "".into(), reply.to_string())
                    },
                    Response::WrongReply => {
                        let mut reply = success(&upload); reply["signature"] = json!("00".repeat(64));
                        (201, "".into(), reply.to_string())
                    },
                    Response::Redirect(location) => (307, format!("Location: {location}\r\n"), "".into()),
                    Response::Refused(body) => (
                        422,
                        "Content-Type: application/json\r\n".into(),
                        body,
                    ),
                    Response::Conflict(body) => (409, "Content-Type: application/json\r\n".into(), body),
                    Response::RateLimited { retry_after, body } => (
                        429,
                        retry_after.map_or_else(String::new, |value| format!("Retry-After: {value}\r\n")),
                        body.into(),
                    ),
                    Response::Success => (201, "".into(), success(&upload).to_string()),
                    Response::AlreadyPublished => (200, "".into(), success(&upload).to_string()),
                };
                write_reply(&mut socket, status, &headers, &body).await;
            }
        });
        Self {
            url,
            uploads,
            lookups,
            task,
        }
    }
}
impl Drop for Registry {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn write_reply(socket: &mut TcpStream, status: u16, headers: &str, body: &str) {
    socket.write_all(format!("HTTP/1.1 {status} Reply\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{body}", body.len()).as_bytes()).await.unwrap();
}

async fn read_headers(socket: &mut TcpStream) -> String {
    let mut bytes = vec![];
    loop {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.unwrap();
        bytes.push(byte[0]);
        if bytes.ends_with(b"\r\n\r\n") {
            return String::from_utf8(bytes).unwrap();
        }
    }
}

async fn read_upload(socket: &mut TcpStream, header: &str) -> Upload {
    let field = |name: &str| {
        header
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_string())
            .unwrap()
    };
    let len: usize = field("content-length").parse().unwrap();
    let mut body = vec![0; len];
    socket.read_exact(&mut body).await.unwrap();
    Upload {
        path: header.lines().next().unwrap().into(),
        record: field("ck-record"),
        signature: field("ck-signature"),
        content_type: field("content-type"),
        body,
    }
}

#[path = "release_tests.rs"]
mod release_tests;
#[path = "scopes_tests.rs"]
mod scopes_tests;
#[path = "status_change_tests.rs"]
mod status_change_tests;
fn success(upload: &Upload) -> Value {
    let record: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(&upload.record).unwrap()).unwrap();
    let mut reply = json!({"record":record, "signature":upload.signature,"status":{"record":{
        "schema":"ck-status/v1", "registry_key_id":"status-1", "name":record["name"], "version":record["version"],
        "archive_sha256":record["archive_sha256"],"publisher_key":catalog::key_fingerprint(record["public_key"].as_str().unwrap()).unwrap(),"sequence":1,"state":"available",
        "reason":null,"compromise_from":null,"published_at":"2026-01-01T00:00:00Z","changed_at":"2026-01-01T00:00:00Z"
    },"signature":"ab".repeat(64)}});
    let status = catalog::jcs::to_string(&reply["status"]["record"]).unwrap();
    reply["status"]["signature"] = json!(catalog::hex(
        &SigningKey::from_bytes(&[7; 32])
            .sign(&catalog::signing_input("ck-status/v1", &status))
            .to_bytes()
    ));
    reply
}

#[tokio::test]
async fn publish_happy_path() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let v = vectors();
    // The recorded skill predates the skill publish rules (it bundles a script and
    // SKILL.md has no front matter). Publish the recorded module flow instead, which
    // still passes `publish::check` and packs in the same member order, so exact
    // uploaded, signed and canonical bytes can be compared to the upstream vector.
    let old_skill = STANDARD
        .decode(v["packages"]["skill"]["archive_base64"].as_str().unwrap())
        .unwrap();
    assert!(catalog::publish::check(&old_skill, "@example").is_err());
    std::fs::remove_file(f.package.join("SKILL.md")).unwrap();
    for member in v["packages"]["flow_module"]["members"].as_array().unwrap() {
        std::fs::write(
            f.package.join(member["path"].as_str().unwrap()),
            member["content"].as_str().unwrap(),
        )
        .unwrap();
    }
    let registry = f.registry(vec![Response::Success]).await;
    let reply = f.call().await.unwrap();
    assert_eq!(reply["record"]["name"], "@example/hello-module-flow");
    assert_eq!(f.vault.audited.lock().unwrap().len(), 1);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(
        uploads[0].path,
        "PUT /v1/packages/example/hello-module-flow/1.0.0 HTTP/1.1"
    );
    assert_eq!(uploads[0].content_type, "application/x-tar");
    assert_eq!(
        reply["status"]["record"]["publisher_key"],
        v["keys"]["trusted"]["fingerprint"]
    );
    assert_eq!(
        uploads[0].body,
        STANDARD
            .decode(
                v["packages"]["flow_module"]["archive_base64"]
                    .as_str()
                    .unwrap()
            )
            .unwrap()
    );
    let flow_row = v["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["package"] == "flow_module")
        .unwrap();
    assert_eq!(
        URL_SAFE_NO_PAD.decode(&uploads[0].record).unwrap(),
        flow_row["canonical"].as_str().unwrap().as_bytes()
    );
    assert_eq!(uploads[0].signature, flow_row["signature"]);
    let summary = &f.prompt.calls.lock().unwrap()[0].1;
    for part in [
        "@example/hello-module-flow",
        "1.0.0",
        "flow",
        v["packages"]["flow_module"]["archive_sha256"]
            .as_str()
            .unwrap(),
    ] {
        assert!(summary.contains(part), "missing {part}");
    }
}

#[tokio::test]
async fn catalog_publish_uses_cortexkit_and_registered_vault_key_ids() {
    for (scope, id) in [
        ("@cortexkit", "signing:cortexkit-publish:1"),
        ("@acme-2", "signing:catalog-publisher:acme-2"),
    ] {
        let mut f = Fixture::new(
            FakeVault {
                credential_ids: vec![id],
                ..FakeVault::new()
            },
            Ok(()),
        );
        let registry = f.registry(vec![Response::Success]).await;
        set_skill_package_name(&f.package, &format!("{scope}/skill-tool"));
        let mut params = f.params();
        params["scope"] = json!(scope);
        f.handler
            .catalog_publish(params, ROUTE, Instant::now())
            .await
            .unwrap();
        assert_eq!(
            *f.vault.calls.lock().unwrap(),
            [("public_key", id.to_owned()), ("sign", id.to_owned())]
        );
        assert_eq!(registry.uploads.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn catalog_publish_malformed_scope_refuses_before_vault() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    for scope in [
        "example",
        "@",
        "@Acme",
        "@über",
        "@a--b",
        "@-a",
        "@a-",
        "@a_b",
        &format!("@{}", "a".repeat(40)),
    ] {
        let mut params = f.params();
        params["scope"] = json!(scope);
        let error = f
            .handler
            .catalog_publish(params, ROUTE, Instant::now())
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params", "{scope}");
        assert_eq!(error.detail, Some(json!({"field": "scope"})), "{scope}");
    }
    assert!(f.vault.calls.lock().unwrap().is_empty());
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_publish_missing_registered_key_refuses_before_prompt_or_upload() {
    let mut f = Fixture::new(
        FakeVault {
            credential_ids: vec![],
            ..FakeVault::new()
        },
        Ok(()),
    );
    let registry = f.registry(vec![]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "publisher_key_missing");
    assert!(error
        .message
        .contains("ck account publisher-key --scope example"));
    assert_eq!(
        *f.vault.calls.lock().unwrap(),
        [("public_key", EXAMPLE_CREDENTIAL_ID.to_owned())]
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(registry.uploads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn publish_vectors_exact_vault_bytes() {
    let v = vectors();
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let credential = SigningCredential::for_scope("@example").unwrap();
    let vault = f
        .handler
        .catalog_publish
        .signing_vault(&credential)
        .await
        .unwrap();
    let mut signed_count = 0;
    for row in v["valid"].as_array().unwrap() {
        let package = row["package"].as_str().unwrap();
        let archive = STANDARD
            .decode(v["packages"][package]["archive_base64"].as_str().unwrap())
            .unwrap();
        // Skip recorded packages that no longer pass publish checks (the pre-rule
        // skill); every passing row must still produce the exact recorded bytes.
        let Ok(checked) = catalog::publish::check(&archive, "@example") else {
            continue;
        };
        let path = storage::path(&f.root, REGISTRY, "@example", &checked.archive_sha256);
        let cached = storage::load(&path).unwrap();
        let signed = prepare(&vault, path, cached, &checked, &f.handler.catalog_sql)
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&signed.record).unwrap(), row["record"]);
        assert_eq!(signed.canonical, row["canonical"]);
        assert_eq!(signed.signature, row["signature"]);
        assert_eq!(
            catalog::hex(f.vault.audited.lock().unwrap().last().unwrap()),
            row["signing_input_hex"]
        );
        signed_count += 1;
    }
    assert!(
        signed_count > 0,
        "no recorded package passed publish::check"
    );
}
#[tokio::test]
async fn publish_local_checks_before_card_or_vault() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    std::fs::write(f.package.join("SKILL.md"), "wrong content").unwrap();
    assert_eq!(f.call().await.unwrap_err().code, "files_mismatch");
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();
}
#[tokio::test]
async fn publish_decline_signs_nothing() {
    let mut f = Fixture::new(FakeVault::new(), Err(OperatorConfirmError::Declined));
    let _registry = f.registry(vec![Response::Success]).await;
    assert_eq!(f.call().await.unwrap_err().code, "operator_declined");
    f.no_sign();
}

#[test]
fn publish_preparation_is_off_runtime_counted_and_bounded() {
    use crate::catalog_sql::tests::{poll, responsive, HeldSql};
    tokio::runtime::Builder::new_current_thread()
        .enable_all().start_paused(true).max_blocking_threads(1).build().unwrap()
        .block_on(async {
            let f = Fixture::new(FakeVault::new(), Err(OperatorConfirmError::Declined));
            let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
            let held = HeldSql::new(store).await;
            let mut request = std::pin::pin!(f.call());
            assert!(poll(request.as_mut()).is_pending(), "preparation must queue on the blocking pool");
            responsive(&f.handler).await;
            let mut drained = Box::pin(f.handler.catalog_sql.wait());
            assert!(poll(drained.as_mut()).is_pending(), "publish preparation must be counted until the blocking job exits");
            tokio::time::advance(std::time::Duration::from_millis(60_001)).await;
            assert!(matches!(poll(request.as_mut()), std::task::Poll::Ready(Err(e)) if e.code == "catalog_timeout"));
            assert!(poll(drained.as_mut()).is_pending());
            held.finish().await;
            drained.await;
            assert!(f.prompt.calls.lock().unwrap().is_empty());
            f.no_sign();
        });
}
#[tokio::test]
async fn publish_direct_only() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    f.handler.route_admissions().insert(
        ROUTE,
        RouteAdmission::from_bind(
            Some(Principal::Reserved {
                module_id: crate::WRITER_MODULE.into(),
            }),
            None,
        ),
    );
    assert_eq!(f.call().await.unwrap_err().code, "write_not_permitted");
    f.no_sign();
}
#[tokio::test]
async fn publish_flow_refused() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    f.handler.route_admissions().insert(
        ROUTE,
        RouteAdmission::from_bind(Some(Principal::Direct), Some(&flow_stamp(Some("flow_1")))),
    );
    assert_eq!(f.call().await.unwrap_err().code, "flow_scope_not_admitted");
    f.no_sign();
}
#[tokio::test]
async fn publish_relative_and_noncanonical_paths_refused() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    for path in ["relative".to_string(), format!("{}/.", f.package.display())] {
        let mut params = f.params();
        params["package_dir"] = json!(path);
        assert_eq!(
            f.handler
                .catalog_publish(params, ROUTE, Instant::now())
                .await
                .unwrap_err()
                .code,
            "not_canonical"
        );
    }
    f.no_sign();
}
#[tokio::test]
async fn prompt_text_catalog_publish_escapes_checked_manifest_fields() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let digest = check_package(&f.package, "@example")
        .unwrap()
        .checked
        .archive_sha256;
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        &format!("Publish Sample Name 1 skill SHA256 {digest}"),
        |name| {
            let mut checked = check_package(&f.package, "@example").unwrap().checked;
            checked.manifest.name = name.into();
            checked.manifest.version = "1".into();
            summary(&checked).unwrap()
        },
    );
}

#[tokio::test]
async fn publish_complete_summary_never_truncated() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    // The full confirmation exceeds 200 characters even with a legal name and version.
    let long_name = format!("@example/{}", "a".repeat(catalog::names::PACKAGE_NAME_MAX));
    set_skill_package_name(&f.package, &long_name);
    f.edit_manifest(|manifest| {
        manifest["version"] = json!(format!("1.0.0-{}", "a".repeat(58)));
    });
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.message,
        "complete confirmation summary exceeds 200 characters"
    );
    f.no_sign();
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn publish_refuses_65_byte_version_before_prompt_or_signing() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    f.edit_manifest(|manifest| {
        manifest["version"] = json!(format!("1.0.0-{}", "a".repeat(59)));
    });
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "manifest_invalid");
    assert_eq!(error.detail.unwrap()["field"], "version");
    f.no_sign();
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn publish_audit_store_error_retried() {
    let vault = FakeVault::new();
    vault.errors.store(1, Ordering::SeqCst);
    let mut f = Fixture::new(vault, Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    f.call().await.unwrap();
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(f.vault.audited.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn publish_persistent_store_error_never_signed() {
    let vault = FakeVault::new();
    vault.errors.store(10, Ordering::SeqCst);
    let mut f = Fixture::new(vault, Ok(()));
    let registry = f.registry(vec![Response::Success]).await;
    assert_eq!(f.call().await.unwrap_err().code, "store_error");
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 3);
    assert!(f.vault.audited.lock().unwrap().is_empty());
    assert!(registry.uploads.lock().unwrap().is_empty());
}
#[tokio::test]
async fn publish_bad_signature_before_upload() {
    let mut vault = FakeVault::new();
    vault.bad_signature = true;
    let mut f = Fixture::new(vault, Ok(()));
    let registry = f.registry(vec![Response::Success]).await;
    assert_eq!(f.call().await.unwrap_err().code, "signature_invalid");
    assert!(registry.uploads.lock().unwrap().is_empty());
}
#[tokio::test]
async fn publish_key_id_mismatch_before_upload() {
    let mut vault = FakeVault::new();
    vault.bad_id = true;
    let mut f = Fixture::new(vault, Ok(()));
    let registry = f.registry(vec![Response::Success]).await;
    assert_eq!(f.call().await.unwrap_err().code, "signature_invalid");
    assert!(registry.uploads.lock().unwrap().is_empty());
}
#[tokio::test]
async fn publish_unavailable_reuses_signed_bytes() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![Response::Unavailable, Response::Success])
        .await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "publish_unavailable");
    assert!(error
        .message
        .ends_with("; repeat the identical publish to retry"));
    f.call().await.unwrap();
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 2);
    assert_eq!(uploads[0], uploads[1]);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn publish_lost_reply_durable_across_restart() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Lost, Response::Success]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "registry_transport");
    assert!(error
        .message
        .ends_with("; repeat the identical publish to retry"));
    f.handler.catalog_publish = Publisher {
        vault: Some(f.vault.resolver()),
        client: f.handler.catalog_publish.client.clone(),
        ..Default::default()
    };
    f.call().await.unwrap();
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 2);
    assert_eq!(uploads[0], uploads[1]);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn publish_version_exists_named() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::VersionTaken]).await;
    assert_eq!(f.call().await.unwrap_err().code, "version_exists");
}
#[tokio::test]
async fn publish_flow_version_not_increasing_preserves_message() {
    let message = "Increase the flow version before publishing.";
    let body = json!({"error": {
        "code": "flow_version_not_increasing",
        "message": message,
        "detail": {"field": "version"}
    }});
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Conflict(body.to_string())]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "flow_version_not_increasing");
    assert_eq!(error.detail, Some(json!({"field": "version"})));
    assert_eq!(error.message, message);
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn publish_refusals_preserve_code_and_field() {
    // CLOUD's byte-for-byte publish refusals: each reply is a 422
    // `manifest_invalid` naming the defective field. A member's field uses
    // `[]` (`files[].path`), a failed container names the container.
    let refusals: Value = serde_json::from_str(include_str!(
        "../../../entorhinal-catalog/tests/vectors/ck-catalog-v1/refusals/refusals.json"
    ))
    .unwrap();
    assert_eq!(refusals["schema"], "ck-catalog-refusals/v1");
    let cases = refusals["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 6);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let expect_code = case["expect"]["code"].as_str().unwrap();
        let expect_field = case["expect"]["field"].as_str().unwrap();
        assert_eq!(expect_code, "manifest_invalid", "{name}");
        let reply = &case["reply"];
        assert_eq!(reply["status"], 422, "{name}");
        let body = reply["body"].as_str().unwrap();
        // The recorded reply itself decodes to the pinned code and field.
        let parsed: Value = serde_json::from_str(body).unwrap();
        assert_eq!(parsed["error"]["code"], expect_code, "{name}");
        assert_eq!(parsed["error"]["detail"]["field"], expect_field, "{name}");
        // The publish decoder keeps both on the operator's error.
        let mut f = Fixture::new(FakeVault::new(), Ok(()));
        let _registry = f.registry(vec![Response::Refused(body.to_string())]).await;
        let error = f.call().await.unwrap_err();
        assert_eq!(error.code, expect_code, "{name}");
        assert_eq!(
            error
                .detail
                .as_ref()
                .and_then(|detail| detail.get("field"))
                .and_then(|field| field.as_str()),
            Some(expect_field),
            "{name}"
        );
    }
}
#[tokio::test]
async fn publish_role_refusals_preserve_code_and_field() {
    for (code, field) in [
        ("role_contract_unknown", "body.implements"),
        ("role_capability_refused", "body.capabilities[]"),
    ] {
        let detail = json!({"field": field});
        let body = json!({"error": {"code": code, "detail": detail}});
        let mut f = Fixture::new(FakeVault::new(), Ok(()));
        let _registry = f.registry(vec![Response::Refused(body.to_string())]).await;
        let error = f.call().await.unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.detail, Some(detail));
    }
}
#[tokio::test]
async fn publish_kind_retired_reports_detail_unchanged() {
    // CLOUD's recorded reply for a skill publish after the Amendment 7
    // switch (cortexkit-cloud test-vectors/catalog-refusals-v1/kind-retired.json,
    // sha256 4f262a0c24c576544b56a94a2cbae180b77885a026c8dda47da72fb4c92dba7b).
    // The bytes below are that reply's `body`.
    let body = r#"{"error":{"code":"kind_retired","message":"The skill kind is retired, and a skill is now named by its GitHub repository, commit and content hash.","detail":{"field":"kind","kind":"skill"}}}"#;
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Refused(body.to_string())]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "kind_retired");
    assert_eq!(
        error.detail,
        Some(json!({"field": "kind", "kind": "skill"}))
    );
    assert_eq!(error.message, "The skill kind is retired, and a skill is now named by its GitHub repository, commit and content hash.");
    // A refused publish writes nothing beyond the single refused upload.
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn publish_unknown_registry_code_passes_through() {
    let body = json!({"error": {
        "code": "custom_quota_exceeded",
        "message": "Custom quota exceeded.",
        "detail": {"field": "archive", "quota": "full"},
    }})
    .to_string();
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Refused(body)]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "custom_quota_exceeded");
    assert_eq!(
        error.detail,
        Some(json!({"field": "archive", "quota": "full"}))
    );
    assert_eq!(
        error.message,
        "Custom quota exceeded.; repeat the identical publish to retry"
    );
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn publish_unknown_registry_code_without_detail_passes_through() {
    let body = r#"{"error":{"code":"custom_quota_exceeded","message":"Custom quota exceeded."}}"#;
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Refused(body.to_string())]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "custom_quota_exceeded");
    assert_eq!(error.detail, None);
    assert_eq!(
        error.message,
        "Custom quota exceeded.; repeat the identical publish to retry"
    );
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn publish_malformed_or_oversized_registry_body_falls_back() {
    let big = "x".repeat(5000);
    let cases = vec![
        // Code is not a bounded snake_case token.
        json!({"error": {"code": "Bad-Code!", "message": "Bad.", "detail": {"field": "kind"}}}),
        // Detail is not an object.
        json!({"error": {"code": "custom_quota_exceeded", "message": "Custom quota exceeded.", "detail": "oops"}}),
        // Detail carries a non-string member.
        json!({"error": {"code": "custom_quota_exceeded", "message": "Custom quota exceeded.", "detail": {"field": 7}}}),
        // Oversized detail stays a generic HTTP error.
        json!({"error": {"code": "custom_quota_exceeded", "message": "Custom quota exceeded.", "detail": {"field": "archive", "blob": big}}}),
    ];
    for body in cases {
        let mut f = Fixture::new(FakeVault::new(), Ok(()));
        let registry = f.registry(vec![Response::Refused(body.to_string())]).await;
        let error = f.call().await.unwrap_err();
        assert_eq!(error.code, "registry_http_error", "{body}");
        assert_eq!(error.message, "HTTP 422 Unprocessable Entity", "{body}");
        assert_eq!(registry.uploads.lock().unwrap().len(), 1, "{body}");
    }
}

#[tokio::test]
async fn publish_reply_invalid_outcome_unknown() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Malformed]).await;
    let error = f.call().await.unwrap_err();
    assert_eq!(error.code, "invalid_reply");
    assert!(error.message.contains("outcome unknown"));
}
#[tokio::test]
async fn publish_cross_origin_redirect_never_sent() {
    let second = Registry::new(vec![Response::Success]).await;
    let location = format!("{}/stolen", second.url);
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let first = f.registry(vec![Response::Redirect(location.clone())]).await;
    // Both origins are allowlisted, but the write must still refuse this redirect:
    // a publish may follow a redirect only within the registry's own origin, so
    // the signed package is never resent to a different server.
    f.handler.catalog_publish.client =
        Some(Arc::new(crate::catalog_network::RegistryClient::loopback(
            &first.url,
            &[first.url.clone(), location],
            crate::catalog_network::Limits::MODULE,
        )));
    assert_eq!(f.call().await.unwrap_err().code, "registry_not_allowlisted");
    assert!(second.uploads.lock().unwrap().is_empty());
}
#[tokio::test]
async fn publish_repacked_bytes_bind_cached_record() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![Response::Unavailable, Response::Success])
        .await;
    assert_eq!(f.call().await.unwrap_err().code, "publish_unavailable");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(f.package.join("ck.json")).unwrap()).unwrap();
    manifest["summary"] = json!("different package bytes");
    std::fs::write(
        f.package.join("ck.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    f.call().await.unwrap();
    let uploads = registry.uploads.lock().unwrap();
    assert_ne!(uploads[0].body, uploads[1].body);
    assert_ne!(uploads[0].signature, uploads[1].signature);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 2);
}
#[tokio::test]
async fn publish_cached_tamper_refused() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![Response::Unavailable, Response::Success])
        .await;
    assert_eq!(f.call().await.unwrap_err().code, "publish_unavailable");
    let folder = f
        .handler
        .with_store(|s| Ok(s.store_folder().to_path_buf()))
        .unwrap();
    let path = storage::path(
        &folder,
        REGISTRY,
        "@example",
        &catalog::sha256_hex(pack::pack(&f.package).unwrap()),
    );
    let mut signed: Signed = storage::load(&path).unwrap().unwrap();
    signed.record.archive_sha256 = "00".repeat(32);
    storage::save(&path, &signed).unwrap();
    assert_eq!(f.call().await.unwrap_err().code, "signature_invalid");
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn publish_after_key_replacement_signs_the_same_package_again() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![
            Response::Unavailable,
            Response::Unavailable,
            Response::Success,
        ])
        .await;
    assert_eq!(f.call().await.unwrap_err().code, "publish_unavailable");
    let mut replaced = FakeVault::new();
    replaced.key = SigningKey::from_bytes(&[9; 32]);
    let replaced = Arc::new(replaced);
    f.handler.catalog_publish.vault = Some(replaced.resolver());
    assert_eq!(f.call().await.unwrap_err().code, "publish_unavailable");
    let reply = f.call().await.unwrap();
    let public_key = catalog::hex(replaced.key.verifying_key().as_bytes());
    assert_eq!(reply["record"]["public_key"], public_key);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 3);
    assert_eq!(uploads[0].body, uploads[1].body);
    assert_ne!(uploads[0].signature, uploads[1].signature);
    // The new signature replaced the saved one, so the last retry reused it.
    assert_eq!(uploads[1], uploads[2]);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(replaced.attempts.load(Ordering::SeqCst), 1);
    // The person approved each publish, including the one that signed again.
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 3);
}
#[tokio::test]
async fn publish_after_key_replacement_still_refuses_a_tampered_record() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![Response::Unavailable, Response::Success])
        .await;
    assert_eq!(f.call().await.unwrap_err().code, "publish_unavailable");
    let folder = f
        .handler
        .with_store(|s| Ok(s.store_folder().to_path_buf()))
        .unwrap();
    let path = storage::path(
        &folder,
        REGISTRY,
        "@example",
        &catalog::sha256_hex(pack::pack(&f.package).unwrap()),
    );
    let saved: Signed = storage::load(&path).unwrap().unwrap();
    let mut replaced = FakeVault::new();
    replaced.key = SigningKey::from_bytes(&[9; 32]);
    let replaced = Arc::new(replaced);
    f.handler.catalog_publish.vault = Some(replaced.resolver());
    let tampers: [fn(&mut Signed); 3] = [
        |signed| signed.signature = "00".repeat(64),
        |signed| signed.record.archive_sha256 = "00".repeat(32),
        |signed| signed.record.public_key = "00".repeat(32),
    ];
    for tamper in tampers {
        let mut signed = saved.clone();
        tamper(&mut signed);
        storage::save(&path, &signed).unwrap();
        assert_eq!(f.call().await.unwrap_err().code, "signature_invalid");
    }
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
    assert_eq!(replaced.attempts.load(Ordering::SeqCst), 0);
}
#[test]
fn publish_cli_and_manifest_contract() {
    use crate::cli::{self, Face, Invocation};
    let args = [
        "publish",
        ".",
        "--registry",
        REGISTRY,
        "--scope",
        "@example",
    ]
    .map(String::from);
    assert!(matches!(
        cli::parse(Face::Catalog, &args),
        Invocation::Command(_)
    ));
    assert!(cli::usage(Face::Catalog)
        .contains("ck packages publish <package dir> --registry <url> --scope <name>"));
    let manifest = serde_json::to_value(crate::manifest()).unwrap();
    let ops = manifest["provides"][0]["operations"].as_array().unwrap();
    let op = ops.iter().find(|op| op["name"] == PUBLISH).unwrap();
    assert_eq!(op["kind"], "mutate");
    let description = op["description"].as_str().unwrap();
    assert_eq!(
        ops.iter()
            .filter(|op| op["description"] == description)
            .count(),
        1
    );
}

#[tokio::test]
async fn publish_reply_binds_request() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::WrongReply]).await;
    assert_eq!(f.call().await.unwrap_err().code, "invalid_reply");
}
#[tokio::test]
async fn publish_local_scope_refused_before_sign() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    let mut params = f.params();
    params["scope"] = json!("@other");
    assert_eq!(
        f.handler
            .catalog_publish(params, ROUTE, Instant::now())
            .await
            .unwrap_err()
            .code,
        "record_mismatch"
    );
    f.no_sign();
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn publish_extra_file_refused_before_sign() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    std::fs::write(f.package.join("extra.txt"), "unlisted").unwrap();
    assert_eq!(f.call().await.unwrap_err().code, "files_mismatch");
    f.no_sign();
}
#[test]
fn publish_flow_id_checked_after_file_digests() {
    let v = vectors();
    let mut members = v["packages"]["flow"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["path"].as_str().unwrap().to_string(),
                m["content"].as_str().unwrap().as_bytes().to_vec(),
            )
        })
        .collect::<Vec<_>>();
    let flow = members.iter_mut().find(|(p, _)| p == "flow.json").unwrap();
    flow.1 = b"{\"id\":\"wrong-id\",\"version\":3}".to_vec();
    let digest = catalog::sha256_hex(&flow.1);
    let len = flow.1.len();
    let manifest = members.iter_mut().find(|(p, _)| p == "ck.json").unwrap();
    let mut value: Value = serde_json::from_slice(&manifest.1).unwrap();
    value["files"][0]["sha256"] = json!(digest);
    value["files"][0]["bytes"] = json!(len);
    manifest.1 = serde_json::to_vec(&value).unwrap();
    let archive = catalog::archive::write(
        &members
            .iter()
            .map(|(p, b)| catalog::archive::Member::regular(p, b))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(
        catalog::publish::check(&archive, "@example")
            .err()
            .unwrap()
            .code
            .as_str(),
        "flow_id_mismatch"
    );
}
#[tokio::test]
async fn publish_archive_member_type_refused() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::Success]).await;
    #[cfg(unix)]
    std::os::unix::fs::symlink("SKILL.md", f.package.join("link")).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_file("SKILL.md", f.package.join("link")).unwrap();
    assert_eq!(f.call().await.unwrap_err().code, "archive_invalid");
    f.no_sign();
}
#[tokio::test]
async fn publish_same_origin_redirect_outside_base_refused() {
    let first = Registry::new(vec![Response::Redirect("/outside".into())]).await;
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let base = format!("{}/base", first.url);
    f.handler.catalog_publish.client =
        Some(Arc::new(crate::catalog_network::RegistryClient::loopback(
            &base,
            std::slice::from_ref(&base),
            crate::catalog_network::Limits::MODULE,
        )));
    assert_eq!(f.call().await.unwrap_err().code, "registry_not_allowlisted");
    assert_eq!(first.uploads.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn publish_reply_cap_enforced() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Success]).await;
    let limits = crate::catalog_network::Limits {
        json_bytes: 8,
        ..crate::catalog_network::Limits::MODULE
    };
    f.handler.catalog_publish.client =
        Some(Arc::new(crate::catalog_network::RegistryClient::loopback(
            &registry.url,
            std::slice::from_ref(&registry.url),
            limits,
        )));
    assert_eq!(f.call().await.unwrap_err().code, "json_too_large");
}

#[tokio::test]
async fn publish_reply_status_authenticated() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f.registry(vec![Response::BadStatus]).await;
    assert_eq!(f.call().await.unwrap_err().code, "signature_invalid");
}

#[tokio::test]
async fn publish_cached_record_cap_refused() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f
        .registry(vec![Response::Unavailable, Response::Success])
        .await;
    assert_eq!(f.call().await.unwrap_err().code, "publish_unavailable");
    let folder = f
        .handler
        .with_store(|s| Ok(s.store_folder().to_path_buf()))
        .unwrap();
    let path = storage::path(
        &folder,
        REGISTRY,
        "@example",
        &catalog::sha256_hex(pack::pack(&f.package).unwrap()),
    );
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.resize(1_048_577, b' ');
    std::fs::write(&path, bytes).unwrap();
    assert_eq!(f.call().await.unwrap_err().code, "record_invalid");
}
