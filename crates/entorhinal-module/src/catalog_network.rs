//! A bounded registry transport. Trust verification stays in entorhinal-catalog.
use super::catalog_blob::CatalogError;
use reqwest::{redirect::Policy, Client, Url};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

pub const DEFAULT_RETRY_AFTER_SECONDS: u64 = 60;
pub const MAX_RETRY_AFTER_SECONDS: u64 = 3600;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unavailable {
    Publish,
    StatusKey,
    Status,
}
#[cfg_attr(not(test), allow(dead_code))]
impl Unavailable {
    pub fn code(self) -> &'static str {
        match self {
            Self::Publish => "publish_unavailable",
            Self::StatusKey => "status_key_unavailable",
            Self::Status => "status_unavailable",
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryAfterSource {
    DeltaSeconds,
    HttpDate,
    DefaultMissing,
    DefaultInvalid,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryAfter {
    pub delay: Duration,
    pub source: RetryAfterSource,
}
#[derive(Clone, Debug)]
#[cfg_attr(not(test), allow(dead_code))]
pub enum NetworkError {
    Failed(CatalogError),
    Retryable {
        unavailable: Unavailable,
        retry_after: RetryAfter,
    },
    FeedAfterUnavailable,
}
#[cfg_attr(not(test), allow(dead_code))]
impl NetworkError {
    fn new(code: impl Into<Cow<'static, str>>, message: impl Into<String>) -> Self {
        Self::Failed(CatalogError::new(code, message))
    }
    pub fn code(&self) -> Cow<'static, str> {
        match self {
            Self::Failed(error) => error.code.clone(),
            Self::Retryable { unavailable, .. } => Cow::Borrowed(unavailable.code()),
            Self::FeedAfterUnavailable => Cow::Borrowed("feed_after_unavailable"),
        }
    }
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn detail(&self) -> Option<&serde_json::Value> {
        match self {
            Self::Failed(error) => error.detail.as_ref(),
            _ => None,
        }
    }
}
impl From<CatalogError> for NetworkError {
    fn from(error: CatalogError) -> Self {
        Self::Failed(error)
    }
}
impl std::fmt::Display for NetworkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.code())
    }
}
impl std::error::Error for NetworkError {}
fn retry_after(header: Option<&reqwest::header::HeaderValue>, now_ms: i64) -> RetryAfter {
    let fallback = |source| RetryAfter {
        delay: Duration::from_secs(DEFAULT_RETRY_AFTER_SECONDS),
        source,
    };
    let Some(header) = header else {
        return fallback(RetryAfterSource::DefaultMissing);
    };
    let Ok(text) = header.to_str() else {
        return fallback(RetryAfterSource::DefaultInvalid);
    };
    let text = text.trim();
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(seconds) = text.parse::<u64>() {
            return RetryAfter {
                delay: Duration::from_secs(seconds.min(MAX_RETRY_AFTER_SECONDS)),
                source: RetryAfterSource::DeltaSeconds,
            };
        }
    }
    if let Ok(date) = chrono::DateTime::parse_from_rfc2822(text) {
        let millis = date.timestamp_millis().saturating_sub(now_ms).max(0) as u64;
        return RetryAfter {
            delay: Duration::from_millis(millis.min(MAX_RETRY_AFTER_SECONDS * 1000)),
            source: RetryAfterSource::HttpDate,
        };
    }
    fallback(RetryAfterSource::DefaultInvalid)
}

use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub connect: Duration,
    pub archive_timeout: Duration,
    pub json_timeout: Duration,
    pub archive_bytes: usize,
    pub manifest_bytes: usize,
    pub json_bytes: usize,
}
#[allow(dead_code)]
impl Limits {
    pub const MODULE: Self = Self {
        connect: Duration::from_secs(10),
        archive_timeout: Duration::from_secs(120),
        json_timeout: Duration::from_secs(30),
        archive_bytes: 10_485_760,
        manifest_bytes: 65_536,
        json_bytes: 8_388_608,
    };
}

pub fn registry_url(text: &str) -> Result<Url, CatalogError> {
    let url =
        Url::parse(text).map_err(|e| CatalogError::new("registry_url_invalid", e.to_string()))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(CatalogError::new(
            "registry_url_invalid",
            "registry must be HTTPS without credentials, query or fragment",
        ));
    }
    Ok(url)
}

// Callers select a registry from the package's @scope mapping before downloading.
// Signature and status verification are separate from this byte transport.
#[allow(dead_code)]
pub struct RegistryClient {
    client: Arc<Client>,
    registry: Url,
    allowlist: Vec<Url>,
    limits: Limits,
    clock: fn() -> i64,
}
#[derive(Debug)]
pub(crate) struct RegistryReply {
    pub bytes: Vec<u8>,
    pub etag: Option<String>,
    pub not_modified: bool,
    pub unset: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplyKind {
    Theme,
    General,
    Defaults,
    ScopeKeys,
}

// One cached client per connect timeout keeps one connection pool alive across
// short-lived RegistryClient instances so sequential fetches reuse tunnels.
fn pooled_client(connect_timeout: Duration) -> Result<Arc<Client>, CatalogError> {
    static CLIENTS: OnceLock<Mutex<HashMap<Duration, Arc<Client>>>> = OnceLock::new();
    static LAST_USE: Mutex<Option<ClockReading>> = Mutex::new(None);
    let clients = CLIENTS.get_or_init(|| Mutex::new(HashMap::new()));
    {
        // Held until the old clients are gone, so a second caller can't pick
        // one up between the check and the removal.
        let mut last_use = LAST_USE.lock().unwrap_or_else(|e| e.into_inner());
        drop_clients_after_sleep(clients, &mut last_use, ClockReading::now());
    }
    cached_client(clients, connect_timeout, build_registry_client)
}

/// The same moment on a clock that may stop while the computer sleeps and on
/// one that keeps running.
#[derive(Clone, Copy)]
struct ClockReading {
    awake: std::time::Instant,
    with_sleep_ms: u64,
}

impl ClockReading {
    fn now() -> Self {
        Self {
            awake: std::time::Instant::now(),
            with_sleep_ms: crate::role_leases::monotonic_ms(),
        }
    }

    fn slept_since(&self, earlier: &Self) -> Duration {
        Duration::from_millis(self.with_sleep_ms.saturating_sub(earlier.with_sleep_ms))
            .saturating_sub(self.awake.saturating_duration_since(earlier.awake))
    }
}

/// A shorter gap between the two clocks is rounding or clock adjustment.
const SLEEP_GAP: Duration = Duration::from_secs(5);

/// Connections rarely survive sleep, but the pool measures how long they were
/// idle on a clock that stops during sleep, so it would hand out a dead one.
/// Where that clock keeps running, no gap shows here and the pool's own idle
/// limit removes the connection. Requests already running keep their client.
fn drop_clients_after_sleep(
    clients: &Mutex<HashMap<Duration, Arc<Client>>>,
    last_use: &mut Option<ClockReading>,
    now: ClockReading,
) {
    let slept = last_use.is_some_and(|last| now.slept_since(&last) >= SLEEP_GAP);
    *last_use = Some(now);
    if slept {
        clients.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

fn cached_client(
    clients: &Mutex<HashMap<Duration, Arc<Client>>>,
    connect_timeout: Duration,
    build: impl FnOnce(Duration) -> Result<Client, CatalogError>,
) -> Result<Arc<Client>, CatalogError> {
    // Holding the lock across build prevents racing duplicate pools. Only
    // successful builds are cached so a later call can retry a failed build.
    let mut guard = clients.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(client) = guard.get(&connect_timeout) {
        return Ok(Arc::clone(client));
    }
    let client = Arc::new(build(connect_timeout)?);
    guard.insert(connect_timeout, Arc::clone(&client));
    Ok(client)
}

/// Names this program in registry logs, where requests from other clients and
/// older versions would otherwise look the same.
const USER_AGENT: &str = concat!("ck-entorhinal/", env!("CARGO_PKG_VERSION"));

fn build_registry_client(connect_timeout: Duration) -> Result<Client, CatalogError> {
    Client::builder()
        .user_agent(USER_AGENT)
        .use_preconfigured_tls(registry_tls_config()?)
        .https_only(true)
        .redirect(Policy::none())
        .connect_timeout(connect_timeout)
        .pool_idle_timeout(Duration::from_secs(90))
        // Pings find a dead HTTP/2 connection in 20 seconds, before the
        // 30-second limit of a metadata request runs out on it.
        .http2_keep_alive_interval(Duration::from_secs(15))
        .http2_keep_alive_timeout(Duration::from_secs(5))
        .http2_keep_alive_while_idle(true)
        .no_proxy()
        .proxy(registry_proxy())
        .build()
        .map_err(transport)
}

#[allow(dead_code)]
impl RegistryClient {
    pub fn new(registry: &str, allowlist: &[String], limits: Limits) -> Result<Self, CatalogError> {
        let registry = registry_url(registry)?;
        let allowlist = allowlist
            .iter()
            .map(|s| registry_url(s))
            .collect::<Result<Vec<_>, _>>()?;
        #[cfg(test)]
        crate::install_test_tls_provider();
        let client = pooled_client(limits.connect)?;
        let instance = Self {
            client,
            registry,
            allowlist,
            limits,
            clock: crate::unix_millis,
        };
        instance.admit(&instance.registry)?;
        Ok(instance)
    }
    pub fn for_scope(
        store: &entorhinal_core::RegistryStore,
        scope: &str,
        limits: Limits,
    ) -> Result<Self, CatalogError> {
        let (selected, allowlist) = Self::scope_configuration(store, scope)?;
        Self::new(&selected, &allowlist, limits)
    }
    fn scope_configuration(
        store: &entorhinal_core::RegistryStore,
        scope: &str,
    ) -> Result<(String, Vec<String>), CatalogError> {
        let selected = store
            .catalog_registry_for_scope(scope)
            .map_err(|e| CatalogError::new("store_error", e.to_string()))?
            .ok_or_else(|| CatalogError::new("scope_unmapped", "scope has no registry"))?;
        let allowlist = store
            .catalog_registries()
            .map_err(|e| CatalogError::new("store_error", e.to_string()))?
            .into_iter()
            .map(|r| r.url)
            .collect::<Vec<_>>();
        Ok((selected, allowlist))
    }
    #[cfg(test)]
    fn for_scope_loopback(
        store: &entorhinal_core::RegistryStore,
        scope: &str,
        limits: Limits,
    ) -> Self {
        let (selected, allowlist) = Self::scope_configuration(store, scope).unwrap();
        Self::loopback(&selected, &allowlist, limits)
    }
    fn admit(&self, target: &Url) -> Result<(), CatalogError> {
        if !self.allowlist.iter().any(|allowed| {
            let prefix = allowed.path().trim_end_matches('/');
            target.origin() == allowed.origin()
                && (prefix.is_empty()
                    || target.path() == prefix
                    || target
                        .path()
                        .strip_prefix(prefix)
                        .is_some_and(|suffix| suffix.starts_with('/')))
                && target.username().is_empty()
                && target.password().is_none()
        }) {
            return Err(CatalogError::new(
                "registry_not_allowlisted",
                "redirect or request is outside the registry allowlist",
            ));
        }
        Ok(())
    }
    pub async fn fetch_json(&self, path: &str) -> Result<Vec<u8>, NetworkError> {
        self.fetch(
            path,
            self.limits.json_bytes,
            self.limits.json_timeout,
            "json_too_large",
        )
        .await
    }
    pub(crate) async fn fetch_theme(
        &self,
        path: &str,
        preview: bool,
    ) -> Result<Option<Vec<u8>>, NetworkError> {
        let (cap, code) = if preview {
            (
                entorhinal_catalog::theme::PREVIEW_BYTES,
                "theme_package_broken",
            )
        } else {
            (self.limits.json_bytes, "json_too_large")
        };
        let reply = tokio::time::timeout(
            self.limits.json_timeout,
            self.download_reply(path, cap, code, None, ReplyKind::Theme),
        )
        .await
        .map_err(|_| CatalogError::new("registry_timeout", "registry request timed out"))??;
        Ok((!reply.unset).then_some(reply.bytes))
    }
    pub(crate) async fn fetch_feed(
        &self,
        path: &str,
        etag: Option<&str>,
    ) -> Result<RegistryReply, NetworkError> {
        tokio::time::timeout(
            self.limits.json_timeout,
            self.download_reply(
                path,
                self.limits.json_bytes,
                "json_too_large",
                etag,
                ReplyKind::General,
            ),
        )
        .await
        .map_err(|_| CatalogError::new("registry_timeout", "registry request timed out"))?
    }
    pub(crate) async fn fetch_defaults(
        &self,
        etag: Option<&str>,
    ) -> Result<RegistryReply, NetworkError> {
        tokio::time::timeout(
            self.limits.json_timeout,
            self.download_reply(
                "v1/registry/defaults",
                self.limits.json_bytes,
                "json_too_large",
                etag,
                ReplyKind::Defaults,
            ),
        )
        .await
        .map_err(|_| CatalogError::new("registry_timeout", "registry request timed out"))?
    }
    pub(crate) async fn fetch_browse(
        &self,
        cursor: Option<&str>,
        etag: Option<&str>,
    ) -> Result<RegistryReply, NetworkError> {
        let mut url =
            Url::parse("https://catalog.invalid/v1/browse").expect("static browse base URL parses");
        url.query_pairs_mut().append_pair("limit", "50");
        if let Some(cursor) = cursor {
            url.query_pairs_mut().append_pair("cursor", cursor);
        }
        let path = format!("v1/browse?{}", url.query().unwrap_or_default());
        tokio::time::timeout(
            self.limits.json_timeout,
            self.download_reply(
                &path,
                self.limits.json_bytes,
                "json_too_large",
                etag,
                ReplyKind::General,
            ),
        )
        .await
        .map_err(|_| CatalogError::new("registry_timeout", "registry request timed out"))?
    }
    pub(crate) async fn fetch_scope_keys(
        &self,
        scope: &str,
    ) -> Result<Option<Vec<u8>>, NetworkError> {
        let reply = tokio::time::timeout(
            self.limits.json_timeout,
            self.download_reply(
                &format!("v1/scopes/{scope}"),
                self.limits.json_bytes,
                "json_too_large",
                None,
                ReplyKind::ScopeKeys,
            ),
        )
        .await
        .map_err(|_| CatalogError::new("registry_timeout", "registry request timed out"))??;
        Ok((!reply.unset).then_some(reply.bytes))
    }
    pub async fn fetch_manifest(&self, path: &str) -> Result<Vec<u8>, NetworkError> {
        self.fetch(
            path,
            self.limits.manifest_bytes,
            self.limits.json_timeout,
            "manifest_too_large",
        )
        .await
    }
    // Only bounds the size: record verification compares the signed digests with
    // these bytes before it reads the tar structure.
    pub(crate) async fn fetch_archive_bytes(&self, digest: &str) -> Result<Vec<u8>, NetworkError> {
        if !entorhinal_catalog::is_hex(digest, 64) {
            return Err(NetworkError::new(
                "invalid_params",
                "invalid archive digest",
            ));
        }
        let bytes = self
            .fetch(
                &format!("v1/archives/{digest}"),
                self.limits.archive_bytes,
                self.limits.archive_timeout,
                "archive_too_large",
            )
            .await?;
        Ok(bytes)
    }
    async fn fetch(
        &self,
        path: &str,
        cap: usize,
        timeout: Duration,
        cap_code: &'static str,
    ) -> Result<Vec<u8>, NetworkError> {
        // One budget covers all redirects and the entire streamed response.
        tokio::time::timeout(timeout, self.download(path, cap, cap_code))
            .await
            .map_err(|_| CatalogError::new("registry_timeout", "registry request timed out"))?
    }
    async fn download(
        &self,
        path: &str,
        cap: usize,
        cap_code: &'static str,
    ) -> Result<Vec<u8>, NetworkError> {
        Ok(self
            .download_reply(path, cap, cap_code, None, ReplyKind::General)
            .await?
            .bytes)
    }
    async fn download_reply(
        &self,
        path: &str,
        cap: usize,
        cap_code: &'static str,
        etag: Option<&str>,
        kind: ReplyKind,
    ) -> Result<RegistryReply, NetworkError> {
        let mut base = self.registry.clone();
        base.set_path(&format!("{}/", base.path().trim_end_matches('/')));
        let mut url = base
            .join(path)
            .map_err(|e| CatalogError::new("registry_url_invalid", e.to_string()))?;
        self.admit(&url)?;
        for _ in 0..=10 {
            let request = self.client.get(url.clone());
            let request = if let Some(tag) = etag {
                request.header(reqwest::header::IF_NONE_MATCH, tag)
            } else {
                request
            };
            let response = request.send().await.map_err(transport)?;
            if response.status() == reqwest::StatusCode::NOT_MODIFIED {
                if etag.is_none() {
                    return Err(NetworkError::new(
                        "invalid_reply",
                        "304 without a held ETag",
                    ));
                }
                return Ok(RegistryReply {
                    bytes: vec![],
                    etag: etag.map(str::to_string),
                    not_modified: true,
                    unset: false,
                });
            }
            if response.status().is_redirection() {
                let location = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        CatalogError::new(
                            "registry_redirect_invalid",
                            "redirect lacks a valid Location",
                        )
                    })?;
                url = url
                    .join(location)
                    .map_err(|e| CatalogError::new("registry_redirect_invalid", e.to_string()))?;
                self.admit(&url)?;
                continue;
            }
            let status = response.status();
            if kind == ReplyKind::Theme && status == reqwest::StatusCode::NOT_FOUND {
                return Ok(RegistryReply {
                    bytes: vec![],
                    etag: None,
                    not_modified: false,
                    unset: true,
                });
            }
            if kind == ReplyKind::Defaults && status == reqwest::StatusCode::NOT_FOUND {
                let bytes = Self::read_reply(response, cap, cap_code).await?;
                if std::str::from_utf8(&bytes)
                    .is_ok_and(entorhinal_catalog::defaults::is_unset_reply)
                {
                    return Ok(RegistryReply {
                        bytes: vec![],
                        etag: None,
                        not_modified: false,
                        unset: true,
                    });
                }
                return Err(NetworkError::new(
                    "registry_http_error",
                    format!("HTTP {status}"),
                ));
            }
            if !status.is_success() {
                let retry = retry_after(
                    response.headers().get(reqwest::header::RETRY_AFTER),
                    (self.clock)(),
                );
                let bytes =
                    Self::read_reply(response, self.limits.json_bytes, "json_too_large").await?;
                let envelope = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
                let code = envelope.as_ref().and_then(|v| v["error"]["code"].as_str());
                if kind == ReplyKind::ScopeKeys
                    && status == reqwest::StatusCode::NOT_FOUND
                    && code == Some("scope_unknown")
                {
                    return Ok(RegistryReply {
                        bytes: vec![],
                        etag: None,
                        not_modified: false,
                        unset: true,
                    });
                }
                if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                    let unavailable = match code {
                        Some("publish_unavailable") => Some(Unavailable::Publish),
                        Some("status_key_unavailable") => Some(Unavailable::StatusKey),
                        Some("status_unavailable") => Some(Unavailable::Status),
                        _ => None,
                    };
                    if let Some(unavailable) = unavailable {
                        return Err(NetworkError::Retryable {
                            unavailable,
                            retry_after: retry,
                        });
                    }
                }
                if status == reqwest::StatusCode::CONFLICT
                    && code == Some("status_sequence_conflict")
                {
                    return Err(NetworkError::new(
                        "status_sequence_conflict",
                        "the status compare-and-set lost its sequence race",
                    ));
                }
                if status == reqwest::StatusCode::GONE && code == Some("feed_after_unavailable") {
                    return Err(NetworkError::FeedAfterUnavailable);
                }
                return Err(NetworkError::new(
                    "registry_http_error",
                    format!("HTTP {status}"),
                ));
            }
            if kind != ReplyKind::General && status != reqwest::StatusCode::OK {
                return Err(NetworkError::new(
                    "registry_http_error",
                    format!("HTTP {status}"),
                ));
            }
            let etag = response
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|tag| tag.to_str().ok())
                .filter(|tag| tag.starts_with('"') && tag.ends_with('"') && tag.len() <= 4096)
                .map(str::to_string);
            let expected = response.content_length();
            let bytes = Self::read_reply(response, cap, cap_code).await?;
            if kind == ReplyKind::Theme && expected.is_some_and(|n| n != bytes.len() as u64) {
                return Err(NetworkError::new(
                    "invalid_reply",
                    "The registry sent the wrong number of bytes.",
                ));
            }
            return Ok(RegistryReply {
                bytes,
                etag,
                not_modified: false,
                unset: false,
            });
        }
        Err(NetworkError::new(
            "registry_redirect_limit",
            "too many redirects",
        ))
    }

    async fn read_reply(
        mut response: reqwest::Response,
        cap: usize,
        cap_code: &'static str,
    ) -> Result<Vec<u8>, NetworkError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            if chunk.len() > cap.saturating_sub(bytes.len()) {
                return Err(NetworkError::new(cap_code, "response exceeds cap"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    #[cfg(test)]
    pub(crate) fn loopback(registry: &str, allowlist: &[String], limits: Limits) -> Self {
        let allowlist: Vec<Url> = allowlist.iter().map(|s| Url::parse(s).unwrap()).collect();
        assert!(allowlist
            .iter()
            .all(|u| u.scheme() == "http" && u.host_str() == Some("127.0.0.1")));
        crate::install_test_tls_provider();
        Self {
            client: Arc::new(
                Client::builder()
                    .user_agent(USER_AGENT)
                    .redirect(Policy::none())
                    .no_proxy()
                    .connect_timeout(limits.connect)
                    .build()
                    .unwrap(),
            ),
            registry: Url::parse(registry).unwrap(),
            allowlist,
            limits,
            clock: crate::unix_millis,
        }
    }
}
impl crate::ProjectsHandler {
    #[allow(dead_code)]
    pub(super) fn catalog_registry_client(
        &self,
        scope: &str,
    ) -> Result<RegistryClient, crate::HandlerError> {
        let store = self.with_store(|s| Ok(s.clone()))?;
        let mut client = RegistryClient::for_scope(&store, scope, Limits::MODULE)?;
        client.clock = self.clock;
        Ok(client)
    }
}

fn registry_tls_config() -> Result<rustls::ClientConfig, CatalogError> {
    // Package registries are ordinary internet connections: an antivirus or
    // company proxy root installed on the computer must be accepted alongside
    // bundled WebPKI roots. cortexkit-tls checks the bundled roots first and
    // only consults the computer's list when the issuer is unknown. Only this
    // registry transport uses it; NATS hub TLS, signatures, and local service
    // connections keep their own trust rules.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = cortexkit_tls::client_config(provider)
        .map_err(|e| CatalogError::new("registry_transport", e.to_string()))?;
    // cortexkit-tls leaves application-layer protocol negotiation (ALPN) empty
    // so callers choose it. Offer HTTP/2 first to multiplex concurrent fetches
    // over one connection, with HTTP/1.1 fallback for non-HTTP/2 peers.
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

const UNUSABLE_PROXY_URL: &str = "http://unusable-proxy-setting.invalid:80";

fn validated_proxy_url(raw: String) -> String {
    // reqwest silently bypasses a custom proxy closure whose returned URL fails
    // reqwest's own parser (such as a mistyped numeric host or invalid Punycode
    // label). Substitute a syntactically valid `.invalid` proxy so the request
    // fails closed rather than connecting directly.
    if Url::parse(&raw).is_ok() && reqwest::Proxy::all(&raw).is_ok() {
        raw
    } else {
        UNUSABLE_PROXY_URL.into()
    }
}

fn registry_proxy_url(url: &Url) -> Option<String> {
    let host = url.host_str()?;
    let port = url.port_or_known_default()?;
    cortexkit_tls::proxy::for_target(url.scheme(), host, port)
        .map(|proxy| validated_proxy_url(proxy.url()))
}

fn registry_proxy() -> reqwest::Proxy {
    // Package registries are ordinary internet connections: route through the
    // computer's proxy settings (environment variables first, then macOS or
    // Windows settings). Local and private addresses always go direct, and an
    // unreachable or unsupported proxy fails rather than bypassing silently.
    reqwest::Proxy::custom(registry_proxy_url)
}

fn transport(e: reqwest::Error) -> CatalogError {
    CatalogError::new(
        if e.is_timeout() {
            "registry_timeout"
        } else {
            "registry_transport"
        },
        e.to_string(),
    )
}

#[cfg(test)]
#[path = "catalog_network_tests.rs"]
mod tests;

#[path = "catalog_publish/network.rs"]
mod publish;
