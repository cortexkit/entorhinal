use super::*;
use crate::fake_registry::CatalogTestStore as _;
use crate::fake_registry::{hold_paused_clock, FakeRegistry, Reply};
use base64::Engine;
use serde_json::Value;
use std::future::Future;
fn client(registry: &FakeRegistry) -> RegistryClient {
    RegistryClient::loopback(
        &registry.url,
        std::slice::from_ref(&registry.url),
        Limits::MODULE,
    )
}
#[test]
fn production_https_root_policy_and_limits() {
    for url in [
        "http://a.test",
        "https://user@a.test",
        "https://a.test?query",
        "https://a.test#fragment",
    ] {
        assert!(registry_url(url).is_err());
    }
    assert!(
        RegistryClient::new("https://a.test", &["https://a.test".into()], Limits::MODULE).is_ok()
    );
    assert!(
        RegistryClient::new("https://a.test", &["https://b.test".into()], Limits::MODULE).is_err()
    );
    // Registry HTTPS accepts the computer's certificate list as a fallback
    // for issuers missing from bundled WebPKI roots, through cortexkit-tls's
    // custom verifier. Reqwest itself keeps its webpki-only rustls feature so
    // no other reqwest client silently gains operating-system roots, and
    // native-tls/OpenSSL never enter the dependency graph.
    let lock = include_str!("../../../Cargo.lock");
    let dependencies = |package: &str| -> Vec<&str> {
        let start = lock
            .find(&format!("\nname = \"{package}\"\n"))
            .unwrap_or_else(|| panic!("{package} missing from Cargo.lock"));
        let entry = &lock[start..];
        let entry = &entry[..entry[1..]
            .find("\n[[package]]")
            .map_or(entry.len(), |end| end + 1)];
        entry
            .lines()
            .skip_while(|line| *line != "dependencies = [")
            .skip(1)
            .take_while(|line| *line != "]")
            .map(|line| {
                line.trim()
                    .trim_matches(|c| c == '"' || c == ',')
                    .split(' ')
                    .next()
                    .unwrap()
            })
            .collect()
    };
    for forbidden in ["openssl-sys", "native-tls"] {
        assert!(
            !lock.contains(&format!("name = \"{forbidden}\"")),
            "{forbidden}"
        );
    }
    for package in ["reqwest", "hyper-rustls"] {
        let deps = dependencies(package);
        for forbidden in [
            "rustls-native-certs",
            "rustls-platform-verifier",
            "hyper-tls",
            "native-tls",
        ] {
            assert!(
                !deps.contains(&forbidden),
                "{package} depends on {forbidden}"
            );
        }
    }
    assert!(dependencies("reqwest").contains(&"webpki-roots"));
    let tls_deps = dependencies("cortexkit-tls");
    assert!(tls_deps.contains(&"rustls-native-certs"));
    assert!(tls_deps.contains(&"webpki-roots"));
    assert_eq!(Limits::MODULE.connect, Duration::from_secs(10));
    assert_eq!(Limits::MODULE.archive_timeout, Duration::from_secs(120));
    assert_eq!(Limits::MODULE.json_timeout, Duration::from_secs(30));
    assert_eq!(
        (
            Limits::MODULE.archive_bytes,
            Limits::MODULE.manifest_bytes,
            Limits::MODULE.json_bytes
        ),
        (10_485_760, 65_536, 8_388_608)
    );
}

#[test]
fn production_tls_offers_hybrid_key_exchange_first() {
    let registry = "https://a.test";
    RegistryClient::new(registry, &[registry.into()], Limits::MODULE).unwrap();

    // Check the exact rustls config RegistryClient hands to reqwest, not just
    // the process-default builder: passing a provider explicitly to
    // cortexkit-tls must keep aws-lc-rs post-quantum groups and HTTP/2, HTTP/1.1 ALPN.
    let config = registry_tls_config().unwrap();
    let groups = &config.crypto_provider().kx_groups;
    assert_eq!(
        groups.first().map(|group| group.name()),
        Some(rustls::NamedGroup::X25519MLKEM768)
    );
    assert!(groups
        .iter()
        .any(|group| group.name() == rustls::NamedGroup::X25519));
    assert_eq!(
        config.alpn_protocols,
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    );
    assert!(config.enable_sni);

    // Local, private, and .local targets always stay direct through
    // cortexkit-tls's proxy selector regardless of computer proxy settings.
    for direct in [
        "https://127.0.0.1/status",
        "https://localhost/status",
        "https://192.168.1.10/status",
        "https://registry.local/status",
    ] {
        let url = Url::parse(direct).unwrap();
        assert_eq!(registry_proxy_url(&url), None, "{direct}");
    }

    // Valid HTTP and SOCKS5h proxies pass through; unparseable addresses
    // (mistyped numeric host or bad Punycode) map to a valid `.invalid` sentinel
    // so reqwest fails closed instead of silently connecting directly.
    assert!(Url::parse(UNUSABLE_PROXY_URL).is_ok());
    assert!(reqwest::Proxy::all(UNUSABLE_PROXY_URL).is_ok());
    assert_eq!(
        validated_proxy_url("http://proxy.example:8080".into()),
        "http://proxy.example:8080"
    );
    assert_eq!(
        validated_proxy_url("socks5h://proxy.example:1080".into()),
        "socks5h://proxy.example:1080"
    );
    for invalid in [
        "http://203.0.113.999:8080",
        "http://xn--invalid-punycode-:8080",
    ] {
        assert_eq!(
            validated_proxy_url(invalid.into()),
            UNUSABLE_PROXY_URL,
            "{invalid}"
        );
    }
}

struct KeepAliveServer {
    addr: std::net::SocketAddr,
    accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    requests: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl KeepAliveServer {
    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

async fn serve_keep_alive_http() -> KeepAliveServer {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let task_accepted = Arc::clone(&accepted);
    let task_requests = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            task_accepted.fetch_add(1, Ordering::SeqCst);
            let requests = Arc::clone(&task_requests);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(1024);
                loop {
                    let mut chunk = [0u8; 1024];
                    let n = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                    while let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        drop(buf.drain(..end + 4));
                        requests.fetch_add(1, Ordering::SeqCst);
                        if socket
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                            )
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if socket.flush().await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    KeepAliveServer {
        addr,
        accepted,
        requests,
    }
}

async fn http_get_ok(client: &Client, url: &str) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let response = client.get(url).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        response.bytes().await.unwrap().to_vec()
    })
    .await
    .expect("HTTP GET timed out")
}

#[test]
fn registry_clients_share_pooled_client_per_connect_timeout() {
    let a = RegistryClient::new(
        "https://pool-a.test",
        &["https://pool-a.test".into()],
        Limits::MODULE,
    )
    .unwrap();
    let b = RegistryClient::new(
        "https://pool-b.test",
        &["https://pool-b.test".into()],
        Limits::MODULE,
    )
    .unwrap();
    assert!(Arc::ptr_eq(&a.client, &b.client));
    assert_eq!(a.registry.as_str(), "https://pool-a.test/");
    assert_eq!(b.registry.as_str(), "https://pool-b.test/");
    assert_ne!(a.registry, b.registry);

    let other_timeout = Limits {
        connect: Duration::from_millis(4_321),
        ..Limits::MODULE
    };
    let c = RegistryClient::new(
        "https://pool-a.test",
        &["https://pool-a.test".into()],
        other_timeout,
    )
    .unwrap();
    assert!(!Arc::ptr_eq(&a.client, &c.client));
    assert_eq!(c.limits.connect, other_timeout.connect);

    let loopback = RegistryClient::loopback(
        "http://127.0.0.1:9",
        &["http://127.0.0.1:9".into()],
        Limits::MODULE,
    );
    assert!(!Arc::ptr_eq(&a.client, &loopback.client));
}

#[tokio::test]
async fn cached_client_reuses_one_tcp_connection_across_dropped_handles() {
    crate::install_test_tls_provider();
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};

    let server = serve_keep_alive_http().await;
    let cache: Mutex<HashMap<Duration, Arc<Client>>> = Mutex::new(HashMap::new());
    let connect_timeout = Duration::from_secs(6);
    let build_plain = |connect: Duration| {
        Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .connect_timeout(connect)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .map_err(transport)
    };

    let first_handle = {
        let client = cached_client(&cache, connect_timeout, build_plain).unwrap();
        http_get_ok(&client, &server.url()).await;
        Arc::clone(&client)
    };
    for _ in 0..2 {
        let client = cached_client(&cache, connect_timeout, build_plain).unwrap();
        assert!(Arc::ptr_eq(&first_handle, &client));
        assert_eq!(http_get_ok(&client, &server.url()).await, b"ok");
    }
    assert_eq!(server.accepted.load(Ordering::SeqCst), 1);
    assert_eq!(server.requests.load(Ordering::SeqCst), 3);

    let other_timeout = Duration::from_secs(7);
    let other_client = cached_client(&cache, other_timeout, build_plain).unwrap();
    assert!(!Arc::ptr_eq(&first_handle, &other_client));
    http_get_ok(&other_client, &server.url()).await;
    assert_eq!(server.accepted.load(Ordering::SeqCst), 2);

    let failed_key = Duration::from_secs(78);
    let failure = cached_client(&cache, failed_key, |_| {
        Err(CatalogError::new(
            "builder_failed",
            "injected build failure",
        ))
    })
    .unwrap_err();
    assert_eq!(failure.code, "builder_failed");
    let retried = cached_client(&cache, failed_key, build_plain).unwrap();
    assert!(Arc::ptr_eq(
        &retried,
        &cached_client(&cache, failed_key, build_plain).unwrap()
    ));
}

#[tokio::test]
async fn proxy_custom_reuses_pooled_destination_and_resolves_new_pool_keys() {
    crate::install_test_tls_provider();
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    let proxy_a = serve_keep_alive_http().await;
    let proxy_b = serve_keep_alive_http().await;
    let proxy_a_url = proxy_a.url();
    let proxy_b_url = proxy_b.url();
    let selected: Arc<Mutex<String>> = Arc::new(Mutex::new(proxy_a_url.clone()));
    let calls = Arc::new(AtomicUsize::new(0));

    // Proxy::custom evaluates per new connection, while hyper pools by request
    // origin (scheme, authority). Check that a cached client still resolves a
    // changed proxy for a new pool key, and reuses an already-pooled connection.
    let lookup = Arc::clone(&selected);
    let calls_in_closure = Arc::clone(&calls);
    let client = Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .proxy(reqwest::Proxy::custom(move |_url: &Url| {
            calls_in_closure.fetch_add(1, Ordering::SeqCst);
            Some(lookup.lock().unwrap().clone())
        }))
        .build()
        .unwrap();

    assert_eq!(
        http_get_ok(&client, "http://proxy-pool-a.invalid/first").await,
        b"ok"
    );
    assert_eq!(proxy_a.accepted.load(Ordering::SeqCst), 1);
    assert_eq!(proxy_a.requests.load(Ordering::SeqCst), 1);
    assert_eq!(proxy_b.accepted.load(Ordering::SeqCst), 0);
    assert!(calls.load(Ordering::SeqCst) >= 1);

    *selected.lock().unwrap() = proxy_b_url.clone();
    assert_eq!(
        http_get_ok(&client, "http://proxy-pool-a.invalid/second").await,
        b"ok"
    );
    assert_eq!(proxy_a.accepted.load(Ordering::SeqCst), 1);
    assert_eq!(proxy_a.requests.load(Ordering::SeqCst), 2);
    assert_eq!(proxy_b.accepted.load(Ordering::SeqCst), 0);

    assert_eq!(
        http_get_ok(&client, "http://proxy-pool-b.invalid/third").await,
        b"ok"
    );
    assert_eq!(proxy_b.accepted.load(Ordering::SeqCst), 1);
    assert_eq!(proxy_b.requests.load(Ordering::SeqCst), 1);
    assert_eq!(proxy_a.requests.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn scoped_fetch_never_contacts_other_registry() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let b = FakeRegistry::start().await;
    a.serve_vectors();
    b.serve_vectors();
    let (root, descriptor) = crate::tests::scratch_descriptor("catalog-network-scopes");
    let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
    store
        .catalog_registry_add_test(&a.url, &["@a".into()], false, "k", "pk", 0)
        .unwrap();
    store
        .catalog_registry_add_test(&b.url, &["@b".into()], false, "k", "pk", 0)
        .unwrap();
    a.serve(
        "/v1/scopes/a/packages",
        Reply::bytes(br#"{"scope":"a","packages":[]}"#.to_vec()),
    );
    let c = RegistryClient::for_scope_loopback(&store, "@a", Limits::MODULE);
    let reply = c.fetch_json("v1/scopes/a/packages").await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reply).unwrap()["scope"],
        "a"
    );
    assert_eq!(*a.calls.lock().unwrap(), vec!["/v1/scopes/a/packages"]);
    assert!(b.calls.lock().unwrap().is_empty());
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
#[tokio::test(start_paused = true)]
async fn redirect_rechecks_host_port_and_path() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let b = FakeRegistry::start().await;
    a.serve("/ok", Reply::bytes(b"ok".to_vec()));
    a.serve("/same", Reply::redirect("/ok"));
    assert_eq!(client(&a).fetch_json("same").await.unwrap(), b"ok");
    a.serve("/off", Reply::redirect(&format!("{}/ok", b.url)));
    assert_eq!(
        client(&a).fetch_json("off").await.unwrap_err().code(),
        "registry_not_allowlisted"
    );
    assert!(b.calls.lock().unwrap().is_empty());
    for hop in 0..=10 {
        let next = if hop == 10 {
            format!("{}/ok", b.url)
        } else {
            format!("/late/{}", hop + 1)
        };
        a.serve(&format!("/late/{hop}"), Reply::redirect(&next));
    }
    assert_eq!(
        client(&a).fetch_json("late/0").await.unwrap_err().code(),
        "registry_not_allowlisted"
    );
    assert!(b.calls.lock().unwrap().is_empty());
    a.serve("/prefix/off", Reply::redirect("/prefix-evil/ok"));
    let prefix = format!("{}/prefix", a.url);
    let c = RegistryClient::loopback(&prefix, std::slice::from_ref(&prefix), Limits::MODULE);
    assert_eq!(
        c.fetch_json("off").await.unwrap_err().code(),
        "registry_not_allowlisted"
    );
    assert!(!a
        .calls
        .lock()
        .unwrap()
        .contains(&"/prefix-evil/ok".to_string()));
}
#[tokio::test(start_paused = true)]
async fn archive_manifest_json_caps_and_chunked_cap() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let c = client(&a);
    a.serve_vectors();
    let vectors: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/archive.json"
    ))
    .unwrap();
    let small = RegistryClient::loopback(
        &a.url,
        std::slice::from_ref(&a.url),
        Limits {
            archive_bytes: 4607,
            ..Limits::MODULE
        },
    );
    assert_eq!(
        small
            .fetch_archive(vectors["valid"]["archive_sha256"].as_str().unwrap())
            .await
            .unwrap_err()
            .code(),
        "archive_too_large"
    );
    let digest = "ab".repeat(32);
    a.serve(
        &format!("/v1/archives/{digest}"),
        Reply::bytes(vec![0; 10_485_761]),
    );
    assert_eq!(
        c.fetch_archive(&digest).await.unwrap_err().code(),
        "archive_too_large"
    );
    a.serve("/manifest", Reply::bytes(vec![0; 65_537]));
    assert_eq!(
        c.fetch_manifest("manifest").await.unwrap_err().code(),
        "manifest_too_large"
    );
    a.serve("/json", Reply::bytes(vec![0; 8_388_609]));
    assert_eq!(
        c.fetch_json("json").await.unwrap_err().code(),
        "json_too_large"
    );
    a.serve(
        "/stream",
        Reply {
            chunked: true,
            ..Reply::bytes(vec![0; 65_537])
        },
    );
    assert_eq!(
        c.fetch_manifest("stream").await.unwrap_err().code(),
        "manifest_too_large"
    );
    a.serve("/exact", Reply::bytes(vec![0; 65_536]));
    assert_eq!(c.fetch_manifest("exact").await.unwrap().len(), 65_536);
}
#[tokio::test(start_paused = true)]
async fn registry_total_timeout_uses_tokio_clock() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    a.serve(
        "/blocked",
        Reply {
            release: Some(std::sync::Arc::new(tokio::sync::Notify::new())),
            ..Reply::bytes(vec![])
        },
    );
    let c = client(&a);
    let mut future = Box::pin(c.fetch_json("blocked"));
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx).is_pending()))
            .await
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    let outcome = std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx))).await;
    let std::task::Poll::Ready(outcome) = outcome else {
        panic!("total timeout must settle at the deadline");
    };
    assert_eq!(outcome.unwrap_err().code(), "registry_timeout");
}
#[tokio::test(start_paused = true)]
async fn frozen_archives_all_failure_vectors_through_transport() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    a.serve_vectors();
    let c = client(&a);
    let v: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/archive.json"
    ))
    .unwrap();
    let base = base64::engine::general_purpose::STANDARD
        .decode(v["valid"]["archive_base64"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        c.fetch_archive(v["valid"]["archive_sha256"].as_str().unwrap())
            .await
            .unwrap(),
        base
    );
    for case in v["cases"].as_array().unwrap() {
        let bytes = if let Some(encoded) = case["archive_base64"].as_str() {
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .unwrap()
        } else {
            let count = if case["name"] == "members_at_limit" {
                997
            } else {
                998
            };
            let mut out = base[..base.len() - 1024].to_vec();
            for i in 1..=count {
                let member = entorhinal_catalog::archive::write(&[
                    entorhinal_catalog::archive::Member::regular("ck.json", b""),
                    entorhinal_catalog::archive::Member::regular(&format!("pad/{i:04}"), b""),
                ])
                .unwrap();
                out.extend_from_slice(&member[512..1024]);
            }
            out.resize(out.len() + 1024, 0);
            out
        };
        assert_eq!(
            entorhinal_catalog::sha256_hex(&bytes),
            case["archive_sha256"]
        );
        let digest = case["archive_sha256"].as_str().unwrap();
        a.serve(&format!("/v1/archives/{digest}"), Reply::bytes(bytes));
        let reply = c.fetch_archive(digest).await;
        if case["expect"]["ok"] == true {
            assert!(reply.is_ok(), "{}", case["name"]);
        } else {
            let refusal = reply.unwrap_err();
            assert_eq!(
                refusal.code().as_ref(),
                case["expect"]["code"].as_str().unwrap(),
                "{}",
                case["name"]
            );
            let mut expected = case["expect"].clone();
            expected.as_object_mut().unwrap().remove("ok");
            assert_eq!(
                refusal.detail().cloned().unwrap(),
                expected,
                "{}",
                case["name"]
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn registry_connect_timeout_bounds_tls_handshake() {
    let _clock = hold_paused_clock();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let c = RegistryClient::new(&url, std::slice::from_ref(&url), Limits::MODULE).unwrap();
    let mut request = Box::pin(c.fetch_json("v1/registry/keys"));
    let (_socket, _) = tokio::select! {
        socket = listener.accept() => socket.unwrap(),
        reply = &mut request => panic!("connect completed before TLS peer replied: {reply:?}"),
    };
    tokio::time::advance(Duration::from_secs(10)).await;
    let outcome =
        std::future::poll_fn(|cx| std::task::Poll::Ready(request.as_mut().poll(cx))).await;
    let std::task::Poll::Ready(outcome) = outcome else {
        panic!("connect timeout must bound the TLS handshake");
    };
    assert_eq!(outcome.unwrap_err().code(), "registry_timeout");
}

#[tokio::test(start_paused = true)]
async fn archive_digest_and_redirect_hop_limit() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let c = client(&a);
    let v: Value = serde_json::from_str(include_str!(
        "../../entorhinal-catalog/tests/vectors/ck-catalog-v1/archive.json"
    ))
    .unwrap();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(v["valid"]["archive_base64"].as_str().unwrap())
        .unwrap();
    let wrong = "ab".repeat(32);
    a.serve(&format!("/v1/archives/{wrong}"), Reply::bytes(bytes));
    assert_eq!(
        c.fetch_archive(&wrong).await.unwrap_err().code(),
        "digest_mismatch"
    );
    a.calls.lock().unwrap().clear();
    a.serve("/loop", Reply::redirect("/loop"));
    assert_eq!(
        c.fetch_json("loop").await.unwrap_err().code(),
        "registry_redirect_limit"
    );
    assert_eq!(a.calls.lock().unwrap().len(), 11);
}

#[test]
fn retry_after_parses_caps_and_names_defaults() {
    use reqwest::header::HeaderValue;
    let at = 1_767_225_600_000;
    let parsed = |text: &str| retry_after(Some(&HeaderValue::from_str(text).unwrap()), at);
    assert_eq!(
        parsed("17"),
        RetryAfter {
            delay: Duration::from_secs(17),
            source: RetryAfterSource::DeltaSeconds
        }
    );
    assert_eq!(
        parsed("9999999999").delay,
        Duration::from_secs(MAX_RETRY_AFTER_SECONDS)
    );
    assert_eq!(
        parsed("Thu, 01 Jan 2026 00:00:10 GMT"),
        RetryAfter {
            delay: Duration::from_secs(10),
            source: RetryAfterSource::HttpDate
        }
    );
    assert_eq!(
        parsed("Thu, 01 Jan 2026 23:00:00 GMT").delay,
        Duration::from_secs(MAX_RETRY_AFTER_SECONDS)
    );
    assert_eq!(
        parsed("Wed, 31 Dec 2025 23:59:59 GMT").delay,
        Duration::ZERO
    );
    assert_eq!(
        retry_after(None, at),
        RetryAfter {
            delay: Duration::from_secs(DEFAULT_RETRY_AFTER_SECONDS),
            source: RetryAfterSource::DefaultMissing
        }
    );
    for invalid in ["", "-1", "not a date", "184467440737095516160"] {
        assert_eq!(
            parsed(invalid),
            RetryAfter {
                delay: Duration::from_secs(DEFAULT_RETRY_AFTER_SECONDS),
                source: RetryAfterSource::DefaultInvalid
            }
        );
    }
    let opaque = HeaderValue::from_bytes(&[0xff]).unwrap();
    assert_eq!(
        retry_after(Some(&opaque), at).source,
        RetryAfterSource::DefaultInvalid
    );
}

#[tokio::test(start_paused = true)]
async fn retryable_503_is_typed_and_never_retries_inside_client() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let c = client(&a);
    let path = "/v1/scopes/example/status";
    for (code, expected) in [
        ("publish_unavailable", Unavailable::Publish),
        ("status_key_unavailable", Unavailable::StatusKey),
        ("status_unavailable", Unavailable::Status),
    ] {
        a.calls.lock().unwrap().clear();
        a.serve(
            path,
            Reply {
                status: 503,
                headers: vec![("Retry-After".into(), "17".into())],
                ..Reply::bytes(
                    serde_json::to_vec(
                        &serde_json::json!({"error":{"code":code,"message":"opaque display text"}}),
                    )
                    .unwrap(),
                )
            },
        );
        let refusal = c.fetch_json(&path[1..]).await.unwrap_err();
        assert_eq!(refusal.code(), code);
        let NetworkError::Retryable {
            unavailable,
            retry_after,
        } = refusal
        else {
            panic!("503 must be retryable");
        };
        assert_eq!(unavailable, expected);
        assert_eq!(
            retry_after,
            RetryAfter {
                delay: Duration::from_secs(17),
                source: RetryAfterSource::DeltaSeconds
            }
        );
        assert_eq!(*a.calls.lock().unwrap(), vec![path]);
        tokio::time::advance(retry_after.delay).await;
        assert_eq!(*a.calls.lock().unwrap(), vec![path]);
        a.serve(path, Reply::bytes(b"{}".to_vec()));
        assert_eq!(c.fetch_json(&path[1..]).await.unwrap(), b"{}");
        assert_eq!(*a.calls.lock().unwrap(), vec![path, path]);
    }
    for (header, source) in [
        (None, RetryAfterSource::DefaultMissing),
        (Some("bad"), RetryAfterSource::DefaultInvalid),
    ] {
        a.serve(
            path,
            Reply {
                status: 503,
                headers: header
                    .map(|h| vec![("Retry-After".into(), h.into())])
                    .unwrap_or_default(),
                ..Reply::bytes(br#"{"error":{"code":"status_key_unavailable"}}"#.to_vec())
            },
        );
        let NetworkError::Retryable { retry_after, .. } =
            c.fetch_json(&path[1..]).await.unwrap_err()
        else {
            panic!("missing or invalid Retry-After must remain retryable");
        };
        assert_eq!(
            retry_after,
            RetryAfter {
                delay: Duration::from_secs(DEFAULT_RETRY_AFTER_SECONDS),
                source
            }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn old_feed_410_is_typed_without_hidden_fallback() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let c = client(&a);
    let incremental = "/v1/scopes/example/status?after=1";
    a.serve(
        incremental,
        Reply {
            status: 410,
            ..Reply::bytes(
                br#"{"error":{"code":"feed_after_unavailable","message":"history expired"}}"#
                    .to_vec(),
            )
        },
    );
    a.serve_vectors();
    assert!(matches!(
        c.fetch_json(&incremental[1..]).await.unwrap_err(),
        NetworkError::FeedAfterUnavailable
    ));
    assert_eq!(*a.calls.lock().unwrap(), vec![incremental]);
    let full = c.fetch_json("v1/scopes/example/status").await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&full).unwrap()["schema"],
        "ck-status-feed/v1"
    );
    assert_eq!(
        *a.calls.lock().unwrap(),
        vec![incremental, "/v1/scopes/example/status"]
    );
    for (status, code) in [
        (503, "feed_after_unavailable"),
        (410, "gone"),
        (410, "publish_unavailable"),
        (503, "unknown"),
        (404, "status_key_unavailable"),
    ] {
        a.serve(
            "/other",
            Reply {
                status,
                ..Reply::bytes(
                    serde_json::to_vec(&serde_json::json!({"error":{"code":code}})).unwrap(),
                )
            },
        );
        assert_eq!(
            c.fetch_json("other").await.unwrap_err().code(),
            "registry_http_error"
        );
    }
}

#[test]
fn module_factory_passes_default_limits_and_module_clock() {
    let (root, descriptor) = crate::tests::scratch_descriptor("catalog-module-client");
    let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
    store
        .catalog_registry_add_test(
            "https://a.test",
            &["@a".into()],
            false,
            "k",
            &"ab".repeat(32),
            0,
        )
        .unwrap();
    let handler = crate::ProjectsHandler::with_runtime("catalog-client-test".into(), || 999);
    *handler.store.lock().unwrap() = Some(store);
    let client = handler.catalog_registry_client("@a").unwrap();
    assert_eq!(client.registry.as_str(), "https://a.test/");
    assert_eq!(client.limits.connect, Duration::from_secs(10));
    assert_eq!(client.limits.archive_timeout, Duration::from_secs(120));
    assert_eq!(client.limits.json_timeout, Duration::from_secs(30));
    assert_eq!(
        (
            client.limits.archive_bytes,
            client.limits.manifest_bytes,
            client.limits.json_bytes
        ),
        (10_485_760, 65_536, 8_388_608)
    );
    assert_eq!((client.clock)(), 999);
    handler.store.lock().unwrap().take();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(start_paused = true)]
async fn status_write_unavailable_is_retryable_but_sequence_conflict_is_not() {
    let _clock = hold_paused_clock();
    let a = FakeRegistry::start().await;
    let c = client(&a);
    for action in ["withdraw", "unwithdraw"] {
        let path = format!("/v1/packages/example/hello-skill/1.0.0/{action}");
        a.calls.lock().unwrap().clear();
        a.serve(
            &path,
            Reply {
                status: 503,
                headers: vec![("Retry-After".into(), "17".into())],
                ..Reply::bytes(
                    br#"{"error":{"code":"status_unavailable","message":"nothing committed"}}"#
                        .to_vec(),
                )
            },
        );
        let refusal = c.fetch_json(&path[1..]).await.unwrap_err();
        assert_eq!(refusal.code(), "status_unavailable");
        let NetworkError::Retryable {
            unavailable,
            retry_after,
        } = refusal
        else {
            panic!("uncommitted status write must be retryable");
        };
        assert_eq!(unavailable, Unavailable::Status);
        assert_eq!(
            retry_after,
            RetryAfter {
                delay: Duration::from_secs(17),
                source: RetryAfterSource::DeltaSeconds
            }
        );
        assert_eq!(*a.calls.lock().unwrap(), vec![path.clone()]);
        tokio::time::advance(retry_after.delay).await;
        assert_eq!(*a.calls.lock().unwrap(), vec![path.clone()]);
        a.serve(&path,Reply {
            status:409,
            headers:vec![("Retry-After".into(),"17".into())],
            ..Reply::bytes(br#"{"error":{"code":"status_sequence_conflict","message":"after_sequence changed"}}"#.to_vec())
        });
        let conflict = c.fetch_json(&path[1..]).await.unwrap_err();
        assert_eq!(conflict.code(), "status_sequence_conflict");
        assert!(matches!(conflict, NetworkError::Failed(_)));
        assert_eq!(*a.calls.lock().unwrap(), vec![path.clone(), path.clone()]);
        tokio::time::advance(Duration::from_secs(17)).await;
        assert_eq!(*a.calls.lock().unwrap(), vec![path.clone(), path]);
    }
    a.serve(
        "/wrong-code",
        Reply {
            status: 503,
            ..Reply::bytes(br#"{"error":{"code":"status_sequence_conflict"}}"#.to_vec())
        },
    );
    assert!(matches!(
        c.fetch_json("wrong-code").await.unwrap_err(),
        NetworkError::Failed(_)
    ));
    a.serve(
        "/wrong-status",
        Reply {
            status: 409,
            ..Reply::bytes(br#"{"error":{"code":"status_unavailable"}}"#.to_vec())
        },
    );
    assert!(matches!(
        c.fetch_json("wrong-status").await.unwrap_err(),
        NetworkError::Failed(_)
    ));
}
