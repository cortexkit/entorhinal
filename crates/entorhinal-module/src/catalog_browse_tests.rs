use super::*;
use crate::catalog_network::Limits;
use crate::fake_registry::{hold_paused_clock, CatalogTestStore as _, FakeRegistry, Reply};
use crate::{install_store, tests::flow_stamp, RouteAdmission, RouteKey};
use entorhinal_core::catalog_browse::BrowsePackage;
use serde_json::json;
use subc_client_rs::{HandlerOutcome, ModuleHandler};

const REGISTRY: &str = "https://browse.example.invalid";
const DIRECT_ROUTE: RouteKey = (57_001, 1);
const PRE_ROUTE: RouteKey = (57_002, 1);
const BASAL_ROUTE: RouteKey = (57_003, 1);
const UNVERIFIED_ROUTE: RouteKey = (57_004, 1);
const FLOW_PRE_ROUTE: RouteKey = (57_005, 1);
const ANONYMOUS_ROUTE: RouteKey = (57_006, 1);

struct Fixture {
    root: std::path::PathBuf,
    handler: ProjectsHandler,
    fake: FakeRegistry,
}

fn wire_row(name: &str, kind: &str, version: &str) -> Value {
    json!({
        "name": name,
        "kind": kind,
        "latest_version": version,
        "summary": format!("Summary of {name}"),
        "first_party": true,
    })
}

fn page_body(packages: Vec<Value>, cursor: Option<&str>) -> String {
    let mut body = json!({"schema": "ck-catalog-browse/v1", "packages": packages});
    if let Some(cursor) = cursor {
        body["cursor"] = json!(cursor);
    }
    body.to_string()
}

fn ok_page(packages: Vec<Value>, cursor: Option<&str>, etag: Option<&str>) -> Reply {
    let mut reply = Reply::bytes(page_body(packages, cursor));
    if let Some(tag) = etag {
        reply.headers.push(("ETag".into(), tag.to_owned()));
    }
    reply
}

fn raw_reply(body: String, etag: &str) -> Reply {
    Reply {
        headers: vec![("ETag".into(), etag.to_owned())],
        ..Reply::bytes(body)
    }
}

fn pkg(name: &str, kind: &str, version: &str) -> BrowsePackage {
    BrowsePackage {
        name: name.to_owned(),
        kind: kind.to_owned(),
        version: version.to_owned(),
        title: Some("Title".into()),
        summary: format!("Summary of {name}"),
        publisher: name
            .split_once('/')
            .map(|(s, _)| s)
            .unwrap_or("")
            .to_owned(),
        first_party: true,
        published_at: None,
        memory_role: None,
        platforms_json: None,
    }
}

async fn fixture(label: &str) -> Fixture {
    let (root, descriptor) = crate::tests::scratch_descriptor(label);
    let store = RegistryStore::open(&descriptor).unwrap();
    store
        .catalog_registry_add_test(
            REGISTRY,
            &["@cortexkit".to_owned()],
            false,
            "registry-key-1",
            &"11".repeat(32),
            1,
        )
        .unwrap();
    let handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), crate::unix_millis);
    install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store),
    );
    handler.catalog_sql.wait().await;
    for (route, principal) in [
        (DIRECT_ROUTE, Some(Principal::Direct)),
        (PRE_ROUTE, Some(crate::tests::reserved("prefrontal"))),
        (BASAL_ROUTE, Some(crate::tests::reserved("basal"))),
        (UNVERIFIED_ROUTE, Some(Principal::Unverified)),
        (ANONYMOUS_ROUTE, None),
    ] {
        handler
            .route_admissions()
            .insert(route, RouteAdmission::from_bind(principal, None));
    }
    handler.route_admissions().insert(
        FLOW_PRE_ROUTE,
        RouteAdmission::from_bind(
            Some(crate::tests::reserved("prefrontal")),
            Some(&flow_stamp(Some("fl_browse_test"))),
        ),
    );

    let fake = FakeRegistry::start().await;
    let fake_url = fake.url.clone();
    handler
        .catalog_browse
        .set_client_factory(move |_url, _allowlist| {
            Ok(RegistryClient::loopback(
                &fake_url,
                std::slice::from_ref(&fake_url),
                Limits::MODULE,
            ))
        });

    Fixture {
        root,
        handler,
        fake,
    }
}

impl Fixture {
    async fn call(&self, route: RouteKey, params: Value) -> Result<Value, String> {
        let body = serde_json::to_vec(&json!({"method": AVAILABLE, "params": params})).unwrap();
        match self.handler.handle_served_request(&body, route).await {
            HandlerOutcome::Response(bytes) => {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                Ok(value["result"].clone())
            }
            HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => {
                Err(code)
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    fn store(&self) -> RegistryStore {
        self.handler.with_store(|s| Ok(s.clone())).unwrap()
    }

    fn browse_calls(&self) -> Vec<String> {
        self.fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|path| path.starts_with("/v1/browse"))
            .cloned()
            .collect()
    }

    async fn finish(self) {
        crate::tests::stop_store_tasks(&self.handler).await;
        self.handler.catalog_sql.wait().await;
        self.handler.store.lock().unwrap().take();
        drop(self.handler);
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

#[tokio::test]
async fn catalog_available_admission_and_validation_over_served_routes() {
    let f = fixture("catalog-available-admission").await;
    for route in [DIRECT_ROUTE, PRE_ROUTE] {
        let reply = f.call(route, json!({})).await.unwrap();
        assert_eq!(
            reply,
            json!({"ready": false, "packages": []}),
            "route {route:?}"
        );
    }
    for route in [
        BASAL_ROUTE,
        UNVERIFIED_ROUTE,
        ANONYMOUS_ROUTE,
        FLOW_PRE_ROUTE,
    ] {
        assert_eq!(
            f.call(route, json!({})).await.unwrap_err(),
            "caller_forbidden",
            "route {route:?} must be refused"
        );
    }
    for principal in [
        Some(crate::tests::reserved("prefrontal-x")),
        Some(crate::tests::reserved("prefrontal-core")),
    ] {
        let key: RouteKey = (57_099, 1);
        f.handler
            .route_admissions()
            .insert(key, RouteAdmission::from_bind(principal, None));
        assert_eq!(
            f.call(key, json!({})).await.unwrap_err(),
            "caller_forbidden"
        );
    }

    let bad_requests = [
        json!({"unknown": true}),
        json!({"kinds": []}),
        json!({"kinds": ["unknown"]}),
        json!({"kinds": ["role"]}),
        json!({"kinds": ["memory"]}),
        json!({"kinds": ["agent-plugin"]}),
        json!({"kinds": ["memory_profile"]}),
        json!({"kinds": "skill"}),
        json!({"kinds": [1]}),
        json!({"after": ""}),
        json!({"after": 5}),
        json!({"limit": 0}),
        json!({"limit": 201}),
        json!({"limit": -1}),
        json!({"limit": 1.5}),
        json!({"limit": "20"}),
        json!(["skill"]),
    ];
    for params in bad_requests {
        assert_eq!(
            f.call(DIRECT_ROUTE, params.clone()).await.unwrap_err(),
            "invalid_request",
            "params {params} must be refused with invalid_request"
        );
    }
    for params in [
        json!({}),
        json!({"limit": 1}),
        json!({"limit": 200}),
        json!({"kinds": ["skill", "flow", "persona", "memory-profile", "plugin", "ability"]}),
        json!({"after": "@cortexkit/skill-a"}),
    ] {
        assert!(
            f.call(DIRECT_ROUTE, params.clone()).await.is_ok(),
            "{params}"
        );
    }
    f.finish().await;
}

#[test]
fn catalog_browse_admit_function_matches_reserved_prefrontal_and_direct() {
    assert!(admit(Some(&Principal::Direct), None).is_ok());
    assert!(admit(Some(&crate::tests::reserved("prefrontal")), None).is_ok());
    assert_eq!(
        admit(Some(&crate::tests::reserved("prefrontal")), Some("fl_1"))
            .unwrap_err()
            .code,
        "caller_forbidden"
    );
    assert_eq!(
        admit(Some(&Principal::Direct), Some("fl_1"))
            .unwrap_err()
            .code,
        "caller_forbidden"
    );
    assert_eq!(admit(None, None).unwrap_err().code, "caller_forbidden");
}

#[tokio::test]
async fn catalog_browse_fetch_browse_url_etag_errors_and_allowlist() {
    let fake = FakeRegistry::start().await;
    fake.serve(
        "/v1/browse?limit=50",
        ok_page(
            vec![wire_row("@cortexkit/skill-a", "skill", "1.0.0")],
            None,
            Some("\"b1\""),
        ),
    );
    let client =
        RegistryClient::loopback(&fake.url, std::slice::from_ref(&fake.url), Limits::MODULE);
    let first = client.fetch_browse(None, None).await.unwrap();
    assert!(!first.not_modified);
    assert_eq!(first.etag.as_deref(), Some("\"b1\""));
    assert!(fake
        .calls
        .lock()
        .unwrap()
        .contains(&"/v1/browse?limit=50".to_owned()));
    assert!(!fake.requests.lock().unwrap()[0]
        .to_lowercase()
        .contains("if-none-match"));

    fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        Reply {
            status: 304,
            ..Reply::bytes(Vec::new())
        },
    );
    let second = client
        .fetch_browse(Some("p2"), Some("\"b1\""))
        .await
        .unwrap();
    assert!(second.not_modified);
    assert_eq!(second.etag.as_deref(), Some("\"b1\""));
    assert!(fake
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|req| req.starts_with("GET /v1/browse?limit=50&cursor=p2 ")
            && req.to_lowercase().contains("if-none-match: \"b1\"")));

    // Special characters in opaque cursors are URL-encoded and round-trip.
    let special = "a b+c/d=&?é";
    assert!(client.fetch_browse(Some(special), None).await.is_err()); // 404 from fake
    let raw_path = fake
        .calls
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("recorded request");
    assert!(!raw_path.contains(' '), "space must be encoded: {raw_path}");
    assert!(raw_path.starts_with("/v1/browse?limit=50&cursor="));
    let parsed = reqwest::Url::parse(&format!("http://127.0.0.1{raw_path}")).unwrap();
    let pairs: std::collections::HashMap<_, _> = parsed.query_pairs().into_owned().collect();
    assert_eq!(pairs.get("limit").map(String::as_str), Some("50"));
    assert_eq!(pairs.get("cursor").map(String::as_str), Some(special));

    fake.serve(
        "/v1/browse?limit=50",
        Reply {
            status: 500,
            ..Reply::bytes(Vec::new())
        },
    );
    assert_eq!(
        client.fetch_browse(None, None).await.unwrap_err().code(),
        "registry_http_error"
    );

    fake.serve(
        "/v1/browse?limit=50",
        ok_page(
            vec![wire_row("@cortexkit/skill-a", "skill", "1.0.0")],
            None,
            None,
        ),
    );
    let small = Limits {
        json_bytes: 16,
        ..Limits::MODULE
    };
    let capped = RegistryClient::loopback(&fake.url, std::slice::from_ref(&fake.url), small);
    assert_eq!(
        capped.fetch_browse(None, None).await.unwrap_err().code(),
        "json_too_large"
    );

    let outside = RegistryClient::loopback(
        &fake.url,
        &["http://127.0.0.1:9".to_owned()],
        Limits::MODULE,
    );
    assert_eq!(
        outside.fetch_browse(None, None).await.unwrap_err().code(),
        "registry_not_allowlisted"
    );
}

#[tokio::test]
async fn catalog_browse_refresh_304_reuses_pages_and_keeps_revision() {
    let f = fixture("catalog-browse-304").await;
    let p0 = page_body(
        vec![
            wire_row("@cortexkit/flow-a", "flow", "1.0.0"),
            wire_row("@cortexkit/skill-a", "skill", "1.0.0"),
        ],
        Some("p2"),
    );
    let p1 = page_body(vec![wire_row("@cortexkit/skill-b", "skill", "2.0.0")], None);
    f.fake
        .serve("/v1/browse?limit=50", raw_reply(p0.clone(), "\"etag-0\""));
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        raw_reply(p1.clone(), "\"etag-1\""),
    );

    f.handler.catalog_browse.pass_once().await.unwrap();
    let (url, _, pages) = f.store().browse_state_and_pages().unwrap().unwrap();
    assert_eq!(url, REGISTRY);
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0].cursor, "");
    assert_eq!(pages[0].etag.as_deref(), Some("\"etag-0\""));
    assert_eq!(pages[0].raw_json, p0);
    assert_eq!(pages[1].cursor, "p2");
    assert_eq!(pages[1].etag.as_deref(), Some("\"etag-1\""));
    assert_eq!(pages[1].raw_json, p1);

    let before = f
        .store()
        .query_catalog_available(None, None, 100, "linux")
        .unwrap();
    assert_eq!(before.packages.len(), 3);
    let rev = before.revision.clone().unwrap();

    // Both pages now answer 304; their stored raw_json must supply the rows.
    for path in ["/v1/browse?limit=50", "/v1/browse?limit=50&cursor=p2"] {
        f.fake.serve(
            path,
            Reply {
                status: 304,
                ..Reply::bytes(Vec::new())
            },
        );
    }
    f.handler.catalog_browse.pass_once().await.unwrap();
    let (_, _, pages_again) = f.store().browse_state_and_pages().unwrap().unwrap();
    assert_eq!(pages_again[0].raw_json, p0);
    assert_eq!(pages_again[1].raw_json, p1);
    let after = f
        .store()
        .query_catalog_available(None, None, 100, "linux")
        .unwrap();
    assert_eq!(after.revision.as_deref(), Some(rev.as_str()));
    assert_eq!(after.packages, before.packages);

    // Changing page 0 fetches fresh page 0 while page 1 still reuses 304.
    let p0_new = page_body(
        vec![
            wire_row("@cortexkit/flow-a", "flow", "1.1.0"),
            wire_row("@cortexkit/skill-a", "skill", "1.0.0"),
        ],
        Some("p2"),
    );
    f.fake
        .serve("/v1/browse?limit=50", raw_reply(p0_new, "\"etag-0b\""));
    f.handler.catalog_browse.pass_once().await.unwrap();
    let after_change = f
        .store()
        .query_catalog_available(None, None, 100, "linux")
        .unwrap();
    assert_ne!(after_change.revision.as_deref(), Some(rev.as_str()));
    assert_eq!(after_change.packages[0].version, "1.1.0");
    assert_eq!(
        f.store().browse_state_and_pages().unwrap().unwrap().2[1].raw_json,
        p1
    );

    f.finish().await;
}

#[tokio::test]
async fn catalog_browse_refresh_page_failures_abort_without_touching_cache() {
    let f = fixture("catalog-browse-abort-cache").await;
    f.fake.serve(
        "/v1/browse?limit=50",
        ok_page(
            vec![wire_row("@cortexkit/skill-a", "skill", "1.0.0")],
            Some("p2"),
            Some("\"a0\""),
        ),
    );
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        ok_page(
            vec![wire_row("@cortexkit/skill-b", "skill", "1.0.0")],
            None,
            Some("\"b0\""),
        ),
    );
    f.handler.catalog_browse.pass_once().await.unwrap();
    let before_pages = f.store().browse_state_and_pages().unwrap();
    let before_query = f
        .store()
        .query_catalog_available(None, None, 100, "linux")
        .unwrap();

    // Page 0 has fresh content, but page 1 fails with HTTP 500: nothing commits.
    f.fake.serve(
        "/v1/browse?limit=50",
        ok_page(
            vec![wire_row("@cortexkit/skill-changed", "skill", "9.0.0")],
            Some("p2"),
            Some("\"a1\""),
        ),
    );
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        Reply {
            status: 500,
            ..Reply::bytes(Vec::new())
        },
    );
    let calls_before = f.browse_calls().len();
    assert!(f.handler.catalog_browse.pass_once().await.is_err());
    assert_eq!(
        f.browse_calls().len() - calls_before,
        2,
        "failed pass does not retry inline"
    );
    assert_eq!(f.store().browse_state_and_pages().unwrap(), before_pages);
    assert_eq!(
        f.store()
            .query_catalog_available(None, None, 100, "linux")
            .unwrap(),
        before_query
    );

    // Unknown schema on page 1 aborts.
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        Reply::bytes(json!({"schema": "ck-other/v1", "packages": []}).to_string()),
    );
    assert!(f.handler.catalog_browse.pass_once().await.is_err());
    assert_eq!(f.store().browse_state_and_pages().unwrap(), before_pages);

    // Malformed JSON on page 1 aborts.
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        Reply::bytes(b"{not-json".to_vec()),
    );
    assert!(f.handler.catalog_browse.pass_once().await.is_err());
    assert_eq!(f.store().browse_state_and_pages().unwrap(), before_pages);

    // Cursor loop (duplicate next cursor) aborts without re-requesting it.
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        ok_page(Vec::new(), Some("p2"), None),
    );
    assert!(f.handler.catalog_browse.pass_once().await.is_err());
    assert_eq!(f.store().browse_state_and_pages().unwrap(), before_pages);

    // Empty next cursor is refused rather than looping back to page 0.
    f.fake.serve(
        "/v1/browse?limit=50&cursor=p2",
        ok_page(Vec::new(), Some(""), None),
    );
    assert!(f.handler.catalog_browse.pass_once().await.is_err());
    assert_eq!(f.store().browse_state_and_pages().unwrap(), before_pages);

    // 65 pages of unique cursors stop after 64 requests and commit nothing.
    f.fake
        .serve("/v1/browse?limit=50", ok_page(Vec::new(), Some("c1"), None));
    for i in 1..=65 {
        let path = format!("/v1/browse?limit=50&cursor=c{i}");
        f.fake.serve(
            &path,
            ok_page(Vec::new(), Some(&format!("c{}", i + 1)), None),
        );
    }
    let calls_before_cap = f.browse_calls().len();
    assert!(f.handler.catalog_browse.pass_once().await.is_err());
    assert_eq!(
        f.browse_calls().len() - calls_before_cap,
        64,
        "page cap stops at exactly 64 page requests"
    );
    assert_eq!(f.store().browse_state_and_pages().unwrap(), before_pages);
    f.finish().await;
}

#[tokio::test]
async fn catalog_available_unconfigured_registry_skips_without_http() {
    let f = fixture("catalog-browse-unconfigured").await;
    f.store()
        .apply_entry("test.unmap_browse", "{}", "test", None, |tx| {
            tx.execute("DELETE FROM catalog_scope_map WHERE scope='@cortexkit'", [])?;
            tx.execute("UPDATE catalog_registry SET is_default=0", [])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.store().catalog_registry_for_scope("@cortexkit").unwrap(),
        None
    );
    f.fake.serve(
        "/v1/browse?limit=50",
        ok_page(
            vec![wire_row("@cortexkit/skill-a", "skill", "1.0.0")],
            None,
            None,
        ),
    );
    assert!(f.handler.catalog_browse.pass_once().await.is_ok());
    assert!(
        f.browse_calls().is_empty(),
        "unmapped scope makes no HTTP calls"
    );
    assert!(
        !f.store()
            .query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .ready
    );
    f.finish().await;
}

async fn real_time_bounded<T: Send + 'static>(
    what: &str,
    future: impl std::future::Future<Output = T> + Send + 'static,
) -> T {
    let handle = tokio::spawn(future);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        if handle.is_finished() {
            return handle.await.expect("spawned task panicked");
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::task::yield_now().await;
    }
}

async fn wait_until_paused(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !cond() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::task::yield_now().await;
        // Sleep briefly in real time rather than busy-spinning yield_now so
        // blocking SQLite writes and loopback HTTP I/O get OS scheduler time
        // on loaded CI runners without advancing virtual time.
        std::thread::sleep(Duration::from_millis(5));
    }
}

async fn advance_seconds_until(what: &str, max_seconds: u64, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    for _ in 0..max_seconds {
        if cond() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        // Give real socket I/O and blocking SQL jobs scheduler time at each
        // virtual second without busy-spinning a single core.
        let until = std::time::Instant::now() + Duration::from_millis(20);
        while std::time::Instant::now() < until && !cond() {
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    wait_until_paused(what, cond).await;
}

#[tokio::test]
async fn catalog_available_missing_cache_refresh_is_nonblocking_single_flight() {
    let f = fixture("catalog-available-nonblocking").await;
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);

    let mut slow = ok_page(
        vec![wire_row("@cortexkit/skill-live", "skill", "1.2.3")],
        None,
        Some("\"live-1\""),
    );
    slow.entered = Some(entered.clone());
    slow.release = Some(release.clone());
    f.fake.serve("/v1/browse?limit=50", slow);

    // First call sees an empty cache, returns immediately while HTTP is parked.
    let first = tokio::time::timeout(Duration::from_secs(2), f.call(DIRECT_ROUTE, json!({})))
        .await
        .expect("catalog.available must not block on HTTP")
        .unwrap();
    assert_eq!(first, json!({"ready": false, "packages": []}));
    assert_eq!(f.handler.catalog_browse.attempts(), 1);

    tokio::time::timeout(Duration::from_secs(2), &mut entered_wait)
        .await
        .expect("background refresh reached the registry");

    // While the first refresh is still in flight, more calls coalesce onto it.
    for _ in 0..5 {
        let reply = tokio::time::timeout(Duration::from_secs(2), f.call(DIRECT_ROUTE, json!({})))
            .await
            .expect("coalesced calls never block on HTTP")
            .unwrap();
        assert_eq!(reply, json!({"ready": false, "packages": []}));
    }
    assert_eq!(f.handler.catalog_browse.attempts(), 1);
    assert_eq!(f.browse_calls().len(), 1);

    release.notify_one();
    f.handler.catalog_browse.wait_idle().await;

    let ready = f.call(DIRECT_ROUTE, json!({})).await.unwrap();
    assert_eq!(ready["ready"], json!(true));
    assert_eq!(ready["packages"][0]["name"], json!("@cortexkit/skill-live"));
    assert_eq!(ready["packages"][0]["installed"], json!(false));
    assert_eq!(
        f.handler.catalog_browse.attempts(),
        1,
        "fresh cache does not trigger an on-demand refresh"
    );

    f.finish().await;
}

#[tokio::test]
async fn catalog_available_stale_refresh_coalesces_keeps_old_and_cooldowns() {
    let f = fixture("catalog-available-stale").await;
    f.store()
        .replace_browse_snapshot(
            REGISTRY,
            1,
            &[BrowsePage {
                cursor: String::new(),
                etag: Some("\"held-etag\"".into()),
                raw_json: "{}".into(),
            }],
            &[pkg("@cortexkit/skill-live", "skill", "1.2.3")],
        )
        .unwrap();
    assert_eq!(f.handler.catalog_browse.attempts(), 0);

    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);
    f.fake.serve(
        "/v1/browse?limit=50",
        Reply {
            status: 500,
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            ..Reply::bytes(Vec::new())
        },
    );

    // Stale reads answer immediately from cache while a refresh is parked in HTTP.
    for _ in 0..8 {
        let stale = tokio::time::timeout(Duration::from_secs(2), f.call(DIRECT_ROUTE, json!({})))
            .await
            .expect("stale read never waits for HTTP")
            .unwrap();
        assert_eq!(stale["ready"], json!(true));
        assert_eq!(stale["read_at_ms"], json!(1));
    }
    tokio::time::timeout(Duration::from_secs(2), &mut entered_wait)
        .await
        .expect("stale trigger started a background refresh");
    for _ in 0..4 {
        assert_eq!(
            f.call(DIRECT_ROUTE, json!({})).await.unwrap()["read_at_ms"],
            json!(1)
        );
    }
    assert_eq!(f.handler.catalog_browse.attempts(), 1);
    release.notify_one();
    f.handler.catalog_browse.wait_idle().await;
    assert_eq!(
        f.browse_calls().len(),
        1,
        "concurrent stale reads produced one page request"
    );
    let after_failure = f.call(DIRECT_ROUTE, json!({})).await.unwrap();
    assert_eq!(after_failure["ready"], json!(true));
    assert_eq!(after_failure["read_at_ms"], json!(1));
    assert_eq!(
        after_failure["packages"][0]["name"],
        json!("@cortexkit/skill-live"),
        "failed refresh keeps the old cached copy"
    );

    // Cooldown after that failed attempt suppresses further HTTP attempts.
    let calls_after = f.browse_calls().len();
    for _ in 0..8 {
        assert!(f.call(DIRECT_ROUTE, json!({})).await.unwrap()["ready"] == true);
    }
    tokio::task::yield_now().await;
    assert_eq!(f.handler.catalog_browse.attempts(), 1);
    assert_eq!(
        f.browse_calls().len(),
        calls_after,
        "cooldown suppresses HTTP retries while offline"
    );

    f.finish().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_browse_cooldown_expires_after_sixty_seconds() {
    let clock_guard = hold_paused_clock();
    let f = fixture("catalog-browse-cooldown").await;
    f.handler
        .catalog_browse
        .set_client_factory(|_url, _allowlist| {
            Err(CatalogError::new("registry_transport", "offline"))
        });

    f.handler.catalog_browse.trigger_on_demand();
    assert_eq!(f.handler.catalog_browse.attempts(), 1);
    f.handler.catalog_browse.wait_idle().await;

    f.handler.catalog_browse.trigger_on_demand();
    assert_eq!(
        f.handler.catalog_browse.attempts(),
        1,
        "immediate re-trigger skipped"
    );

    tokio::time::advance(Duration::from_secs(59)).await;
    f.handler.catalog_browse.trigger_on_demand();
    assert_eq!(
        f.handler.catalog_browse.attempts(),
        1,
        "59s is still cooldown"
    );

    tokio::time::advance(Duration::from_secs(2)).await;
    f.handler.catalog_browse.trigger_on_demand();
    assert_eq!(
        f.handler.catalog_browse.attempts(),
        2,
        "61s allows next attempt"
    );
    f.handler.catalog_browse.wait_idle().await;

    drop(clock_guard);
    f.finish().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_browse_hourly_loop_polls_after_startup_and_hourly_without_quick_retry() {
    assert_eq!(HOUR, Duration::from_millis(3_600_000));
    let clock_guard = hold_paused_clock();
    let f = fixture("catalog-browse-hourly").await;
    f.fake.serve(
        "/v1/browse?limit=50",
        Reply {
            status: 503,
            ..Reply::bytes(Vec::new())
        },
    );
    let browse = f.handler.catalog_browse.clone();
    let task = tokio::spawn(browse.clone().run_loop(Duration::from_millis(10), HOUR));
    // Let run_loop poll its initial sleep timer at t=0 before advancing virtual time.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }

    tokio::time::advance(Duration::from_millis(10)).await;
    wait_until_paused("startup browse pass", || browse.finished() >= 1).await;
    assert_eq!(f.browse_calls().len(), 1);
    assert!(
        !f.store()
            .query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .ready
    );

    // Failure waits for the next hourly tick rather than retrying sooner.
    f.fake.serve(
        "/v1/browse?limit=50",
        ok_page(
            vec![wire_row("@cortexkit/skill-hourly", "skill", "3.0.0")],
            None,
            None,
        ),
    );
    // Let run_loop register its hourly sleep timer while virtual time stands still.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let due = tokio::time::Instant::now() + HOUR;
    let quiet_end = due - Duration::from_secs(15);
    while tokio::time::Instant::now() < quiet_end {
        let remaining = quiet_end - tokio::time::Instant::now();
        let step = remaining.min(Duration::from_secs(30));
        tokio::time::advance(step).await;
        tokio::task::yield_now().await;
    }
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        f.browse_calls().len(),
        1,
        "no retry in the hour before the next tick"
    );
    assert_eq!(browse.finished(), 1);

    let to_due = due.saturating_duration_since(tokio::time::Instant::now());
    tokio::time::advance(to_due).await;
    wait_until_paused("hourly browse pass", || browse.finished() >= 2).await;
    assert!(tokio::time::Instant::now() >= due, "tick never fired early");
    assert_eq!(f.browse_calls().len(), 2);
    assert!(
        f.store()
            .query_catalog_available(None, None, 10, "linux")
            .unwrap()
            .ready
    );

    task.abort();
    let _ = task.await;
    drop(clock_guard);
    f.finish().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_browse_on_hello_ack_starts_poller_and_skips_foreign_stores() {
    let _clock = hold_paused_clock();

    // Foreign store: poller never starts.
    {
        let (root, descriptor) = crate::tests::scratch_descriptor("catalog-browse-foreign-ack");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .check_store_origin(Some("11111111111111111111111111111111"), 1)
            .unwrap();
        drop(store);
        let handler = std::sync::Arc::new(ProjectsHandler::with_runtime(
            "0123456789abcdef".into(),
            crate::unix_millis,
        ));
        let mut ack = crate::tests::hello_ack(&descriptor);
        ack.machine_id =
            Some(serde_json::from_value(json!("22222222222222222222222222222222")).unwrap());
        handler.on_hello_ack(&ack).await;
        assert!(handler.health.origin.is_foreign());
        assert!(handler.catalog_browse_task.lock().unwrap().is_none());
        real_time_bounded("foreign stop_store_tasks", {
            let handler = handler.clone();
            async move { crate::tests::stop_store_tasks(&handler).await }
        })
        .await;
        *handler.store.lock().unwrap() = None;
        drop(handler);
        std::fs::remove_dir_all(root).unwrap();
    }

    // Local store: poller starts from on_hello_ack and fetches after startup.
    {
        let (root, descriptor) = crate::tests::scratch_descriptor("catalog-browse-local-ack");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .catalog_registry_add_test(
                REGISTRY,
                &["@cortexkit".to_owned()],
                false,
                "registry-key-1",
                &"11".repeat(32),
                1,
            )
            .unwrap();
        drop(store);

        let fake = FakeRegistry::start().await;
        fake.serve(
            "/v1/browse?limit=50",
            ok_page(
                vec![wire_row("@cortexkit/skill-ack", "skill", "1.0.0")],
                None,
                None,
            ),
        );
        let fake_url = fake.url.clone();
        let handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), crate::unix_millis);
        handler
            .catalog_browse
            .set_client_factory(move |_url, _allowlist| {
                Ok(RegistryClient::loopback(
                    &fake_url,
                    std::slice::from_ref(&fake_url),
                    Limits::MODULE,
                ))
            });
        let handler = std::sync::Arc::new(handler);
        handler
            .on_hello_ack(&crate::tests::hello_ack(&descriptor))
            .await;
        assert!(handler.catalog_browse_task.lock().unwrap().is_some());

        advance_seconds_until("hello_ack startup browse pass", 30, || {
            handler.catalog_browse.finished() >= 1
        })
        .await;
        assert!(handler
            .with_store(|s| Ok(s.query_catalog_available(None, None, 10, "linux")?.ready))
            .unwrap());

        real_time_bounded("local stop_store_tasks", {
            let handler = handler.clone();
            async move { crate::tests::stop_store_tasks(&handler).await }
        })
        .await;
        assert!(handler.catalog_browse_task.lock().unwrap().is_none());
        *handler.store.lock().unwrap() = None;
        drop(handler);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn catalog_available_uses_install_platform_override_and_live_pins() {
    let (root, descriptor) = crate::tests::scratch_descriptor("catalog-available-platform");
    let store = RegistryStore::open(&descriptor).unwrap();
    let mut mac = pkg("@cortexkit/ability-mac", "ability", "1.0.0");
    mac.platforms_json = Some(r#"["macos"]"#.into());
    let mut linux = pkg("@cortexkit/ability-linux", "ability", "1.0.0");
    linux.platforms_json = Some(r#"["linux"]"#.into());
    store
        .replace_browse_snapshot(
            REGISTRY,
            crate::unix_millis(),
            &[BrowsePage {
                cursor: String::new(),
                etag: None,
                raw_json: "{}".into(),
            }],
            &[mac, linux],
        )
        .unwrap();

    let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), crate::unix_millis);
    handler.install_platform_override = Some("macos");
    install_store(
        &handler.store,
        &handler.health,
        &handler.catalog_sql,
        Ok(store),
    );
    handler.catalog_sql.wait().await;
    handler.route_admissions().insert(
        DIRECT_ROUTE,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );
    handler.route_admissions().insert(
        PRE_ROUTE,
        RouteAdmission::from_bind(Some(crate::tests::reserved("prefrontal")), None),
    );

    for route in [DIRECT_ROUTE, PRE_ROUTE] {
        let body =
            serde_json::to_vec(&json!({"method": AVAILABLE, "params": {"kinds":["ability"]}}))
                .unwrap();
        let HandlerOutcome::Response(bytes) = handler.handle_served_request(&body, route).await
        else {
            panic!("catalog.available refused route {route:?}");
        };
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["result"]["packages"].as_array().unwrap().len(), 1);
        assert_eq!(
            value["result"]["packages"][0]["name"],
            json!("@cortexkit/ability-mac")
        );
    }

    crate::tests::stop_store_tasks(&handler).await;
    *handler.store.lock().unwrap() = None;
    drop(handler);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn catalog_browse_cache_is_never_referenced_by_trust_or_install_code() {
    for (name, source) in [
        (
            "module catalog_install_target",
            include_str!("catalog_install_target.rs"),
        ),
        ("module catalog_trust", include_str!("catalog_trust.rs")),
        ("module catalog_ops", include_str!("catalog_ops.rs")),
        ("module catalog_agent", include_str!("catalog_agent.rs")),
        (
            "core catalog_install_target",
            include_str!("../../entorhinal-core/src/catalog_install_target.rs"),
        ),
        (
            "core catalog_trust",
            include_str!("../../entorhinal-core/src/catalog_trust.rs"),
        ),
        (
            "core catalog_agent",
            include_str!("../../entorhinal-core/src/catalog_agent.rs"),
        ),
    ] {
        assert!(
            !source.contains("catalog_browse"),
            "{name} must never read or reference the unsigned catalog_browse_* cache"
        );
    }
}

#[tokio::test]
async fn catalog_browse_parses_live_v1_browse_shape_and_excludes_base_memory_and_roles() {
    let f = fixture("catalog-browse-live-shape").await;
    // Matches the exact field names served by https://catalog.cortexkit.io/v1/browse.
    let live_page = json!({
        "schema": "ck-catalog-browse/v1",
        "packages": [
            {
                "name": "@cortexkit/flow-board-tidy",
                "kind": "flow",
                "latest_version": "9.0.4",
                "summary": "Reminds this Fonso about overdue and inactive work.",
                "title": "Board reminders",
                "first_party": true,
                "published_at": "2026-12-25T10:05:30Z"
            },
            {
                "name": "@cortexkit/memory-base",
                "kind": "memory-profile",
                "latest_version": "1.2.2",
                "summary": "Base memory profile.",
                "first_party": true,
                "published_at": "2026-12-18T21:13:45Z",
                "memory": { "role": "base", "serves": [] }
            },
            {
                "name": "@cortexkit/memory-swe",
                "kind": "memory-profile",
                "latest_version": "1.2.1",
                "summary": "Software engineering memory profile.",
                "first_party": true,
                "published_at": "2026-12-18T21:13:45Z",
                "memory": { "role": "project", "serves": ["@cortexkit/domain-software"] }
            },
            {
                "name": "@cortexkit/plugin-airtable",
                "kind": "plugin",
                "latest_version": "1.0.1",
                "summary": "Find and update records in Airtable.",
                "title": "Airtable",
                "icon": { "sha256": "d2509a0d", "url": "https://catalog.cortexkit.io/v1/connectors/icons/d2509a0d" },
                "first_party": true,
                "published_at": "2026-12-22T12:10:27Z",
                "plugin": { "tools": "from_server" }
            },
            {
                "name": "@cortexkit/role-reviewer",
                "kind": "role",
                "latest_version": "1.0.0",
                "summary": "Non-root role package.",
                "first_party": true
            }
        ]
    });
    f.fake.serve(
        "/v1/browse?limit=50",
        raw_reply(live_page.to_string(), "\"live-etag\""),
    );
    f.handler.catalog_browse.pass_once().await.unwrap();

    let all = f.call(PRE_ROUTE, json!({})).await.unwrap();
    let names: Vec<&str> = all["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec![
            "@cortexkit/flow-board-tidy",
            "@cortexkit/memory-swe",
            "@cortexkit/plugin-airtable",
        ]
    );
    assert_eq!(all["packages"][0]["version"], json!("9.0.4"));
    assert_eq!(all["packages"][1]["kind"], json!("memory-profile"));
    assert_eq!(all["packages"][1]["version"], json!("1.2.1"));

    // Non-root or non-canonical kind spellings are refused as invalid_request.
    for bad_kind in ["role", "memory", "agent-plugin"] {
        assert_eq!(
            f.call(PRE_ROUTE, json!({"kinds": [bad_kind]}))
                .await
                .unwrap_err(),
            "invalid_request",
            "kind {bad_kind} must be refused"
        );
    }

    // A row missing latest_version (even if it sends version) is rejected before replacing the cache.
    let bad_page = json!({
        "schema": "ck-catalog-browse/v1",
        "packages": [{
            "name": "@cortexkit/skill-bad",
            "kind": "skill",
            "version": "1.0.0",
            "summary": "Uses wrong upstream version field.",
            "first_party": true
        }]
    });
    assert!(parse_page(bad_page.to_string().as_bytes()).is_err());

    f.finish().await;
}
