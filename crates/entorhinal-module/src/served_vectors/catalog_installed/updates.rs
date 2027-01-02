use super::*;
use crate::{
    catalog_agent::tests::app_install::review_v2_tests::{flow_release, persona_release},
    catalog_agent::tests::install_target::replace_pins,
    catalog_agent::tests::TestCapabilities,
    catalog_consumer::ConsumerDiscovery,
    catalog_network::{Limits, RegistryClient},
    catalog_trust::{
        tests::{signed, vectors},
        CatalogTrust,
    },
    fake_registry::{FakeRegistry, Reply},
    log_client::{LogTransport, TransportError},
};
use entorhinal_catalog::{archive, sha256_hex};
use entorhinal_core::catalog_install_target::{InstallApprovalSource, InstallApprovalWrite};
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};

thread_local! {
    static CHECK_CLOCK: std::cell::Cell<i64> = const { std::cell::Cell::new(700) };
}

fn advance_check_floor() {
    CHECK_CLOCK.set(CHECK_CLOCK.get() + 600_000);
}

const REGISTRY: &str = "https://registry.example.invalid";
const CORTEXKIT: &str = "@cortexkit/maintained";
const THIRD_PARTY: &str = "@example/maintained";
const APPROVED: &str = "@example/approved-update";
const FALLBACK: &str = "@example/available-fallback";
const CONFLICT: &str = "@example/locked-conflict";
const KEEPER: &str = "@example/keeps-dependency";
const DEPENDENCY: &str = "@example/shared-dependency";
const NEW_DEPENDENCY: &str = "@example/new-dependency";
const TRANSITIVE: &str = "@example/brings-dependency";
const PERSONA: &str = "@example/persona-board";
const BOARD_FLOW: &str = "@example/flow-board";

struct Consumers;

#[async_trait::async_trait]
impl ConsumerDiscovery for Consumers {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(
            crate::fake_daemon::DaemonSnapshot::new(1, vec![], vec![]).catalog,
        ))
    }

    async fn open(&self, _: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        panic!("the update poll must not open a consumer route")
    }
}

struct Setup {
    fixture: Fixture,
    registry: FakeRegistry,
}

impl Setup {
    async fn new() -> Self {
        let mut fixture = Fixture::new("catalog-installed-updates").await;
        CHECK_CLOCK.set(700);
        fixture.handler.clock = || CHECK_CLOCK.get();
        let registry = FakeRegistry::start().await;
        registry.serve_vectors();
        registry.serve(
            "/v1/registry/defaults",
            Reply {
                status: 404,
                ..Reply::bytes(json!({"error":{"code":"defaults_unset"}}).to_string())
            },
        );
        let statements = vectors("statements");
        let publisher = &statements["keys"]["cortexkit_publish"][0];
        let cert = &statements["ck-key-cert/v1"]["cases"][0]["served"];
        for scope in ["cortexkit", "example"] {
            registry.serve(
                &format!("/v1/scopes/{scope}/status"),
                Reply::bytes(
                    json!({
                        "schema":"ck-status-feed/v1","scope":scope,"feed_seq":1,"records":[]
                    })
                    .to_string(),
                ),
            );
            registry.serve(
                &format!("/v1/scopes/{scope}/status?after=1"),
                Reply::bytes(
                    json!({
                        "schema":"ck-status-feed/v1","scope":scope,"feed_seq":1,"records":[]
                    })
                    .to_string(),
                ),
            );
        }
        registry.serve("/v1/scopes/cortexkit", Reply::bytes(json!({"scope":"cortexkit","keys":[{
            "public_key":publisher["public_key_hex"],"fingerprint":publisher["fingerprint"],
            "valid_from":cert["statement"]["valid_from"],"valid_until":cert["statement"]["valid_until"],
            "revocation":null,"rotation":null,"cert":cert,
        }]}).to_string()));
        fixture
            .handler
            .with_store(|store| {
                for scope in ["@cortexkit", "@example"] {
                    if let Some(url) = store.catalog_registry_for_scope(scope)? {
                        store.catalog_registry_remove(&url).unwrap();
                    }
                }
                store
                    .catalog_registry_add_test(
                        REGISTRY,
                        &["@cortexkit".into(), "@example".into()],
                        false,
                        "test-registry-1",
                        statements["keys"]["registry_status"][0]["public_key_hex"]
                            .as_str()
                            .unwrap(),
                        1,
                    )
                    .unwrap();
                Ok(())
            })
            .unwrap();
        let url = registry.url.clone();
        let root = statements["keys"]["root"]["public_key_hex"]
            .as_str()
            .unwrap()
            .to_owned();
        fixture.handler.catalog_agent.sources = Arc::new(move |store, scope| {
            let client = RegistryClient::loopback(&url, std::slice::from_ref(&url), Limits::MODULE);
            Ok(CatalogTrust::with_client(store, scope, client)?.with_test_root(root.clone()))
        });
        fixture.handler.catalog_agent.consumers = Arc::new(Consumers);
        fixture.handler.catalog_agent.capabilities = Arc::new(TestCapabilities);
        Self { fixture, registry }
    }

    fn store(&self) -> RegistryStore {
        self.fixture
            .handler
            .with_store(|store| Ok(store.clone()))
            .unwrap()
    }

    async fn poll(&self) {
        if let Err(code) = self.fixture.handler.catalog_poll_once().await {
            panic!(
                "poll failed: {code}; requests: {:?}",
                self.registry.calls.lock().unwrap()
            );
        }
        advance_check_floor();
    }

    async fn verify(&self, name: &str, version: &str, root: bool) -> CatalogPin {
        let scope = name.split_once('/').unwrap().0;
        let verified = (self.fixture.handler.catalog_agent.sources)(self.store(), scope)
            .unwrap()
            .verify_version(name, version)
            .await
            .unwrap();
        crate::catalog_install_target::package_pin(&verified, root).unwrap()
    }

    async fn record(&self, case: &str, records: &mut Vec<String>) -> Value {
        let before = self.registry.calls.lock().unwrap().len();
        let (record, reply) = self.fixture.record(METHOD, json!({})).await;
        assert_eq!(
            self.registry.calls.lock().unwrap().len(),
            before,
            "inventory must not fetch"
        );
        // The published update-available sample predates completion status.
        let preserved = record
            .rsplit_once(",\"updates\":")
            .map(|(before, _)| format!("{before}}}}}}}"));
        let exchange = preserved
            .as_deref()
            .unwrap_or(&record)
            .trim_start()
            .strip_prefix('{')
            .unwrap();
        records.push(format!("  {{\"case\":{case:?},{exchange}"));
        reply["result"]["packages"].clone()
    }
}

fn listing(registry: &FakeRegistry, name: &str, entries: &[Value]) {
    registry.serve(
        &format!("/v1/packages/{}", &name[1..]),
        Reply::bytes(json!({"name":name,"versions":entries}).to_string()),
    );
}

fn release(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    dep: Option<(&str, &str)>,
    withdrawn: bool,
) -> Value {
    let requires: Vec<_> = dep.into_iter().collect();
    let skills: Vec<_> = requires.iter().map(|(dep, _)| *dep).collect();
    release_requiring(registry, name, version, &requires, &skills, withdrawn)
}

/// A release that requires `requires` and names `skills` (a subset of them)
/// in its body. A release without requirements is a skill, otherwise a plugin.
fn release_requiring(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    requires: &[(&str, &str)],
    skills: &[&str],
    withdrawn: bool,
) -> Value {
    let records = vectors("record");
    let statements = vectors("statements");
    let publisher = if name.starts_with("@cortexkit/") {
        &statements["keys"]["cortexkit_publish"][0]
    } else {
        &records["keys"]["trusted"]
    };
    let status_key = &statements["keys"]["registry_status"][0];
    let template = &records["packages"]["skill"];
    let mut manifest: Value =
        serde_json::from_str(template["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(name);
    manifest["version"] = json!(version);
    manifest["requires"]["capabilities"] = json!([]);
    manifest["body"]["scripts"] = json!([]);
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| file["path"] == "SKILL.md");
    if !requires.is_empty() {
        manifest["kind"] = json!("plugin");
        manifest["body"] = json!({"skills":skills,"flows":[]});
        manifest["requires"]["packages"] = requires
            .iter()
            .map(|(dep, range)| ((*dep).to_owned(), json!(range)))
            .collect::<serde_json::Map<_, _>>()
            .into();
    }
    let manifest = manifest.to_string();
    let skill = template["members"][1]["content"].as_str().unwrap();
    let bytes = archive::write(&[
        archive::Member::regular("ck.json", manifest.as_bytes()),
        archive::Member::regular("SKILL.md", skill.as_bytes()),
    ])
    .unwrap();
    let mut record = records["valid"][0]["record"].clone();
    record["name"] = json!(name);
    record["version"] = json!(version);
    record["public_key"] = publisher["public_key_hex"].clone();
    record["manifest_sha256"] = json!(sha256_hex(&manifest));
    record["archive_sha256"] = json!(sha256_hex(&bytes));
    record["archive_bytes"] = json!(bytes.len());
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["version"] = json!(version);
    status["publisher_key"] =
        json!(entorhinal_catalog::key_fingerprint(record["public_key"].as_str().unwrap()).unwrap());
    status["archive_sha256"] = record["archive_sha256"].clone();
    if withdrawn {
        status["state"] = json!("withdrawn");
        status["reason"] = json!("publisher withdrew this version");
    }
    registry.serve(
        &format!("/v1/packages/{}/{version}/ck.json", &name[1..]),
        Reply::bytes(manifest),
    );
    registry.serve(
        &format!(
            "/v1/archives/{}",
            record["archive_sha256"].as_str().unwrap()
        ),
        Reply::bytes(bytes),
    );
    let signature = signed(record.clone(), publisher)["signature"].clone();
    json!({"version":version,"record":record,"signature":signature,"status":signed(status,status_key)})
}

fn row<'a>(rows: &'a Value, name: &str) -> &'a Value {
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .unwrap()
}

#[tokio::test]
async fn catalog_installed_update_check_manual_vectors() {
    let f = Setup::new().await;
    let r = &f.registry;
    let old = release(r, CORTEXKIT, "1.0.0", None, false);
    let new = release(r, CORTEXKIT, "2.0.0", None, false);
    let first = [old.clone(), new];
    listing(r, CORTEXKIT, &first);
    let root = f.verify(CORTEXKIT, "1.0.0", true).await;
    let extra = release(r, KEEPER, "1.0.0", None, false);
    listing(r, KEEPER, &[extra]);
    let extra = f.verify(KEEPER, "1.0.0", true).await;
    replace_pins(&f.store(), vec![root.clone()], "before-check");

    let entered = Arc::new(tokio::sync::Notify::new());
    let release_response = Arc::new(tokio::sync::Notify::new());
    r.serve(
        "/v1/packages/cortexkit/maintained",
        Reply {
            entered: Some(entered.clone()),
            release: Some(release_response.clone()),
            ..Reply::bytes(json!({"name":CORTEXKIT,"versions":first}).to_string())
        },
    );
    let app = check_route(&f, 910, crate::tests::app_stamp()).await;
    let phone = check_route(&f, 911, crate::tests::phone_stamp(None)).await;
    let agent = check_route(
        &f,
        912,
        crate::tests::phone_stamp(Some(subc_protocol::scope::RemoteClaim::agent(HEAD))),
    )
    .await;
    let mut records = Vec::new();
    let result = check_inventory(&f, &mut records, "never-checked").await;
    assert!(result.get("updates").is_none());
    let (record, result) = check_request(&f, agent, "agent-refused", "phone", Some(HEAD)).await;
    assert_eq!(result["code"], "caller_forbidden");
    records.push(record);
    let flow = check_route(
        &f,
        913,
        crate::tests::phone_stamp(Some(subc_protocol::scope::RemoteClaim::flow(
            "remote-flow",
            1,
            "install",
            "a".repeat(64),
        ))),
    )
    .await;
    let refused = f
        .fixture
        .outcome(flow, crate::catalog_poll::CHECK_UPDATES, json!({}))
        .await;
    assert_eq!(refusal(refused)["code"], "caller_forbidden");
    let malformed = f
        .fixture
        .outcome(
            app,
            crate::catalog_poll::CHECK_UPDATES,
            json!({"force":true}),
        )
        .await;
    assert_eq!(refusal(malformed)["code"], "invalid_request");

    f.fixture.handler.start_catalog_poll_on_manual_check().await;
    r.calls.lock().unwrap().clear();
    let watch = crate::watches::CATALOG_INSTALLED;
    let request = json!({"method":watch,"params":{}}).to_string();
    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = readiness::WatchSink {
        notices,
        cancel: Default::default(),
    };
    let stream = f
        .fixture
        .handler
        .serve_watch(&sink, request.as_bytes(), phone);
    let client = async {
        let initial = received.recv().await.unwrap();
        let (record, reply) = check_request(&f, app, "started", "app", None).await;
        records.push(record);
        assert_eq!(reply, json!({"result":{"state":"started"}}));
        entered.notified().await;
        let (record, reply) = check_request(&f, phone, "running", "phone", None).await;
        records.push(record);
        assert_eq!(
            reply,
            json!({"result":{"state":"running","started_at_ms":700}})
        );
        let classified = &f.fixture.handler.catalog_update_checks.automatic_done;
        let first = classified.notified();
        tokio::pin!(first);
        first.as_mut().enable();
        release_response.notify_one();
        let done = received.recv().await.unwrap();
        first.await;
        let result = check_inventory(&f, &mut records, "complete-with-offer").await;
        assert_eq!(
            result["updates"],
            json!({"checked_at_ms":700,"complete":true})
        );
        assert_eq!(
            row(&result["packages"], CORTEXKIT)["update"]["version"],
            "2.0.0"
        );
        let (record, reply) = check_request(&f, phone, "recent", "phone", None).await;
        records.push(record);
        assert_eq!(
            reply,
            json!({"result":{"state":"recent","checked_at_ms":700}})
        );
        assert!(r.calls.lock().unwrap().iter().all(|path| {
            !path.starts_with("/v1/registry/defaults")
                && !path.contains("/status?")
                && !path.ends_with("/status")
        }));
        assert_eq!(
            r.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|path| path.as_str() == "/v1/packages/cortexkit/maintained")
                .count(),
            1
        );

        sink.cancel.notify_one();
        [initial, done]
    };
    let (outcome, frames) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::join!(stream, client)
    })
    .await
    .expect("the manual check must finish and wake the installed watch");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    f.fixture.handler.stop_catalog_poll().await;

    listing(r, CORTEXKIT, &[old]);
    replace_pins(
        &f.store(),
        vec![root.clone(), extra],
        "add-root-after-check",
    );
    let result = check_inventory(&f, &mut records, "root-added-after-check").await;
    assert_eq!(
        result["updates"],
        json!({"checked_at_ms":700,"complete":false})
    );
    assert!(row(&result["packages"], KEEPER).get("update").is_none());
    assert_eq!(
        f.fixture
            .success(DIRECT, crate::catalog_poll::CHECK_UPDATES, json!({}))
            .await["state"],
        "recent"
    );
    // Test the unchecked-package check at the ten-minute cooldown boundary
    // without racing a timer against earlier watch notices and the blocking pool.
    assert!(f
        .fixture
        .handler
        .catalog_poll_unchecked_once()
        .await
        .unwrap()
        .is_some());
    advance_check_floor();
    f.fixture
        .handler
        .catalog_poll_unchecked_once()
        .await
        .unwrap();
    let result = check_inventory(&f, &mut records, "complete-no-offer").await;
    assert_eq!(
        result["updates"],
        json!({"checked_at_ms":600_700,"complete":true})
    );
    assert!(result["packages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("update").is_none()));

    let notices = frames
        .iter()
        .map(|bytes| std::str::from_utf8(bytes).unwrap())
        .enumerate()
        .map(|(seq, notice)| {
            let body: Value = serde_json::from_str(notice).unwrap();
            assert_eq!(
                body,
                json!({"kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}})
            );
            format!("{{\"type\":\"StreamData\",\"body\":{notice}}}")
        })
        .collect::<Vec<_>>()
        .join(",");
    records.push(format!(
        "  {{\"case\":\"manual-watch\",\"op\":{watch:?},\"request\":{{}},\"audience\":\"phone\",\"principal\":{{\"kind\":\"reserved\",\"moduleId\":\"callosum\"}},\"frames\":[{notices}]}}"
    ));

    record_incomplete_check(&f, &mut records, root).await;
    published_file(DIRECTORY, "update-check.json", records);
    write_sums();
}

async fn check_route(f: &Setup, id: u16, stamp: subc_protocol::scope::ScopeStamp) -> RouteKey {
    let handle = RouteHandle::detached(id, 1);
    f.fixture
        .handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("fed-device:012345", "peer"),
            )
            .with_principal(reserved("callosum"))
            .with_scope(stamp),
        )
        .await;
    crate::route_key(&handle)
}

async fn check_request(
    f: &Setup,
    route: RouteKey,
    case: &str,
    audience: &str,
    agent: Option<&str>,
) -> (String, Value) {
    let op = crate::catalog_poll::CHECK_UPDATES;
    let reply = match f.fixture.outcome(route, op, json!({})).await {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        refused => refusal(refused).to_string(),
    };
    let principal = json!({"kind":"reserved","moduleId":"callosum"});
    let agent = agent.map_or_else(String::new, |agent| format!(",\"agent_id\":{agent:?}"));
    let record = format!(
        "  {{\"case\":{case:?},\"op\":{op:?},\"request\":{{}},\"audience\":{audience:?},\"principal\":{principal}{agent},\"reply\":{reply}}}"
    );
    (record, serde_json::from_str(&reply).unwrap())
}

async fn check_inventory(f: &Setup, records: &mut Vec<String>, case: &str) -> Value {
    let before = f.registry.calls.lock().unwrap().len();
    let (record, reply) = f.fixture.record(METHOD, json!({})).await;
    assert_eq!(f.registry.calls.lock().unwrap().len(), before);
    let exchange = record.trim_start().strip_prefix('{').unwrap();
    records.push(format!("  {{\"case\":{case:?},{exchange}"));
    reply["result"].clone()
}

async fn record_incomplete_check(f: &Setup, records: &mut Vec<String>, root: CatalogPin) {
    const PARTNER_REGISTRY: &str = "https://partner.example.invalid";
    const UNMAPPED_REGISTRY: &str = "https://retired.example.invalid";
    const UNMAPPED: &str = "@retired/unmapped";
    const MISSING_DEPENDENCY: &str = "@partner/missing";
    let r = &f.registry;
    r.calls.lock().unwrap().clear();
    f.fixture.handler.catalog_poll_once().await.unwrap();
    assert!(
        !r.calls
            .lock()
            .unwrap()
            .iter()
            .any(|path| path.starts_with("/v1/packages/")),
        "the hourly pass must respect a recent check"
    );

    let store = f.store();
    let keys = vectors("statements");
    let status_key = keys["keys"]["registry_status"][0]["public_key_hex"]
        .as_str()
        .unwrap();
    for (registry, scope) in [
        (PARTNER_REGISTRY, "@partner"),
        (UNMAPPED_REGISTRY, "@retired"),
    ] {
        store
            .catalog_registry_add_test(
                registry,
                &[scope.into()],
                false,
                "test-registry-1",
                status_key,
                1,
            )
            .unwrap();
    }
    let mut retired_keys: Value =
        serde_json::from_slice(&r.replies.lock().unwrap()["/v1/scopes/example"].body).unwrap();
    retired_keys["scope"] = json!("retired");
    r.serve("/v1/scopes/retired", Reply::bytes(retired_keys.to_string()));
    listing(r, CORTEXKIT, &[release(r, CORTEXKIT, "2.0.0", None, false)]);
    let mut pins = vec![root];
    for name in [THIRD_PARTY, FALLBACK, TRANSITIVE, UNMAPPED] {
        let dependency = (name == TRANSITIVE).then_some((THIRD_PARTY, "=1.0.0"));
        listing(r, name, &[release(r, name, "1.0.0", dependency, false)]);
        pins.push(f.verify(name, "1.0.0", true).await);
    }
    let versions: Vec<_> = (2..=18)
        .map(|major| release(r, FALLBACK, &format!("{major}.0.0"), None, major > 2))
        .collect();
    listing(r, FALLBACK, &versions);
    let mut invalid = release(r, THIRD_PARTY, "2.0.0", None, false);
    invalid["signature"] = json!("0".repeat(128));
    listing(r, THIRD_PARTY, &[invalid]);
    listing(
        r,
        TRANSITIVE,
        &[release(
            r,
            TRANSITIVE,
            "2.0.0",
            Some((MISSING_DEPENDENCY, "=2.0.0")),
            false,
        )],
    );
    r.serve(
        "/v1/packages/partner/missing",
        Reply {
            status: 503,
            ..Reply::bytes("")
        },
    );
    replace_pins(&f.store(), pins, "incomplete-check");
    // Model an installed root without a mapping, keeping the already verified
    // local manifest and the registry's retained trust history.
    rusqlite::Connection::open(store.store_folder().join("store.db"))
        .unwrap()
        .execute("DELETE FROM catalog_scope_map WHERE scope='@retired'", [])
        .unwrap();
    advance_check_floor();
    assert!(f.fixture.handler.catalog_poll_once().await.is_err());
    let result = check_inventory(f, records, "incomplete-with-offer").await;
    assert_eq!(
        result["updates"],
        json!({
            "checked_at_ms":1_200_700,
            "complete":false,
            "failed":[
                {"registry":PARTNER_REGISTRY,"reason":"unreachable"},
                {"registry":REGISTRY,"reason":"invalid"},
                {"registry":REGISTRY,"reason":"bounded"},
                {"scope":"@retired","reason":"not_mapped"},
            ],
        })
    );
    assert_eq!(
        row(&result["packages"], CORTEXKIT)["update"]["version"],
        "2.0.0"
    );
    for name in [THIRD_PARTY, FALLBACK, TRANSITIVE, UNMAPPED] {
        assert!(row(&result["packages"], name).get("update").is_none());
    }
}

pub(super) async fn record_update_available() {
    let f = Setup::new().await;
    let registry = &f.registry;
    let mut pins = Vec::new();
    for (name, root, old_dep, new_dep) in [
        (CORTEXKIT, true, None, None),
        (THIRD_PARTY, true, None, None),
        (APPROVED, true, None, None),
        (FALLBACK, true, None, None),
        (
            CONFLICT,
            true,
            Some((DEPENDENCY, "=1.0.0")),
            Some((DEPENDENCY, "=2.0.0")),
        ),
        (KEEPER, true, Some((DEPENDENCY, "=1.0.0")), None),
        (DEPENDENCY, false, None, None),
        (
            TRANSITIVE,
            true,
            Some((DEPENDENCY, "=1.0.0")),
            Some((NEW_DEPENDENCY, "=2.0.0")),
        ),
    ] {
        let mut entries = vec![release(registry, name, "1.0.0", old_dep, false)];
        if name != KEEPER {
            entries.push(release(registry, name, "2.0.0", new_dep, false));
        }
        if name == FALLBACK {
            entries.push(release(registry, name, "3.0.0", None, true));
        }
        listing(registry, name, &entries);
        pins.push(f.verify(name, "1.0.0", root).await);
    }
    listing(
        registry,
        NEW_DEPENDENCY,
        &[release(registry, NEW_DEPENDENCY, "2.0.0", None, false)],
    );
    let approved = f.verify(APPROVED, "2.0.0", true).await;
    let store = f.store();
    replace_pins(
        &store,
        vec![approved.clone()],
        "approved-original-selection",
    );
    store
        .catalog_record_local_install_approval(
            &InstallApprovalWrite {
                source: InstallApprovalSource::ComputerPrompt,
                packages: vec![approved],
                review: None,
                tool_request: None,
            },
            &store.catalog_install_selection().unwrap().digest().unwrap(),
            &Value::Null,
            700,
        )
        .unwrap();
    replace_pins(&store, pins, "update-sample-selection");

    let mut records = Vec::new();
    let initial = f.record("before-poll", &mut records).await;
    assert!(row(&initial, CORTEXKIT).get("update").is_none());
    let watch = crate::watches::CATALOG_INSTALLED;
    let request = json!({"method":watch,"params":{}}).to_string();
    let (notices, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sink = readiness::WatchSink {
        notices,
        cancel: Default::default(),
    };
    let watch_stream = f
        .fixture
        .handler
        .serve_watch(&sink, request.as_bytes(), READER);
    let client = async {
        let mut frames = vec![received.recv().await.unwrap()];
        f.poll().await;
        frames.push(received.recv().await.unwrap());
        let rows = f.record("verified-updates", &mut records).await;
        assert_eq!(row(&rows, CORTEXKIT)["selected"], true);
        assert_eq!(row(&rows, CORTEXKIT)["update"]["version"], "2.0.0");
        assert!(row(&rows, CORTEXKIT)["update"]
            .get("approval_here")
            .is_none());
        assert_eq!(row(&rows, THIRD_PARTY)["update"]["version"], "2.0.0");
        assert_eq!(row(&rows, THIRD_PARTY)["update"]["approval_here"], "needed");
        assert_eq!(row(&rows, APPROVED)["update"]["version"], "2.0.0");
        assert!(row(&rows, APPROVED)["update"]
            .get("approval_here")
            .is_none());
        assert_eq!(row(&rows, FALLBACK)["update"]["version"], "2.0.0");
        assert_eq!(row(&rows, TRANSITIVE)["update"]["version"], "2.0.0");
        assert!(row(&rows, CONFLICT).get("update").is_none());
        assert!(row(&rows, DEPENDENCY).get("selected").is_none());
        assert!(row(&rows, DEPENDENCY).get("update").is_none());

        listing(
            registry,
            THIRD_PARTY,
            &[release(registry, THIRD_PARTY, "3.0.0", None, false)],
        );
        f.poll().await;
        frames.push(received.recv().await.unwrap());
        let rows = f.record("newer-release", &mut records).await;
        assert_eq!(row(&rows, THIRD_PARTY)["update"]["version"], "3.0.0");

        registry.serve(
            "/v1/packages/example/maintained",
            Reply {
                status: 503,
                ..Reply::bytes("")
            },
        );
        assert!(f.fixture.handler.catalog_poll_once().await.is_err());
        frames.push(received.recv().await.unwrap());
        let rows = f.record("registry-unreadable", &mut records).await;
        assert!(row(&rows, THIRD_PARTY).get("update").is_none());
        assert_eq!(row(&rows, CORTEXKIT)["update"]["version"], "2.0.0");
        sink.cancel.notify_one();
        frames
    };
    let (outcome, frames) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::join!(watch_stream, client)
    })
    .await
    .expect("the inventory watch must notice updates appearing, changing and disappearing");
    assert!(matches!(outcome, HandlerOutcome::Streamed));
    let notices = frames
        .iter()
        .map(|bytes| std::str::from_utf8(bytes).unwrap())
        .enumerate()
        .map(|(seq, notice)| {
            assert_eq!(
                serde_json::from_str::<Value>(notice).unwrap(),
                json!({"kind":"resync","cursor":{"incarnation":INCARNATION,"seq":seq}})
            );
            format!("{{\"type\":\"StreamData\",\"body\":{notice}}}")
        })
        .collect::<Vec<_>>()
        .join(",");
    records.push(format!(
        "  {{\"op\":{watch:?},\"request\":{{}},\"principal\":{{\"kind\":\"reserved\",\"moduleId\":{READER_MODULE:?}}},\"frames\":[{notices}]}}"
    ));
    published_file(DIRECTORY, "update-available.json", records);
}

#[tokio::test]
async fn catalog_installed_dependency_update_offers_patch_but_not_major() {
    let f = Setup::new().await;
    let r = &f.registry;
    let old = flow_release(r, BOARD_FLOW, "1.0.0", "flow.js", b"return 1;", None);
    let patch = flow_release(r, BOARD_FLOW, "1.0.1", "flow.js", b"return 2;", None);
    let major = flow_release(r, BOARD_FLOW, "2.0.0", "flow.js", b"return 3;", None);
    listing(r, BOARD_FLOW, &[old.clone(), patch, major.clone()]);
    listing(
        r,
        PERSONA,
        &[persona_release(
            r,
            PERSONA,
            "1.0.0",
            &[(BOARD_FLOW, "^1.0.0")],
            None,
        )],
    );
    replace_pins(
        &f.store(),
        vec![
            f.verify(PERSONA, "1.0.0", true).await,
            f.verify(BOARD_FLOW, "1.0.0", false).await,
        ],
        "persona-with-flow",
    );

    let mut records = Vec::new();
    f.poll().await;
    let inventory = check_inventory(&f, &mut records, "flow-patch-fits").await;
    assert_eq!(inventory["updates"]["complete"], true);
    let rows = &inventory["packages"];
    assert_eq!(row(rows, PERSONA)["selected"], true);
    assert!(row(rows, PERSONA).get("update").is_none());
    assert!(row(rows, BOARD_FLOW).get("selected").is_none());
    assert_eq!(row(rows, BOARD_FLOW)["update"]["version"], "1.0.1");
    assert_eq!(row(rows, BOARD_FLOW)["update"]["approval_here"], "needed");

    listing(r, BOARD_FLOW, &[old, major]);
    f.poll().await;
    let inventory = check_inventory(&f, &mut records, "flow-major-excluded").await;
    assert_eq!(inventory["updates"]["complete"], true);
    assert!(row(&inventory["packages"], BOARD_FLOW)
        .get("update")
        .is_none());
    published_file(DIRECTORY, "dependency-updates.json", records);
    write_sums();
}

#[tokio::test]
async fn catalog_installed_dependency_update_checks_both_persona_ranges() {
    const OTHER: &str = "@example/persona-other";
    let f = Setup::new().await;
    let r = &f.registry;
    let old = flow_release(r, BOARD_FLOW, "1.0.0", "flow.js", b"return 1;", None);
    let patch = flow_release(r, BOARD_FLOW, "1.0.1", "flow.js", b"return 2;", None);
    listing(r, BOARD_FLOW, &[old, patch]);
    listing(
        r,
        PERSONA,
        &[persona_release(
            r,
            PERSONA,
            "1.0.0",
            &[(BOARD_FLOW, "^1.0.0")],
            None,
        )],
    );
    listing(
        r,
        OTHER,
        &[
            persona_release(r, OTHER, "1.0.0", &[(BOARD_FLOW, "=1.0.0")], None),
            persona_release(r, OTHER, "2.0.0", &[(BOARD_FLOW, "^1.0.0")], None),
        ],
    );
    let pins = vec![
        f.verify(PERSONA, "1.0.0", true).await,
        f.verify(BOARD_FLOW, "1.0.0", false).await,
    ];
    for (version, offered) in [("2.0.0", true), ("1.0.0", false)] {
        let mut closure = pins.clone();
        closure.push(f.verify(OTHER, version, true).await);
        replace_pins(&f.store(), closure, version);
        f.poll().await;
        let (_, inventory) = f.fixture.record(METHOD, json!({})).await;
        assert_eq!(inventory["result"]["updates"]["complete"], true);
        let rows = &inventory["result"]["packages"];
        assert_eq!(
            row(rows, BOARD_FLOW).get("update").is_some(),
            offered,
            "{rows}"
        );
    }
}

#[tokio::test]
async fn catalog_installed_update_rechecks_the_current_lock_without_fetching() {
    let f = Setup::new().await;
    let r = &f.registry;
    listing(
        r,
        CONFLICT,
        &[
            release(r, CONFLICT, "1.0.0", Some((DEPENDENCY, "=1.0.0")), false),
            release(r, CONFLICT, "2.0.0", Some((DEPENDENCY, "=2.0.0")), false),
        ],
    );
    listing(
        r,
        KEEPER,
        &[release(
            r,
            KEEPER,
            "1.0.0",
            Some((DEPENDENCY, "=1.0.0")),
            false,
        )],
    );
    listing(
        r,
        DEPENDENCY,
        &[
            release(r, DEPENDENCY, "1.0.0", None, false),
            release(r, DEPENDENCY, "2.0.0", None, false),
        ],
    );
    let target = f.verify(CONFLICT, "1.0.0", true).await;
    let keeper = f.verify(KEEPER, "1.0.0", true).await;
    let dependency = f.verify(DEPENDENCY, "1.0.0", false).await;
    replace_pins(
        &f.store(),
        vec![target.clone(), dependency.clone()],
        "initial-root",
    );
    f.poll().await;
    let rows = f.record("before-lock-change", &mut vec![]).await;
    assert_eq!(row(&rows, CONFLICT)["update"]["version"], "2.0.0");
    replace_pins(
        &f.store(),
        vec![target.clone(), keeper, dependency.clone()],
        "pin-dependency-from-other-root",
    );
    let rows = f.record("after-lock-change", &mut vec![]).await;
    assert!(row(&rows, CONFLICT).get("update").is_none());

    f.poll().await;
    replace_pins(&f.store(), vec![target, dependency], "free-dependency");
    let rows = f
        .record("after-removing-the-lock-conflict", &mut vec![])
        .await;
    assert_eq!(row(&rows, CONFLICT)["update"]["version"], "2.0.0");
}

#[tokio::test]
async fn catalog_installed_update_moves_a_shared_dependency_but_not_another_root() {
    const BASE: &str = "@example/persona-session";
    const CHAT: &str = "@example/persona-session-chat";
    const CODE: &str = "@example/persona-session-code";
    const WEB: &str = "@example/persona-session-code-web";
    let f = Setup::new().await;
    let r = &f.registry;
    listing(
        r,
        BASE,
        &[
            release(r, BASE, "1.0.0", None, false),
            release(r, BASE, "1.0.1", None, false),
        ],
    );
    // Each 1.0.1 requires `^1.0.1` of the packages its 1.0.0 required.
    for (name, requires) in [
        (CHAT, &[BASE][..]),
        (CODE, &[BASE][..]),
        (WEB, &[BASE, CODE][..]),
    ] {
        let releases: Vec<_> = [("1.0.0", "^1.0.0"), ("1.0.1", "^1.0.1")]
            .into_iter()
            .map(|(version, range)| {
                let requires: Vec<_> = requires.iter().map(|dep| (*dep, range)).collect();
                release_requiring(r, name, version, &requires, &[BASE], false)
            })
            .collect();
        listing(r, name, &releases);
    }
    let mut pins = vec![f.verify(BASE, "1.0.0", false).await];
    for name in [CHAT, CODE, WEB] {
        pins.push(f.verify(name, "1.0.0", true).await);
    }
    replace_pins(&f.store(), pins, "sessions-installed");
    f.poll().await;
    let rows = f.record("sessions-installed", &mut vec![]).await;
    assert_eq!(row(&rows, CHAT)["update"]["version"], "1.0.1");
    assert_eq!(row(&rows, CODE)["update"]["version"], "1.0.1");
    // The web release needs code 1.0.1, and code is a selected root.
    assert!(row(&rows, WEB).get("update").is_none());
    assert_eq!(row(&rows, BASE)["update"]["version"], "1.0.1");

    let pins = vec![
        f.verify(BASE, "1.0.1", false).await,
        f.verify(CHAT, "1.0.0", true).await,
        f.verify(CODE, "1.0.1", true).await,
        f.verify(WEB, "1.0.0", true).await,
    ];
    replace_pins(&f.store(), pins, "code-updated");
    f.poll().await;
    let rows = f.record("code-updated", &mut vec![]).await;
    assert_eq!(row(&rows, WEB)["update"]["version"], "1.0.1");
    assert_eq!(row(&rows, CHAT)["update"]["version"], "1.0.1");
    assert!(row(&rows, CODE).get("update").is_none());
}

#[tokio::test]
async fn catalog_installed_update_prereleases_must_match_the_selected_version_line() {
    let f = Setup::new().await;
    let r = &f.registry;
    listing(
        r,
        THIRD_PARTY,
        &[
            release(r, THIRD_PARTY, "1.0.0-beta.1", None, false),
            release(r, THIRD_PARTY, "2.0.0-beta.1", None, false),
            release(r, THIRD_PARTY, "1.0.0-beta.2", None, false),
        ],
    );
    let preview = f.verify(THIRD_PARTY, "1.0.0-beta.1", true).await;
    replace_pins(&f.store(), vec![preview], "prerelease-selected");
    f.poll().await;
    let rows = f.record("same-line", &mut vec![]).await;
    assert_eq!(row(&rows, THIRD_PARTY)["update"]["version"], "1.0.0-beta.2");

    listing(
        r,
        THIRD_PARTY,
        &[
            release(r, THIRD_PARTY, "2.0.0-beta.1", None, false),
            release(r, THIRD_PARTY, "1.0.0", None, false),
        ],
    );
    f.poll().await;
    let rows = f.record("stable-preferred", &mut vec![]).await;
    assert_eq!(row(&rows, THIRD_PARTY)["update"]["version"], "1.0.0");
    let stable = f.verify(THIRD_PARTY, "1.0.0", true).await;
    replace_pins(&f.store(), vec![stable], "stable-selected");
    f.poll().await;
    let rows = f.record("no-prerelease-for-stable", &mut vec![]).await;
    assert!(row(&rows, THIRD_PARTY).get("update").is_none());
}

#[tokio::test]
async fn catalog_installed_update_invalid_signature_clears_the_offer() {
    let f = Setup::new().await;
    let r = &f.registry;
    let older = release(r, THIRD_PARTY, "1.0.0", None, false);
    let newer = release(r, THIRD_PARTY, "2.0.0", None, false);
    listing(r, THIRD_PARTY, &[older, newer.clone()]);
    let installed = f.verify(THIRD_PARTY, "1.0.0", true).await;
    replace_pins(&f.store(), vec![installed], "verified-install");
    f.poll().await;
    let rows = f.record("verified", &mut vec![]).await;
    assert_eq!(row(&rows, THIRD_PARTY)["update"]["version"], "2.0.0");
    let mut bad = release(r, THIRD_PARTY, "3.0.0", None, false);
    bad["signature"] = json!("0".repeat(128));
    listing(r, THIRD_PARTY, &[newer, bad]);
    assert_eq!(
        f.fixture.handler.catalog_poll_once().await.unwrap_err(),
        "signature_invalid"
    );
    let rows = f.record("unverified-listing", &mut vec![]).await;
    assert!(row(&rows, THIRD_PARTY).get("update").is_none());
}

#[tokio::test]
async fn catalog_installed_update_skips_a_revoked_release() {
    let f = Setup::new().await;
    let r = &f.registry;
    let mut revoked = release(r, THIRD_PARTY, "3.0.0", None, false);
    let mut status = revoked["status"]["record"].clone();
    status["state"] = json!("revoked");
    status["reason"] = json!("publisher key was compromised");
    status["compromise_from"] = status["published_at"].clone();
    revoked["status"] = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    listing(
        r,
        THIRD_PARTY,
        &[
            release(r, THIRD_PARTY, "1.0.0", None, false),
            release(r, THIRD_PARTY, "2.0.0", None, false),
            revoked,
        ],
    );
    let installed = f.verify(THIRD_PARTY, "1.0.0", true).await;
    replace_pins(&f.store(), vec![installed], "verified-install");
    f.poll().await;
    let rows = f.record("revoked-newer-release", &mut vec![]).await;
    assert_eq!(row(&rows, THIRD_PARTY)["update"]["version"], "2.0.0");
}

#[tokio::test]
async fn catalog_installed_update_does_not_exceed_the_version_bound() {
    let f = Setup::new().await;
    let r = &f.registry;
    let versions: Vec<_> = (1..=18)
        .map(|major| release(r, THIRD_PARTY, &format!("{major}.0.0"), None, major > 2))
        .collect();
    listing(r, THIRD_PARTY, &versions);
    let installed = f.verify(THIRD_PARTY, "1.0.0", true).await;
    replace_pins(&f.store(), vec![installed], "bound-root");
    r.calls.lock().unwrap().clear();
    f.poll().await;
    let rows = f.record("unproved", &mut vec![]).await;
    assert!(row(&rows, THIRD_PARTY).get("update").is_none());
    assert!(!r
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|path| path == "/v1/packages/example/maintained/2.0.0/ck.json"));
}

/// Withdraws an already verified release and saves its new status.
async fn withdraw_held(f: &Setup, name: &str, mut entry: Value) {
    let mut status = entry["status"]["record"].clone();
    status["state"] = json!("withdrawn");
    status["reason"] = json!("publisher withdrew this version");
    status["sequence"] = json!(status["sequence"].as_u64().unwrap() + 1);
    entry["status"] = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    listing(&f.registry, name, &[entry]);
    let pin = f.verify(name, "1.0.0", false).await;
    assert_eq!(
        f.store().catalog_pin_statuses(&[pin]).unwrap()[0]["state"],
        "withdrawn"
    );
}

#[tokio::test]
async fn catalog_updates_withdrawn_offer_clears_automatic_time_before_refresh() {
    use entorhinal_core::catalog_auto_updates::Verdict;

    let f = Setup::new().await;
    let r = &f.registry;
    let old = release(r, THIRD_PARTY, "1.0.0", None, false);
    let fallback = release(r, THIRD_PARTY, "1.1.0", None, false);
    let mut newest = release(r, THIRD_PARTY, "1.2.0", None, false);
    listing(
        r,
        THIRD_PARTY,
        &[old.clone(), fallback.clone(), newest.clone()],
    );
    let installed = f.verify(THIRD_PARTY, "1.0.0", true).await;
    let store = f.store();
    replace_pins(&store, vec![installed], "withdrawn-offer");
    f.poll().await;
    let offer = store
        .catalog_auto_update_offer(THIRD_PARTY)
        .unwrap()
        .unwrap();
    assert_eq!(offer.pin.version, "1.2.0");
    let verdict = Verdict {
        automatic_after_ms: Some(100_000),
        ..Verdict::default()
    };
    store
        .catalog_save_auto_update_verdict(&offer, verdict)
        .unwrap();
    let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
    let cached = || {
        db.query_row(
            "SELECT count(*) FROM catalog_auto_update_offer WHERE package=?1",
            [THIRD_PARTY],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(cached(), 1);

    let mut status = newest["status"]["record"].clone();
    status["state"] = json!("withdrawn");
    status["reason"] = json!("publisher withdrew this version");
    status["sequence"] = json!(status["sequence"].as_u64().unwrap() + 1);
    newest["status"] = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    listing(r, THIRD_PARTY, &[old, fallback, newest]);
    let withdrawn = f.verify(THIRD_PARTY, "1.2.0", false).await;
    assert_eq!(
        store.catalog_pin_statuses(&[withdrawn]).unwrap()[0]["state"],
        "withdrawn"
    );
    assert_eq!(
        cached(),
        0,
        "withdrawal must clear the verdict before the next refresh"
    );

    store
        .catalog_save_auto_update_verdict(&offer, verdict)
        .unwrap();
    assert_eq!(
        cached(),
        0,
        "a check that started before withdrawal must not restore the verdict"
    );
    f.poll().await;
    let refreshed = store
        .catalog_auto_update_offer(THIRD_PARTY)
        .unwrap()
        .unwrap();
    assert_eq!(refreshed.pin.version, "1.1.0");
}

#[tokio::test]
async fn catalog_updates_withdrawn_root_blocks_no_other_offer() {
    let f = Setup::new().await;
    let r = &f.registry;
    let kept = release(r, KEEPER, "1.0.0", None, false);
    listing(r, KEEPER, std::slice::from_ref(&kept));
    listing(
        r,
        THIRD_PARTY,
        &[
            release(r, THIRD_PARTY, "1.0.0", None, false),
            release(r, THIRD_PARTY, "1.1.0", None, false),
            release(r, THIRD_PARTY, "1.2.0", None, true),
        ],
    );
    let pins = vec![
        f.verify(KEEPER, "1.0.0", true).await,
        f.verify(THIRD_PARTY, "1.0.0", true).await,
    ];
    replace_pins(&f.store(), pins, "withdrawn-root");
    withdraw_held(&f, KEEPER, kept).await;
    f.poll().await;
    let result = check_inventory(&f, &mut vec![], "withdrawn-root").await;
    assert_eq!(result["updates"]["complete"], true);
    let rows = &result["packages"];
    assert_eq!(row(rows, THIRD_PARTY)["update"]["version"], "1.1.0");
    assert!(row(rows, KEEPER).get("update").is_none());

    // A blocking status still holds back every offer until the package leaves.
    let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    for state in ["revoked", "tombstoned"] {
        db.execute(
            "UPDATE catalog_status SET canonical=json_set(canonical,'$.state',?1,
                 '$.compromise_from',json_extract(canonical,'$.published_at'))
             WHERE name=?2",
            [state, KEEPER],
        )
        .unwrap();
        let result = check_inventory(&f, &mut vec![], state).await;
        assert!(
            row(&result["packages"], THIRD_PARTY)
                .get("update")
                .is_none(),
            "{state}"
        );
    }
}

#[tokio::test]
async fn catalog_updates_offer_keeps_its_own_withdrawn_dependency() {
    let f = Setup::new().await;
    let r = &f.registry;
    let dependency = release(r, DEPENDENCY, "1.0.0", None, false);
    listing(r, DEPENDENCY, std::slice::from_ref(&dependency));
    let requires = Some((DEPENDENCY, "^1.0.0"));
    listing(
        r,
        TRANSITIVE,
        &[
            release(r, TRANSITIVE, "1.0.0", requires, false),
            release(r, TRANSITIVE, "1.1.0", requires, false),
        ],
    );
    let pins = vec![
        f.verify(TRANSITIVE, "1.0.0", true).await,
        f.verify(DEPENDENCY, "1.0.0", false).await,
    ];
    replace_pins(&f.store(), pins, "withdrawn-dependency");
    withdraw_held(&f, DEPENDENCY, dependency).await;
    f.poll().await;
    let result = check_inventory(&f, &mut vec![], "withdrawn-dependency").await;
    assert_eq!(
        row(&result["packages"], TRANSITIVE)["update"]["version"],
        "1.1.0"
    );
}

fn fetched(f: &Setup, name: &str, version: &str) -> bool {
    let path = format!("/v1/packages/{}/{version}/ck.json", &name[1..]);
    f.registry.calls.lock().unwrap().contains(&path)
}

#[tokio::test]
async fn catalog_poll_updates_bound_counts_only_versions_in_the_required_range() {
    let f = Setup::new().await;
    let r = &f.registry;
    let versions: Vec<_> = (0..20)
        .map(|patch| release(r, DEPENDENCY, &format!("1.0.{patch}"), None, false))
        .collect();
    listing(r, DEPENDENCY, &versions);
    listing(
        r,
        KEEPER,
        &[
            release(r, KEEPER, "1.0.0", None, false),
            release(r, KEEPER, "2.0.0", None, false),
        ],
    );
    listing(
        r,
        NEW_DEPENDENCY,
        &[release(r, NEW_DEPENDENCY, "1.0.0", None, false)],
    );
    // The new release cannot fit: another selected root stays at 1.0.0.
    listing(
        r,
        CONFLICT,
        &[
            release(
                r,
                CONFLICT,
                "1.0.0",
                Some((NEW_DEPENDENCY, "=1.0.0")),
                false,
            ),
            release_requiring(
                r,
                CONFLICT,
                "1.1.0",
                &[(DEPENDENCY, "^1.0.18"), (KEEPER, "=2.0.0")],
                &[DEPENDENCY],
                false,
            ),
        ],
    );
    let pins = vec![
        f.verify(CONFLICT, "1.0.0", true).await,
        f.verify(KEEPER, "1.0.0", true).await,
        f.verify(NEW_DEPENDENCY, "1.0.0", false).await,
    ];
    replace_pins(&f.store(), pins, "many-dependency-releases");
    f.poll().await;
    let result = check_inventory(&f, &mut vec![], "many-dependency-releases").await;
    assert_eq!(result["updates"]["complete"], true, "{result}");
    assert!(result["updates"].get("failed").is_none(), "{result}");
    assert!(row(&result["packages"], CONFLICT).get("update").is_none());
    for (patch, wanted) in [(19, true), (18, true), (17, false), (0, false)] {
        assert_eq!(
            fetched(&f, DEPENDENCY, &format!("1.0.{patch}")),
            wanted,
            "1.0.{patch}"
        );
    }
}

#[tokio::test]
async fn catalog_poll_updates_visits_each_range_of_a_shared_dependency() {
    let f = Setup::new().await;
    let r = &f.registry;
    listing(
        r,
        DEPENDENCY,
        &[
            release(r, DEPENDENCY, "1.0.0", None, false),
            release(r, DEPENDENCY, "2.0.0", None, false),
            release(r, DEPENDENCY, "3.0.0", None, false),
        ],
    );
    listing(
        r,
        NEW_DEPENDENCY,
        &[
            release(
                r,
                NEW_DEPENDENCY,
                "1.0.0",
                Some((DEPENDENCY, "=1.0.0")),
                false,
            ),
            release(
                r,
                NEW_DEPENDENCY,
                "1.1.0",
                Some((DEPENDENCY, "=2.0.0")),
                false,
            ),
        ],
    );
    listing(r, KEEPER, &[release(r, KEEPER, "1.0.0", None, false)]);
    let needs = [(NEW_DEPENDENCY, "^1.0.0")];
    listing(
        r,
        TRANSITIVE,
        &[
            release(r, TRANSITIVE, "1.0.0", Some((KEEPER, "=1.0.0")), false),
            release_requiring(r, TRANSITIVE, "1.1.0", &needs, &[], false),
        ],
    );
    let pins = vec![
        f.verify(TRANSITIVE, "1.0.0", true).await,
        f.verify(KEEPER, "1.0.0", false).await,
    ];
    replace_pins(&f.store(), pins, "two-dependency-ranges");
    f.poll().await;
    let result = check_inventory(&f, &mut vec![], "two-dependency-ranges").await;
    for (version, wanted) in [("1.0.0", true), ("2.0.0", true), ("3.0.0", false)] {
        assert_eq!(fetched(&f, DEPENDENCY, version), wanted, "{version}");
    }
    assert_eq!(result["updates"]["complete"], true);
}
