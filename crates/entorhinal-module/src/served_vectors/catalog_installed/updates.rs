use super::*;
use crate::{
    catalog_agent::tests::install_target::replace_pins,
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

struct Consumers;

#[async_trait::async_trait]
impl ConsumerDiscovery for Consumers {
    async fn catalog_list(&self) -> Result<subc_client_rs::CatalogList, TransportError> {
        Ok(crate::fake_daemon::DaemonSnapshot::new(1, vec![], vec![]).catalog)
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
        let exchange = record.trim_start().strip_prefix('{').unwrap();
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
    if let Some((dep, range)) = dep {
        manifest["kind"] = json!("plugin");
        manifest["body"] = json!({"skills":[dep],"flows":[]});
        manifest["requires"]["packages"] = json!({(dep):range});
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
        assert_eq!(row(&rows, CORTEXKIT)["update"], json!({"version":"2.0.0"}));
        assert_eq!(
            row(&rows, THIRD_PARTY)["update"],
            json!({"version":"2.0.0","approval_here":"needed"})
        );
        assert_eq!(row(&rows, APPROVED)["update"], json!({"version":"2.0.0"}));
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
    let versions: Vec<_> = (1..=6)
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
