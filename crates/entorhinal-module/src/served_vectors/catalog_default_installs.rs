use super::project_pack_defaults_tests::{
    defaults_vectors, poll, poll_handler, trust_fixture_handler, vector_reply,
};
use super::*;
use crate::catalog_consumer::ConsumerDiscovery;
use crate::catalog_install_target::{INSTALL_STATUS, SET};
use crate::catalog_installed::METHOD;
use crate::catalog_trust::tests::{signed, vectors};
use crate::fake_registry::{FakeRegistry, Reply};
use entorhinal_catalog::{archive, sha256_hex};
use entorhinal_core::catalog_default_install::Failure;
use entorhinal_core::catalog_install_target::InstalledBy;
use std::sync::atomic::AtomicUsize;
use subc_client_rs::{HealthStatus, ModuleHandler};

const DIRECTORY: &str = "catalog-default-install-v1";
const NAME: &str = "@cortexkit/persona-session";
const SECOND: &str = "@cortexkit/persona-session-chat";
const VERSION: &str = "1.0.1";
const MAIL_DEFAULT: &str = "@cortexkit/persona-mail-test";

const GITHUB_PERSONA: &str = "@cortexkit/persona-github";

impl FakeRegistry {
    pub(crate) fn serve_mail_capability_default(&self, withdrawn: bool, with_other: bool) {
        let mail = (MAIL_DEFAULT, &["cap/mail.address@1"][..], withdrawn);
        let mut releases = vec![mail];
        if with_other {
            releases.push((SECOND, &[], false));
        }
        let names = releases
            .iter()
            .map(|(name, _, _)| *name)
            .collect::<Vec<_>>();
        serve_persona_releases(self, true, releases, &json!([]));
        signed_list(self, 2, &names);
    }

    /// Serve a signed default whose persona needs a GitHub skill, so only a
    /// person can install it. Returns the path that each install attempt reads.
    pub(crate) fn serve_github_default(&self, seq: u64) -> String {
        serve_personas_with_skills(
            self,
            true,
            &[GITHUB_PERSONA],
            &json!([{
                "skill":"github:other/skills#board-usage","need":"mandatory",
                "commit":"0123456789abcdef0123456789abcdef01234567","content_sha256":"ab".repeat(32),
            }]),
        );
        signed_list(self, seq, &[GITHUB_PERSONA]);
        format!("/v1/packages/{}", &GITHUB_PERSONA[1..])
    }

    pub(crate) fn serve_signed_default_entries(
        &self,
        seq: u64,
        entries: &[(&str, &str)],
        registry: Option<&str>,
    ) {
        let mut statement = defaults_vectors()["cases"]["with_install"]["statement"].clone();
        if let Some(registry) = registry {
            statement["registry"] = json!(registry);
        }
        statement["seq"] = json!(seq);
        statement["install"] = json!(entries
            .iter()
            .map(|(name, version)| json!({"name":name,"version":version}))
            .collect::<Vec<_>>());
        let signed = signed(statement, &vectors("status")["registry_keys"]["root-1"]);
        self.serve("/v1/registry/defaults", Reply::bytes(json!({
            "schema":entorhinal_catalog::defaults::DOMAIN,"statement":signed["record"],"signature":signed["signature"],
        }).to_string()));
    }
}

fn serve_personas(fake: &FakeRegistry, scope_certified: bool, names: &[&str]) {
    serve_personas_with_skills(fake, scope_certified, names, &json!([]));
}

fn serve_personas_with_skills(
    fake: &FakeRegistry,
    scope_certified: bool,
    names: &[&str],
    skills: &Value,
) {
    serve_persona_releases(
        fake,
        scope_certified,
        names.iter().map(|&name| (name, &[][..], false)),
        skills,
    );
}

fn serve_persona_releases<'a>(
    fake: &FakeRegistry,
    scope_certified: bool,
    releases: impl IntoIterator<Item = (&'a str, &'a [&'a str], bool)>,
    skills: &Value,
) {
    let statements = vectors("statements");
    let publisher = &statements["keys"]["cortexkit_publish"][0];
    let certificate = &statements["ck-key-cert/v1"]["cases"][0]["served"];
    fake.serve("/v1/scopes/cortexkit", Reply::bytes(json!({"scope":"cortexkit","keys":[{
        "public_key":publisher["public_key_hex"],"fingerprint":publisher["fingerprint"],
        "valid_from":certificate["statement"]["valid_from"],"valid_until":certificate["statement"]["valid_until"],
        "revocation":null,"rotation":null,"cert":scope_certified.then_some(certificate),
    }]}).to_string()));
    let feed = Reply::bytes(
        json!({
            "schema":"ck-status-feed/v1","scope":"cortexkit","feed_seq":0,"records":[],
        })
        .to_string(),
    );
    fake.serve("/v1/scopes/cortexkit/status", feed.clone());
    fake.serve("/v1/scopes/cortexkit/status?after=0", feed);
    let status_key = &vectors("status")["registry_keys"]["test-registry-2"];
    for (name, capabilities, withdraw_default) in releases {
        let mut entries = Vec::new();
        for version in ["1.0.0", VERSION] {
            let prompt = b"A quick-session persona.\n";
            let manifest = json!({
                "schema":"ck-package/v1","name":name,"version":version,"kind":"persona",
                "summary":"Quick-session test persona","license":"MIT","source":"https://example.invalid/persona",
                "requires":{"capabilities":capabilities,"packages":{}},
                "files":[{"path":"PROMPT.md","sha256":sha256_hex(prompt),"bytes":prompt.len()}],
                "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":skills},
            }).to_string();
            let bytes = archive::write(&[
                archive::Member::regular("ck.json", manifest.as_bytes()),
                archive::Member::regular("PROMPT.md", prompt),
            ])
            .unwrap();
            let digest = sha256_hex(&bytes);
            let mut record = vectors("record")["valid"][0]["record"].clone();
            record["name"] = json!(name);
            record["version"] = json!(version);
            record["public_key"] = publisher["public_key_hex"].clone();
            record["manifest_sha256"] = json!(sha256_hex(&manifest));
            record["archive_sha256"] = json!(digest);
            record["archive_bytes"] = json!(bytes.len());
            let record = signed(record, publisher);
            let mut status = vectors("status")["records"][0]["record"].clone();
            status["name"] = json!(name);
            status["version"] = json!(version);
            status["archive_sha256"] = json!(digest);
            status["publisher_key"] = publisher["fingerprint"].clone();
            status["registry_key_id"] = json!("test-registry-2");
            if withdraw_default && version == VERSION {
                status["state"] = json!("withdrawn");
                status["reason"] = json!("withdrawn synthetic release");
            }
            entries.push(json!({"version":version,"record":record["record"],"signature":record["signature"],"status":signed(status, status_key)}));
            fake.serve(
                &format!("/v1/packages/{}/{version}/ck.json", &name[1..]),
                Reply::bytes(manifest),
            );
            fake.serve(&format!("/v1/archives/{digest}"), Reply::bytes(bytes));
        }
        fake.serve(
            &format!("/v1/packages/{}", &name[1..]),
            Reply::bytes(json!({"name":name,"versions":entries}).to_string()),
        );
    }
}

fn signed_list(fake: &FakeRegistry, seq: u64, names: &[&str]) {
    let entries: Vec<_> = names.iter().map(|name| (*name, VERSION)).collect();
    signed_entries(fake, seq, &entries);
}

fn signed_entries(fake: &FakeRegistry, seq: u64, entries: &[(&str, &str)]) {
    fake.serve_signed_default_entries(seq, entries, None);
}

fn configure(handler: &mut ProjectsHandler, fake: &FakeRegistry) -> RegistryStore {
    let store = trust_fixture_handler(handler, fake);
    let consumer = crate::catalog_agent::tests::fixture_consumer_for_kind(
        &store,
        crate::catalog_consumer::PERSONA,
    );
    consumer.set_connection_needs(false);
    handler.catalog_agent.consumers = consumer;
    store
}

pub(crate) fn serve_signed_install_fixture(fake: &FakeRegistry, names: &[&str]) {
    serve_personas(fake, true, names);
    signed_list(fake, 2, names);
}

pub(crate) async fn load_signed_install_fixture(
    handler: &mut ProjectsHandler,
    fake: &FakeRegistry,
) {
    let store = configure(handler, fake);
    poll_handler(handler, &store).await.unwrap();
}

async fn record(f: &Fixture, sample: &str, operations: &[&str]) -> Vec<Value> {
    let mut records = Vec::new();
    let mut results = Vec::new();
    for &op in operations {
        let HandlerOutcome::Response(reply) = f.outcome(DIRECT, op, json!({})).await else {
            panic!("{op} refused a Direct read");
        };
        let reply = String::from_utf8(reply).unwrap();
        results.push(serde_json::from_str::<Value>(&reply).unwrap()["result"].clone());
        records.push(format!("  {{\"op\":{},\"request\":{{}},\"principal\":{{\"kind\":\"direct\"}},\"reply\":{reply}}}", json!(op)));
    }
    published_file(DIRECTORY, sample, records);
    results
}

#[tokio::test]
async fn catalog_default_install_served() {
    for (sample, existing, already_installed, removed, certified) in [
        ("new-fleet.json", false, false, false, true),
        ("existing-fleet.json", true, false, false, true),
        ("already-installed.json", false, true, false, true),
        ("removed.json", false, false, true, true),
        ("non-first-party.json", false, false, false, false),
    ] {
        let confirmer = Arc::new(Approve {
            summaries: Default::default(),
        });
        let mut f = Fixture::with_confirmer(sample, confirmer.clone()).await;
        let fake = FakeRegistry::start().await;
        let store = configure(&mut f.handler, &fake);
        let all = [
            NAME,
            SECOND,
            "@cortexkit/persona-session-code",
            "@cortexkit/persona-session-code-web",
        ];
        serve_personas(&fake, certified, &all);
        if existing {
            // Model a registry created by a release that never marked fleets as eligible.
            Connection::open(store.store_folder().join("store.db")).unwrap().execute_batch(
                "DELETE FROM catalog_default_install_fleet; DELETE FROM catalog_default_install_genesis;"
            ).unwrap();
        }
        if already_installed {
            f.success(
                DIRECT,
                SET,
                json!({"request_key":"manual-install","add":[{"name":NAME,"version":"1.0.0"}]}),
            )
            .await;
        }
        if sample == "new-fleet.json" || existing {
            vector_reply(&fake, "two_domains");
            poll(&f, &store).await.unwrap();
            vector_reply(&fake, "with_install");
        } else {
            signed_list(&fake, 2, &[NAME]);
        }
        poll(&f, &store).await.unwrap();
        let worker = f.handler.kind_default_work();
        worker.reconcile_signed_installs().await.unwrap();
        if removed {
            assert_eq!(store.catalog_install_selection().unwrap().pins.len(), 1);
            f.success(
                DIRECT,
                SET,
                json!({"request_key":"manual-remove","remove":[NAME]}),
            )
            .await;
            signed_list(&fake, 3, &[NAME, SECOND]);
            poll(&f, &store).await.unwrap();
            worker.reconcile_signed_installs().await.unwrap();
        }
        let selection = store.catalog_install_selection().unwrap();
        let expected = if existing || !certified {
            vec![]
        } else if removed {
            vec![(SECOND, VERSION)]
        } else if already_installed {
            vec![(NAME, "1.0.0")]
        } else {
            all.into_iter().map(|name| (name, VERSION)).collect()
        };
        assert_eq!(
            selection
                .pins
                .iter()
                .map(|pin| (pin.name.as_str(), pin.version.as_str()))
                .collect::<Vec<_>>(),
            expected,
            "{sample}: {:?}",
            store
                .catalog_install_generation_snapshot()
                .unwrap()
                .default_errors
        );
        for pin in &selection.pins {
            assert_eq!(
                pin.installed_by,
                if already_installed {
                    InstalledBy::Person
                } else {
                    InstalledBy::Default
                }
            );
            assert!(pin.card_id.is_none());
        }
        assert_eq!(
            confirmer.summaries.lock().unwrap().len(),
            usize::from(already_installed || removed)
        );
        assert!(store.rebuild().unwrap().replay.ok, "{sample}");
        let replies = record(&f, sample, &[METHOD, INSTALL_STATUS]).await;
        assert_eq!(
            replies[0]["packages"].as_array().unwrap().len(),
            expected.len()
        );
        if certified {
            assert!(
                replies[1].get("pending_error").is_none(),
                "{sample}: {}",
                replies[1]
            );
        } else {
            assert_eq!(
                replies[1]["default_install_errors"],
                json!([{"name":NAME,"version":VERSION,"code":"key_unknown"}])
            );
        }
    }
}

#[tokio::test]
async fn catalog_default_install_versions_check_every_core_part() {
    const MAX: &str = "9007199254740991.0.0";
    let fake = FakeRegistry::start().await;
    let mut f = Fixture::new("signed-default-large-version").await;
    let store = configure(&mut f.handler, &fake);
    signed_entries(&fake, 2, &[(NAME, MAX)]);
    poll(&f, &store).await.unwrap();
    assert_eq!(store.pending_default_installs().unwrap()[0].version, MAX);
    for version in [
        "9007199254740992.0.0",
        "0.9007199254740992.0",
        "0.0.9007199254740992",
    ] {
        signed_entries(&fake, 3, &[(NAME, version)]);
        assert_eq!(
            poll(&f, &store).await.unwrap_err().code(),
            "statement_invalid",
            "{version}"
        );
        assert_eq!(store.pending_default_installs().unwrap()[0].version, MAX);
    }
}

#[tokio::test]
async fn catalog_default_install_never_restores_a_manually_removed_root() {
    let fake = FakeRegistry::start().await;
    let mut f = Fixture::new("signed-default-manual-removal").await;
    let store = configure(&mut f.handler, &fake);
    serve_signed_install_fixture(&fake, &[NAME]);
    f.success(
        DIRECT,
        SET,
        json!({"request_key":"manual-install","add":[{"name":NAME,"version":VERSION}]}),
    )
    .await;
    f.success(
        DIRECT,
        SET,
        json!({"request_key":"manual-remove","remove":[NAME]}),
    )
    .await;
    assert!(store.rebuild().unwrap().replay.ok);
    poll(&f, &store).await.unwrap();
    f.handler
        .kind_default_work()
        .reconcile_signed_installs()
        .await
        .unwrap();
    assert!(store.catalog_install_selection().unwrap().pins.is_empty());
}

#[tokio::test]
async fn catalog_default_install_missing_capability_is_silent_and_stays_pending() {
    let mut f = Fixture::new("default-install-missing-capability").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    fake.serve_mail_capability_default(false, true);
    poll(&f, &store).await.unwrap();

    let worker = f.handler.kind_default_work();
    worker.reconcile_signed_installs().await.unwrap();

    let failures = store.default_install_failures().unwrap();
    assert!(failures.is_empty(), "{failures:?}");
    let report = f.handler.health().await;
    assert_eq!(report.status, HealthStatus::Ok, "{report:?}");
    assert_eq!(
        report.metrics.as_ref().unwrap()["defaultInstallFailures"],
        0
    );
    let status = f.success(DIRECT, INSTALL_STATUS, json!({})).await;
    assert!(status.get("default_install_errors").is_none(), "{status}");
    let pending = store.pending_default_installs().unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].name, MAIL_DEFAULT);
    let recorded: bool = Connection::open(store.store_folder().join("store.db"))
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_default_install_record WHERE name=?1)",
            [MAIL_DEFAULT],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!recorded);
    let selection = store.catalog_install_selection().unwrap();
    assert_eq!(selection.pins.len(), 1);
    assert_eq!(selection.pins[0].name, SECOND);
    assert_eq!(selection.pins[0].installed_by, InstalledBy::Default);
}

#[tokio::test]
async fn catalog_default_install_withdrawn_release_is_not_a_capability_skip() {
    let mut f = Fixture::new("default-install-withdrawn-capability").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    fake.serve_mail_capability_default(true, false);
    poll(&f, &store).await.unwrap();

    let worker = f.handler.kind_default_work();
    worker.reconcile_signed_installs().await.unwrap();

    let failures = store.default_install_failures().unwrap();
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].name, MAIL_DEFAULT);
    assert_eq!(failures[0].code, "no_matching_version");
    let report = f.handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded, "{report:?}");
    assert_eq!(
        report.metrics.as_ref().unwrap()["defaultInstallFailures"],
        1
    );
    let status = f.success(DIRECT, INSTALL_STATUS, json!({})).await;
    assert_eq!(
        status["default_install_errors"],
        json!([{"name":MAIL_DEFAULT,"version":VERSION,"code":"no_matching_version"}])
    );
}

#[tokio::test]
async fn default_install_health_degrades_on_recorded_failure_and_clears_on_clean_reconcile() {
    let mut f = Fixture::new("default-install-health-degraded").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    serve_personas(&fake, false, &[NAME]);
    signed_list(&fake, 2, &[NAME]);
    poll(&f, &store).await.unwrap();

    let before = f.handler.health().await;
    assert_eq!(before.status, HealthStatus::Ok, "{before:?}");
    assert!(before.summary.is_none(), "{before:?}");
    assert_eq!(
        before.metrics.as_ref().unwrap()["defaultInstallFailures"],
        0
    );

    let worker = f.handler.kind_default_work();
    worker.reconcile_signed_installs().await.unwrap();

    let report = f.handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded, "{report:?}");
    assert_eq!(
        report.summary.as_deref(),
        Some("Starter package @cortexkit/persona-session could not be installed (key_unknown)."),
        "{report:?}"
    );
    assert_eq!(
        report.metrics.as_ref().unwrap()["defaultInstallFailures"],
        1
    );

    // Higher-priority store, hub and move causes keep their own summary.
    f.handler.health.move_errors.store(1, Ordering::Relaxed);
    let move_report = f.handler.health().await;
    assert_eq!(move_report.status, HealthStatus::Degraded);
    assert_eq!(
        move_report.summary.as_deref(),
        Some("A Fonso move between computers hit an error.")
    );
    f.handler.health.move_errors.store(0, Ordering::Relaxed);

    serve_personas(&fake, true, &[NAME]);
    signed_list(&fake, 3, &[NAME]);
    poll(&f, &store).await.unwrap();
    worker.reconcile_signed_installs().await.unwrap();

    let healthy = f.handler.health().await;
    assert_eq!(healthy.status, HealthStatus::Ok, "{healthy:?}");
    assert!(healthy.summary.is_none(), "{healthy:?}");
    assert_eq!(
        healthy.metrics.as_ref().unwrap()["defaultInstallFailures"],
        0
    );

    f.handler.catalog_sql.wait().await;
}

#[tokio::test]
async fn default_install_health_summarizes_multiple_failures_sorted_by_name() {
    let mut f = Fixture::new("default-install-health-multiple").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    // Serve the later package first so insertion order is not the sorted order.
    serve_personas(&fake, false, &[SECOND, NAME]);
    signed_entries(&fake, 2, &[(SECOND, VERSION), (NAME, VERSION)]);
    poll(&f, &store).await.unwrap();
    let pending = store.pending_default_installs().unwrap();
    assert_eq!(pending[0].name, SECOND, "{pending:?}");

    f.handler
        .kind_default_work()
        .reconcile_signed_installs()
        .await
        .unwrap();

    let report = f.handler.health().await;
    assert_eq!(report.status, HealthStatus::Degraded, "{report:?}");
    assert_eq!(
        report.summary.as_deref(),
        Some(
            "2 starter packages could not be installed, including @cortexkit/persona-session (key_unknown)."
        ),
        "{report:?}"
    );
    assert_eq!(
        report.metrics.as_ref().unwrap()["defaultInstallFailures"],
        2
    );

    f.handler.catalog_sql.wait().await;
}

#[tokio::test]
async fn default_install_health_manual_install_clears_failure_without_reconcile() {
    let mut f = Fixture::new("default-install-health-manual").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    serve_signed_install_fixture(&fake, &[NAME]);
    poll(&f, &store).await.unwrap();

    store
        .record_default_install_failures(&[Failure {
            name: NAME.into(),
            version: VERSION.into(),
            code: "registry_timeout".into(),
            module_id: None,
        }])
        .unwrap();
    f.handler
        .health
        .catalog
        .refresh_default_install_failures(&store);
    let failing = f.handler.health().await;
    assert_eq!(failing.status, HealthStatus::Degraded, "{failing:?}");
    assert_eq!(
        failing.summary.as_deref(),
        Some(
            "Starter package @cortexkit/persona-session could not be installed (registry_timeout)."
        )
    );
    assert_eq!(
        failing.metrics.as_ref().unwrap()["defaultInstallFailures"],
        1
    );

    f.success(
        DIRECT,
        SET,
        json!({"request_key":"manual-starter-install","add":[{"name":NAME,"version":VERSION}]}),
    )
    .await;

    // No reconcile tick has run: the manual install itself clears health.
    let healthy = f.handler.health().await;
    assert_eq!(healthy.status, HealthStatus::Ok, "{healthy:?}");
    assert!(healthy.summary.is_none(), "{healthy:?}");
    assert_eq!(
        healthy.metrics.as_ref().unwrap()["defaultInstallFailures"],
        0
    );
    let recorded_rows: i64 = Connection::open(store.store_folder().join("store.db"))
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM catalog_default_install_failure",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        recorded_rows, 1,
        "the recorded row is only pruned at reconcile"
    );
    assert!(store
        .catalog_install_generation_snapshot()
        .unwrap()
        .default_errors
        .is_empty());

    f.handler.catalog_sql.wait().await;
}

#[tokio::test]
async fn default_install_health_store_install_loads_preexisting_failures() {
    let mut f = Fixture::new("default-install-health-startup").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    serve_personas(&fake, true, &[NAME]);
    signed_list(&fake, 2, &[NAME]);
    poll(&f, &store).await.unwrap();

    store
        .record_default_install_failures(&[Failure {
            name: NAME.into(),
            version: VERSION.into(),
            code: "key_unknown".into(),
            module_id: None,
        }])
        .unwrap();

    // A fresh handler has an empty cache and must seed it from store rows at install.
    let fresh = ProjectsHandler::with_runtime("default-install-health-startup".into(), || 700);
    install_store(
        &fresh.store,
        &fresh.health,
        &fresh.catalog_sql,
        Ok(store.clone()),
    );

    let report = fresh.health().await;
    assert_eq!(report.status, HealthStatus::Degraded, "{report:?}");
    assert_eq!(
        report.summary.as_deref(),
        Some("Starter package @cortexkit/persona-session could not be installed (key_unknown)."),
        "{report:?}"
    );
    assert_eq!(
        report.metrics.as_ref().unwrap()["defaultInstallFailures"],
        1
    );

    fresh.catalog_sql.wait().await;
    fresh.store.lock().unwrap().take();
    f.handler.catalog_sql.wait().await;
}

#[tokio::test]
async fn default_install_health_ignores_publisher_trust_required() {
    let mut f = Fixture::new("default-install-health-publisher-trust").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    serve_signed_install_fixture(&fake, &[NAME, SECOND]);
    poll(&f, &store).await.unwrap();

    // A package waiting for publisher approval stays recorded in the store and
    // install status, but alone leaves computer health Ok.
    store
        .record_default_install_failures(&[Failure {
            name: NAME.into(),
            version: VERSION.into(),
            code: "publisher_trust_required".into(),
            module_id: None,
        }])
        .unwrap();
    f.handler
        .health
        .catalog
        .refresh_default_install_failures(&store);

    let recorded = store.default_install_failures().unwrap();
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert_eq!(recorded[0].name, NAME);
    assert_eq!(recorded[0].code, "publisher_trust_required");
    let status = f.success(DIRECT, INSTALL_STATUS, json!({})).await;
    assert_eq!(
        status["default_install_errors"],
        json!([{"name":NAME,"version":VERSION,"code":"publisher_trust_required"}])
    );

    let trust_only = f.handler.health().await;
    assert_eq!(trust_only.status, HealthStatus::Ok, "{trust_only:?}");
    assert!(trust_only.summary.is_none(), "{trust_only:?}");
    assert_eq!(
        trust_only.metrics.as_ref().unwrap()["defaultInstallFailures"],
        0
    );

    // NAME sorts before SECOND: health counts and names only the failure that
    // degrades health, while install status still lists both.
    store
        .record_default_install_failures(&[
            Failure {
                name: SECOND.into(),
                version: VERSION.into(),
                code: "key_unknown".into(),
                module_id: None,
            },
            Failure {
                name: NAME.into(),
                version: VERSION.into(),
                code: "publisher_trust_required".into(),
                module_id: None,
            },
        ])
        .unwrap();
    f.handler
        .health
        .catalog
        .refresh_default_install_failures(&store);

    let recorded = store.default_install_failures().unwrap();
    assert_eq!(recorded.len(), 2, "{recorded:?}");
    let status = f.success(DIRECT, INSTALL_STATUS, json!({})).await;
    let mut reported_codes: Vec<_> = status["default_install_errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["code"].as_str().unwrap())
        .collect();
    reported_codes.sort();
    assert_eq!(
        reported_codes,
        vec!["key_unknown", "publisher_trust_required"]
    );

    let mixed = f.handler.health().await;
    assert_eq!(mixed.status, HealthStatus::Degraded, "{mixed:?}");
    assert_eq!(
        mixed.summary.as_deref(),
        Some(
            "Starter package @cortexkit/persona-session-chat could not be installed (key_unknown)."
        ),
        "{mixed:?}"
    );
    assert_eq!(mixed.metrics.as_ref().unwrap()["defaultInstallFailures"], 1);

    f.handler.catalog_sql.wait().await;
}

/// Accepts personas and skills, and counts how often it is opened and asked to
/// check packages. A checked persona still needs a connection.
#[derive(Clone, Default)]
struct CountedConsumer {
    opens: Arc<AtomicUsize>,
    checks: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl ConsumerDiscovery for CountedConsumer {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        Ok(crate::module_table::ModuleTable::from_catalog(crate::fake_daemon::DaemonSnapshot::new(1, vec![], vec![json!({
            "module_id":WRITER_MODULE,"display_name":"Agent Coordination","ready":true,
            "roles":[crate::catalog_agent::tests::consumer_role()],"control_ops":[],
            "capabilities":{"provides":[crate::catalog_consumer::PERSONA,crate::catalog_consumer::SKILL],"requires":[]},
        })]).catalog))
    }
    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        assert_eq!(module, WRITER_MODULE);
        self.opens.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl LogTransport for CountedConsumer {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, TransportError> {
        assert_eq!(method, "catalog_consumer.check");
        self.checks.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"result":{
            "ok":true,"card_section":"Review","needs":[{"provider":"notion"}],
        }})
        .to_string()
        .into_bytes())
    }
}

impl ProjectsHandler {
    /// Loads a signed default that only a person can install, on a computer
    /// whose consumer accepts every package in it.
    pub(crate) async fn load_github_default(&mut self, fake: &FakeRegistry) -> String {
        let package = fake.serve_github_default(2);
        load_signed_install_fixture(self, fake).await;
        self.catalog_agent.consumers = Arc::new(CountedConsumer::default());
        package
    }
}

#[tokio::test]
async fn catalog_default_install_refuses_third_party_skill_without_asking_consumers() {
    let mut f = Fixture::new("signed-default-github-skill").await;
    let fake = FakeRegistry::start().await;
    let store = configure(&mut f.handler, &fake);
    let counted = CountedConsumer::default();
    f.handler.catalog_agent.consumers = Arc::new(counted.clone());
    let failures = || -> Vec<(String, String)> {
        store
            .default_install_failures()
            .unwrap()
            .into_iter()
            .map(|failure| (failure.name, failure.code))
            .collect()
    };
    let refused = || (GITHUB_PERSONA.into(), "publisher_trust_required".into());

    fake.serve_github_default(2);
    poll(&f, &store).await.unwrap();
    let worker = f.handler.kind_default_work();
    worker.reconcile_signed_installs().await.unwrap();
    assert_eq!(failures(), vec![refused()]);
    assert_eq!(counted.opens.load(Ordering::SeqCst), 0);
    assert_eq!(counted.checks.load(Ordering::SeqCst), 0);

    // A certified default is still checked, and still refused when a consumer
    // says it needs a connection.
    serve_personas(&fake, true, &[SECOND]);
    signed_list(&fake, 3, &[GITHUB_PERSONA, SECOND]);
    poll(&f, &store).await.unwrap();
    worker.reconcile_signed_installs().await.unwrap();
    assert_eq!(
        failures(),
        vec![refused(), (SECOND.into(), "install_review_required".into())]
    );
    assert_eq!(counted.checks.load(Ordering::SeqCst), 1);
    assert!(store.catalog_install_selection().unwrap().pins.is_empty());

    f.handler.catalog_sql.wait().await;
}
