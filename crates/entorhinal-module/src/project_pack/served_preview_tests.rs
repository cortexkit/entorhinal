use super::*;
use crate::fake_registry::hold_paused_clock;
use crate::log_client::{service_call_error, TransportError};
use crate::project_pack::{open_trust_job, PreviewTransport, PREVIEW};
use crate::sessions::{ProviderResolution, ProviderResolver};
use async_trait::async_trait;
use std::sync::Mutex;

const UNAVAILABLE: &str = "Magic Context can't count affected memories right now";
const PARENT: &str = "@cortexkit/memory-parent";
const BASE: &str = "@cortexkit/memory-base";
const DOMAIN: &str = "@example/domain-clear";
pub(super) const BUNDLED_DEFAULT: &str =
    include_str!("../../tests/fixtures/mc-memory-pack-preview-v1/clear-bundled-default.json");
pub(super) const DOMAIN_DEFAULT: &str =
    include_str!("../../tests/fixtures/mc-memory-pack-preview-v1/clear-domain-default.json");
pub(super) const UNRESOLVED_DEFAULT: &str =
    include_str!("../../tests/fixtures/mc-memory-pack-preview-v1/clear-unresolved.json");
pub(super) const CONFLICTING_DEFAULTS: &str =
    include_str!("../../tests/fixtures/mc-memory-pack-preview-v1/clear-conflict.json");

struct Provider(ProviderResolution);

#[async_trait]
impl ProviderResolver for Provider {
    async fn resolve_provider(&self, capability: &str) -> ProviderResolution {
        assert_eq!(capability, "memory-pack/v1");
        self.0.clone()
    }
}

#[derive(Clone, Copy)]
pub(super) enum ReplyKind {
    Affected,
    Clear(&'static str),
    Refusal(&'static str),
    InvalidField(&'static str),
    NoReply,
}

pub(super) struct Mc {
    pub(super) calls: Mutex<Vec<Value>>,
    reply: ReplyKind,
    probe: Option<Box<dyn Fn() + Send + Sync>>,
}

#[async_trait]
impl PreviewTransport for Mc {
    async fn call(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        let project_id = body["params"]["project_id"].clone();
        self.calls.lock().unwrap().push(body);
        if let Some(probe) = self.probe.as_ref() {
            probe();
        }
        match self.reply {
            ReplyKind::Affected => Ok(serde_json::to_vec(&json!({"result":{
                "op":"memory.pack_change_preview","schema":1,"project_id":project_id,"as_of_ms":700,
                "unmaintained":{"memories":3,"by_category":[{"id":"swe:naming","memories":3}]},
            }})).unwrap()),
            ReplyKind::Clear(sample) => {
                let sample: Value = serde_json::from_str(sample).unwrap();
                let mut reply = sample["response"].clone();
                reply["result"]["project_id"] = project_id;
                Ok(serde_json::to_vec(&reply).unwrap())
            }
            ReplyKind::Refusal(code) => Err(service_call_error(subc_client_rs::CallError::Module(
                serde_json::from_value(json!({"code":code,"message":"preview refused","detail":{"index":0,"reason":"test refusal"}})).unwrap(),
            ))),
            ReplyKind::InvalidField(field) => Err(service_call_error(subc_client_rs::CallError::Module(
                serde_json::from_value(json!({"code":"invalid_params","message":"preview refused","detail":{"field":field}})).unwrap(),
            ))),
            ReplyKind::NoReply => std::future::pending().await,
        }
    }
}

pub(super) fn attach(
    f: &mut Fixture,
    provider: bool,
    reply: ReplyKind,
    probe: Option<Box<dyn Fn() + Send + Sync>>,
) -> Arc<Mc> {
    f.handler.provider_resolver = Arc::new(Provider(if provider {
        ProviderResolution::Provider("magic-context".into())
    } else {
        ProviderResolution::Unprovided
    }));
    let mc = Arc::new(Mc {
        calls: Mutex::default(),
        reply,
        probe,
    });
    f.handler.pack_preview_transport = mc.clone();
    mc
}

fn target() -> Value {
    json!({"project_id":"pj-vector-served-project","name":PACK,"version":"1.0.0"})
}

async fn set_domain(f: &Fixture, domain: &str) {
    f.success(
        CORE,
        "project.set_domain",
        json!({"project_id":"pj-vector-served-project","domain":domain,"request_key":"preview-domain"}),
    )
    .await;
}

pub(super) fn clear_call(domain: Option<&str>) -> Value {
    json!({"method":"memory.pack_change_preview","params":{
        "schema":1,"project_id":"pj-vector-served-project","clear":{"domain":domain},
    }})
}

async fn signed_chain(f: &mut Fixture) -> ((FakeRegistry, FakeRegistry), Value, Value, Value) {
    let (registry, pack) = registry_for(true).await;
    connect(&mut f.handler, &registry);
    let example_sources = f.handler.catalog_agent.sources.clone();
    let cortexkit = FakeRegistry::start().await;
    super::super::project_pack_defaults_tests::trust_fixture(f, &cortexkit);
    let cortexkit_sources = f.handler.catalog_agent.sources.clone();
    f.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        if scope == "@cortexkit" {
            cortexkit_sources(store, scope)
        } else {
            example_sources(store, scope)
        }
    });
    let parent = json!({"schema":"ck-package/v1","kind":"memory-profile","name":PARENT,"version":"1.0.0",
        "summary":"Parent memory pack","license":"MIT","source":"https://example.invalid/parent","files":[],
        "requires":{"capabilities":[],"packages":{"@cortexkit/memory-base":"^1"}},"body":{"role":"project","extends":BASE}});
    let base = json!({"schema":"ck-package/v1","kind":"memory-profile","name":BASE,"version":"1.0.0",
        "summary":"Base memory pack","license":"MIT","source":"https://example.invalid/base","files":[],
        "requires":{"capabilities":[],"packages":{}},"body":{"role":"base"}});
    let serve = super::super::project_pack_defaults_tests::serve_cortexkit_pack;
    serve(&cortexkit, PARENT, &parent);
    serve(&cortexkit, BASE, &base);
    f.handler
        .fetch_project_pack_root_for_test(PACK, "1.0.0")
        .await;
    install_fixture_pack(
        &f.handler.with_store(|store| Ok(store.clone())).unwrap(),
        &pack,
    );
    ((registry, cortexkit), pack, parent, base)
}

#[tokio::test(start_paused = true)]
async fn project_pack_preview_served_samples() {
    let _clock = hold_paused_clock();
    let mut f = Fixture::new("pack-change-preview-samples").await;
    let (_registry, target_pack, parent, base) = signed_chain(&mut f).await;
    attach(&mut f, false, ReplyKind::Affected, None);
    let current = f
        .success(DIRECT, SET, set("preview-current", Some("1.0.0")))
        .await;
    assert_eq!(current["pack"], target_pack);
    let principal = json!({"kind":"reserved","module_id":"phone"});
    let count = attach(&mut f, true, ReplyKind::Affected, None);
    let reply = record_on(
        &f,
        READER,
        principal.clone(),
        "pack-change-preview-count.json",
        PREVIEW,
        target(),
    )
    .await;
    assert_eq!(
        reply["result"],
        json!({"project_id":"pj-vector-served-project","target_pack":target_pack,"current_pack":current["pack"],"affected":3})
    );
    {
        let calls = count.calls.lock().unwrap();
        let proposed = &calls[0]["params"]["manifests"][0];
        assert_eq!(
            sha256_hex(proposed.to_string()),
            target_pack["manifest_sha256"]
        );
        assert_eq!(
            *calls,
            [json!({"method":"memory.pack_change_preview","params":{
                "schema":1,"project_id":"pj-vector-served-project","manifests":[proposed,parent,base],
            }})]
        );
    }

    let absent = attach(&mut f, false, ReplyKind::Affected, None);
    let reply = record_on(
        &f,
        READER,
        principal.clone(),
        "pack-change-preview-absent.json",
        PREVIEW,
        target(),
    )
    .await;
    assert_eq!(
        reply["result"]["count_unavailable"],
        json!({"reason":"capability_absent"})
    );
    assert!(reply["result"].get("affected").is_none());
    assert!(absent.calls.lock().unwrap().is_empty());

    let refused = attach(&mut f, true, ReplyKind::InvalidField("manifests"), None);
    let reply = record_on(
        &f,
        READER,
        principal.clone(),
        "pack-change-preview-refusal.json",
        PREVIEW,
        target(),
    )
    .await;
    assert_eq!(
        reply["result"]["count_unavailable"],
        json!({"reason":"magic_context_refused"})
    );
    assert_eq!(refused.calls.lock().unwrap().len(), 1);
    let reply = record_on(
        &f,
        READER,
        principal.clone(),
        "pack-change-preview-unknown-project.json",
        PREVIEW,
        json!({"project_id":"absent","name":PACK}),
    )
    .await;
    assert_eq!(reply["code"], "project_unknown");
    assert_eq!(refused.calls.lock().unwrap().len(), 1);

    set_domain(&f, DOMAIN).await;
    let clear = json!({"project_id":"pj-vector-served-project"});
    let chosen = attach(&mut f, true, ReplyKind::Clear(DOMAIN_DEFAULT), None);
    let reply = record_on(
        &f,
        READER,
        principal.clone(),
        "pack-change-preview-clear.json",
        PREVIEW,
        clear.clone(),
    )
    .await;
    assert_eq!(
        reply["result"],
        json!({"project_id":"pj-vector-served-project","current_pack":current["pack"],"target_pack":null,
            "affected":3,"default":{"state":"chosen","name":"@example/memory-clear",
            "version":"1.0.0","selected_by":"domain_default"}})
    );
    assert_eq!(*chosen.calls.lock().unwrap(), [clear_call(Some(DOMAIN))]);

    let old = attach(&mut f, true, ReplyKind::InvalidField("manifests"), None);
    let reply = record_on(
        &f,
        READER,
        principal,
        "pack-change-preview-clear-old-module.json",
        PREVIEW,
        clear.clone(),
    )
    .await;
    assert_eq!(
        reply["result"],
        json!({"project_id":"pj-vector-served-project","current_pack":current["pack"],"target_pack":null,
        "count_unavailable":{"reason":"clear_not_counted"}})
    );
    assert_eq!(*old.calls.lock().unwrap(), [clear_call(Some(DOMAIN))]);

    attach(&mut f, true, ReplyKind::InvalidField("clear"), None);
    let reply = f.success(READER, PREVIEW, clear).await;
    assert_eq!(
        reply["count_unavailable"],
        json!({"reason":"magic_context_refused"})
    );
}

#[tokio::test(start_paused = true)]
async fn project_pack_preview_clear_confirmation_uses_the_fallback() {
    for (domain, provider, response, impact) in [
        (
            Some(DOMAIN),
            true,
            ReplyKind::Clear(DOMAIN_DEFAULT),
            "@example/memory-clear takes over; nightly upkeep skips 3 memories.",
        ),
        (
            None,
            true,
            ReplyKind::Clear(BUNDLED_DEFAULT),
            "@cortexkit/memory-swe takes over; nightly upkeep skips 1 memories.",
        ),
        (
            Some("@example/domain-clear-unknown"),
            true,
            ReplyKind::Clear(UNRESOLVED_DEFAULT),
            "No pack takes over; nightly upkeep skips all 4 memories.",
        ),
        (
            Some("@example/domain-clear-conflict"),
            true,
            ReplyKind::Clear(CONFLICTING_DEFAULTS),
            "No pack takes over; nightly upkeep skips all 4 memories.",
        ),
        (
            Some(DOMAIN),
            true,
            ReplyKind::InvalidField("manifests"),
            "Magic Context can't count affected memories right now.",
        ),
        (
            Some(DOMAIN),
            true,
            ReplyKind::InvalidField("clear"),
            "Magic Context can't count affected memories right now.",
        ),
        (
            None,
            false,
            ReplyKind::Clear(BUNDLED_DEFAULT),
            "Magic Context can't count affected memories right now.",
        ),
    ] {
        let confirmer = Arc::new(Approve {
            summaries: Mutex::default(),
        });
        let mut f =
            Fixture::with_confirmer("pack-change-preview-clear-confirmation", confirmer.clone())
                .await;
        if let Some(domain) = domain {
            set_domain(&f, domain).await;
        }
        f.handler
            .with_store(|store| {
                store.with_principal("test").set_project_pack_for_test(
                    json!({"op":"project_pack.set",
                "project_id":"pj-vector-served-project","set_at_ms":699,"set_by":"test",
                "pack":{"name":PACK,"version":"1.0.0","manifest_sha256":"1".repeat(64),
                    "archive_sha256":"2".repeat(64),"publisher_fingerprint":"3".repeat(64)}}),
                )?;
                Ok(())
            })
            .unwrap();
        let probe = reopen_store_probe(&f);
        let mc = attach(&mut f, provider, response, Some(Box::new(probe)));
        let result = f
            .success(DIRECT, CLEAR, clear("preview-clear-confirm"))
            .await;
        assert_eq!(result["state"], "unset");
        let calls = mc.calls.lock().unwrap();
        if provider {
            assert_eq!(
                *calls,
                [clear_call(domain)],
                "commit must not re-read the preview"
            );
        } else {
            assert!(calls.is_empty());
        }
        let summary =
            format!("Clear the memory pack for project Served project? Memories stay. {impact}");
        assert_eq!(*confirmer.summaries.lock().unwrap(), [summary]);
    }
}

fn reopen_store_probe(f: &Fixture) -> impl Fn() + Send + Sync + 'static {
    let store = f.handler.store.clone();
    let descriptor = f.descriptor.clone();
    move || {
        // The store has a single-writer lease that survives every clone. An
        // open succeeds only if no request or catalog step retained a handle.
        let mut slot = store
            .try_lock()
            .expect("preview must not lock the store slot");
        drop(slot.take().unwrap());
        let mut reopened =
            RegistryStore::open(&descriptor).expect("preview retained the store's writer lease");
        reopened.set_root_records(true);
        *slot = Some(reopened);
    }
}

#[tokio::test(start_paused = true)]
async fn project_pack_preview_count_reaches_confirmation_without_a_store_handle() {
    let _clock = hold_paused_clock();
    let confirmer = Arc::new(Approve {
        summaries: Mutex::default(),
    });
    let mut f =
        Fixture::with_confirmer("pack-change-preview-confirmation", confirmer.clone()).await;
    let (_registry, target_pack, _, _) = signed_chain(&mut f).await;
    let probe = reopen_store_probe(&f);
    let mc = attach(&mut f, true, ReplyKind::Affected, Some(Box::new(probe)));
    let result = f
        .success(DIRECT, SET, set("preview-set-count", Some("1.0.0")))
        .await;
    assert_eq!(result["pack"], target_pack);
    assert_eq!(
        mc.calls.lock().unwrap().len(),
        1,
        "commit must not re-read the changing count"
    );
    let summaries = confirmer.summaries.lock().unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(
        summaries[0].contains("Nightly upkeep skips 3 memories"),
        "{}",
        summaries[0]
    );
    assert!(summaries[0].chars().count() <= entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT);
}

#[tokio::test(start_paused = true)]
async fn project_pack_preview_optional_count_never_blocks_confirmation() {
    for (provider, response, calls) in [
        (false, ReplyKind::Affected, 0),
        (true, ReplyKind::Refusal("invalid_params"), 1),
        (true, ReplyKind::NoReply, 1),
    ] {
        let clock = hold_paused_clock();
        let confirmer = Arc::new(Approve {
            summaries: Mutex::default(),
        });
        let mut f =
            Fixture::with_confirmer("pack-change-preview-unavailable", confirmer.clone()).await;
        let (_registry, target, _, _) = signed_chain(&mut f).await;
        let entered = Arc::new(Notify::new());
        let entered_probe = entered.clone();
        let mc = attach(
            &mut f,
            provider,
            response,
            Some(Box::new(move || entered_probe.notify_one())),
        );
        let request = tokio::time::timeout(
            Duration::from_secs(8),
            f.success(DIRECT, SET, set("preview-set-unavailable", Some("1.0.0"))),
        );
        tokio::pin!(request);
        if matches!(response, ReplyKind::NoReply) {
            tokio::select! {
                _ = entered.notified() => {},
                _ = &mut request => panic!("the preview returned before Magic Context was called"),
            }
            // Catalog work is done. Let the paused clock advance through the
            // preview deadline, but keep the outer timeout as a test guard.
            drop(clock);
        }
        let result = request
            .await
            .expect("the Magic Context deadline must not consume the approval budget");
        assert_eq!(result["pack"], target);
        assert_eq!(mc.calls.lock().unwrap().len(), calls);
        let summaries = confirmer.summaries.lock().unwrap();
        assert_eq!(summaries.len(), 1);
        assert!(summaries[0].contains(UNAVAILABLE), "{}", summaries[0]);
    }
}

#[tokio::test(start_paused = true)]
async fn project_pack_preview_unreadable_manifest_refuses_before_prompt() {
    let _clock = hold_paused_clock();
    let confirmer = Arc::new(Approve {
        summaries: Mutex::default(),
    });
    let mut f = Fixture::with_confirmer("pack-change-preview-unreadable", confirmer.clone()).await;
    let (_registry, _, _, _) = signed_chain(&mut f).await;
    let mc = attach(
        &mut f,
        true,
        ReplyKind::Refusal("manifest_unreadable"),
        None,
    );
    let expected = json!({"code":"manifest_unreadable","message":"preview refused","detail":{"index":0,"reason":"test refusal"}});
    assert_eq!(
        refusal(f.outcome(READER, PREVIEW, target()).await),
        expected
    );
    assert_eq!(
        refusal(
            f.outcome(DIRECT, SET, set("preview-unreadable", Some("1.0.0")))
                .await
        ),
        expected
    );
    assert!(confirmer.summaries.lock().unwrap().is_empty());
    assert_eq!(mc.calls.lock().unwrap().len(), 2);
    assert_eq!(
        f.success(
            DIRECT,
            GET,
            json!({"project_id":"pj-vector-served-project"})
        )
        .await["state"],
        "unset"
    );
}

#[tokio::test]
async fn project_pack_preview_catalog_job_does_not_return_a_store_handle() {
    let mut f = Fixture::new("pack-preview-trust-result").await;
    let (registry, _) = registry().await;
    connect(&mut f.handler, &registry);

    let trust = crate::catalog_sql::run(open_trust_job(
        Arc::downgrade(&f.handler.store),
        f.handler.catalog_agent.sources.clone(),
        &f.handler.catalog_sql,
        "@example".into(),
    ))
    .await
    .unwrap();
    f.handler.catalog_sql.wait().await;

    // Keep the job's result alive as it could be when the async request has
    // timed out. Once the tracker is idle it must not hold the writer lease.
    drop(f.handler.store.lock().unwrap().take());
    drop(RegistryStore::open(&f.descriptor).expect("idle catalog job result retained the store"));
    drop(trust);
}

#[tokio::test(start_paused = true)]
async fn project_pack_preview_fixture_drains_sql_after_count_timeout() {
    let _clock = hold_paused_clock();
    let mut f = Fixture::new("pack-preview-drain").await;
    let (_registry, _, _, _) = signed_chain(&mut f).await;
    let mc = attach(&mut f, true, ReplyKind::Affected, None);

    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let blocked = Mutex::new(Some((entered, gate)));
    let sources = f.handler.catalog_agent.sources.clone();
    f.handler.catalog_agent.sources = Arc::new(move |store, scope| {
        // The parent is first opened inside the optional count, after the
        // target resolves. Hold its SQLite handle past the count deadline.
        if scope == "@cortexkit" {
            let block = blocked.lock().unwrap().take();
            if let Some((entered, gate)) = block {
                entered.send(()).unwrap();
                let _ = gate.recv();
            }
        }
        sources(store, scope)
    });

    let preview = f.outcome(READER, PREVIEW, target());
    tokio::pin!(preview);
    tokio::select! {
        result = running => result.unwrap(),
        reply = &mut preview => panic!("preview finished before parent catalog SQL: {reply:?}"),
    }
    let past_count_deadline = tokio::time::sleep(Duration::from_secs(6));
    tokio::time::advance(Duration::from_secs(7)).await;
    // Let the timer driver observe the advanced clock before polling the reply.
    past_count_deadline.await;
    let early = crate::catalog_sql::tests::poll(preview.as_mut());
    release.send(()).unwrap();
    if early.is_ready() {
        f.handler.catalog_sql.wait().await;
        panic!("fixture returned before the timed-out catalog job released the store");
    }
    let HandlerOutcome::Response(reply) = preview.await else {
        panic!("a count timeout must leave the target preview available");
    };
    let decoded: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(decoded["result"]["count_unavailable"]["reason"], "timeout");
    assert!(mc.calls.lock().unwrap().is_empty());
}
