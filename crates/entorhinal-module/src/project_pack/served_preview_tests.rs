use super::*;
use crate::log_client::{service_call_error, TransportError};
use crate::project_pack::{PreviewTransport, PREVIEW};
use crate::sessions::{ProviderResolution, ProviderResolver};
use async_trait::async_trait;
use std::sync::Mutex;

const UNAVAILABLE: &str = "Magic Context can't count affected memories right now";
const PARENT: &str = "@cortexkit/memory-parent";
const BASE: &str = "@cortexkit/memory-base";

struct Provider(ProviderResolution);

#[async_trait]
impl ProviderResolver for Provider {
    async fn resolve_provider(&self, capability: &str) -> ProviderResolution {
        assert_eq!(capability, "memory-pack/v1");
        self.0.clone()
    }
}

#[derive(Clone, Copy)]
enum ReplyKind {
    Affected,
    Refusal(&'static str),
    NoReply,
}

struct Mc {
    calls: Mutex<Vec<Value>>,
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
            ReplyKind::Refusal(code) => Err(service_call_error(subc_client_rs::CallError::Module(
                serde_json::from_value(json!({"code":code,"message":"preview refused","detail":{"index":0,"reason":"test refusal"}})).unwrap(),
            ))),
            ReplyKind::NoReply => std::future::pending().await,
        }
    }
}

fn attach(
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
    json!({"project_id":"served-project","name":PACK,"version":"1.0.0"})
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
    ((registry, cortexkit), pack, parent, base)
}

#[tokio::test]
async fn project_pack_preview_served_samples() {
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
        json!({"project_id":"served-project","target_pack":target_pack,"current_pack":current["pack"],"affected":3})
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
                "schema":1,"project_id":"served-project","manifests":[proposed,parent,base],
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

    let refused = attach(&mut f, true, ReplyKind::Refusal("invalid_params"), None);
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
        principal,
        "pack-change-preview-unknown-project.json",
        PREVIEW,
        json!({"project_id":"absent","name":PACK}),
    )
    .await;
    assert_eq!(reply["code"], "project_unknown");

    let reply = f
        .success(DIRECT, PREVIEW, json!({"project_id":"served-project"}))
        .await;
    assert_eq!(
        reply,
        json!({"project_id":"served-project","current_pack":current["pack"],"target_pack":null,
        "count_unavailable":{"reason":"clear_not_counted"}})
    );
    assert_eq!(
        refused.calls.lock().unwrap().len(),
        1,
        "clear and unknown project must not call Magic Context"
    );
}

#[tokio::test]
async fn project_pack_preview_count_reaches_confirmation_without_a_store_handle() {
    let confirmer = Arc::new(Approve {
        summaries: Mutex::default(),
    });
    let mut f =
        Fixture::with_confirmer("pack-change-preview-confirmation", confirmer.clone()).await;
    let (_registry, target_pack, _, _) = signed_chain(&mut f).await;
    let store = f.handler.store.clone();
    let descriptor = f.descriptor.clone();
    let probe = move || {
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
    };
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

#[tokio::test]
async fn project_pack_preview_optional_count_never_blocks_confirmation() {
    for (provider, response, calls) in [
        (false, ReplyKind::Affected, 0),
        (true, ReplyKind::Refusal("invalid_params"), 1),
        (true, ReplyKind::NoReply, 1),
    ] {
        let confirmer = Arc::new(Approve {
            summaries: Mutex::default(),
        });
        let mut f =
            Fixture::with_confirmer("pack-change-preview-unavailable", confirmer.clone()).await;
        let (_registry, target, _, _) = signed_chain(&mut f).await;
        let mc = attach(&mut f, provider, response, None);
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            f.success(DIRECT, SET, set("preview-set-unavailable", Some("1.0.0"))),
        )
        .await
        .expect("the Magic Context deadline must not consume the approval budget");
        assert_eq!(result["pack"], target);
        assert_eq!(mc.calls.lock().unwrap().len(), calls);
        let summaries = confirmer.summaries.lock().unwrap();
        assert_eq!(summaries.len(), 1);
        assert!(summaries[0].contains(UNAVAILABLE), "{}", summaries[0]);
    }
}

#[tokio::test]
async fn project_pack_preview_unreadable_manifest_refuses_before_prompt() {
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
        f.success(DIRECT, GET, json!({"project_id":"served-project"}))
            .await["state"],
        "unset"
    );
}
