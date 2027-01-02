use super::*;

#[path = "cli_tests.rs"]
mod cli_tests;
use crate::catalog_card_status::METHOD as STATUS;
use crate::catalog_install_target::ReviewCommitProbe;
use crate::fake_daemon::DaemonSnapshot;
use crate::served_vectors::published_file;

#[path = "ability_review_tests.rs"]
mod ability_review_tests;
#[path = "capability_missing_tests.rs"]
mod capability_missing_tests;
#[path = "compact_flow_tests.rs"]
pub(in crate::catalog_agent::tests) mod compact_flow_tests;
#[path = "module_off_tests.rs"]
mod module_off_tests;
#[path = "pending_tests.rs"]
mod pending_tests;

const PLEXUS: &str = "plexus";
const ADA: &str = "agent_a1f00001";

struct Consumers {
    plugin: Arc<FakeConsumer>,
    skill: Arc<FakeConsumer>,
    plugin_state: Mutex<&'static str>,
    other_kinds: &'static [&'static str],
    catalog_read: tokio::sync::Notify,
}

#[async_trait]
impl ConsumerDiscovery for Consumers {
    async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
        let state = *self.plugin_state.lock().unwrap();
        self.catalog_read.notify_one();
        let mut modules = Vec::new();
        if state != "absent" {
            // "off" is Plexus turned off in the daemon's settings; a bare
            // "disabled" row carries no settings value, as during an update.
            let (state, configured_enabled) = match state {
                "off" => ("disabled", Some(false)),
                state => (state, None),
            };
            modules.push(json!({"module_id":PLEXUS,"display_name":"Service Connections","state":state,"ready":state == "running","roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[catalog_consumer::PLUGIN],"requires":[]}}));
            if let Some(enabled) = configured_enabled {
                modules[0]["configured_enabled"] = json!(enabled);
            }
        }
        modules.push(json!({"module_id":crate::WRITER_MODULE,"display_name":"Agent Coordination","ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":self.other_kinds,"requires":[]}}));
        Ok(crate::module_table::ModuleTable::from_catalog(
            DaemonSnapshot::new(1, vec![], modules).catalog,
        ))
    }

    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        Ok(match module {
            PLEXUS => self.plugin.clone(),
            crate::WRITER_MODULE => self.skill.clone(),
            _ => panic!("unexpected module {module}"),
        })
    }
}

fn check(section: &str) -> Value {
    json!({"ok":true,"card_section":section,"card_facts":{"plugin":PLUGIN},"card_picks":{
        "sections":[{"key":"alfonsos","kind":"alfonso","label":"Which Fonsos may use this plugin?",
            "min":0,"max":2,"options":[{"id":ADA,"label":"Ada"},{"id":"agent_a1f00002","label":"Grace"}]}]
    }})
}

pub(in crate::catalog_agent::tests) fn fleet_consumers(
    store: &RegistryStore,
) -> Arc<dyn ConsumerDiscovery> {
    Arc::new(Consumers {
        plugin: Arc::new(FakeConsumer {
            folder: store.store_folder().to_owned(),
            check_reply: Mutex::new(check("Plugin may use its bundled skill")),
            ready: AtomicBool::new(true),
            prefetch_refusals: Mutex::default(),
            calls: Mutex::default(),
        }),
        skill: fixture_consumers(store).consumer.clone(),
        plugin_state: Mutex::new("running"),
        other_kinds: &[catalog_consumer::SKILL],
        catalog_read: tokio::sync::Notify::new(),
    })
}

fn configure(f: &mut Fixture) -> Arc<FakeConsumer> {
    serve_plugin(&f.registry);
    let plugin = Arc::new(FakeConsumer {
        folder: f.store().store_folder().to_owned(),
        check_reply: Mutex::new(check("Plugin may use its bundled skill")),
        ready: AtomicBool::new(true),
        prefetch_refusals: Mutex::default(),
        calls: Mutex::default(),
    });
    f.tools.handler.catalog_agent.consumers = Arc::new(Consumers {
        plugin: plugin.clone(),
        skill: f.consumers.consumer.clone(),
        plugin_state: Mutex::new("running"),
        other_kinds: &[catalog_consumer::SKILL],
        catalog_read: tokio::sync::Notify::new(),
    });
    plugin
}

fn install(key: &str) -> Value {
    json!({"request_key":key,"add":[{"name":PLUGIN,"version":"1.0.0"}],"remove":[]})
}

fn approve(input: &Value, review: &Value, selections: Value) -> Value {
    let mut input = input.clone();
    input["approve"] = json!({"review_digest":review["review_digest"],"selections":selections});
    input
}

fn publish(file: &str, directory: &str, mut records: Vec<String>, ids: &[&Value]) {
    for (i, id) in ids.iter().enumerate() {
        let id = id.as_str().unwrap();
        let hex = id.strip_prefix("review-").unwrap();
        assert!(hex.len() == 32 && hex.bytes().all(|c| c.is_ascii_hexdigit()));
        for record in &mut records {
            *record = record.replace(id, &format!("review-{:032x}", i + 1));
        }
    }
    published_file(directory, file, records);
}

#[derive(Default)]
struct Confirm(Mutex<Vec<String>>);

#[async_trait]
impl OperatorConfirmer for Confirm {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert!(summary.starts_with("Computer packages:") || summary.starts_with("Update "));
        self.0.lock().unwrap().push(summary.into());
        Ok(())
    }

    async fn confirm_operation(
        &self,
        _: &str,
        _: crate::RouteKey,
        operation: &str,
    ) -> Result<(), OperatorConfirmError> {
        panic!("unexpected specific confirmation operation {operation}")
    }
}

const ABILITY: &str = "@example/ability-calendar-read";

fn serve_ability(registry: &FakeRegistry) {
    serve_ability_requiring(registry, &[]);
}

fn serve_ability_requiring(registry: &FakeRegistry, capabilities: &[&str]) {
    serve_ability_with_guide(registry, capabilities, None, b"Read calendar entries.\n");
}

fn serve_ability_with_guide(
    registry: &FakeRegistry,
    capabilities: &[&str],
    namespace: Option<&str>,
    guide: &[u8],
) {
    use entorhinal_catalog::{archive, sha256_hex};

    let files: [(&str, &[u8]); 3] = [
        ("calendar.wasm", b"\0asm\x01\0\0\0"),
        ("ability.json", b"{}\n"),
        ("GUIDE.md", guide),
    ];
    let mut manifest = json!({
        "schema":"ck-package/v1","name":ABILITY,"version":"1.0.0","kind":"ability",
        "summary":"Calendar read","license":"MIT","source":"https://example.invalid/calendar",
        "requires":{"capabilities":capabilities,"packages":{}},
        "files":files.map(|(path, bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})),
        "body":{
            "ability":{"module":"calendar.wasm","manifest":"ability.json","actions":{"reads":1,"acts":0},"platforms":["macos"]},
            "capability":{"tag":"ability:example.calendar_read/v1","title":"Calendar read","summary":"Read calendar entries","guide":"GUIDE.md"}
        }
    });
    if let Some(namespace) = namespace {
        manifest["body"]["ability"]["namespace"] = json!(namespace);
    }
    let manifest = manifest.to_string();
    let members = std::iter::once(archive::Member::regular("ck.json", manifest.as_bytes()))
        .chain(files.map(|(path, bytes)| archive::Member::regular(path, bytes)))
        .collect::<Vec<_>>();
    let archive = archive::write(&members).unwrap();
    serve_install_archive(registry, ABILITY, manifest, archive);
}

fn ability_install(key: &str) -> Value {
    json!({"request_key":key,"add":[{"name":ABILITY,"version":"1.0.0"}],"remove":[]})
}

fn configure_ability(f: &mut Fixture, platform: &'static str) -> Arc<Confirm> {
    serve_ability(&f.registry);
    f.tools.handler.install_platform_override = Some(platform);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *f.consumers.capability.lock().unwrap() = catalog_consumer::ABILITY.into();
    *f.consumers.consumer.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":"Read calendar entries","card_picks":{
            "sections":[{"key":"alfonsos","kind":"alfonso","label":"Which Fonsos may use this ability?",
                "min":0,"max":1,"options":[{"id":ADA,"label":"Ada"}]}]
        }
    });
    confirm
}

#[tokio::test]
async fn catalog_install_target_local_skips_activate_flow_without_ability_consumer() {
    let mut source = Fixture::flow().await;
    source.tools.handler.install_platform_override = Some("macos");
    source.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    configure_runtime_capability(&mut source);
    *source.consumers.extra.lock().unwrap() = Some(source.consumers.consumer.clone());
    *source.consumers.extra_capability.lock().unwrap() = catalog_consumer::ABILITY.into();
    result(
        source
            .op(
                Principal::Direct,
                SET,
                json!({
                    "request_key":"add-flow-and-ability",
                    "add":[{"name":FLOW_NAME,"version":"1.0.0"},{"name":ABILITY,"version":"1.0.0"}],
                    "remove":[]
                }),
            )
            .await,
    );
    let shared = source.store().catalog_install_selection().unwrap();

    let mut receiver = Fixture::flow().await;
    receiver.tools.handler.install_platform_override = Some("macos");
    configure_runtime_capability(&mut receiver);
    replace(
        &receiver.store(),
        shared.clone(),
        "receive-flow-and-ability",
    );
    approve_local(
        &receiver,
        shared
            .closure
            .iter()
            .filter(|pin| pin.kind == Kind::Flow)
            .cloned()
            .collect(),
    );
    let ability = fixture_consumers(&receiver.store()).consumer.clone();
    *receiver.consumers.extra_capability.lock().unwrap() = catalog_consumer::ABILITY.into();
    *receiver.consumers.extra.lock().unwrap() = Some(ability.clone());
    let work = receiver.tools.handler.install_work();
    for state in [
        "stopped",
        "starting",
        "restarting",
        "failed",
        "future_state",
    ] {
        *receiver.consumers.extra_state.lock().unwrap() = Some(state);
        let error = work
            .reconcile(
                || panic!("a non-running consumer must hold the generation"),
                109,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "consumer_unavailable", "{state}");
        assert_eq!(error.detail.unwrap()["module_id"], "zeta");
    }
    assert!(receiver
        .store()
        .catalog_install_generations()
        .unwrap()
        .is_empty());
    *receiver.consumers.extra.lock().unwrap() = None;
    assert!(work
        .reconcile(|| Ok("flow-only".into()), 110)
        .await
        .unwrap());
    let ability_pin = shared
        .closure
        .iter()
        .find(|pin| pin.kind == Kind::Ability)
        .unwrap();
    let ability_archive = &ability_pin.source.catalog().unwrap().archive_sha256;
    assert!(receiver
        .registry
        .calls
        .lock()
        .unwrap()
        .contains(&format!("/v1/archives/{ability_archive}")));
    let flow = crate::tests::reserved(crate::WRITER_MODULE);
    let ready = result(receiver.op(flow.clone(), GENERATION, json!({})).await);
    assert_eq!(ready["ready"][0]["closure"].as_array().unwrap().len(), 1);
    assert_eq!(ready["ready"][0]["closure"][0]["name"], FLOW_NAME);
    let skipped = json!([{"name":ABILITY,"version":"1.0.0","reason":"no_consumer"}]);
    let mut records = Vec::new();
    let status = crate::catalog_install_target::INSTALL_STATUS;
    let ready_status = result(
        call(
            &receiver,
            &mut records,
            "ready-with-skip",
            Principal::Direct,
            status,
            json!({}),
        )
        .await,
    );
    assert_eq!(ready_status["ready"][0]["skipped"], skipped);
    let acked = result(
        receiver
            .op(
                flow.clone(),
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":"flow-only"}),
            )
            .await,
    );
    assert_eq!(acked["generation"]["state"], "active");
    let active = result(
        call(
            &receiver,
            &mut records,
            "active-with-skip",
            Principal::Direct,
            status,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        active["active"],
        json!({"generation_id":"flow-only","state":"active","skipped":skipped})
    );
    assert_eq!(
        error_code(receiver.op(flow.clone(), status, json!({})).await),
        "caller_forbidden"
    );
    assert!(ability.calls.lock().unwrap().is_empty());
    let lock = receiver.store().catalog_install_selection().unwrap();
    assert_eq!(acked["generation"]["pin_digest"], lock.digest().unwrap());

    *receiver.consumers.extra_state.lock().unwrap() = Some("running");
    *receiver.consumers.extra.lock().unwrap() = Some(ability.clone());
    let error = work
        .reconcile(|| panic!("unapproved package must hold"), 111)
        .await
        .unwrap_err();
    assert_eq!(error.code, "publisher_trust_required");
    assert_eq!(error.detail.unwrap()["name"], ABILITY);
    let zeta = crate::tests::reserved("zeta");
    assert_eq!(
        result(receiver.op(zeta.clone(), GENERATION, json!({})).await)["active"]["closure"],
        json!([])
    );
    approve_local(&receiver, shared.closure);
    assert!(work
        .reconcile(|| Ok("flow-and-ability".into()), 112)
        .await
        .unwrap());
    let calls = ability.calls.lock().unwrap().clone();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["catalog_consumer.check", "catalog_consumer.prefetch"]
    );
    assert!(calls
        .iter()
        .all(|(_, params)| params["packages"][0]["name"] == ABILITY));
    let ack = json!({"target":"install","generation":"flow-and-ability"});
    let acked = result(
        receiver
            .op(
                flow.clone(),
                crate::catalog_agent::ACK_ACTIVATION,
                ack.clone(),
            )
            .await,
    );
    assert_eq!(acked["generation"]["state"], "ready");
    let acked = result(
        receiver
            .op(zeta, crate::catalog_agent::ACK_ACTIVATION, ack)
            .await,
    );
    assert_eq!(acked["generation"]["state"], "active");
    assert_eq!(acked["generation"]["closure"][0]["name"], ABILITY);

    *receiver.consumers.extra.lock().unwrap() = None;
    assert!(work
        .reconcile(|| Ok("flow-after-uninstall".into()), 113)
        .await
        .unwrap());
    let acked = result(
        receiver
            .op(
                flow,
                crate::catalog_agent::ACK_ACTIVATION,
                json!({"target":"install","generation":"flow-after-uninstall"}),
            )
            .await,
    );
    assert_eq!(acked["generation"]["state"], "active");
    published_file(
        "catalog-install-target-v1",
        "skipped-generation-status.json",
        records,
    );
}

fn configure_runtime_capability(f: &mut Fixture) {
    struct AbilityCapabilities;
    impl LocalCapabilities for AbilityCapabilities {
        fn tokens(&self, catalog: &crate::module_table::ModuleTable) -> Vec<String> {
            let mut tokens = TestCapabilities.tokens(catalog);
            tokens.extend(DaemonCapabilities::default().tokens(catalog));
            tokens
        }
    }
    serve_ability_requiring(&f.registry, &["cap/calendar.read@1"]);
    *f.consumers.extra_provides.lock().unwrap() = vec!["cap-calendar-read/v1"];
    f.tools.handler.catalog_agent.capabilities = Arc::new(AbilityCapabilities);
}

fn approve_local(f: &Fixture, packages: Vec<entorhinal_core::catalog_agent::CatalogPin>) {
    use entorhinal_core::catalog_install_target::{InstallApprovalSource, InstallApprovalWrite};
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    store
        .catalog_record_local_install_approval(
            &InstallApprovalWrite {
                source: InstallApprovalSource::ComputerPrompt,
                packages,
                review: None,
                tool_request: None,
            },
            &selection.digest().unwrap(),
            &Value::Null,
            100,
        )
        .unwrap();
}

#[tokio::test]
async fn catalog_install_target_local_skips_follow_turned_off_plexus_and_its_dependencies() {
    use crate::catalog_install_target::INSTALL_STATUS;
    let mut f = Fixture::flow().await;
    serve_plugin(&f.registry);
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let plugin = fixture_consumers(&f.store()).consumer.clone();
    let consumers = Arc::new(Consumers {
        plugin: plugin.clone(),
        skill: f.consumers.consumer.clone(),
        plugin_state: Mutex::new("off"),
        other_kinds: &[
            catalog_consumer::FLOW,
            catalog_consumer::SKILL,
            catalog_consumer::PERSONA,
        ],
        catalog_read: tokio::sync::Notify::new(),
    });
    f.tools.handler.catalog_agent.consumers = consumers.clone();
    let daemon = crate::fake_daemon::FakeDaemon::new(DaemonSnapshot::new(1, vec![], vec![]));
    f.tools.handler.provider_resolver = Arc::new(daemon.clone());
    result(f.op(Principal::Direct, SET, json!({
        "request_key":"flow-and-plugin","add":[{"name":FLOW_NAME,"version":"1.0.0"},{"name":PLUGIN,"version":"1.0.0"}]
    })).await);
    let work = f.tools.handler.install_work();
    let core = crate::tests::reserved(crate::WRITER_MODULE);
    let ack = |generation: &str| json!({"target":"install","generation":generation});
    assert!(work
        .reconcile(|| Ok("plexus-disabled".into()), 100)
        .await
        .unwrap());
    let active = result(
        f.op(
            core.clone(),
            crate::catalog_agent::ACK_ACTIVATION,
            ack("plexus-disabled"),
        )
        .await,
    );
    assert_eq!(active["generation"]["state"], "active");
    assert_eq!(active["generation"]["closure"].as_array().unwrap().len(), 1);
    assert_eq!(active["generation"]["closure"][0]["name"], FLOW_NAME);
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(
        status["active"]["skipped"],
        json!([
            {"name":NAME,"version":"1.0.0","reason":"dependent_skipped"},
            {"name":PLUGIN,"version":"1.0.0","reason":"no_consumer"}
        ])
    );
    assert!(plugin.calls.lock().unwrap().is_empty());

    // Let the background task read the still turned-off catalog once. No store
    // commit or retry tick is needed to wake it for the subsequent notice.
    consumers.catalog_read.notified().await;
    f.tools.handler.start_catalog_install_target();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        consumers.catalog_read.notified(),
    )
    .await
    .unwrap();
    *consumers.plugin_state.lock().unwrap() = "running";
    daemon.catalog_notice(Some(2));
    let ready_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let wake = f.tools.handler.commits.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
            if let Some(id) = status["ready"][0]["generation_id"].as_str() {
                assert_eq!(status["ready"][0]["skipped"], json!([]));
                break id.to_owned();
            }
            wake.await;
        }
    })
    .await
    .unwrap();
    f.tools.handler.stop_catalog_install_target().await;
    let calls = plugin.calls.lock().unwrap().clone();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["catalog_consumer.check", "catalog_consumer.prefetch"]
    );
    let core_ack = result(
        f.op(
            core.clone(),
            crate::catalog_agent::ACK_ACTIVATION,
            ack(&ready_id),
        )
        .await,
    );
    assert_eq!(core_ack["generation"]["state"], "ready");
    let plexus_ack = result(
        f.op(
            crate::tests::reserved(PLEXUS),
            crate::catalog_agent::ACK_ACTIVATION,
            ack(&ready_id),
        )
        .await,
    );
    assert_eq!(plexus_ack["generation"]["state"], "active");

    const PERSONA: &str = "@example/shared-skill-persona";
    let prompt = b"Use the shared skill.\n";
    let manifest = json!({
        "schema":"ck-package/v1","name":PERSONA,"version":"1.0.0","kind":"persona",
        "summary":"Persona with a skill","license":"MIT","source":"https://example.invalid/persona",
        "requires":{"capabilities":[],"packages":{NAME:"=1.0.0"}},
        "files":[{"path":"PROMPT.md","sha256":entorhinal_catalog::sha256_hex(prompt),"bytes":prompt.len()}],
        "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[{"skill":NAME,"need":"mandatory"}]}
    }).to_string();
    use entorhinal_catalog::archive::{write, Member};
    let archive = write(&[
        Member::regular("ck.json", manifest.as_bytes()),
        Member::regular("PROMPT.md", prompt),
    ])
    .unwrap();
    serve_install_archive(&f.registry, PERSONA, manifest, archive);
    result(
        f.op(
            Principal::Direct,
            SET,
            json!({"request_key":"add-persona","add":[{"name":PERSONA,"version":"1.0.0"}]}),
        )
        .await,
    );
    // A runtime stop reads `disabled` with no settings value. Plexus is still
    // installed, so the next generation waits for it instead of dropping the
    // active plugin.
    *consumers.plugin_state.lock().unwrap() = "disabled";
    let held = work
        .reconcile(
            || panic!("a runtime stop must not drop the active plugin"),
            101,
        )
        .await
        .unwrap_err();
    assert_eq!(held.code, "consumer_unavailable");
    assert_eq!(held.detail.unwrap()["module_id"], PLEXUS);

    // Uninstalling Plexus still skips the plugin, but the persona also needs
    // the shared skill, so the skill must stay in the resulting generation.
    *consumers.plugin_state.lock().unwrap() = "absent";
    assert!(work
        .reconcile(|| Ok("with-persona".into()), 101)
        .await
        .unwrap());
    let active = result(
        f.op(
            core,
            crate::catalog_agent::ACK_ACTIVATION,
            ack("with-persona"),
        )
        .await,
    );
    assert_eq!(active["generation"]["state"], "active");
    let closure = active["generation"]["closure"].as_array().unwrap();
    let skill = closure.iter().find(|pin| pin["name"] == NAME).unwrap();
    assert_eq!(skill["dependency_of"], json!([PLUGIN, PERSONA]));
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(
        status["active"]["skipped"],
        json!([{"name":PLUGIN,"version":"1.0.0","reason":"no_consumer"}])
    );
}

#[tokio::test]
async fn catalog_install_target_ability_platform_unsupported_served_vector() {
    let mut f = Fixture::new().await;
    let confirm = configure_ability(&mut f, "linux");
    let mut records = Vec::new();
    let outcome = call(
        &f,
        &mut records,
        "ability-platform-unsupported",
        Principal::Direct,
        SET,
        ability_install("unsupported-platform"),
    )
    .await;
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } = outcome else {
        panic!("expected platform refusal before the review");
    };
    assert_eq!(code, "platform_unsupported");
    assert_eq!(
        detail,
        json!({"field":"body.ability.platforms","platform":"linux"})
    );
    assert!(f.consumers.consumer.calls.lock().unwrap().is_empty());
    assert!(confirm.0.lock().unwrap().is_empty());
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());
    published_file(
        "catalog-install-target-v1",
        "platform-unsupported.json",
        records,
    );
}

#[tokio::test]
async fn catalog_install_target_ability_review_picks_and_activation() {
    let mut f = Fixture::new().await;
    // The served legacy ability has no namespace. It still reaches activation.
    let confirm = configure_ability(&mut f, "macos");
    let input = ability_install("review-ability");
    let review = result(f.op(Principal::Direct, SET, input.clone()).await);
    assert_eq!(review["state"], "review");
    assert_eq!(
        review["subject"],
        json!({"name":ABILITY,"version":"1.0.0","kind":"ability"})
    );
    assert_eq!(
        review["sections"][0]["label"],
        "Abilities (Agent Coordination)"
    );
    assert_eq!(review["picks"]["sections"][0]["options"][0]["id"], ADA);
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());
    assert!(confirm.0.lock().unwrap().is_empty());

    let selections = json!({"alfonsos":[ADA]});
    let installed = result(
        f.op(
            Principal::Direct,
            SET,
            approve(&input, &review, selections.clone()),
        )
        .await,
    );
    assert_eq!(installed["noop"], false);
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
    let store = f.store();
    let pins = store.catalog_install_selection().unwrap().pins;
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].kind, Kind::Ability);
    assert_eq!(pins[0].name, ABILITY);
    assert!(store.verify().unwrap().ok);

    let generation = "ability-ready";
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok(generation.into()), 110)
        .await
        .unwrap());
    let consumer = crate::tests::reserved(crate::WRITER_MODULE);
    let reply = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(reply["ready"][0]["closure"][0]["name"], ABILITY);
    assert_eq!(reply["ready"][0]["card_id"], review["review_id"]);
    let status = result(
        f.op(
            consumer.clone(),
            STATUS,
            json!({"card_id":review["review_id"]}),
        )
        .await,
    );
    assert_eq!(status["selections"][crate::WRITER_MODULE], selections);
    let ack = result(
        f.op(
            consumer,
            ACK_ACTIVATION,
            json!({"target":"install","generation":generation}),
        )
        .await,
    );
    assert_eq!(ack["generation"]["state"], "active");

    let removed = result(
        f.op(
            Principal::Direct,
            SET,
            json!({
                "request_key":"remove-ability","add":[],"remove":[ABILITY]
            }),
        )
        .await,
    );
    assert_eq!(removed["noop"], false);
    assert!(store.catalog_install_selection().unwrap().pins.is_empty());
}

#[tokio::test]
async fn catalog_install_target_ability_checks_guide_before_review() {
    for guide in [b"".as_slice(), b"Read calendar entries.\xff"] {
        let mut f = Fixture::new().await;
        let confirm = configure_ability(&mut f, "macos");
        serve_ability_with_guide(&f.registry, &[], None, guide);
        let response = f
            .op(Principal::Direct, SET, ability_install("bad-guide"))
            .await;
        let HandlerOutcome::ErrorWithDetail { code, detail, .. } = response else {
            panic!("expected a guide refusal, got {response:?}");
        };
        assert_eq!(code, "manifest_invalid");
        assert_eq!(detail["field"], "body.capability.guide");
        assert!(confirm.0.lock().unwrap().is_empty());
    }

    let mut f = Fixture::new().await;
    configure_ability(&mut f, "macos");
    serve_ability_with_guide(&f.registry, &[], Some("calendar_read"), b"Read entries.\n");
    let review = result(
        f.op(Principal::Direct, SET, ability_install("guide-text"))
            .await,
    );
    assert_eq!(review["state"], "review");
}

#[tokio::test]
async fn catalog_install_target_ability_tool_checks_target_picks_instead_of_agent_kind_slots() {
    let mut f = Fixture::new().await;
    let confirm = configure_ability(&mut f, "macos");
    let app = f.op(Principal::Direct, crate::catalog_app_install::APP_INSTALL, json!({
        "agent_id":f.tools.agents[0],"package":ABILITY,"version":"1.0.0","request_key":"app-ability"
    })).await;
    assert_eq!(error_code(app), "operation_retired");
    let agent = f.install_package(ABILITY).await;
    assert_eq!(error_code(agent), "consent_picks_unsupported");
    assert!(confirm.0.lock().unwrap().is_empty());
    let calls = f.consumers.consumer.calls.lock().unwrap();
    assert!(calls
        .iter()
        .any(|(method, params)| method == "catalog_consumer.check"
            && params.get("agent_id").is_none()));
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .closure
        .is_empty());
}

#[tokio::test]
async fn catalog_install_target_review_connection_needs_do_not_block_approval() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    *plugin.check_reply.lock().unwrap() = json!({
        "ok":true,"card_section":"Plugin review","needs":[{"provider":"notion"}]
    });
    let mut records = Vec::new();
    let input = install("review-connect-plugin");
    let review = result(
        call(
            &f,
            &mut records,
            "connect",
            Principal::Direct,
            SET,
            input.clone(),
        )
        .await,
    );
    assert_eq!(review["state"], "review");
    let connect_ref = review["needs"][0]["connect_ref"].as_str().unwrap();
    assert_eq!(
        review["needs"],
        json!([{"provider":"notion","consumer":PLEXUS,"connect_ref":connect_ref}])
    );
    *plugin.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Plugin review"});

    let installed = result(
        call(
            &f,
            &mut records,
            "approve",
            Principal::Direct,
            SET,
            approve(&input, &review, Value::Null),
        )
        .await,
    );
    assert!(!installed.to_string().contains(connect_ref));
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
    let calls = plugin.calls.lock().unwrap();
    let checks: Vec<_> = calls
        .iter()
        .filter(|(method, params)| {
            method == "catalog_consumer.check"
                && params["plan_id"]
                    .as_str()
                    .unwrap()
                    .starts_with("install-preview:")
        })
        .collect();
    assert_eq!(checks.len(), 3);
    assert!(checks
        .iter()
        .all(|(_, params)| params["connect_ref"] == connect_ref));
    assert!(calls
        .iter()
        .filter(|(method, _)| method == "catalog_consumer.prefetch")
        .all(|(_, params)| params.get("connect_ref").is_none()));
}

#[tokio::test]
async fn catalog_install_target_review_connection_needs_refuse_invalid_resources() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    for (i, resource) in [
        json!(""),
        json!(null),
        json!(5),
        json!("http://example.com/mcp"),
        json!("https://example.com/mcp\t"),
        json!(format!("https://example.com/{}", "é".repeat(1_024))),
    ]
    .into_iter()
    .enumerate()
    {
        *plugin.check_reply.lock().unwrap() = json!({
            "ok":true,"card_section":"Plugin review","needs":[{"provider":"mcp","resource":resource}]
        });
        let outcome = f
            .op(
                Principal::Direct,
                SET,
                install(&format!("invalid-resource-{i}")),
            )
            .await;
        assert!(
            matches!(&outcome, HandlerOutcome::ErrorWithDetail { code, detail, .. }
                if code == "consumer_contract_violation"
                    && *detail == json!({"module_id":PLEXUS,"field":"needs"})),
            "invalid resource {i} was not refused: {outcome:?}"
        );
    }
}

#[tokio::test]
async fn catalog_install_target_review_connection_needs_bind_distinct_resources() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let set_needs = |paths: &[&str]| {
        let needs: Vec<_> = paths
            .iter()
            .map(|path| json!({"provider":"mcp","resource":format!("https://example.com/{path}")}))
            .collect();
        *plugin.check_reply.lock().unwrap() = json!({
            "ok":true,"card_section":"Plugin review","needs":needs
        });
    };
    let input = install("review-resource-plugin");
    set_needs(&["a", "b"]);
    let review = result(f.op(Principal::Direct, SET, input.clone()).await);
    assert_eq!(review["state"], "review");

    set_needs(&["c", "a", "c"]);
    let outcome = f
        .op(
            Principal::Direct,
            SET,
            approve(&input, &review, Value::Null),
        )
        .await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        detail: refreshed,
        ..
    } = outcome
    else {
        panic!("expected a replacement review, got {outcome:?}");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(review["review_digest"], refreshed["review_digest"]);
    assert!(confirm.0.lock().unwrap().is_empty());
    let connect_ref = review["needs"][0]["connect_ref"].as_str().unwrap();
    assert_eq!(
        refreshed["needs"],
        json!([
            {"provider":"mcp","resource":"https://example.com/a","consumer":PLEXUS,"connect_ref":connect_ref},
            {"provider":"mcp","resource":"https://example.com/c","consumer":PLEXUS,"connect_ref":connect_ref}
        ])
    );
    assert_eq!(
        result(f.op(Principal::Direct, SET, input.clone()).await),
        refreshed
    );

    set_needs(&["a", "c"]);
    let installed = result(
        f.op(
            Principal::Direct,
            SET,
            approve(&input, &refreshed, Value::Null),
        )
        .await,
    );
    assert_eq!(installed["noop"], false);
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_install_target_review_preview_approve_and_handoff_vectors() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let (release, resume) = std::sync::mpsc::channel();
    let probe = Arc::new(ReviewCommitProbe {
        written: tokio::sync::Notify::new(),
        resume: Mutex::new(resume),
    });
    f.tools.handler.install_review_commit_probe = Some(probe.clone());

    let mut records = Vec::new();
    let input = install("review-plugin");
    let review = result(
        call(
            &f,
            &mut records,
            "review-picks",
            Principal::Direct,
            SET,
            input.clone(),
        )
        .await,
    );
    assert_eq!(review["state"], "review");
    assert_eq!(
        review["subject"],
        json!({"name":PLUGIN,"version":"1.0.0","kind":"plugin"})
    );
    assert_eq!(review["presence"], true);
    assert_eq!(review["picks"], check("")["card_picks"]);
    assert!(f
        .store()
        .catalog_install_selection()
        .unwrap()
        .pins
        .is_empty());
    assert!(confirm.0.lock().unwrap().is_empty());

    let valid = json!({"alfonsos":[ADA]});
    *plugin.check_reply.lock().unwrap() = check("Plugin may use the reviewed bundled skill");
    let changed = call(
        &f,
        &mut records,
        "review-changed",
        Principal::Direct,
        SET,
        approve(&input, &review, valid.clone()),
    )
    .await;
    let HandlerOutcome::ErrorWithDetail {
        code,
        detail: refreshed,
        ..
    } = changed
    else {
        panic!("approval did not return the changed review");
    };
    assert_eq!(code, "review_changed");
    assert_ne!(review["review_digest"], refreshed["review_digest"]);
    assert_ne!(review["review_id"], refreshed["review_id"]);
    let wrong = approve(&input, &refreshed, json!({"alfonsos":["not-offered"]}));
    let refused = call(
        &f,
        &mut records,
        "pick-invalid",
        Principal::Direct,
        SET,
        wrong,
    )
    .await;
    assert!(
        matches!(refused, HandlerOutcome::ErrorWithDetail { code, detail, .. } if code == "pick_invalid" && detail["section"] == "alfonsos")
    );
    assert!(confirm.0.lock().unwrap().is_empty());

    let card_id = &refreshed["review_id"];
    let status_input = json!({"card_id":card_id});
    let params = approve(&input, &refreshed, valid.clone());
    let write = call(
        &f,
        &mut records,
        "approve-installed",
        Principal::Direct,
        SET,
        params.clone(),
    );
    let mut statuses = Vec::new();
    let interleave = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), probe.written.notified())
            .await
            .unwrap();
        let selection = f.store().catalog_install_selection().unwrap();
        assert_eq!(selection.pins.len(), 1, "pins have already committed");
        assert_eq!(selection.pins[0].card_id, None, "no receipt in shared pins");
        assert!(f.tools.handler.install_review_commit.try_lock().is_err());
        let pending = result(
            call(
                &f,
                &mut statuses,
                "pending",
                crate::tests::reserved(PLEXUS),
                STATUS,
                status_input.clone(),
            )
            .await,
        );
        assert_eq!(pending["state"], "pending");
        assert!(!pending["picks_digest"].as_str().unwrap().is_empty());
        assert!(pending.get("selections").is_none());

        let work = f.tools.handler.install_work();
        let mut reconcile = Box::pin(work.reconcile(|| Ok("reviewed-generation".into()), 110));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(250), &mut reconcile)
                .await
                .is_err(),
            "reconcile must wait even though the shared pins are already readable"
        );
        release.send(()).unwrap();
        assert!(reconcile.await.unwrap());
    };
    let (installed, ()) = tokio::join!(write, interleave);
    let installed = result(installed);
    assert_eq!(installed["noop"], false);
    assert_eq!(confirm.0.lock().unwrap().len(), 1);
    assert_eq!(
        result(f.op(Principal::Direct, SET, params).await),
        installed
    );
    assert_eq!(
        confirm.0.lock().unwrap().len(),
        1,
        "a settled review replays its result"
    );

    let approved = result(
        call(
            &f,
            &mut statuses,
            "approved",
            crate::tests::reserved(PLEXUS),
            STATUS,
            status_input,
        )
        .await,
    );
    assert_eq!(approved["state"], "approved");
    assert_eq!(approved["answered_at_ms"], clock());
    assert_eq!(approved["facts"][PLEXUS], json!({"plugin":PLUGIN}));
    assert_eq!(approved["selections"], json!({PLEXUS:valid}));
    assert!(plugin
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(method, request)| method == "catalog_consumer.prefetch"
            && request["card_id"] == *card_id
            && request.get("agent_id").is_none()));
    assert!(f
        .consumers
        .consumer
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(method, request)| method == "catalog_consumer.prefetch"
            && request.get("card_id").is_none()));
    let generations = result(
        f.op(crate::tests::reserved(PLEXUS), GENERATION, json!({}))
            .await,
    );
    assert_eq!(generations["ready"][0]["card_id"], *card_id);
    let acked = result(
        f.op(
            crate::tests::reserved(PLEXUS),
            ACK_ACTIVATION,
            json!({"target":"install","generation":"reviewed-generation"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["card_id"], *card_id);

    let mut receiving = Fixture::new().await;
    let receiving_plugin = configure(&mut receiving);
    let shared = f.store().catalog_install_selection().unwrap();
    replace(&receiving.store(), shared, "receive-reviewed-install");
    let remote_confirm = Arc::new(Confirm::default());
    receiving.tools.handler.operator_confirmer = remote_confirm.clone();
    // The operator can approve the publisher on this computer without
    // choosing which Alfonsos may use a plugin already in the shared target.
    let unchanged = result(
        receiving
            .op(Principal::Direct, SET, install("confirm-held-plugin"))
            .await,
    );
    assert_eq!(unchanged["noop"], true);
    assert_eq!(remote_confirm.0.lock().unwrap().len(), 1);
    assert!(receiving
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("other-computer".into()), 110)
        .await
        .unwrap());
    let other = result(
        receiving
            .op(crate::tests::reserved(PLEXUS), GENERATION, json!({}))
            .await,
    );
    assert!(other["ready"][0].get("card_id").is_none());
    assert!(receiving_plugin
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(method, request)| method == "catalog_consumer.prefetch"
            && request.get("card_id").is_none()));

    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    let expired = result(
        call(
            &f,
            &mut statuses,
            "expired",
            crate::tests::reserved(PLEXUS),
            STATUS,
            json!({"card_id":review["review_id"]}),
        )
        .await,
    );
    assert_eq!(expired["state"], "expired");
    assert!(expired.get("answered_at_ms").is_none());
    assert_eq!(
        error_code(
            f.op(
                Principal::Direct,
                SET,
                approve(&input, &review, json!({"alfonsos":[ADA]}))
            )
            .await
        ),
        "review_changed"
    );

    let ids = &[&review["review_id"], card_id];
    let selection = f.store().catalog_install_selection().unwrap();
    for record in &mut records {
        *record = record.replace(selection.incarnation(PLUGIN), &"41".repeat(16));
    }
    publish("reviews.json", "catalog-install-target-v1", records, ids);
    publish(
        "install-target-reviews.json",
        "catalog-card-status-v1",
        statuses,
        ids,
    );
}

#[tokio::test]
async fn catalog_install_target_review_card_status_admits_only_its_consumer() {
    let mut f = Fixture::new().await;
    let plugin = configure(&mut f);
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    let own = result(f.op(Principal::Direct, SET, install("own-review")).await);
    assert_eq!(own["state"], "review");
    let status_input = json!({"card_id":own["review_id"]});
    assert_eq!(
        error_code(f.op(Principal::Direct, STATUS, status_input.clone()).await),
        "caller_forbidden"
    );
    let pending = result(
        f.op(crate::tests::reserved(PLEXUS), STATUS, status_input)
            .await,
    );
    assert_eq!(pending["state"], "pending");
    assert_eq!(pending["facts"][PLEXUS], json!({"plugin":PLUGIN}));

    *plugin.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Plugin verified"});
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Skill verified","card_facts":{"skill":NAME}});
    let other_input = install("other-module-review");
    let other = result(f.op(Principal::Direct, SET, other_input.clone()).await);
    assert_eq!(other["state"], "review", "facts alone require review");
    let status_input = json!({"card_id":other["review_id"]});
    let hidden = result(
        f.op(crate::tests::reserved(PLEXUS), STATUS, status_input.clone())
            .await,
    );
    assert_eq!(hidden, json!({"state":"unknown"}));
    let visible = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            STATUS,
            status_input,
        )
        .await,
    );
    assert_eq!(
        visible["facts"][crate::WRITER_MODULE],
        json!({"skill":NAME})
    );

    f.tools.handler.clock = || clock() + crate::consent::CARD_LIFETIME_MS;
    let mut expired = other_input;
    expired["approve"] = json!({"review_digest":other["review_digest"]});
    assert_eq!(
        error_code(f.op(Principal::Direct, SET, expired).await),
        "review_expired"
    );
    assert!(confirm.0.lock().unwrap().is_empty());
}
