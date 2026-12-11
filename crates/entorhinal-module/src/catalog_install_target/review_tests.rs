use super::*;
use crate::catalog_card_status::METHOD as STATUS;
use crate::catalog_install_target::ReviewCommitProbe;
use crate::fake_daemon::DaemonSnapshot;
use crate::served_vectors::published_file;

#[path = "pending_tests.rs"]
mod pending_tests;

const PLEXUS: &str = "plexus";
const ADA: &str = "agent_a1f00001";

struct Consumers {
    plugin: Arc<FakeConsumer>,
    skill: Arc<FakeConsumer>,
}

#[async_trait]
impl ConsumerDiscovery for Consumers {
    async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
        Ok(DaemonSnapshot::new(
            1,
            [PLEXUS, crate::WRITER_MODULE]
                .map(|module_id| json!({"module_id":module_id,"enabled":true,"state":"running","live":true,"health":"ok"}))
                .to_vec(),
            vec![],
        ).supervisor)
    }

    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        Ok(DaemonSnapshot::new(
            1,
            vec![],
            [(PLEXUS, catalog_consumer::PLUGIN, "Service Connections"), (crate::WRITER_MODULE, catalog_consumer::SKILL, "Agent Coordination")]
                .map(|(module_id, kind, display_name)| json!({"module_id":module_id,"display_name":display_name,"ready":true,"roles":[consumer_role()],"control_ops":[],"capabilities":{"provides":[kind],"requires":[]}}))
                .to_vec(),
        ).catalog)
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
        "sections":[{"key":"alfonsos","kind":"alfonso","label":"Which Alfonsos may use this plugin?",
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
        assert!(summary.starts_with("Computer packages:"));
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
    use entorhinal_catalog::{archive, sha256_hex};

    let files: [(&str, &[u8]); 3] = [
        ("calendar.wasm", b"\0asm\x01\0\0\0"),
        ("ability.json", b"{}\n"),
        ("GUIDE.md", b"Read calendar entries.\n"),
    ];
    let manifest = json!({
        "schema":"ck-package/v1","name":ABILITY,"version":"1.0.0","kind":"ability",
        "summary":"Calendar read","license":"MIT","source":"https://example.invalid/calendar",
        "requires":{"capabilities":[],"packages":{}},
        "files":files.map(|(path, bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})),
        "body":{
            "ability":{"module":"calendar.wasm","manifest":"ability.json","actions":{"reads":1,"acts":0},"platforms":["macos"]},
            "capability":{"tag":"ability:example.calendar_read/v1","title":"Calendar read","summary":"Read calendar entries","guide":"GUIDE.md"}
        }
    }).to_string();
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
            "sections":[{"key":"alfonsos","kind":"alfonso","label":"Which Alfonsos may use this ability?",
                "min":0,"max":1,"options":[{"id":ADA,"label":"Ada"}]}]
        }
    });
    confirm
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
