//! A consumer's check of this computer's install generation can leave out
//! packages that need a module turned off here (`module_off`). Everything else
//! still installs, and the next generation after the module is turned back on
//! checks those packages again.
use super::*;
use crate::catalog_install_target::INSTALL_STATUS;
use std::collections::BTreeMap;

const SAMPLES: &str = "catalog-consumer-skipped-v1";
const INSTALLED: &str = "catalog.installed";
const CHECK: &str = "catalog_consumer.check";

/// Service Connections as the daemon lists it: no package kinds, turned off
/// or on in the daemon's settings.
fn plexus_row(enabled: bool) -> Value {
    json!({"module_id":PLEXUS,"display_name":"Service Connections",
        "state":if enabled { "running" } else { "disabled" },"ready":enabled,
        "configured_enabled":enabled,"roles":[],"control_ops":[],
        "capabilities":{"provides":[],"requires":[]}})
}

fn flow_off() -> Value {
    json!({"package":FLOW_NAME,"version":"1.0.0","code":"module_off","module":PLEXUS})
}

fn skipping(entries: Value) -> Value {
    json!({"ok":true,"card_section":"Verified flow section","skipped":entries})
}

fn methods(consumer: &FakeConsumer) -> Vec<String> {
    let calls = consumer.calls.lock().unwrap();
    calls.iter().map(|(method, _)| method.clone()).collect()
}

/// A computer receiving a shared flow and ability, both approved here. The
/// flow consumer and a module consuming abilities (`zeta`) are running, and
/// Service Connections is turned off.
async fn receiver() -> (Fixture, Arc<FakeConsumer>) {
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
    approve_local(&receiver, shared.closure);
    let ability = fixture_consumers(&receiver.store()).consumer.clone();
    *receiver.consumers.extra_capability.lock().unwrap() = catalog_consumer::ABILITY.into();
    *receiver.consumers.extra.lock().unwrap() = Some(ability.clone());
    receiver
        .consumers
        .listed
        .lock()
        .unwrap()
        .push(plexus_row(false));
    (receiver, ability)
}

fn closure_names(generation: &Value) -> Vec<&str> {
    generation["closure"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pin| pin["name"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn catalog_install_target_module_off_skips_flow_until_module_is_on() {
    let (f, ability) = receiver().await;
    let flows = f.consumers.consumer.clone();
    let reply = skipping(json!([flow_off()]));
    *flows.check_reply.lock().unwrap() = reply.clone();
    let work = f.tools.handler.install_work();
    assert!(work
        .reconcile(|| Ok("module-off".into()), 110)
        .await
        .unwrap());

    // The flow consumer skipped its only package, so it gets no prefetch and
    // need not acknowledge. The ability installs as usual.
    assert_eq!(methods(&flows), [CHECK]);
    assert_eq!(methods(&ability), [CHECK, "catalog_consumer.prefetch"]);
    let request = flows.calls.lock().unwrap()[0].1.clone();
    assert_eq!(request["skip_codes"], json!(["module_off"]));
    assert_eq!(request["plan_id"], "module-off");
    assert_eq!(
        ability.calls.lock().unwrap()[0].1["skip_codes"],
        json!(["module_off"])
    );
    published_file(
        SAMPLES,
        "check-module-off.json",
        vec![format!(
            "  {}",
            json!({
                "case":"module-off",
                "request_bytes":json!({"method":CHECK,"params":request}).to_string(),
                "outcome":"response",
                "reply_bytes":json!({"result":reply}).to_string(),
            })
        )],
    );

    let zeta = crate::tests::reserved("zeta");
    let ready = result(f.op(zeta.clone(), GENERATION, json!({})).await);
    assert_eq!(closure_names(&ready["ready"][0]), [ABILITY]);
    let skipped =
        json!([{"name":FLOW_NAME,"version":"1.0.0","reason":"module_off","module":PLEXUS}]);
    let mut records = Vec::new();
    let status = result(
        call(
            &f,
            &mut records,
            "ready-with-module-off",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(status["ready"][0]["skipped"], skipped);
    let acked = result(
        f.op(
            zeta,
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"module-off"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active");
    let status = result(
        call(
            &f,
            &mut records,
            "active-with-module-off",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(
        status["active"],
        json!({"generation_id":"module-off","state":"active","skipped":skipped})
    );
    let installed = result(
        call(
            &f,
            &mut records,
            "installed-with-module-off",
            Principal::Direct,
            INSTALLED,
            json!({}),
        )
        .await,
    );
    let here: BTreeMap<_, _> = installed["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["name"].as_str().unwrap(), row["here"].clone()))
        .collect();
    assert_eq!(
        here,
        BTreeMap::from([(ABILITY, json!("active")), (FLOW_NAME, json!("skipped"))])
    );
    // Reviews treat the recorded skip like a package no consumer here uses.
    let selection = f.store().catalog_install_selection().unwrap();
    assert_eq!(
        work.recorded_module_off(&selection, &selection)
            .await
            .unwrap(),
        catalog_consumer::ModuleOff::from([(FLOW_NAME.into(), PLEXUS.into())])
    );

    // While Service Connections stays off, the recorded skip stands and no
    // pass prepares a new generation.
    for now in 111..114 {
        assert!(!work
            .reconcile(|| panic!("Service Connections is still off"), now)
            .await
            .unwrap());
    }
    assert_eq!(methods(&flows), [CHECK]);

    // Turning it on rebuilds once, and the flow consumer now checks the flow
    // without skipping it.
    *f.consumers.listed.lock().unwrap() = vec![plexus_row(true)];
    *flows.check_reply.lock().unwrap() = json!({"ok":true,"card_section":"Verified flow section"});
    assert!(work
        .reconcile(|| Ok("module-on".into()), 114)
        .await
        .unwrap());
    assert!(!work
        .reconcile(
            || panic!("one rebuild after Service Connections is on"),
            115
        )
        .await
        .unwrap());
    let status = result(
        call(
            &f,
            &mut records,
            "ready-after-module-on",
            Principal::Direct,
            INSTALL_STATUS,
            json!({}),
        )
        .await,
    );
    assert_eq!(status["ready"][0]["generation_id"], "module-on");
    assert_eq!(status["ready"][0]["skipped"], json!([]));
    let writer = crate::tests::reserved(crate::WRITER_MODULE);
    let ready = result(f.op(writer, GENERATION, json!({})).await);
    assert_eq!(closure_names(&ready["ready"][0]), [FLOW_NAME]);
    assert!(work
        .recorded_module_off(&selection, &selection)
        .await
        .unwrap()
        .is_empty());
    published_file(SAMPLES, "install-status.json", records);
}

#[tokio::test]
async fn catalog_install_target_refuses_malformed_module_off_skips() {
    let (f, _) = receiver().await;
    let flows = f.consumers.consumer.clone();
    let work = f.tools.handler.install_work();
    let entry = flow_off();
    let with = |member: &str, value: Value| {
        let mut entry = entry.clone();
        entry[member] = value;
        entry
    };
    let mut missing = entry.clone();
    missing.as_object_mut().unwrap().remove("module");
    for (case, skipped) in [
        ("not an array", entry.clone()),
        ("entry not an object", json!([FLOW_NAME])),
        (
            "other code",
            json!([with("code", json!("catalog_unavailable"))]),
        ),
        ("duplicate", json!([entry.clone(), entry.clone()])),
        ("unknown member", json!([with("note", json!("off"))])),
        ("missing module", json!([missing])),
        ("empty module", json!([with("module", json!(""))])),
        ("blank module", json!([with("module", json!("  "))])),
        // The ability is in the generation, but not in this consumer's check.
        (
            "package not requested",
            json!([with("package", json!(ABILITY))]),
        ),
        (
            "version not requested",
            json!([with("version", json!("2.0.0"))]),
        ),
        ("version not a string", json!([with("version", json!(1))])),
    ] {
        *flows.check_reply.lock().unwrap() = skipping(skipped);
        let error = work
            .reconcile(|| Ok("malformed".into()), 110)
            .await
            .unwrap_err();
        assert_eq!(error.code, "consumer_contract_violation", "{case}");
        assert_eq!(
            error.detail,
            Some(json!({"module_id":crate::WRITER_MODULE,"field":"skipped"})),
            "{case}"
        );
    }
    assert!(f.store().catalog_install_generations().unwrap().is_empty());

    // An empty list is the same as no `skipped`.
    *flows.check_reply.lock().unwrap() = skipping(json!([]));
    assert!(work
        .reconcile(|| Ok("nothing-skipped".into()), 111)
        .await
        .unwrap());
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(status["ready"][0]["skipped"], json!([]));
}

#[tokio::test]
async fn catalog_install_target_refuses_module_off_skip_of_installed_flow() {
    let (f, _) = receiver().await;
    let flows = f.consumers.consumer.clone();
    let work = f.tools.handler.install_work();
    // With Service Connections on, the flow installs as usual.
    *f.consumers.listed.lock().unwrap() = vec![plexus_row(true)];
    assert!(work
        .reconcile(|| Ok("installed".into()), 110)
        .await
        .unwrap());
    let ack = json!({"target":"install","generation":"installed"});
    for module in [crate::WRITER_MODULE, "zeta"] {
        result(
            f.op(
                crate::tests::reserved(module),
                crate::catalog_agent::ACK_ACTIVATION,
                ack.clone(),
            )
            .await,
        );
    }
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(status["active"]["generation_id"], "installed");

    // Uninstalling the ability consumer prompts a new generation, and the flow
    // consumer now says the installed flow needs the turned-off module.
    // Leaving it out would make the consumer remove the installed flow, so the
    // check is refused, whether this computer has the same version (present)
    // or another one (an update).
    *f.consumers.listed.lock().unwrap() = vec![plexus_row(false)];
    *f.consumers.extra.lock().unwrap() = None;
    *flows.check_reply.lock().unwrap() = skipping(json!([flow_off()]));
    for (case, active_version) in [("present", None), ("updated", Some("0.9.0"))] {
        if let Some(version) = active_version {
            let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
            let closure: String = db
                .query_row(
                    "SELECT closure FROM catalog_generation WHERE generation_id='installed'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let mut closure: Value = serde_json::from_str(&closure).unwrap();
            for pin in closure.as_array_mut().unwrap() {
                if pin["name"] == FLOW_NAME {
                    pin["version"] = json!(version);
                }
            }
            db.execute(
                "UPDATE catalog_generation SET closure=?1 WHERE generation_id='installed'",
                [closure.to_string()],
            )
            .unwrap();
        }
        let error = work
            .reconcile(|| Ok("skip-installed".into()), 111)
            .await
            .unwrap_err();
        assert_eq!(error.code, "consumer_contract_violation", "{case}");
        assert_eq!(
            error.detail,
            Some(json!({"module_id":crate::WRITER_MODULE,"field":"skipped"})),
            "{case}"
        );
        let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
        assert_eq!(status["active"]["generation_id"], "installed", "{case}");
        assert_eq!(status["ready"], json!([]), "{case}");
    }
}

#[tokio::test]
async fn catalog_install_target_module_off_skips_dependencies_reached_only_through_it() {
    let mut f = Fixture::flow().await;
    serve_plugin(&f.registry);
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let plugin = fixture_consumers(&f.store()).consumer.clone();
    *plugin.check_reply.lock().unwrap() = check("Plugin may use its bundled skill");
    let consumers = Arc::new(Consumers {
        plugin: plugin.clone(),
        skill: f.consumers.consumer.clone(),
        plugin_state: Mutex::new("off"),
        other_kinds: &[catalog_consumer::FLOW, catalog_consumer::SKILL],
        catalog_read: tokio::sync::Notify::new(),
    });
    f.tools.handler.catalog_agent.consumers = consumers.clone();
    result(f.op(Principal::Direct, SET, json!({
        "request_key":"flow-and-plugin","add":[{"name":FLOW_NAME,"version":"1.0.0"},{"name":PLUGIN,"version":"1.0.0"}]
    })).await);

    // The plugin consumer is running, but says the plugin needs a module that
    // is turned off. Its bundled skill is reached only through the plugin.
    *consumers.plugin_state.lock().unwrap() = "running";
    let mut reply = check("Plugin may use its bundled skill");
    reply["skipped"] = json!([
        {"package":PLUGIN,"version":"1.0.0","code":"module_off","module":"cerebellum"}
    ]);
    *plugin.check_reply.lock().unwrap() = reply;
    let work = f.tools.handler.install_work();
    assert!(work
        .reconcile(|| Ok("plugin-off".into()), 100)
        .await
        .unwrap());
    assert_eq!(methods(&plugin), [CHECK]);
    let status = result(f.op(Principal::Direct, INSTALL_STATUS, json!({})).await);
    assert_eq!(
        status["ready"][0]["skipped"],
        json!([
            {"name":NAME,"version":"1.0.0","reason":"dependent_skipped"},
            {"name":PLUGIN,"version":"1.0.0","reason":"module_off","module":"cerebellum"}
        ])
    );
    let active = result(
        f.op(
            crate::tests::reserved(crate::WRITER_MODULE),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"plugin-off"}),
        )
        .await,
    );
    assert_eq!(active["generation"]["state"], "active");
    assert_eq!(closure_names(&active["generation"]), [FLOW_NAME]);
    // The daemon doesn't list the module at all, so it still counts as off.
    assert!(!work
        .reconcile(|| panic!("the named module is still not listed"), 101)
        .await
        .unwrap());
}
