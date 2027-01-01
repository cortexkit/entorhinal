use super::*;
use crate::agent_ops::{OperatorConfirmError, OperatorConfirmer};
use crate::catalog_install_target::{GENERATION, SET};
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::{PreparedPackage, PreparedPlan};
use entorhinal_core::catalog_install_target::{
    InstallGenerationGraph, InstallPin, InstallPinRequest, InstallSelection, InstalledBy,
};
use std::collections::BTreeSet;
use subc_client_rs::HandlerOutcome;
use subc_protocol::Principal;

#[path = "catalog_install_target/review_tests.rs"]
mod review_tests;
pub(super) use review_tests::compact_flow_tests::{serve_empty_feed, serve_flow_versions};
pub(super) use review_tests::fleet_consumers;
#[path = "catalog_install_target/update_tests.rs"]
mod update_tests;
pub(super) use update_tests::serve_versions;
#[path = "catalog_install_target/github_tests.rs"]
mod github_tests;
pub(crate) use github_tests::configure_skill as configure_github_skill_consumer;

fn pin(kind: Kind, name: &str) -> InstallPin {
    InstallPin {
        name: name.into(),
        version: "1.0.0".into(),
        kind,
        role: None,
        source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
            entorhinal_core::catalog_pin_source::CatalogDigests {
                manifest_sha256: "01".repeat(32),
                archive_sha256: "02".repeat(32),
                publisher_fingerprint: "03".repeat(32),
            },
        ),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    }
}

struct Answer(Result<(), OperatorConfirmError>);

#[async_trait]
impl OperatorConfirmer for Answer {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert!(summary.starts_with("Computer packages:") || summary.starts_with("Update "));
        self.0
    }
}

async fn call(
    f: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    principal: Principal,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    let response = f.op(principal.clone(), method, params.clone()).await;
    let request = json!({"method":method,"params":params});
    let mut record = json!({"case":case,"principal":principal,"request_bytes":request.to_string()});
    match &response {
        HandlerOutcome::Response(bytes) => {
            record["outcome"] = json!("response");
            record["reply_bytes"] = json!(std::str::from_utf8(bytes).unwrap());
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            detail,
            message,
        } => {
            record["outcome"] = json!("error");
            record["error"] = json!({"code":code,"detail":detail,"message":message});
        }
        HandlerOutcome::Error { code, message } => {
            record["outcome"] = json!("error");
            record["error"] = json!({"code":code,"message":message});
        }
        _ => panic!("unexpected outcome recording {case}"),
    }
    records.push(format!("  {record}"));
    response
}

fn result(response: HandlerOutcome) -> Value {
    serde_json::from_slice::<Value>(&crate::tool_provider::tests::response_body(response)).unwrap()
        ["result"]
        .clone()
}

pub(crate) fn replace(store: &RegistryStore, selection: InstallSelection, request_key: &str) {
    let before = store.catalog_install_selection().unwrap();
    let confirmation_stamp = store
        .catalog_install_confirmation_stamp(&selection.closure)
        .unwrap();
    store
        .with_principal("person")
        .catalog_set_install_pins(
            InstallPinRequest {
                request_key: request_key.into(),
                request_digest: "fixture".into(),
                base_pin_digest: before.digest().unwrap(),
                base_incarnation_digest: before.incarnation_digest(),
                selection,
                confirmation_stamp,
            },
            100,
        )
        .unwrap();
}

pub(crate) fn replace_pins(
    store: &RegistryStore,
    closure: Vec<entorhinal_core::catalog_agent::CatalogPin>,
    key: &str,
) {
    replace_pins_installed_by(store, closure, InstalledBy::Person, key);
}

pub(crate) fn replace_pins_installed_by(
    store: &RegistryStore,
    mut closure: Vec<entorhinal_core::catalog_agent::CatalogPin>,
    installed_by: InstalledBy,
    key: &str,
) {
    closure.sort_by(|a, b| a.name.cmp(&b.name));
    let pins = closure
        .iter_mut()
        .filter(|pin| pin.root)
        .map(|pin| {
            pin.range = pin.source.catalog().map(|_| format!("={}", pin.version));
            InstallPin {
                name: pin.name.clone(),
                version: pin.version.clone(),
                kind: pin.kind,
                role: pin.role,
                source: pin.source.clone(),
                installed_by,
                card_id: None,
                set_at_ms: 100,
            }
        })
        .collect();
    replace(
        store,
        InstallSelection {
            pins,
            closure,
            ..Default::default()
        },
        key,
    );
}

const PLUGIN: &str = "@example/plugin-test";

fn serve_plugin(registry: &FakeRegistry) {
    serve_named_plugin(registry, PLUGIN);
}

fn serve_named_plugin(registry: &FakeRegistry, name: &str) {
    use base64::Engine;
    let vectors_record = vectors("record");
    let skill = &vectors_record["packages"]["skill"];
    let mut manifest: Value =
        serde_json::from_str(skill["manifest_text"].as_str().unwrap()).unwrap();
    manifest["name"] = json!(name);
    manifest["kind"] = json!("plugin");
    manifest["body"] = json!({"skills":[NAME],"flows":[]});
    manifest["requires"] = json!({"capabilities":[],"packages":{NAME:"=1.0.0"}});
    manifest["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| file["path"] == "SKILL.md");
    let manifest = manifest.to_string();
    let template = base64::engine::general_purpose::STANDARD
        .decode(skill["archive_base64"].as_str().unwrap())
        .unwrap();
    let mut archive = Vec::new();
    for (path, content) in [
        ("ck.json", manifest.as_str()),
        ("SKILL.md", skill["members"][1]["content"].as_str().unwrap()),
    ] {
        let mut header = template[..512].to_vec();
        header[..100].fill(0);
        header[..path.len()].copy_from_slice(path.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", content.len()).as_bytes());
        header[148..156].fill(b' ');
        let sum: u32 = header.iter().map(|b| u32::from(*b)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend(content.as_bytes());
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.extend([0; 1024]);
    serve_install_archive(registry, name, manifest, archive);
}

fn serve_install_archive(registry: &FakeRegistry, name: &str, manifest: String, archive: Vec<u8>) {
    let vectors_record = vectors("record");
    let mut record = vectors_record["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["record"]["name"] == NAME)
        .unwrap()["record"]
        .clone();
    let archive_digest = entorhinal_catalog::sha256_hex(&archive);
    record["archive_sha256"] = json!(archive_digest);
    record["archive_bytes"] = json!(archive.len());
    record["manifest_sha256"] = json!(entorhinal_catalog::sha256_hex(&manifest));
    record["name"] = json!(name);
    let signed_record = signed(record.clone(), &vectors_record["keys"]["trusted"]);
    let mut status = vectors("status")["records"][0]["record"].clone();
    status["name"] = json!(name);
    status["archive_sha256"] = json!(archive_digest);
    let status = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
    let url = format!("/v1/packages/{}", name.trim_start_matches('@'));
    registry.serve(&url, Reply::bytes(json!({"name":name,"versions":[{
        "version":"1.0.0","record":record,"signature":signed_record["signature"],"status":status,
    }]}).to_string()));
    registry.serve(&format!("{url}/1.0.0/ck.json"), Reply::bytes(manifest));
    registry.serve(
        &format!("/v1/archives/{archive_digest}"),
        Reply::bytes(archive),
    );
}

fn plugin_consumers(f: &Fixture) {
    *f.consumers.capability.lock().unwrap() = catalog_consumer::PLUGIN.into();
    *f.consumers.extra.lock().unwrap() = Some(f.consumers.consumer.clone());
}

#[tokio::test]
async fn catalog_install_target_checks_locked_dependencies_and_requires_local_trust() {
    let mut f = Fixture::new().await;
    serve_plugin(&f.registry);
    plugin_consumers(&f);
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let person =
        json!({"request_key":"add-plugin","add":[{"name":PLUGIN,"version":"1.0.0"}],"remove":[]});
    let reply = result(f.op(Principal::Direct, SET, person.clone()).await);
    assert_eq!(reply["noop"], false);
    let shared = f.store().catalog_install_selection().unwrap();
    assert_eq!(shared.pins.len(), 1);
    assert_eq!(shared.closure.len(), 2);
    assert!(!shared.closure[0].root);
    assert_eq!(shared.closure[0].name, NAME);
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("source-ready".into()), 110)
        .await
        .unwrap());
    let reply = result(
        f.op(crate::tests::reserved("zeta"), GENERATION, json!({}))
            .await,
    );
    assert_eq!(reply["ready"][0]["closure"].as_array().unwrap().len(), 1);
    assert_eq!(
        reply["ready"][0]["closure"][0]["dependency_of"],
        json!([PLUGIN])
    );
    assert_eq!(
        f.consumers
            .consumer
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "catalog_consumer.prefetch")
            .count(),
        2
    );

    let receiving = Fixture::new().await;
    serve_plugin(&receiving.registry);
    plugin_consumers(&receiving);
    replace(&receiving.store(), shared, "receive-lock");
    let error = receiving
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("not-ready".into()), 110)
        .await
        .unwrap_err();
    assert_eq!(error.code, "publisher_trust_required");
    assert!(receiving
        .store()
        .catalog_install_generations()
        .unwrap()
        .is_empty());
    assert!(receiving
        .consumers
        .consumer
        .calls
        .lock()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn catalog_install_target_use_owner_detaches_while_reconcile_is_blocked() {
    const WAITING: &str = "@example/waiting-plugin";
    let mut source = Fixture::new().await;
    serve_plugin(&source.registry);
    serve_named_plugin(&source.registry, WAITING);
    plugin_consumers(&source);
    source.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    result(source.op(Principal::Direct, SET, json!({
        "request_key":"add-both", "add":[{"name":PLUGIN,"version":"1.0.0"},{"name":WAITING,"version":"1.0.0"}],"remove":[]
    })).await);

    let receiving = Fixture::new().await;
    serve_plugin(&receiving.registry);
    serve_named_plugin(&receiving.registry, WAITING);
    plugin_consumers(&receiving);
    let store = receiving.store();
    replace(
        &store,
        source.store().catalog_install_selection().unwrap(),
        "receive-both",
    );
    let project = store
        .register(entorhinal_core::RegisterRequest {
            project_id: Some("pj-fixture-project".into()),
            name: "Fixture project".into(),
            ..Default::default()
        })
        .unwrap();
    let project: Value = serde_json::from_slice(&project).unwrap();
    let owner = crate::tests::reserved("plexus");
    let consumer = crate::tests::reserved(crate::WRITER_MODULE);
    let before = result(receiving.op(consumer.clone(), GENERATION, json!({})).await);
    let attached = before["locked"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == PLUGIN)
        .unwrap()["incarnation"]
        .clone();
    let mut request = json!({"package":PLUGIN,"incarnation":attached,"user":{"kind":"project","id":project["result"]["projectId"]},"owner":"plexus","request_key":"attach"});
    assert_eq!(
        result(
            receiving
                .op(owner.clone(), crate::catalog_use::SET, request.clone())
                .await
        )["noop"],
        false
    );

    let revision = store.catalog_install_revision().unwrap();
    let mut retained = store.catalog_install_selection().unwrap();
    retained.pins.retain(|p| p.name != PLUGIN);
    retained.closure.retain(|p| p.name != PLUGIN);
    retained.incarnations.remove(PLUGIN);
    replace(&store, retained, "remove-one");
    assert!(store.catalog_install_revision().unwrap() > revision);
    let error = receiving
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("not-ready".into()), 110)
        .await
        .unwrap_err();
    assert_eq!(error.code, "publisher_trust_required");
    store
        .catalog_set_install_error(Some(&error.code), None)
        .unwrap();
    let mut records = Vec::new();
    let after = result(
        call(
            &receiving,
            &mut records,
            "waiting-after-removal",
            consumer,
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(after["active"], Value::Null);
    let lock = after["locked"].as_array().unwrap();
    assert_eq!(lock.len(), 1);
    assert_eq!(lock[0]["name"], WAITING);
    assert_eq!(after["pending_error"]["code"], "publisher_trust_required");
    request["request_key"] = json!("detach");
    assert_eq!(
        result(
            receiving
                .op(owner, crate::catalog_use::CLEAR, request)
                .await
        )["noop"],
        true
    );
    let stamp = lock[0]["incarnation"].as_str().unwrap();
    for record in &mut records {
        *record = record.replace(stamp, &"42".repeat(16));
    }
    crate::served_vectors::published_file(
        "catalog-install-target-v1",
        "detach-from-lock.json",
        records,
    );
}

#[tokio::test]
async fn catalog_install_target_reconciles_identical_selection_after_remove_and_reinstall() {
    let mut f = Fixture::new().await;
    serve_plugin(&f.registry);
    plugin_consumers(&f);
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let add = json!({"request_key":"add-for-incarnation","add":[{"name":PLUGIN,"version":"1.0.0"}],"remove":[]});
    assert_eq!(
        result(f.op(Principal::Direct, SET, add).await)["noop"],
        false
    );
    let store = f.store();
    let before = store.catalog_install_selection().unwrap();
    let work = f.tools.handler.install_work();
    assert!(work.reconcile(|| Ok("first".into()), 110).await.unwrap());
    let facts = store.catalog_install_generations().unwrap().remove(0).1;
    assert_eq!(facts.requires[PLUGIN], vec![NAME]);
    assert!(facts.requires[NAME].is_empty());
    for consumer in [crate::WRITER_MODULE, "zeta"] {
        store
            .catalog_ack_install_generation("first", consumer, 111)
            .unwrap();
    }
    assert!(!work
        .reconcile(|| panic!("the same digests do not need a generation"), 112)
        .await
        .unwrap());

    replace(&store, InstallSelection::default(), "remove-in-catch-up");
    replace(&store, before.clone(), "add-in-catch-up");
    let after = store.catalog_install_selection().unwrap();
    assert_eq!(after.digest().unwrap(), before.digest().unwrap());
    assert_ne!(after.incarnation_digest(), before.incarnation_digest());
    assert!(work.reconcile(|| Ok("second".into()), 113).await.unwrap());
    let generations = store.catalog_install_generations().unwrap();
    let second = generations
        .iter()
        .find(|(generation, _)| generation.generation_id == "second")
        .unwrap();
    assert_eq!(second.1.incarnations, after.incarnations);
    assert!(store.verify().unwrap().ok);
}

struct ChangeDuringPrompt(RegistryStore, Arc<tokio::sync::Mutex<()>>, InstallSelection);

#[async_trait]
impl OperatorConfirmer for ChangeDuringPrompt {
    async fn confirm_operator(
        &self,
        _: &str,
        _: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        let _writer = self
            .1
            .try_lock()
            .expect("prompt must not hold writer admission");
        replace(&self.0, self.2.clone(), "concurrent-shared-change");
        Ok(())
    }
}

#[tokio::test]
async fn catalog_install_target_refuses_a_stale_prompt_without_overwriting_changed_pins() {
    let mut f = Fixture::new().await;
    let store = f.store();
    let role = pin(Kind::Role, "@example/role-default");
    let prior = InstallSelection {
        closure: vec![role.exact_pin()],
        pins: vec![role.clone()],
        ..InstallSelection::default()
    };
    replace(&store, prior.clone(), "old-role");
    let mut changed = role.clone();
    changed.set_at_ms += 1;
    let changed = InstallSelection {
        closure: vec![changed.exact_pin()],
        pins: vec![changed],
        ..InstallSelection::default()
    };
    f.tools.handler.operator_confirmer = Arc::new(ChangeDuringPrompt(
        store.clone(),
        f.tools.handler.writer.clone(),
        changed.clone(),
    ));
    let params = json!({"request_key":"stale-removal","add":[],"remove":[role.name]});
    assert!(
        matches!(f.op(Principal::Direct, SET, params).await, HandlerOutcome::Error { code, .. } if code == "operator_approval_stale")
    );
    assert_eq!(
        store.catalog_install_selection().unwrap().pins,
        changed.pins
    );
}

#[tokio::test]
async fn catalog_install_target_served_vectors_filter_ack_remove_and_prompt() {
    let mut f = Fixture::new().await;
    let store = f.store();
    let role = pin(Kind::Role, "@example/role-default");
    let plugin = pin(Kind::Plugin, "@example/plugin-test");
    let selection = InstallSelection {
        pins: vec![plugin.clone(), role.clone()],
        closure: vec![plugin.exact_pin(), role.exact_pin()],
        ..InstallSelection::default()
    };
    replace(&store, selection.clone(), "seed-initial-install");
    let selection = store.catalog_install_selection().unwrap();
    let prepared = PreparedPlan {
        packages: selection
            .closure
            .iter()
            .map(|pin| PreparedPackage {
                pin: pin.clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: false,
            })
            .collect(),
        moves: Value::Null,
        connect_ref: None,
        persona_review: None,
        checks: vec![],
    };
    let g = "generation:install:both";
    let plugin_consumer = crate::WRITER_MODULE;
    let role_consumer = "zeta";
    *f.consumers.capability.lock().unwrap() = catalog_consumer::PLUGIN.into();
    *f.consumers.extra.lock().unwrap() = Some(f.consumers.consumer.clone());
    *f.consumers.extra_capability.lock().unwrap() = catalog_consumer::ROLE.into();
    store
        .catalog_ready_install_generation(
            g,
            (
                &selection.digest().unwrap(),
                &selection.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph::default(),
            &prepared,
            BTreeSet::from([plugin_consumer.into(), role_consumer.into()]),
            100,
        )
        .unwrap();
    let mut records = Vec::new();
    crate::served_vectors::make_install_generation_legacy(&store, g);
    for (case, expected, consumer) in [
        ("plugin-consumer", &plugin.name, plugin_consumer),
        ("role-consumer", &role.name, role_consumer),
    ] {
        let reply = result(
            call(
                &f,
                &mut records,
                case,
                crate::tests::reserved(consumer),
                GENERATION,
                json!({}),
            )
            .await,
        );
        let closure = reply["ready"][0]["closure"].as_array().unwrap();
        assert_eq!(closure.len(), 1);
        assert_eq!(closure[0]["name"], *expected);
        assert_eq!(closure[0]["installed_by"], "person");
    }
    let before = store.catalog_install_revision().unwrap();
    for (case, expected, consumer) in [
        ("first-ack", "ready", plugin_consumer),
        ("last-ack", "active", role_consumer),
    ] {
        let reply = result(
            call(
                &f,
                &mut records,
                case,
                crate::tests::reserved(consumer),
                ACK_ACTIVATION,
                json!({"target":"install","generation":g}),
            )
            .await,
        );
        assert_eq!(reply["generation"]["state"], expected);
    }
    assert!(store.catalog_install_revision().unwrap() > before);

    let remove = json!({"request_key":"operator-remove","add":[],"remove":[plugin.name,role.name]});
    for (case, error) in [
        (
            "prompt-unavailable",
            OperatorConfirmError::PresenceUnavailable,
        ),
        ("prompt-declined", OperatorConfirmError::Declined),
    ] {
        f.tools.handler.operator_confirmer = Arc::new(Answer(Err(error)));
        assert!(matches!(
            call(
                &f,
                &mut records,
                case,
                Principal::Direct,
                SET,
                remove.clone()
            )
            .await,
            HandlerOutcome::Error { .. }
        ));
        assert_eq!(store.catalog_install_selection().unwrap(), selection);
    }
    f.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    let reply = result(
        call(
            &f,
            &mut records,
            "prompt-accepted",
            Principal::Direct,
            SET,
            remove,
        )
        .await,
    );
    assert_eq!(reply["noop"], false);
    assert!(store.catalog_install_selection().unwrap().pins.is_empty());
    let removal = "generation:install:removed";
    assert!(f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok(removal.into()), 110)
        .await
        .unwrap());
    crate::served_vectors::make_install_generation_legacy(&store, removal);
    let reply = result(
        call(
            &f,
            &mut records,
            "removal-ready",
            crate::tests::reserved(plugin_consumer),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(reply["active"]["generation_id"], g);
    assert_eq!(reply["ready"][0]["closure"], json!([]));
    assert_eq!(reply["ready"][0]["generation_id"], removal);
    for (case, expected, consumer) in [
        ("first-removal-ack", "ready", plugin_consumer),
        ("last-removal-ack", "active", role_consumer),
    ] {
        let reply = result(
            call(
                &f,
                &mut records,
                case,
                crate::tests::reserved(consumer),
                ACK_ACTIVATION,
                json!({"target":"install","generation":removal}),
            )
            .await,
        );
        assert_eq!(reply["generation"]["state"], expected);
    }
    assert!(store.verify().unwrap().ok);
    for record in &mut records {
        *record = record.replace(selection.incarnation(&plugin.name), &"41".repeat(16));
    }
    // Keep checking the unchanged replies in the original sample. Its
    // `not-a-computer-kind` case refused a skill; skills are now admitted to
    // the install target, so that case is skipped here and the new reply is
    // recorded separately.
    let historical = include_str!("../../../test-vectors/catalog-install-target-v1/served.json");
    let (index, line) = historical
        .lines()
        .skip(1)
        .enumerate()
        .find(|(_, line)| line.contains("\"case\":\"not-a-computer-kind\""))
        .expect("the historical skill refusal stays in the sample");
    records.insert(index, line.trim_end_matches(',').to_owned());
    crate::served_vectors::published_file("catalog-install-target-v1", "served.json", records);
}

#[tokio::test]
async fn catalog_install_generation_consumers_served_vectors() {
    let f = Fixture::new().await;
    let store = f.store();
    let plugin_consumer = crate::WRITER_MODULE;
    let role_consumer = "zeta";
    *f.consumers.capability.lock().unwrap() = catalog_consumer::PLUGIN.into();
    *f.consumers.extra.lock().unwrap() = Some(f.consumers.consumer.clone());
    *f.consumers.extra_capability.lock().unwrap() = catalog_consumer::ROLE.into();

    let prepare = |id: &str, root: InstallPin, consumer: &str| {
        replace(
            &store,
            InstallSelection {
                closure: vec![root.exact_pin()],
                pins: vec![root],
                ..InstallSelection::default()
            },
            id,
        );
        let selection = store.catalog_install_selection().unwrap();
        let prepared = PreparedPlan {
            packages: vec![PreparedPackage {
                pin: selection.closure[0].clone(),
                trust: "trusted".into(),
                capabilities: vec![],
                has_scripts: false,
                root_certified: false,
            }],
            moves: Value::Null,
            connect_ref: None,
            persona_review: None,
            checks: vec![],
        };
        store
            .catalog_ready_install_generation(
                id,
                (
                    &selection.digest().unwrap(),
                    &selection.incarnation_digest(),
                    None,
                ),
                InstallGenerationGraph::default(),
                &prepared,
                BTreeSet::from([consumer.into()]),
                100,
            )
            .unwrap();
        selection
    };
    let ack = |consumer: &str, id: &str| {
        f.op(
            crate::tests::reserved(consumer),
            ACK_ACTIVATION,
            json!({"target":"install","generation":id}),
        )
    };
    let legacy = "generation:install:legacy";
    let role = pin(Kind::Role, "@example/role-default");
    let old = prepare(legacy, role.clone(), role_consumer);
    assert_eq!(
        result(ack(role_consumer, legacy).await)["generation"]["state"],
        "active"
    );
    crate::served_vectors::make_install_generation_legacy(&store, legacy);

    let mut records = Vec::new();
    let reply = result(
        call(
            &f,
            &mut records,
            "legacy",
            crate::tests::reserved(role_consumer),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(reply["active"]["generation_id"], legacy);
    assert!(reply["active"].get("consumers").is_none());

    // The replacement still needs the old consumer to remove its role.
    let replacement = "generation:install:replacement";
    let plugin = pin(Kind::Plugin, "@example/plugin-test");
    let new = prepare(replacement, plugin.clone(), plugin_consumer);
    assert_eq!(
        result(ack(plugin_consumer, replacement).await)["generation"]["state"],
        "ready"
    );
    let reply = result(
        call(
            &f,
            &mut records,
            "ready",
            crate::tests::reserved(plugin_consumer),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(reply["ready"][0]["generation_id"], replacement);
    let expected = json!(["prefrontal", "zeta"]);
    assert_eq!(reply["ready"][0]["consumers"], expected);

    assert_eq!(
        result(ack(role_consumer, replacement).await)["generation"]["state"],
        "active"
    );
    let reply = result(
        call(
            &f,
            &mut records,
            "active",
            crate::tests::reserved(plugin_consumer),
            GENERATION,
            json!({}),
        )
        .await,
    );
    assert_eq!(reply["active"]["generation_id"], replacement);
    assert_eq!(reply["active"]["consumers"], expected);
    assert_eq!(reply["ready"], json!([]));

    for record in &mut records {
        *record = record
            .replace(old.incarnation(&role.name), &"41".repeat(16))
            .replace(new.incarnation(&plugin.name), &"42".repeat(16));
    }
    crate::served_vectors::published_file("catalog-install-target-v1", "consumers.json", records);
}

/// A provider resolver whose catalog watch stays live and announces nothing.
struct QuietCatalog(tokio::sync::watch::Sender<Option<u64>>);

#[async_trait]
impl crate::sessions::ProviderResolver for QuietCatalog {
    async fn resolve_provider(&self, _: &str) -> crate::sessions::ProviderResolution {
        crate::sessions::ProviderResolution::Unprovided
    }

    fn catalog_changes(&self) -> Option<tokio::sync::watch::Receiver<Option<u64>>> {
        Some(self.0.subscribe())
    }

    fn cache_health(&self) -> crate::sessions::ProviderCacheHealth {
        crate::sessions::ProviderCacheHealth {
            watch_live: true,
            ..Default::default()
        }
    }
}

/// A certificate issued for the publisher later is visible only at the registry,
/// so the worker must ask again although nothing changed on this computer.
#[tokio::test(start_paused = true)]
async fn catalog_install_worker_rechecks_an_untrusted_publisher_every_hour() {
    use crate::catalog_install_target::{
        InstallWorkerEvent, INSTALL_WORKER_EVENTS, REFUSED_PUBLISHER_RETRY,
    };
    use entorhinal_core::catalog_install_target::{InstallApprovalSource, InstallApprovalWrite};
    use std::time::Duration;

    // Registry replies arrive over loopback sockets, whose readiness does not
    // follow virtual time. Holding a blocking task stops Tokio from advancing
    // the paused clock by itself while those sockets are idle.
    let (clock_guard, hold_clock) = tokio::sync::oneshot::channel::<()>();
    let clock_task = tokio::task::spawn_blocking(|| hold_clock.blocking_recv());

    let mut source = Fixture::new().await;
    serve_plugin(&source.registry);
    plugin_consumers(&source);
    source.tools.handler.operator_confirmer = Arc::new(Answer(Ok(())));
    result(
        source
            .op(
                Principal::Direct,
                SET,
                json!({"request_key":"add-plugin","add":[{"name":PLUGIN,"version":"1.0.0"}],"remove":[]}),
            )
            .await,
    );

    let mut f = Fixture::new().await;
    serve_plugin(&f.registry);
    plugin_consumers(&f);
    let store = f.store();
    replace(
        &store,
        source.store().catalog_install_selection().unwrap(),
        "receive-lock",
    );
    f.tools.handler.provider_resolver =
        Arc::new(QuietCatalog(tokio::sync::watch::channel(Some(1)).0));
    let (observed, mut events) = tokio::sync::mpsc::unbounded_channel();
    INSTALL_WORKER_EVENTS.sync_scope(observed, || f.tools.handler.start_catalog_install_target());
    let refused = || InstallWorkerEvent::Waiting {
        error: Some("publisher_trust_required".into()),
        missing_role: false,
    };
    let tick = |suppressed| InstallWorkerEvent::PeriodicTick { suppressed };
    // Recording the refusal wakes one more pass.
    assert_eq!(events.recv().await, Some(refused()));
    assert_eq!(events.recv().await, Some(refused()));

    tokio::time::advance(REFUSED_PUBLISHER_RETRY - Duration::from_secs(20)).await;
    assert_eq!(events.recv().await, Some(tick(true)));
    tokio::time::advance(Duration::from_secs(40)).await;
    assert_eq!(events.recv().await, Some(tick(false)));
    assert_eq!(events.recv().await, Some(refused()));
    // The next hour starts with that check.
    tokio::time::advance(Duration::from_secs(16)).await;
    assert_eq!(events.recv().await, Some(tick(true)));

    // An approval on this computer doesn't wait for the hour to pass.
    let selection = store.catalog_install_selection().unwrap();
    store
        .catalog_record_local_install_approval(
            &InstallApprovalWrite {
                source: InstallApprovalSource::ComputerPrompt,
                packages: selection.closure.clone(),
                review: None,
                tool_request: None,
            },
            &selection.digest().unwrap(),
            &Value::Null,
            110,
        )
        .unwrap();
    f.tools.handler.commits.notify_waiters();
    assert_eq!(
        events.recv().await,
        Some(InstallWorkerEvent::Waiting {
            error: None,
            missing_role: false,
        })
    );

    f.tools.handler.stop_catalog_install_target().await;
    clock_guard.send(()).unwrap();
    clock_task.await.unwrap().unwrap();
}

fn set_hub_sql(store: &RegistryStore, sql: &str) {
    store
        .apply_entry("fixture.hub_state", "{}", "test", None, |tx| {
            tx.execute_batch(sql)?;
            Ok(())
        })
        .unwrap();
}

fn seed_skill_pin(store: &RegistryStore, name: &str, key: &str) {
    let skill = pin(Kind::Skill, name);
    replace_pins(store, vec![skill.exact_pin()], key);
}

fn locked_names(reply: &Value) -> Vec<String> {
    reply["locked"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap().to_owned())
        .collect()
}

fn refusal_code(outcome: HandlerOutcome) -> String {
    crate::tool_provider::tests::error_code(outcome)
}

fn reopen_slot_store(f: &Fixture) -> RegistryStore {
    *f.tools.handler.store.lock().unwrap() = None;
    let store = RegistryStore::open(&f.tools.descriptor).unwrap();
    *f.tools.handler.store.lock().unwrap() = Some(store.clone());
    store
}

#[tokio::test]
async fn catalog_install_target_refuses_store_unavailable_for_open_hub_join_and_restart() {
    let f = Fixture::new().await;
    let consumer = crate::tests::reserved(crate::WRITER_MODULE);
    let store = f.store();
    seed_skill_pin(&store, "@example/hello-skill", "seed-join-guard-pin");

    let before = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(locked_names(&before), ["@example/hello-skill"]);
    assert_eq!(before["active"], Value::Null);

    assert!(store
        .begin_hub_join(
            "hub-target",
            "fleet-target",
            "fleet-old",
            &json!({"report":{"state":"review"}})
        )
        .unwrap());
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );

    // The join checkpoint survives a process restart, and the read stays refused.
    drop(store);
    let reopened = reopen_slot_store(&f);
    assert!(reopened.pending_hub_join().unwrap().is_some());
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );

    // In-memory join worker flag alone also refuses while no join row is present.
    assert!(reopened.cancel_hub_join().unwrap());
    f.tools
        .handler
        .health
        .hub
        .movement
        .join_applying
        .store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );
    f.tools
        .handler
        .health
        .hub
        .movement
        .join_applying
        .store(false, std::sync::atomic::Ordering::Release);

    // Once the join is gone, the local install set answers again.
    let after = result(f.op(consumer, GENERATION, json!({})).await);
    assert_eq!(locked_names(&after), ["@example/hello-skill"]);
    drop(reopened);
}

#[tokio::test]
async fn catalog_install_target_refuses_store_unavailable_until_hub_catch_up_finishes_and_after_restart(
) {
    let f = Fixture::new().await;
    let consumer = crate::tests::reserved(crate::WRITER_MODULE);
    let store = f.store();
    seed_skill_pin(&store, "@example/hello-skill", "seed-hub-guard-pin");
    let selection = store.catalog_install_selection().unwrap();
    let prepared = PreparedPlan {
        packages: vec![PreparedPackage {
            pin: selection.closure[0].clone(),
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        }],
        moves: Value::Null,
        connect_ref: None,
        persona_review: None,
        checks: vec![],
    };
    store
        .catalog_ready_install_generation(
            "generation:install:hub-guard",
            (
                &selection.digest().unwrap(),
                &selection.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph::default(),
            &prepared,
            BTreeSet::from([crate::WRITER_MODULE.to_owned()]),
            100,
        )
        .unwrap();
    let ack = result(
        f.op(
            consumer.clone(),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"generation:install:hub-guard"}),
        )
        .await,
    );
    assert_eq!(ack["generation"]["state"], "active");
    drop(store);

    // Enabling hub sharing (`state='enabling'` plus saved plan) refuses.
    f.store()
        .begin_hub_enable(&"ef".repeat(16), &"ab".repeat(16))
        .unwrap();
    let enabling = f.store().catalog_install_generation_snapshot().unwrap().hub;
    assert!(enabling.hub_enable_plan);
    assert_eq!(enabling.log_state, "enabling");
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );

    // Snapshot installed (`enabled`, `hub_ready = 0`) before initial catch-up.
    set_hub_sql(
        &f.store(),
        "UPDATE identity_log_state SET state='enabled', hub_log_base=0, last_applied_position=0, last_seen_head=0, hub_ready=0, enable_id=NULL, enable_snapshot_digest=NULL, enable_parts=NULL WHERE id=1;",
    );
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );

    assert!(f.store().mark_hub_ready().unwrap());
    let ready = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(
        ready["active"]["generation_id"],
        "generation:install:hub-guard"
    );
    assert_eq!(locked_names(&ready), ["@example/hello-skill"]);

    // Ordinary small catch-up after initial readiness keeps serving.
    set_hub_sql(
        &f.store(),
        "UPDATE identity_log_state SET last_seen_head = last_applied_position + 4 WHERE id=1;",
    );
    let small_catch_up = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(
        small_catch_up["active"]["generation_id"],
        "generation:install:hub-guard"
    );
    assert_eq!(locked_names(&small_catch_up), ["@example/hello-skill"]);

    // Restart with the hub offline and catch-up worker probing again: still serves.
    set_hub_sql(
        &f.store(),
        "UPDATE identity_log_state SET last_applied_position = last_seen_head WHERE id=1;",
    );
    let reopened = reopen_slot_store(&f);
    f.tools.handler.health.hub_setup_state.store(
        crate::HealthGauges::HUB_SETUP_PROBING,
        std::sync::atomic::Ordering::Relaxed,
    );
    f.tools
        .handler
        .health
        .hub_switch_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    f.tools
        .handler
        .health
        .hub_membership
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let after_restart = result(f.op(consumer, GENERATION, json!({})).await);
    assert_eq!(
        after_restart["active"]["generation_id"],
        "generation:install:hub-guard"
    );
    assert_eq!(locked_names(&after_restart), ["@example/hello-skill"]);
    drop(reopened);
}

#[tokio::test]
async fn catalog_install_target_refuses_empty_store_store_unavailable_until_hub_discovery() {
    let f = Fixture::new().await;
    let consumer = crate::tests::reserved(crate::WRITER_MODULE);
    let store = f.store();

    // Non-empty registry before join_apply starts answers even while probing a hub.
    seed_skill_pin(&store, "@example/hello-skill", "seed-discovery-local-pin");
    assert!(
        !store
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .registry_empty
    );
    for setup in [
        crate::HealthGauges::HUB_SETUP_PROBING,
        crate::HealthGauges::HUB_SETUP_CONFIGURED,
    ] {
        f.tools
            .handler
            .health
            .hub_setup_state
            .store(setup, std::sync::atomic::Ordering::Relaxed);
        let local = result(f.op(consumer.clone(), GENERATION, json!({})).await);
        assert_eq!(locked_names(&local), ["@example/hello-skill"]);
    }
    f.tools.handler.health.hub_setup_state.store(
        crate::HealthGauges::HUB_SETUP_INACTIVE,
        std::sync::atomic::Ordering::Relaxed,
    );
    drop(store);

    // Fresh empty store: probing/configured hub discovery refuses until NotSetUp
    // or an empty-hub answer (`hub_switch_state == 1`).
    let (empty_dir, empty_desc) = crate::tests::scratch_descriptor("empty-hub-discovery");
    let empty = RegistryStore::open(&empty_desc).unwrap();
    assert!(
        empty
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .registry_empty
    );
    *f.tools.handler.store.lock().unwrap() = Some(empty);
    assert!(
        f.store()
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub
            .registry_empty
    );

    f.tools
        .handler
        .health
        .hub_switch_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    for setup in [
        crate::HealthGauges::HUB_SETUP_PROBING,
        crate::HealthGauges::HUB_SETUP_CONFIGURED,
    ] {
        f.tools
            .handler
            .health
            .hub_setup_state
            .store(setup, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
            "store_unavailable"
        );
    }

    // Empty hub (`head == 0`) sets `hub_switch_waiting` (1): empty answers allowed.
    f.tools
        .handler
        .health
        .hub_switch_state
        .store(1, std::sync::atomic::Ordering::Relaxed);
    let empty_hub = result(f.op(consumer.clone(), GENERATION, json!({})).await);
    assert_eq!(empty_hub["active"], Value::Null);
    assert_eq!(empty_hub["ready"], json!([]));
    assert_eq!(empty_hub["locked"], json!([]));

    f.tools
        .handler
        .health
        .hub_switch_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    for setup in [
        crate::HealthGauges::HUB_SETUP_NOT_SET_UP,
        crate::HealthGauges::HUB_SETUP_INACTIVE,
    ] {
        f.tools
            .handler
            .health
            .hub_setup_state
            .store(setup, std::sync::atomic::Ordering::Relaxed);
        let standalone = result(f.op(consumer.clone(), GENERATION, json!({})).await);
        assert_eq!(standalone["active"], Value::Null);
        assert_eq!(standalone["locked"], json!([]));
    }

    // adopt-store of a hub store on another machine resets to an empty disabled
    // store with hub_ready = 0; it must also refuse while discovering a hub.
    *f.tools.handler.store.lock().unwrap() = None;
    let adopted = reopen_slot_store(&f);
    set_hub_sql(
        &adopted,
        "UPDATE identity_log_state SET state='enabled', hub_log_base=0, hub_ready=1 WHERE id=1;",
    );
    adopted
        .check_store_origin(Some("11111111111111111111111111111111"), 1)
        .unwrap();
    adopted
        .adopt_store("22222222222222222222222222222222", false, 2)
        .unwrap();
    let after_adopt = adopted.catalog_install_generation_snapshot().unwrap().hub;
    assert_eq!(after_adopt.log_state, "disabled");
    assert!(after_adopt.registry_empty);
    assert!(!after_adopt.hub_ready);
    assert!(!after_adopt.pending_join);

    f.tools.handler.health.hub_setup_state.store(
        crate::HealthGauges::HUB_SETUP_PROBING,
        std::sync::atomic::Ordering::Relaxed,
    );
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );
    f.tools.handler.health.hub_setup_state.store(
        crate::HealthGauges::HUB_SETUP_CONFIGURED,
        std::sync::atomic::Ordering::Relaxed,
    );
    assert_eq!(
        refusal_code(f.op(consumer.clone(), GENERATION, json!({})).await),
        "store_unavailable"
    );
    f.tools.handler.health.hub_setup_state.store(
        crate::HealthGauges::HUB_SETUP_NOT_SET_UP,
        std::sync::atomic::Ordering::Relaxed,
    );
    let adopted_standalone = result(f.op(consumer, GENERATION, json!({})).await);
    assert_eq!(adopted_standalone["active"], Value::Null);
    assert_eq!(adopted_standalone["ready"], json!([]));
    assert_eq!(adopted_standalone["locked"], json!([]));

    *f.tools.handler.store.lock().unwrap() = None;
    drop(adopted);
    let _ = std::fs::remove_dir_all(empty_dir);
}
