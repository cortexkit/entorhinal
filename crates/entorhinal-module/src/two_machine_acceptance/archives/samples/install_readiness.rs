use super::*;
use crate::served_vectors::{published_file, refusal};
use entorhinal_catalog::Kind;
use entorhinal_core::{
    catalog_agent::{PreparedPackage, PreparedPlan},
    catalog_install_target::{
        InstallApprovalSource, InstallApprovalWrite, InstallGenerationGraph, InstallPin,
        InstallSelection, InstallSkipReason, InstalledBy, SkippedInstallPackage,
    },
};

const DIR: &str = "install-readiness-v1";
const MOVE: &str = "agent.move";

pub(super) fn approve(machine: &ArchiveMachine) {
    let store = machine.machine.store();
    let selected = store.catalog_install_selection().unwrap();
    let digest = selected.digest().unwrap();
    store
        .catalog_record_local_install_approval(
            &InstallApprovalWrite {
                source: InstallApprovalSource::ComputerPrompt,
                packages: selected.closure,
                review: None,
                tool_request: None,
            },
            &digest,
            &Value::Null,
            700,
        )
        .unwrap();
}

pub(super) fn stage(machine: &ArchiveMachine, id: &str, consumer: Option<&str>) {
    stage_with_skips(machine, id, consumer, false);
}

fn stage_with_skips(
    machine: &ArchiveMachine,
    id: &str,
    consumer: Option<&str>,
    skip_plugins: bool,
) {
    let store = machine.machine.store();
    let selected = store.catalog_install_selection().unwrap();
    let skipped: std::collections::BTreeMap<_, _> = selected
        .closure
        .iter()
        .filter(|pin| skip_plugins && pin.kind == Kind::Plugin)
        .map(|pin| {
            (
                pin.name.clone(),
                SkippedInstallPackage {
                    version: pin.version.clone(),
                    reason: InstallSkipReason::NoConsumer,
                },
            )
        })
        .collect();
    let packages = selected
        .closure
        .iter()
        .filter(|pin| !skipped.contains_key(&pin.name))
        .map(|pin| PreparedPackage {
            pin: pin.clone(),
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        })
        .collect();
    let generation = store
        .catalog_ready_install_generation(
            id,
            (
                &selected.digest().unwrap(),
                &selected.incarnation_digest(),
                None,
            ),
            InstallGenerationGraph {
                skipped,
                ..Default::default()
            },
            &PreparedPlan {
                packages,
                checks: vec![],
                moves: Value::Null,
                connect_ref: None,
                persona_review: None,
            },
            consumer.into_iter().map(str::to_owned).collect(),
            700,
        )
        .unwrap();
    assert_eq!(
        generation.state,
        if consumer.is_some() {
            "ready"
        } else {
            "active"
        }
    );
}

pub(super) fn selection(stamp: Option<&str>) -> Value {
    fixture_selection(stamp, ["@example/alpha", "@example/zulu"])
}

fn fixture_selection<'a>(stamp: Option<&str>, names: impl IntoIterator<Item = &'a str>) -> Value {
    let mut selection = InstallSelection::default();
    if let Some(stamp) = stamp {
        for name in names {
            let pin = InstallPin {
                name: name.into(),
                version: "1.0.0".into(),
                kind: Kind::Plugin,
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
                set_at_ms: 700,
            };
            selection.closure.push(pin.exact_pin());
            selection.pins.push(pin);
            selection.incarnations.insert(name.into(), stamp.into());
        }
    }
    json!({"op":"catalog.install_target_set","selection":selection})
}

fn request() -> Value {
    json!({"agent_id":AGENT,"to":B,"request_key":"move-readiness"})
}

pub(super) async fn refused(source: &ArchiveMachine) -> Value {
    let reply = refusal(source.call(RELAY, MOVE, request()).await);
    assert_eq!(reply["code"], "install_set_not_ready", "{reply}");
    assert!(source
        .machine
        .store()
        .list_agent_moves()
        .unwrap()
        .is_empty());
    reply
}

async fn publish(source: &ArchiveMachine, receiver: &ArchiveMachine) -> Value {
    receiver.publish_node().await;
    source.residence_caught_up().await;
    source.watched_node(B).await.expect("signed receiver node");
    source
        .machine
        .store()
        .hub_kv_cached(&hub_moves::node_key(B))
        .unwrap()
        .unwrap()
        .body
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn install_readiness_move_waits_for_matching_active_advertisement() {
    drive(async {
        let world = World::new().await;
        world.peers.0.send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        let a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        claim_ready(&a, "held_here").await;
        assert!(!a.machine.store().agent_has_bindings(AGENT).unwrap());
        let missing = refused(&a).await;
        assert_eq!(missing["detail"]["published"], json!({"pin_digest":null,"incarnation_digest":null}));

        a.publish_node().await;
        b.publish_node().await;
        a.append_catalog_fixture("first-install", selection(Some("first"))).await;
        b.catch_up_catalog_log().await;
        let waiting_node = publish(&a, &b).await;
        let waiting = refused(&a).await;
        assert_eq!(waiting["detail"]["packages"], json!(["@example/alpha@1.0.0", "@example/zulu@1.0.0"]));
        assert_eq!(waiting_node["install_pin_digest"], Value::Null);
        assert_eq!(waiting_node["install_incarnation_digest"], Value::Null);
        assert_eq!(waiting_node["install_trust_waiting"], waiting["detail"]["packages"]);

        approve(&b);
        stage(&b, "first", Some("plexus"));
        let ready_node = publish(&a, &b).await;
        assert_eq!(ready_node["install_trust_waiting"], json!([]));
        assert_eq!(ready_node["install_pin_digest"], Value::Null);
        assert_eq!(ready_node["install_incarnation_digest"], Value::Null);
        let ready = refused(&a).await;
        assert_eq!(ready["detail"]["published"], missing["detail"]["published"]);
        b.machine.store().catalog_ack_install_generation("first", "plexus", 700).unwrap();
        let active = publish(&a, &b).await;
        let old_pin = &active["install_pin_digest"];
        let old_incarnation = &active["install_incarnation_digest"];
        // The strict decoder shipped before these fields were published. It
        // must read this advertisement without accepting unknown fields.
        let old_reader: hub_moves::Node = serde_json::from_value(active.clone()).unwrap();
        assert_eq!(old_reader.install_pin_digest.as_deref(), old_pin.as_str());
        assert_eq!(old_reader.install_incarnation_digest.as_deref(), old_incarnation.as_str());
        assert_eq!(old_reader.install_trust_waiting, Some(vec![]));

        a.append_catalog_fixture("remove", selection(None)).await;
        a.append_catalog_fixture("reinstall", selection(Some("second"))).await;
        let stale = refused(&a).await;
        assert_eq!(stale["detail"]["expected"]["pin_digest"], *old_pin);
        assert_eq!(stale["detail"]["published"]["pin_digest"], *old_pin);
        assert_eq!(stale["detail"]["published"]["incarnation_digest"], *old_incarnation);
        assert_ne!(stale["detail"]["expected"]["incarnation_digest"], *old_incarnation);
        b.catch_up_catalog_log().await;
        stage(&b, "second", Some("plexus"));
        assert_eq!(publish(&a, &b).await, active);
        assert_eq!(refused(&a).await, stale);

        b.machine.store().catalog_ack_install_generation("second", "plexus", 700).unwrap();
        assert_eq!(refused(&a).await, stale);
        let fresh = publish(&a, &b).await;
        assert_eq!(fresh["install_incarnation_digest"], stale["detail"]["expected"]["incarnation_digest"]);
        let outcome = a.call(RELAY, MOVE, request()).await;
        assert!(matches!(outcome, HandlerOutcome::Response(_)), "{outcome:?}");

        published_file(DIR, "move-refusals.json", [missing, waiting, ready, stale].into_iter().map(|reply| {
            format!("  {}", json!({"op":MOVE,"request":request(),"principal":{"kind":"reserved","moduleId":"prefrontal"},"reply":reply}))
        }).collect());
        published_file(DIR, "node-records.json", [waiting_node, ready_node, active, fresh].into_iter().map(|mut record| {
            let ops = record["shared_ops"].as_array_mut().unwrap();
            assert!(ops.iter().any(|op| op == entorhinal_core::catalog_pin_source::SHARED_OP));
            assert!(ops.iter().any(|op| op == entorhinal_core::catalog_install_target::CONNECT_REF_OP));
            assert!(ops.iter().any(|op| op == entorhinal_core::catalog_default_install::SHARED_OP));
            assert!(ops.iter().any(|op| op == entorhinal_core::catalog_install_target::CUTOVER));
            assert!(ops.iter().any(|op| op == entorhinal_core::folder_presence::OP));
            // Preserve the capability lists as published when these samples
            // were captured, rather than adding later capabilities.
            ops.retain(|op| op != entorhinal_core::PROJECT_ROOTLESS_OP
                && op != entorhinal_core::catalog_pin_source::SHARED_OP
                && op != entorhinal_core::catalog_install_target::CONNECT_REF_OP
                && op != entorhinal_core::catalog_default_install::SHARED_OP
                && op != entorhinal_core::catalog_install_target::CUTOVER
                && op != entorhinal_core::folder_presence::OP);
            format!("  {record}")
        }).collect());
        ArchiveMachine::close_all([a, b]).await;
    }).await;
}

#[tokio::test(start_paused = true)]
async fn install_readiness_move_admits_when_receiver_skips_locked_packages() {
    drive(async {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        let a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        claim_ready(&a, "held_here").await;
        a.publish_node().await;
        b.publish_node().await;
        a.append_catalog_fixture("shared-install", selection(Some("first")))
            .await;
        b.catch_up_catalog_log().await;
        approve(&a);
        stage(&a, "applied", Some("plexus"));
        let applied = a
            .machine
            .store()
            .catalog_ack_install_generation("applied", "plexus", 700)
            .unwrap();
        assert_eq!(applied.closure.len(), 2);
        let (source, facts) = a
            .machine
            .store()
            .catalog_install_generations()
            .unwrap()
            .remove(0);
        assert_eq!(source.state, "active");
        stage_with_skips(&b, "skipped", None, true);
        let (receiver, skips) = b
            .machine
            .store()
            .catalog_install_generations()
            .unwrap()
            .remove(0);
        assert_eq!(receiver.state, "active");
        assert!(receiver.closure.is_empty());
        assert_eq!(skips.skipped.len(), 2);
        let advertised = publish(&a, &b).await;
        assert_eq!(advertised["install_pin_digest"], source.pin_digest);
        assert_eq!(
            advertised["install_incarnation_digest"],
            json!(facts.incarnation_digest)
        );
        assert_eq!(advertised["install_trust_waiting"], json!([]));
        let outcome = a.call(RELAY, MOVE, request()).await;
        assert!(
            matches!(outcome, HandlerOutcome::Response(_)),
            "{outcome:?}"
        );
        ArchiveMachine::close_all([a, b]).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn install_readiness_move_accepts_empty_with_or_without_a_generation() {
    drive(async {
        for active_on_source in [false, true] {
            let world = World::new().await;
            let a = world.machine(A, &[]);
            let b = world.machine(B, &[]);
            claim_ready(&a, "held_here").await;
            stage(if active_on_source { &a } else { &b }, "empty", None);
            let node = publish(&a, &b).await;
            assert_eq!(node["install_pin_digest"].is_null(), active_on_source);
            assert_eq!(
                node["install_incarnation_digest"].is_null(),
                active_on_source
            );
            let reply = a.call(RELAY, MOVE, request()).await;
            assert!(matches!(reply, HandlerOutcome::Response(_)), "{reply:?}");
            ArchiveMachine::close_all([a, b]).await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn install_readiness_oversized_waiting_list_publishes_a_fail_closed_node() {
    drive(async {
        let world = World::new().await;
        world
            .peers
            .0
            .send_replace([A, B].map(|id| anchor(id, &world.keys)).to_vec());
        let a = world.machine(A, &[]);
        let b = world.machine(B, &[]);
        claim_ready(&a, "held_here").await;
        a.publish_node().await;
        stage(&b, "empty", None);
        let before = publish(&a, &b).await;
        assert!(before["install_pin_digest"].is_string());

        // A failed republish would leave the old active digests and no
        // indication that this receiver is waiting for trust.
        let names: Vec<_> = (0..100)
            .map(|i| format!("@example/waiting-for-local-approval-{i:03}"))
            .collect();
        b.append_catalog_fixture(
            "much-to-approve",
            fixture_selection(Some("new"), names.iter().map(String::as_str)),
        )
        .await;
        let node = publish(&a, &b).await;
        let reader: hub_moves::Node = serde_json::from_value(node.clone()).unwrap();
        assert!(reader.valid_advertisement(B));
        assert_eq!(reader.install_pin_digest, None);
        assert_eq!(reader.install_incarnation_digest, None);
        let waiting = reader.install_trust_waiting.unwrap();
        assert!(waiting.len() > 1 && waiting.len() < names.len());
        let full_list: Vec<_> = names
            .into_iter()
            .map(|name| format!("{name}@1.0.0"))
            .collect();
        assert_eq!(waiting, full_list[..waiting.len()]);
        let key = hub_moves::node_key(B);
        let cached = a.machine.store().hub_kv_cached(&key).unwrap().unwrap();
        crate::hub_transport::check_kv_size(&key, cached.value.unwrap().len()).unwrap();
        crate::hub_transport::check_kv_size(
            &key,
            crate::fleet_record::sealed_node_size(&key, B, &node).unwrap(),
        )
        .unwrap();
        let mut too_large = node.clone();
        too_large["install_trust_waiting"] = json!(&full_list[..waiting.len() + 1]);
        assert_eq!(
            crate::hub_transport::check_kv_size(
                &key,
                crate::fleet_record::sealed_node_size(&key, B, &too_large).unwrap()
            )
            .unwrap_err()
            .code,
            "record_too_large"
        );
        assert_eq!(publish(&a, &b).await, node);
        assert_eq!(
            a.machine
                .store()
                .hub_kv_cached(&key)
                .unwrap()
                .unwrap()
                .revision,
            cached.revision
        );
        assert_eq!(refused(&a).await["detail"]["packages"], json!(waiting));

        // A syntactically valid version can by itself exceed the wire budget.
        let version = format!("1.0.0-{}", "x".repeat(4096));
        let mut single = fixture_selection(Some("long"), ["@example/long-version"]);
        single["selection"]["pins"][0]["version"] = json!(version);
        single["selection"]["closure"][0]["version"] = json!(version);
        single["selection"]["closure"][0]["range"] = json!(format!("={version}"));
        b.append_catalog_fixture("one-long-version", single).await;
        assert_eq!(
            b.machine.store().catalog_install_selection().unwrap().pins[0].version,
            version
        );
        let minimal = publish(&a, &b).await;
        assert_eq!(minimal["install_pin_digest"], Value::Null);
        assert_eq!(minimal["install_incarnation_digest"], Value::Null);
        assert!(minimal.get("install_trust_waiting").is_none());
        let reader: hub_moves::Node = serde_json::from_value(minimal).unwrap();
        assert!(reader.valid_advertisement(B));
        assert_eq!(
            refused(&a).await["detail"]["published"],
            json!({"pin_digest":null,"incarnation_digest":null})
        );
        ArchiveMachine::close_all([a, b]).await;
    })
    .await;
}
