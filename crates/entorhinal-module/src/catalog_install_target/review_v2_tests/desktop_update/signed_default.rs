use super::*;
use entorhinal_core::catalog_install_target::InstalledBy;
use subc_client_rs::HealthStatus;

const STARTER: &str = "@cortexkit/persona-starter";
const HELD: &str = "@cortexkit/persona-existing";
const BASE: &str = "@cortexkit/persona-base";
const SKILL: &str = "@cortexkit/skill-work-tool";
const ABILITY: &str = "@cortexkit/ability-update-check";

async fn signed_fixture(
    dependencies: &[(&'static str, Kind)],
    target: &'static str,
    pinned: bool,
) -> V2 {
    let v2 = fixture().await;
    let f = &v2.f;
    f.tools
        .handler
        .health
        .store_ready
        .store(true, Ordering::Release);
    let mut held = Vec::new();
    for &(name, kind) in dependencies {
        let versions =
            [OLD, target].map(|version| (version, release(f, name, kind, version, None, &[])));
        list_section_versions(
            &f.registry,
            name,
            &versions.each_ref().map(|(_, row)| row.clone()),
        );
        held.push(Package {
            name,
            kind,
            root: pinned,
            versions,
        });
    }
    let existing_requires = dependencies
        .iter()
        .map(|(name, _)| (*name, "*"))
        .collect::<Vec<_>>();
    held.push(root(f, HELD, Kind::Persona, [&existing_requires, &[]]));
    hold(f, &held);
    let range = format!("={target}");
    let starter_requires = dependencies
        .iter()
        .map(|(name, _)| (*name, range.as_str()))
        .collect::<Vec<_>>();
    let starter = release(f, STARTER, Kind::Persona, NEW, None, &starter_requires);
    list_section_versions(&f.registry, STARTER, &[starter]);
    f.registry
        .serve_signed_default_entries(2, &[(STARTER, NEW)], Some(URL));
    (f.tools.handler.catalog_agent.sources)(f.store(), "@cortexkit")
        .unwrap()
        .poll_defaults()
        .await
        .unwrap();

    v2.modules
        .plugin_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules
        .flow_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules
        .memory_check_replaces
        .store(true, Ordering::Relaxed);
    v2.modules
        .ability_check_replaces
        .store(true, Ordering::Relaxed);
    v2
}

fn assert_replaces(modules: &Modules, consumer: &str, package: &str, target: &str) {
    let checks = modules.checks(consumer);
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0]["review"], "compact/v2");
    let checked = checks[0]["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == package)
        .unwrap();
    assert_eq!(checked["version"], target);
    assert_eq!(checked["replaces"]["name"], package);
    assert_eq!(checked["replaces"]["version"], OLD);
}

async fn reconcile(f: &Fixture) {
    f.tools
        .handler
        .kind_default_work()
        .reconcile_signed_installs()
        .await
        .unwrap();
}

async fn assert_health_and_status(f: &Fixture, refusal: Option<&str>) {
    let failures = refusal.map_or_else(
        || json!([]),
        |code| json!([{"name":STARTER,"version":NEW,"code":code}]),
    );
    assert_eq!(
        json!(f.store().default_install_failures().unwrap()),
        failures
    );
    let status = result(app(f, crate::catalog_install_target::INSTALL_STATUS, json!({})).await);
    if refusal.is_some() {
        assert_eq!(status["default_install_errors"], failures);
    } else {
        assert!(status.get("default_install_errors").is_none(), "{status}");
    }
    let health = f.tools.handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok, "{health:?}");
    assert_eq!(
        health.metrics.as_ref().unwrap()["defaultInstallFailures"],
        0
    );
}

async fn assert_held(v2: &V2, code: &str) {
    let before = v2.f.store().catalog_install_selection().unwrap();
    reconcile(&v2.f).await;
    assert_health_and_status(&v2.f, Some(code)).await;
    assert_eq!(v2.f.store().catalog_install_selection().unwrap(), before);
}

fn text_asks(params: &Value, asks: Option<bool>) -> Value {
    let mut reply = json!({"ok":true,"card_section":"Review access"});
    if let Some(asks) = asks {
        reply["package_asks"] = json!(params["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|pkg| json!({"package":pkg["name"],"version":pkg["version"],"asks":asks}))
            .collect::<Vec<_>>());
    }
    reply
}

#[tokio::test]
async fn signed_install_upgrades_compatible_non_root_packages_without_permission_growth() {
    let dependencies = [
        (BASE, Kind::Persona),
        (SKILL, Kind::Skill),
        (TOOLS, Kind::Plugin),
        (FLOW, Kind::Flow),
        (ABILITY, Kind::Ability),
        (PACK, Kind::MemoryProfile),
    ];
    let v2 = signed_fixture(&dependencies, NEW, false).await;
    let access = json!({"wider":false,"growth":[],"clears_values":false});
    v2.modules
        .answer("basal", move |params| flow_reply(params, Some(&access)));
    v2.modules
        .answer("cerebellum", |params| text_asks(params, Some(false)));
    v2.modules
        .answer("magic-context", |params| text_asks(params, Some(false)));
    let before = v2.f.store().catalog_install_selection().unwrap();
    reconcile(&v2.f).await;

    let installed = v2.f.store().catalog_install_selection().unwrap();
    assert_eq!(installed.pins.len(), 2);
    assert!(installed.pins.contains(&before.pins[0]));
    let starter = installed
        .pins
        .iter()
        .find(|pin| pin.name == STARTER)
        .unwrap();
    assert_eq!(starter.installed_by, InstalledBy::Default);
    for (name, _) in dependencies {
        let pin = installed
            .closure
            .iter()
            .find(|pin| pin.name == name)
            .unwrap();
        assert_eq!(pin.version, NEW, "{pin:?}");
        assert!(!pin.root, "{pin:?}");
    }
    assert_replaces(&v2.modules, "plexus", TOOLS, NEW);
    assert_replaces(&v2.modules, "basal", FLOW, NEW);
    assert_replaces(&v2.modules, "cerebellum", ABILITY, NEW);
    assert_replaces(&v2.modules, "magic-context", PACK, NEW);
    assert!(v2.confirm.calls.lock().unwrap().is_empty());
    assert_health_and_status(&v2.f, None).await;
}

#[tokio::test]
async fn signed_install_refuses_incompatible_or_third_party_lifts_before_consumer_calls() {
    for (name, kind, version, code) in [
        (BASE, Kind::Persona, "2.0.0", "install_review_required"),
        (BASE, Kind::Persona, "0.9.0", "install_review_required"),
        (THIRD_PARTY, Kind::Plugin, NEW, "publisher_trust_required"),
    ] {
        let v2 = signed_fixture(&[(name, kind)], version, false).await;
        assert_held(&v2, code).await;
        assert!(
            v2.modules.calls.lock().unwrap().is_empty(),
            "{name}@{version}"
        );
    }
}

#[tokio::test]
async fn signed_install_pin_conflict_stays_visible_without_degrading_health() {
    let v2 = signed_fixture(&[(TOOLS, Kind::Plugin)], NEW, true).await;
    assert_held(&v2, "pin_conflict").await;
    assert!(v2.modules.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn signed_install_requires_plugin_access_evidence_and_no_warnings() {
    for (field, value) in [
        ("/update/keeps_access", Some(json!(false))),
        ("/warnings", Some(json!(["New permission"]))),
        ("/warnings", None),
    ] {
        let v2 = signed_fixture(&[(TOOLS, Kind::Plugin)], NEW, false).await;
        v2.modules.answer("plexus", move |params| {
            plugin_reply(params, &|fact| {
                if let Some(value) = &value {
                    *fact.pointer_mut(field).unwrap() = value.clone();
                } else {
                    fact.as_object_mut().unwrap().remove("warnings");
                }
            })
        });
        assert_held(&v2, "install_review_required").await;
        assert_replaces(&v2.modules, "plexus", TOOLS, NEW);
    }
}

#[tokio::test]
async fn signed_install_requires_flow_access_and_values_to_stay_unchanged() {
    for access in flow_access_cases()
        .into_iter()
        .filter_map(|(access, safe)| (!safe).then_some(access))
    {
        let v2 = signed_fixture(&[(FLOW, Kind::Flow)], NEW, false).await;
        v2.modules
            .answer("basal", move |params| flow_reply(params, access.as_ref()));
        assert_held(&v2, "install_review_required").await;
        assert_replaces(&v2.modules, "basal", FLOW, NEW);
    }
}

#[tokio::test]
async fn signed_install_requires_no_new_asks_for_ability_and_memory_lifts() {
    for (package, kind, consumer) in [
        (ABILITY, Kind::Ability, "cerebellum"),
        (PACK, Kind::MemoryProfile, "magic-context"),
    ] {
        for asks in [Some(true), None] {
            let v2 = signed_fixture(&[(package, kind)], NEW, false).await;
            v2.modules
                .answer(consumer, move |params| text_asks(params, asks));
            assert_held(&v2, "install_review_required").await;
            assert_replaces(&v2.modules, consumer, package, NEW);
        }
    }
    let v2 = signed_fixture(&[(PACK, Kind::MemoryProfile)], NEW, false).await;
    v2.modules
        .memory_check_replaces
        .store(false, Ordering::Relaxed);
    v2.modules
        .answer("magic-context", |params| text_asks(params, Some(false)));
    assert_held(&v2, "install_review_required").await;
    assert!(v2.modules.checks("magic-context").is_empty());
}

#[tokio::test]
async fn signed_install_holds_lifts_with_picks_or_connection_needs() {
    for (picks, needs, manual_needs) in [
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let v2 = signed_fixture(&[(TOOLS, Kind::Plugin)], NEW, false).await;
        v2.modules.answer("plexus", move |params| {
            let mut reply = plugin_reply(params, &|fact| {
                if needs {
                    fact["needs"] = json!([{"provider":"service-test"}]);
                }
            });
            if picks {
                offer_picks(&mut reply);
            }
            if manual_needs {
                reply["needs"] = json!([{"provider":"service-test"}]);
            }
            reply
        });
        assert_held(&v2, "install_review_required").await;
        assert_replaces(&v2.modules, "plexus", TOOLS, NEW);
    }
}

#[tokio::test]
async fn signed_install_holds_lifts_when_a_new_dependency_cannot_be_reviewed() {
    let v2 = signed_fixture(&[(TOOLS, Kind::Plugin)], NEW, false).await;
    // No installed consumer can review the new memory profile, even though
    // the existing plugin can be checked against its previous release.
    let profile = release(&v2.f, PACK, Kind::MemoryProfile, OLD, None, &[]);
    list_section_versions(&v2.f.registry, PACK, &[profile]);
    let starter = release(
        &v2.f,
        STARTER,
        Kind::Persona,
        NEW,
        None,
        &[(TOOLS, "=1.0.1"), (PACK, "=1.0.0")],
    );
    list_section_versions(&v2.f.registry, STARTER, &[starter]);
    assert_held(&v2, "install_review_required").await;
    assert_replaces(&v2.modules, "plexus", TOOLS, NEW);
    assert_eq!(v2.modules.checks("prefrontal").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn catalog_poll_signed_install_holds_review_and_pin_conflicts_until_inputs_change() {
    let _clock = crate::fake_registry::hold_paused_clock();
    for (pinned, expected) in [(false, "install_review_required"), (true, "pin_conflict")] {
        let v2 = signed_fixture(&[(TOOLS, Kind::Plugin)], NEW, pinned).await;
        v2.modules.answer("plexus", |params| {
            plugin_reply(params, &|fact| {
                fact["update"]["keeps_access"] = json!(false);
            })
        });
        v2.f.tools
            .handler
            .assert_signed_install_backoff(&v2.f.registry, STARTER, NEW, expected)
            .await;
    }
}
