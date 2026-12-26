use super::*;
use crate::catalog_install_target::{Change, ReviewUse};
use entorhinal_catalog::Kind;

#[path = "auto_updates/plugin_check_asks.rs"]
mod plugin_check_asks;

const DIR: &str = "catalog-auto-updates-v1";
const READ: &str = "catalog.installed";
const SET: &str = "catalog.auto_updates_set";
const COMPUTER: &str = "a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0";
const FIRST: &str = "@cortexkit/plugin-auto";
const OUTSIDE: &str = "@example/plugin-auto";
const PATCH: &str = "1.1.0";

struct LocalBox;

#[async_trait]
impl crate::hub_switch::Probe for LocalBox {
    fn activate(&self) {}

    async fn head(&self, _: tokio::time::Instant) -> Result<u64, HandlerError> {
        panic!("a standalone store should not consult a hub head")
    }

    async fn local_box(&self, _: tokio::time::Instant) -> Result<String, HandlerError> {
        Ok(COMPUTER.into())
    }
}

fn set(on: bool, expect_log_position: i64, request_key: &str) -> Value {
    json!({"on":on,"expect_log_position":expect_log_position,"request_key":request_key})
}

#[tokio::test]
async fn catalog_auto_updates_switch_vectors() {
    let V2 { mut f, confirm, .. } = v2_fixture().await;
    f.tools.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    let phone = bind(&f, 90, crate::tests::phone_stamp(None)).await;
    let desktop = bind(&f, 91, crate::tests::app_stamp()).await;
    let mut records = Vec::new();
    let initial = local(&f, &mut records, "terminal-never-set", READ, json!({})).await;
    assert_eq!(
        initial["result"]["auto_updates"],
        json!({"on":false,"log_position":0})
    );

    let mut position = 0;
    for (device, route) in [
        ("terminal", None),
        ("phone", Some(phone)),
        ("desktop", Some(desktop)),
    ] {
        let call = |case: &str, method: &'static str, params: Value| {
            let case = format!("{device}-{case}");
            let f = &f;
            async move {
                let outcome = if let Some(route) = route {
                    on_route(f, route, method, &params).await
                } else {
                    app(f, method, params.clone()).await
                };
                (case, method, params, outcome)
            }
        };
        let mut save = |(case, method, params, outcome): (String, &str, Value, HandlerOutcome)| {
            record(&case, method, &params, outcome, &mut records)
        };
        let turn_on = set(true, position, &format!("{device}-on"));
        let on = save(call("set-on", SET, turn_on.clone()).await)["result"].clone();
        assert_eq!(on["on"], true);
        assert_eq!(on["changed_on"], COMPUTER);
        assert!(on["changed_at_ms"].is_i64());
        let inventory = save(call("read-on", READ, json!({})).await);
        assert_eq!(inventory["result"]["auto_updates"], on);

        let refused = save(
            call(
                "stale",
                SET,
                set(false, position, &format!("{device}-stale")),
            )
            .await,
        );
        assert_eq!(refused["code"], "setting_changed");
        assert_eq!(refused["detail"], on);

        let on_position = on["log_position"].as_i64().unwrap();
        assert!(on_position > position);
        let off = save(
            call(
                "set-off",
                SET,
                set(false, on_position, &format!("{device}-off")),
            )
            .await,
        )["result"]
            .clone();
        assert_eq!(off["on"], false);
        position = off["log_position"].as_i64().unwrap();
        assert!(position > on_position);
        assert_eq!(
            save(call("read-off", READ, json!({})).await)["result"]["auto_updates"],
            off
        );
        assert_eq!(save(call("replay-on", SET, turn_on).await)["result"], on);
        let conflict = save(
            call(
                "key-conflict",
                SET,
                set(false, position, &format!("{device}-on")),
            )
            .await,
        );
        assert_eq!(conflict["code"], "request_key_conflict");
    }
    {
        let attempts = confirm.calls.lock().unwrap();
        assert_eq!(attempts.len(), 6);
        assert_eq!(attempts[2].2, phone);
        assert_eq!(attempts[3].2, phone);
        assert_eq!(attempts[4].2, desktop);
        assert_eq!(attempts[5].2, desktop);
    }

    for (case, error, code, reason) in [
        (
            "phone-declined",
            OperatorConfirmError::Declined,
            "operator_declined",
            None,
        ),
        (
            "phone-presence-unavailable",
            OperatorConfirmError::PresenceUnavailableWithReason("timeout"),
            "operator_presence_unavailable",
            Some("timeout"),
        ),
    ] {
        *confirm.refusal.lock().unwrap() = Some(error);
        let response = routed(
            &f,
            phone,
            &mut records,
            case,
            SET,
            set(true, position, case),
        )
        .await;
        assert_eq!(response["code"], code);
        assert_eq!(response["detail"]["reason"].as_str(), reason);
        assert_eq!(
            f.store().catalog_auto_updates().unwrap().log_position,
            position
        );
    }
    *confirm.refusal.lock().unwrap() = None;
    assert_eq!(confirm.calls.lock().unwrap().len(), 8);
    let response = routed(&f, phone, &mut records, "phone-standalone-unexpected-fleet", SET,
        json!({"on":true,"expect_log_position":position,"expect_fleet":"fc".repeat(16),"request_key":"standalone-fleet"})).await;
    assert_eq!(response["code"], "setting_changed");
    assert!(response["detail"].get("fleet").is_none());
    assert_eq!(confirm.calls.lock().unwrap().len(), 8);
    f.store()
        .apply_entry("fixture.stale", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0, last_seen_head=1 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let unknown = local(&f, &mut records, "terminal-unknown", READ, json!({})).await;
    assert!(unknown["result"].get("auto_updates").is_none());
    let unknown = routed(&f, phone, &mut records, "phone-unknown", READ, json!({})).await;
    assert!(unknown["result"].get("auto_updates").is_none());
    let response = routed(
        &f,
        phone,
        &mut records,
        "phone-not-caught-up",
        SET,
        set(true, position, "phone-not-caught-up"),
    )
    .await;
    assert_eq!(response["code"], "hub_not_ready");
    assert_eq!(
        confirm.calls.lock().unwrap().len(),
        8,
        "the refusal must not prompt"
    );
    crate::two_machine_acceptance::fleet_switch_samples(&mut records).await;
    published_file(DIR, "switch.json", records);
}

#[tokio::test]
async fn catalog_auto_updates_always_prompts_on_the_asking_route() {
    let V2 { mut f, confirm, .. } = v2_fixture().await;
    f.tools.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    let handle = RouteHandle::detached(92, 1);
    f.tools
        .handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                BindIdentity::new("trusted-desktop", "operator"),
            )
            .with_principal(Principal::Direct),
        )
        .await;
    let trusted_desktop = crate::route_key(&handle);
    let paired_desktop = bind(&f, 93, crate::tests::app_stamp()).await;
    let phone = bind(&f, 94, crate::tests::phone_stamp(None)).await;

    let mut position = 0;
    for (device, route) in [
        ("terminal", None),
        ("trusted-desktop", Some(trusted_desktop)),
        ("paired-desktop", Some(paired_desktop)),
        ("phone", Some(phone)),
    ] {
        for (on, verb) in [(true, "on"), (false, "off")] {
            let params = set(on, position, &format!("{device}-{verb}"));
            let reply = result(if let Some(route) = route {
                on_route(&f, route, SET, &params).await
            } else {
                app(&f, SET, params).await
            });
            position = reply["log_position"].as_i64().unwrap();
            let calls = confirm.calls.lock().unwrap();
            let (operation, summary, asking_route) = calls.last().unwrap();
            assert!(
                operation.is_none(),
                "{device} {verb} used {operation:?} instead of confirm_operator"
            );
            assert_eq!(*asking_route, route.unwrap_or((133, 1)), "{device} {verb}");
            let expected = format!("Turn {verb} automatic package updates on all computers");
            if route == Some(paired_desktop) {
                assert!(
                    summary.starts_with(&expected) && summary.contains("asked from"),
                    "{summary}"
                );
            } else {
                assert_eq!(*summary, expected);
            }
        }
    }
    assert_eq!(confirm.calls.lock().unwrap().len(), 8);
}

fn mature() -> i64 {
    chrono::DateTime::parse_from_rfc3339("2026-10-25T00:00:00Z")
        .unwrap()
        .timestamp_millis()
}

fn young() -> i64 {
    chrono::DateTime::parse_from_rfc3339("2026-10-14T09:00:00Z")
        .unwrap()
        .timestamp_millis()
}

fn plugin_facts(params: &Value, rule: &str) -> Value {
    if params["review"] != "compact/v2" {
        return json!({"ok":true,"card_section":"Automatic update fixture"});
    }
    let rows = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pin| {
            let mut fact = json!({"package":pin["name"],"version":pin["version"],"connector":null});
            if rule == "first-party-asks" {
                fact["asks"] = json!(true);
                fact["update"] =
                    json!({"actions":[{"id":"add_note","change":"added","write":true}]});
            }
            if rule == "no-asks" {
                fact["asks"] = json!(false);
            }
            if rule == "needs" {
                fact["needs"] = json!([{"provider":"github"}]);
            }
            fact
        })
        .collect::<Vec<_>>();
    let mut reply = json!({"ok":true,"review":"compact/v2","facts":rows});
    if rule == "picks" {
        reply["card_picks"] =
            card_picks_case("check_answer_with_picks")["reply"]["card_picks"].clone();
    }
    reply
}

async fn activate(f: &Fixture, generation: &'static str) {
    prepare_generation(f, generation).await;
    let _ = result(
        f.op(
            crate::tests::reserved("plexus"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":generation}),
        )
        .await,
    );
}

async fn plugin_offer(name: &str, next: &str, rule: &'static str) -> V2 {
    plugin_offer_in(v2_fixture().await, name, next, rule).await
}

async fn plugin_offer_in(fixture: V2, name: &str, next: &str, rule: &'static str) -> V2 {
    let V2 {
        mut f,
        modules,
        confirm,
    } = fixture;
    configure_first_party(&mut f);
    f.tools.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    f.tools.handler.clock = if rule == "too_new" { young } else { mature };
    modules.answer("plexus", |params| plugin_facts(params, "none"));
    let old = agent_plugins::new_plugin(&f.registry, name, "1.0.0", None);
    list_section_versions(&f.registry, name, std::slice::from_ref(&old));
    let review = result(app(&f, PREPARE, add(name)).await);
    assert_eq!(review["complete"], true, "{review}");
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "manual-install")).await)["state"],
        "applied"
    );
    activate(&f, "before-auto-update").await;
    let release = agent_plugins::new_plugin(&f.registry, name, next, None);
    list_section_versions(&f.registry, name, &[old, release]);
    modules.answer("plexus", move |params| plugin_facts(params, rule));
    V2 {
        f,
        modules,
        confirm,
    }
}

fn text_package_asks(params: &Value, asks: Option<bool>) -> Value {
    let package_asks = asks.map_or_else(Vec::new, |asks| {
        params["packages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|package| package["status"] != "present")
            .map(|package| {
                json!({"package":package["name"],"version":package["version"],"asks":asks})
            })
            .collect()
    });
    json!({"ok":true,"card_section":PACK_TEXT,"package_asks":package_asks})
}

pub(super) async fn memory_profile_fixture(installed: bool) -> V2 {
    let V2 {
        mut f,
        modules,
        confirm,
    } = v2_fixture().await;
    configure_first_party(&mut f);
    f.tools.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    f.tools.handler.clock = mature;
    modules.answer("magic-context", |params| {
        text_package_asks(params, Some(false))
    });
    let release = |version| {
        section_package(
            &f.registry,
            PACK,
            version,
            "memory-profile",
            "Project memory pack",
            json!({"role":"project"}),
            &[],
        )
    };
    let updated = release(PATCH);
    if installed {
        let old = release("1.0.0");
        let pin = entorhinal_core::catalog_agent::CatalogPin {
            name: PACK.into(),
            version: "1.0.0".into(),
            kind: Kind::MemoryProfile,
            role: Some(entorhinal_catalog::record::MemoryRole::Project),
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: old["record"]["manifest_sha256"].as_str().unwrap().into(),
                    archive_sha256: old["record"]["archive_sha256"].as_str().unwrap().into(),
                    publisher_fingerprint: vectors("record")["keys"]["trusted"]["fingerprint"]
                        .as_str()
                        .unwrap()
                        .into(),
                },
            ),
            root: true,
            range: Some("=1.0.0".into()),
        };
        crate::catalog_agent::tests::install_target::replace_pins(
            &f.store(),
            vec![pin],
            "memory-profile-before-auto-update",
        );
        list_section_versions(&f.registry, PACK, &[old, updated]);
    } else {
        list_section_versions(&f.registry, PACK, &[updated]);
    }
    V2 {
        f,
        modules,
        confirm,
    }
}

fn approve_release(f: &Fixture, pin: &entorhinal_core::catalog_agent::CatalogPin) {
    let archive = pin.source.catalog().unwrap();
    let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    db.execute(
        "INSERT OR IGNORE INTO catalog_install_approval VALUES(?1,?2,?3,?4)",
        rusqlite::params![
            pin.name,
            pin.version,
            archive.manifest_sha256,
            archive.archive_sha256
        ],
    )
    .unwrap();
}

async fn check(f: &Fixture) {
    // The test registry may omit unrelated status feeds; the hourly pass still
    // checks and saves offers from the mapped package listing.
    let pass = f.tools.handler.catalog_poll_once().await;
    assert!(
        !f.store().catalog_auto_update_offers().unwrap().is_empty(),
        "{pass:?}"
    );
}

fn package<'a>(inventory: &'a Value, name: &str) -> &'a Value {
    inventory["result"]["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name && row["pinned"] == true)
        .unwrap()
}

async fn both(f: &Fixture, records: &mut Vec<String>, case: &str) -> Value {
    let phone = bind(f, 90, crate::tests::phone_stamp(None)).await;
    let direct = local(f, records, &format!("terminal-{case}"), READ, json!({})).await;
    let fed = routed(f, phone, records, &format!("phone-{case}"), READ, json!({})).await;
    assert_eq!(direct, fed);
    direct
}

#[tokio::test]
async fn catalog_auto_updates_needs_flow_update() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    f.tools.handler.clock = mature;
    let review = result(app(&f, PREPARE, section_change("add", BOARD_TIDY, "1.0.0")).await);
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-before-flow-offer")).await)["state"],
        "applied"
    );
    prepare_generation(&f, "before-flow-offer").await;
    let acked = result(
        f.op(
            crate::tests::reserved("basal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"before-flow-offer"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active", "{acked}");

    let rows = ["1.0.0", PATCH].map(|version| {
        flow_release(
            &f.registry,
            BOARD_TIDY,
            version,
            "flow.js",
            &board_tidy_script(),
            None,
        )
    });
    list_section_versions(&f.registry, BOARD_TIDY, &rows);
    modules.answer(
        "basal",
        edited_v2(|reply| {
            assert_eq!(reply["flows"][0]["version"], PATCH);
            reply["flows"][0]["asks"] = json!(false);
            reply["flows"][0]["flow"]["update"] =
                json!({"from_version":1,"changes":null,"rows":[]});
            reply["needs"] = json!([{"provider":"github","package":BOARD_TIDY,"version":PATCH}]);
        }),
    );
    check(&f).await;
    let offer = f
        .store()
        .catalog_auto_update_offers()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(offer.pin.name, BOARD_TIDY);
    approve_release(&f, &offer.pin);
    f.tools
        .handler
        .install_work()
        .check_automatic_updates()
        .await
        .unwrap();
    let inventory = inventory(&f).await;
    let update = &package(&inventory, BOARD_TIDY)["update"];
    assert_eq!(update["manual_reason"], "needs", "{update}");
}

#[tokio::test]
async fn catalog_auto_updates_inventory_vectors() {
    let mut records = Vec::new();
    for (name, version, fact, reason) in [
        (FIRST, "2.0.0", "none", "major"),
        (FIRST, PATCH, "too_new", "too_new"),
        (OUTSIDE, PATCH, "none", "publisher"),
        (FIRST, PATCH, "picks", "picks"),
        (FIRST, PATCH, "needs", "needs"),
    ] {
        let V2 { f, .. } = plugin_offer(name, version, fact).await;
        check(&f).await;
        let inventory = both(&f, &mut records, reason).await;
        let update = &package(&inventory, name)["update"];
        assert_eq!(update["manual_reason"], reason, "{inventory}");
        if reason == "too_new" {
            assert_eq!(update["automatic_after_ms"], young() + 24 * 60 * 60 * 1_000);
        }
    }

    let V2 {
        f,
        modules,
        confirm,
    } = plugin_offer(OUTSIDE, PATCH, "none").await;
    check(&f).await;
    let offer = f
        .store()
        .catalog_auto_update_offers()
        .unwrap()
        .pop()
        .unwrap();
    approve_release(&f, &offer.pin);
    let switch = result(app(&f, SET, set(true, 0, "on")).await);
    assert_eq!(switch["on"], true);
    let work = f.tools.handler.install_work();
    work.check_automatic_updates().await.unwrap();
    let asks = both(&f, &mut records, "asks-absent").await;
    assert_eq!(package(&asks, OUTSIDE)["update"]["manual_reason"], "asks");
    let prompts = confirm.calls.lock().unwrap().len();
    modules.answer("plexus", |params| plugin_facts(params, "no-asks"));
    work.check_automatic_updates().await.unwrap();
    assert_eq!(confirm.calls.lock().unwrap().len(), prompts);
    let applied = both(&f, &mut records, "updated-automatically").await;
    assert_eq!(
        package(&applied, OUTSIDE)["updated_automatically"],
        json!({"version":PATCH,"at_ms":mature(),"computer":COMPUTER}),
        "{applied}"
    );
    let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    let entry: String = db.query_row("SELECT payload_json FROM registry_journal WHERE op='catalog.install_target_set' ORDER BY seq DESC LIMIT 1", [], |r| r.get(0)).unwrap();
    let entry: Value = serde_json::from_str(&entry).unwrap();
    assert_eq!(entry["entry"]["automatic_audit"][0]["from"], "1.0.0");
    assert!(entorhinal_catalog::is_hex(
        entry["entry"]["automatic_audit"][0]["review_digest"]
            .as_str()
            .unwrap(),
        64
    ));

    let V2 { f: waiting, .. } = plugin_offer(OUTSIDE, PATCH, "none").await;
    let position = waiting
        .store()
        .identity_log_status()
        .unwrap()
        .last_applied_position
        + 1;
    waiting
        .store()
        .apply_remote_entry(
            &entorhinal_core::remote_apply::RemoteEntry {
                position,
                entry_id: "8f".repeat(16),
                author: COMPUTER.into(),
                signer: COMPUTER.into(),
                key_id: "fixture".into(),
                envelope_version: 1,
                kind: "change".into(),
                entry: serde_json::to_vec(&entry["entry"]).unwrap(),
            },
            None,
        )
        .unwrap();
    let pending = both(&waiting, &mut records, "waiting-for-local-approval").await;
    assert_eq!(package(&pending, OUTSIDE)["approval_here"], "needed");
    assert_eq!(
        package(&pending, OUTSIDE)["updated_automatically"],
        package(&applied, OUTSIDE)["updated_automatically"]
    );

    activate(&f, "after-auto-update").await;
    let revert = result(
        app(
            &f,
            PREPARE,
            json!({"change":{"update":{"name":OUTSIDE,"version":"1.0.0"}},"review":"v2"}),
        )
        .await,
    );
    assert_eq!(
        result(app(&f, APPLY, apply(&revert, "roll-back")).await)["state"],
        "applied"
    );
    let stayed = both(&f, &mut records, "tried-after-rollback").await;
    assert_eq!(
        package(&stayed, OUTSIDE)["update"]["manual_reason"],
        "tried"
    );
    assert!(f.store().verify().unwrap().ok);
    f.store().rebuild().unwrap();
    let replayed = local(&f, &mut vec![], "rebuilt", READ, json!({})).await;
    assert_eq!(
        package(&replayed, OUTSIDE)["update"]["manual_reason"],
        "tried"
    );

    let V2 {
        f,
        modules,
        confirm,
    } = plugin_offer(FIRST, PATCH, "first-party-asks").await;
    let gate = Arc::new(Gate::default());
    *modules.next_v2_check.lock().unwrap() = Some(gate.clone());
    tokio::join!(check(&f), async {
        gate.wait().await;
        let inventory = both(&f, &mut records, "not-yet-classified").await;
        let offer = &package(&inventory, FIRST)["update"];
        assert_eq!(offer["version"], PATCH);
        assert!(offer.get("automatic").is_none());
        assert!(offer.get("manual_reason").is_none());
        gate.release.notify_one();
    });
    let eligible = both(&f, &mut records, "automatic").await;
    assert_eq!(package(&eligible, FIRST)["update"]["automatic"], true);
    let work = f.tools.handler.install_work();
    modules.answers.lock().unwrap().remove("plexus");
    work.check_automatic_updates().await.unwrap();
    let incomplete = both(&f, &mut records, "review-incomplete").await;
    assert_eq!(
        package(&incomplete, FIRST)["update"]["manual_reason"],
        "review_incomplete"
    );
    modules.answer("plexus", |params| plugin_facts(params, "first-party-asks"));
    result(app(&f, SET, set(true, 0, "on")).await);
    let prompts = confirm.calls.lock().unwrap().len();
    work.check_automatic_updates().await.unwrap();
    let installed = both(&f, &mut records, "cortexkit-tool-added").await;
    assert_eq!(package(&installed, FIRST)["version"], PATCH);
    assert_eq!(
        package(&installed, FIRST)["updated_automatically"]["version"],
        PATCH
    );
    assert_eq!(confirm.calls.lock().unwrap().len(), prompts);

    let (f, name) = removal_offer().await;
    check(&f).await;
    let removes = both(&f, &mut records, "removes").await;
    assert_eq!(
        package(&removes, name)["update"]["manual_reason"],
        "removes"
    );
    published_file(DIR, "inventory.json", records);
}

async fn removal_offer() -> (Fixture, &'static str) {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    f.tools.handler.clock = mature;
    modules.answer("plexus", |params| plugin_facts(params, "none"));
    let name = "@cortexkit/skill-auto";
    let dependency = agent_plugins::new_plugin(&f.registry, FIRST, "1.0.0", None);
    list_section_versions(&f.registry, FIRST, &[dependency]);
    let release = |version, packages| skill_release(&f.registry, name, version, packages);
    let old = release("1.0.0", json!({(FIRST):"=1.0.0"}));
    list_section_versions(&f.registry, name, std::slice::from_ref(&old));
    let review = result(app(&f, PREPARE, add(name)).await);
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "initial-dependency")).await)["state"],
        "applied"
    );
    list_section_versions(&f.registry, name, &[old, release(PATCH, json!({}))]);
    (f, name)
}

fn skill_release(registry: &FakeRegistry, name: &str, version: &str, packages: Value) -> Value {
    agent_plugins::serve(
        registry,
        json!({
            "schema":"ck-package/v1","kind":"skill","name":name,"version":version,
            "summary":"Automatic update fixture","license":"MIT","source":"https://example.invalid/",
            "requires":{"capabilities":[],"packages":packages},"body":{"entry":"SKILL.md","audience":"user","scripts":[]},
        }),
        &[("SKILL.md", b"# Fixture\n")],
    )
}

#[tokio::test]
async fn catalog_auto_updates_first_party_root_waits_for_unapproved_dependency() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    f.tools.handler.hub_switch = Some(crate::hub_switch::Switch::with_probe(Arc::new(LocalBox)));
    f.tools.handler.clock = mature;
    // The dependency's module reports no new permissions or capabilities,
    // leaving publisher approval as the only reason to refuse the update.
    modules.answer("plexus", |params| plugin_facts(params, "no-asks"));
    let name = "@cortexkit/skill-auto";
    let old = skill_release(&f.registry, name, "1.0.0", json!({}));
    list_section_versions(&f.registry, name, std::slice::from_ref(&old));
    let review = result(app(&f, PREPARE, add(name)).await);
    assert_eq!(
        result(app(&f, APPLY, apply(&review, "install-root")).await)["state"],
        "applied"
    );
    let outside = agent_plugins::new_plugin(&f.registry, OUTSIDE, "1.0.0", None);
    list_section_versions(&f.registry, OUTSIDE, &[outside]);
    let next = skill_release(&f.registry, name, PATCH, json!({(OUTSIDE):"=1.0.0"}));
    list_section_versions(&f.registry, name, &[old, next]);
    check(&f).await;
    let offers = f.store().catalog_auto_update_offers().unwrap();
    assert_eq!(offers.len(), 1);
    assert_eq!(offers[0].pin.name, name);
    assert!(offers[0].first_party);
    let single = |name: &str| f.store().catalog_auto_update_offer(name).unwrap();
    assert_eq!(single(name).as_ref(), Some(&offers[0]));
    assert_eq!(single(OUTSIDE), None);

    assert_eq!(result(app(&f, SET, set(true, 0, "on")).await)["on"], true);
    f.tools
        .handler
        .install_work()
        .check_automatic_updates()
        .await
        .unwrap();

    let inventory = local(
        &f,
        &mut vec![],
        "root-waits-for-dependency",
        READ,
        json!({}),
    )
    .await;
    let row = package(&inventory, name);
    assert_eq!(row["update"]["manual_reason"], "publisher", "{inventory}");
    assert_eq!(row["update"]["version"], PATCH);
    assert!(row.get("updated_automatically").is_none());
    assert_eq!(installed(&f), [(name.to_owned(), "1.0.0".to_owned())]);
}

#[tokio::test]
async fn catalog_auto_updates_off_wins_and_unknown_never_installs() {
    let V2 { f, modules, .. } = plugin_offer(FIRST, PATCH, "none").await;
    check(&f).await;
    let on = result(app(&f, SET, set(true, 0, "on")).await);
    let work = f.tools.handler.install_work();
    let gate = Arc::new(Gate::default());
    *modules.next_v2_check.lock().unwrap() = Some(gate.clone());
    let (checked, _) = tokio::join!(work.check_automatic_updates(), async {
        gate.wait().await;
        let off = result(
            app(
                &f,
                SET,
                set(false, on["log_position"].as_i64().unwrap(), "off"),
            )
            .await,
        );
        assert_eq!(off["on"], false);
        gate.release.notify_one();
    });
    checked.unwrap();
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins[0].version,
        "1.0.0"
    );

    let off = f.store().catalog_auto_updates().unwrap();
    let response = result(app(&f, SET, set(true, off.log_position, "on-again")).await);
    assert_eq!(response["on"], true);
    f.store()
        .apply_entry("fixture.stale", "{}", "fixture", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0, last_seen_head=10",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    work.check_automatic_updates().await.unwrap();
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins[0].version,
        "1.0.0"
    );
    assert!(result(app(&f, READ, json!({})).await)
        .get("auto_updates")
        .is_none());
}

#[tokio::test]
async fn catalog_auto_updates_asks_is_stripped_from_review_and_digest() {
    let V2 { f, modules, .. } = plugin_offer(OUTSIDE, PATCH, "none").await;
    let input = json!({"change":{"update":{"name":OUTSIDE,"version":PATCH}},"review":"v2"});
    let without = result(app(&f, PREPARE, input.clone()).await);
    modules.answer("plexus", |params| plugin_facts(params, "no-asks"));
    let with = result(app(&f, PREPARE, input).await);
    assert_eq!(without["review_digest"], with["review_digest"]);
    assert_eq!(without["sections"], with["sections"]);
    assert!(!with.to_string().contains("\"asks\""));
}

#[tokio::test]
async fn catalog_auto_updates_text_package_asks_is_stripped_from_stored_review() {
    let V2 { f, modules, .. } = plugin_offer(OUTSIDE, PATCH, "none").await;
    modules.answer("plexus", |_| json!({"ok":true,"card_section":PACK_TEXT}));
    let input = json!({"change":{"update":{"name":OUTSIDE,"version":PATCH}},"review":"v2"});
    let without = result(app(&f, PREPARE, input.clone()).await);
    let without_id = without["review_id"].as_str().unwrap().to_owned();
    let store = f.store();
    let mut previous = store.catalog_review_v2(&without_id).unwrap().unwrap();
    previous.id = "review-text-package-asks-without".into();
    previous.internal["connect_ref"] = json!("0123456789abcdef0123456789abcdef");
    store
        .catalog_review_v2_save(&previous, None, None, clock)
        .unwrap();

    modules.answer("plexus", |params| text_package_asks(params, Some(false)));
    let mut replacement = input;
    replacement["replaces"] = json!(previous.id);
    let with = result(app(&f, PREPARE, replacement).await);
    assert_eq!(without["review_digest"], with["review_digest"]);
    assert_eq!(without["sections"], with["sections"]);
    assert!(!with.to_string().contains("package_asks"));

    let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
    let stored = |id: &str| {
        db.query_row(
            "SELECT body_json, internal_json, digest FROM catalog_review_v2 WHERE review_id=?1",
            [id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .unwrap()
    };
    assert_eq!(
        stored(&previous.id),
        stored(with["review_id"].as_str().unwrap())
    );
}

#[tokio::test]
async fn catalog_auto_updates_text_package_asks_memory_profile_vectors() {
    let V2 { f, modules, .. } = memory_profile_fixture(true).await;
    check(&f).await;
    let offer = f
        .store()
        .catalog_auto_update_offers()
        .unwrap()
        .pop()
        .unwrap();
    approve_release(&f, &offer.pin);
    let work = f.tools.handler.install_work();
    let mut records = Vec::new();
    for (case, asks, automatic) in [
        ("automatic", Some(false), true),
        ("asks-true", Some(true), false),
        ("asks-entry-missing", None, false),
    ] {
        modules.answer("magic-context", move |params| {
            text_package_asks(params, asks)
        });
        work.check_automatic_updates().await.unwrap();
        let mut params = modules.checks("magic-context").pop().unwrap();
        let reply = text_package_asks(&params, asks);
        params["connect_ref"] = json!("0123456789abcdef0123456789abcdef");
        records.push(format!(
            "  {}",
            json!({
                "case":format!("consumer-{case}"),
                "request_bytes":json!({"method":"catalog_consumer.check","params":params}).to_string(),
                "outcome":"response",
                "reply_bytes":json!({"result":reply}).to_string(),
            })
        ));
        let inventory = local(&f, &mut records, case, READ, json!({})).await;
        let update = &package(&inventory, PACK)["update"];
        if automatic {
            assert_eq!(update["automatic"], true, "{inventory}");
            assert!(update.get("manual_reason").is_none());
        } else {
            assert_eq!(update["manual_reason"], "asks", "{inventory}");
            assert!(update.get("automatic").is_none());
        }
    }
    published_file(DIR, "memory-profile-package-asks.json", records);
}

#[tokio::test]
async fn catalog_auto_updates_final_activation_refusal_marks_tried() {
    let V2 { f, modules, .. } = plugin_offer(FIRST, PATCH, "none").await;
    result(app(&f, SET, set(true, 0, "on")).await);
    let _ = f.tools.handler.catalog_poll_once().await;
    let digest = f
        .store()
        .catalog_install_selection()
        .unwrap()
        .digest()
        .unwrap();
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins[0].version,
        PATCH
    );
    modules.answer("plexus", |_| json!({"ok":false,"refusals":[{"package":FIRST,"version":PATCH,"reason":"unsupported"}]}));
    let error = f
        .tools
        .handler
        .install_work()
        .reconcile(|| Ok("failed-auto-activation".into()), mature())
        .await
        .unwrap_err();
    assert_eq!(error.code, "consumer_refused", "{error:?}");
    let db = rusqlite::Connection::open(f.store().store_folder().join("store.db")).unwrap();
    let reason: String = db
        .query_row(
            "SELECT reason FROM catalog_auto_update_tried WHERE package=?1 AND version=?2",
            [FIRST, PATCH],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(reason, "activation_failed");
    assert_eq!(
        f.store()
            .catalog_install_selection()
            .unwrap()
            .digest()
            .unwrap(),
        digest
    );
}

#[tokio::test]
async fn catalog_auto_updates_refusal_matches_the_historical_selection() {
    let V2 { f, .. } = plugin_offer(FIRST, PATCH, "none").await;
    result(app(&f, SET, set(true, 0, "on")).await);
    let _ = f.tools.handler.catalog_poll_once().await;
    let store = f.store();
    let selection = store.catalog_install_selection().unwrap();
    assert_eq!(selection.pins[0].version, PATCH);
    let mut advanced = selection.closure.clone();
    advanced[0].version = "1.2.0".into();
    crate::catalog_agent::tests::install_target::replace_pins(&store, advanced, "forward-edit");
    let mut failed = entorhinal_core::catalog_auto_updates::FailedActivation {
        pin_digest: selection.digest().unwrap(),
        incarnation_digest: selection.incarnation_digest(),
        packages: [(FIRST.into(), Some("1.2.0".into()))].into(),
        computer: COMPUTER.into(),
    };
    assert!(!store
        .catalog_has_automatic_activation_failure(&failed)
        .unwrap());
    failed.packages = [(FIRST.into(), Some(PATCH.into()))].into();
    assert!(store
        .catalog_has_automatic_activation_failure(&failed)
        .unwrap());
    failed.packages.clear();
    assert!(store
        .catalog_has_automatic_activation_failure(&failed)
        .unwrap());
    failed.incarnation_digest = "f".repeat(64);
    assert!(!store
        .catalog_has_automatic_activation_failure(&failed)
        .unwrap());
}

#[tokio::test]
async fn catalog_auto_updates_check_now_wakes_the_install_lane() {
    let V2 { f, .. } = plugin_offer(FIRST, PATCH, "none").await;
    let handler = &f.tools.handler;
    result(app(&f, SET, set(true, 0, "on")).await);
    handler.start_catalog_poll_on_manual_check().await;
    let complete = handler.catalog_update_checks.automatic_done.notified();
    tokio::pin!(complete);
    complete.as_mut().enable();
    let started = result(app(&f, crate::catalog_poll::CHECK_UPDATES, json!({})).await);
    assert_eq!(started["state"], "started");
    tokio::time::timeout(std::time::Duration::from_secs(30), complete)
        .await
        .unwrap();
    handler.stop_catalog_poll().await;
    assert_eq!(
        f.store().catalog_install_selection().unwrap().pins[0].version,
        PATCH
    );
}

fn pinned_version(f: &Fixture) -> String {
    f.store().catalog_install_selection().unwrap().pins[0]
        .version
        .clone()
}

async fn inventory(f: &Fixture) -> Value {
    json!({"result":result(app(f, READ, json!({})).await)})
}

async fn manual_update(f: &Fixture, version: &str, key: &str) {
    let review = result(
        app(
            f,
            PREPARE,
            json!({
                "change":{"update":{"name":FIRST,"version":version}}, "review":"v2"
            }),
        )
        .await,
    );
    let applied = result(app(f, APPLY, apply(&review, key)).await);
    assert_eq!(applied["state"], "applied", "{applied}");
    assert_eq!(pinned_version(f), version);
}

#[tokio::test]
async fn catalog_auto_updates_regression_stopped_active_consumer() {
    let fixture = v2_fixture().await;
    fixture
        .modules
        .prefrontal_plugins
        .store(true, std::sync::atomic::Ordering::Relaxed);
    fixture
        .modules
        .answer("prefrontal", |params| plugin_facts(params, "none"));
    let V2 { f, modules, .. } = plugin_offer_in(fixture, FIRST, PATCH, "none").await;
    let acked = result(
        f.op(
            crate::tests::reserved("prefrontal"),
            crate::catalog_agent::ACK_ACTIVATION,
            json!({"target":"install","generation":"before-auto-update"}),
        )
        .await,
    );
    assert_eq!(acked["generation"]["state"], "active", "{acked}");
    modules
        .prefrontal_stopped
        .store(true, std::sync::atomic::Ordering::Relaxed);
    result(app(&f, SET, set(true, 0, "on")).await);
    let _ = f.tools.handler.catalog_poll_once().await;
    assert_eq!(
        pinned_version(&f),
        "1.0.0",
        "selected without the stopped active consumer"
    );
    let inventory = inventory(&f).await;
    assert_eq!(
        package(&inventory, FIRST)["update"]["manual_reason"],
        "review_incomplete"
    );
}

#[tokio::test]
async fn catalog_auto_updates_regression_manual_rollback() {
    let V2 { f, .. } = plugin_offer(FIRST, PATCH, "none").await;
    check(&f).await;
    manual_update(&f, PATCH, "manual-update").await;
    activate(&f, "manual-updated").await;
    // Checks within ten minutes of the last one are skipped.
    let age_last_check = || {
        f.store()
            .apply_entry("fixture.old-check", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE catalog_update_poll
                     SET snapshot=json_set(snapshot,'$.status.checked_at_ms',-86400000)",
                    [],
                )
            })
            .unwrap()
    };
    age_last_check();
    let _ = f.tools.handler.catalog_poll_once().await;
    assert!(f.store().catalog_auto_update_offers().unwrap().is_empty());
    let unchecked = || f.store().catalog_update_check_progress(true).unwrap().1;
    assert!(!unchecked());

    manual_update(&f, "1.0.0", "manual-rollback").await;
    activate(&f, "rollback-active").await;
    // That check looked only for releases after the one just left.
    let rolled_back = inventory(&f).await;
    assert!(package(&rolled_back, FIRST).get("update").is_none());
    assert_eq!(
        rolled_back["result"]["updates"]["complete"], false,
        "{rolled_back}"
    );
    assert!(unchecked(), "the next check must not wait for the hour");
    age_last_check();
    check(&f).await;
    assert_eq!(
        package(&inventory(&f).await, FIRST)["update"]["manual_reason"],
        "tried"
    );
    result(app(&f, SET, set(true, 0, "on")).await);
    f.tools
        .handler
        .install_work()
        .check_automatic_updates()
        .await
        .unwrap();
    assert_eq!(
        pinned_version(&f),
        "1.0.0",
        "automatic apply undid the manual rollback"
    );
}

#[tokio::test]
async fn catalog_auto_updates_regression_legacy_asks() {
    let V2 { f, modules, .. } = plugin_offer(FIRST, PATCH, "none").await;
    let work = f.tools.handler.install_work();
    let prepare = || {
        work.propose(
            Change::decode(
                json!({"request_key":"legacy-asks","update":{"name":FIRST,"version":PATCH}}),
            )
            .unwrap(),
            mature(),
            None,
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            ReviewUse::App,
        )
    };
    modules.answer("plexus", |_| {
        json!({"ok":true,"card_section":"Legacy facts",
        "card_facts":{(FIRST):{"connector":null}}})
    });
    let without = prepare().await.unwrap();
    modules.answer("plexus", |_| {
        json!({"ok":true,"card_section":"Legacy facts",
        "card_facts":{(FIRST):{"connector":null,"asks":false}}})
    });
    let with = prepare().await.unwrap();
    assert_eq!(without.stamp, with.stamp, "legacy proposal stamp changed");
    assert!(!serde_json::to_string(&with.review_detail.unwrap())
        .unwrap()
        .contains("\"asks\""));
}

#[tokio::test]
async fn catalog_auto_updates_regression_manual_reselection_has_no_badge() {
    for (next, failed) in [("1.0.1", true), ("1.2.0", false)] {
        let V2 { f, modules, .. } = plugin_offer(FIRST, PATCH, "none").await;
        result(app(&f, SET, set(true, 0, "on")).await);
        let _ = f.tools.handler.catalog_poll_once().await;
        assert_eq!(pinned_version(&f), PATCH);
        let automatically_installed = inventory(&f).await;
        assert_eq!(
            package(&automatically_installed, FIRST)["updated_automatically"]["version"],
            PATCH
        );
        let store = f.store();
        assert!(store.verify().unwrap().ok);
        store.rebuild().unwrap();
        assert_eq!(
            package(&inventory(&f).await, FIRST)["updated_automatically"],
            package(&automatically_installed, FIRST)["updated_automatically"]
        );
        if failed {
            modules.answer("plexus", |_| json!({"ok":false,"refusals":[{"package":FIRST,"version":PATCH,"reason":"unsupported"}]}));
            let failure = f
                .tools
                .handler
                .install_work()
                .reconcile(|| Ok("failed-activation".into()), mature())
                .await
                .unwrap_err();
            assert_eq!(failure.code, "consumer_refused");
            modules.answer("plexus", |params| plugin_facts(params, "none"));
        } else {
            activate(&f, "automatic-active").await;
        }
        let releases =
            ["1.0.0", PATCH, next].map(|v| agent_plugins::new_plugin(&f.registry, FIRST, v, None));
        list_section_versions(&f.registry, FIRST, &releases);
        manual_update(&f, next, "move-away").await;
        activate(&f, "other-version-active").await;
        manual_update(&f, PATCH, "back-to-auto-version").await;
        activate(&f, "manual-reselection-active").await;
        let reselected = inventory(&f).await;
        assert!(
            package(&reselected, FIRST)
                .get("updated_automatically")
                .is_none(),
            "{reselected}"
        );
        if failed {
            let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
            let reason: String = db
                .query_row(
                    "SELECT reason FROM catalog_auto_update_tried WHERE package=?1 AND version=?2",
                    [FIRST, PATCH],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(reason, "rolled_back");
        }
        assert!(store.verify().unwrap().ok);
        store.rebuild().unwrap();
        let rebuilt = inventory(&f).await;
        assert!(
            package(&rebuilt, FIRST)
                .get("updated_automatically")
                .is_none(),
            "{rebuilt}"
        );
        assert!(store.verify().unwrap().ok);
    }
}

#[tokio::test]
async fn catalog_auto_updates_regression_in_use_removal() {
    let (f, name) = removal_offer().await;
    report_uses(&f, FIRST, "plexus", 700..=700).await;
    check(&f).await;
    let inventory = inventory(&f).await;
    assert_eq!(
        package(&inventory, name)["update"]["manual_reason"],
        "removes",
        "{inventory}"
    );
}

#[tokio::test]
async fn catalog_auto_updates_bootstrap_preserves_current_provenance() {
    use entorhinal_core::{
        catalog_auto_updates::PROVENANCE_TABLE, enable_state::HubSnapshot,
        remote_apply::RemoteEntry,
    };

    let V2 { f, .. } = plugin_offer(FIRST, PATCH, "none").await;
    result(app(&f, SET, set(true, 0, "on")).await);
    let _ = f.tools.handler.catalog_poll_once().await;
    let before = inventory(&f).await;
    let badge = &package(&before, FIRST)["updated_automatically"];
    assert_eq!(badge["version"], PATCH);

    let store = f.store();
    store.begin_hub_enable(&"ab".repeat(16), COMPUTER).unwrap();
    let plan = store.hub_enable_plan().unwrap().unwrap();
    let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage).unwrap();
    assert_eq!(snapshot.tables[PROVENANCE_TABLE].len(), 1);
    let entry = RemoteEntry {
        position: 1,
        entry_id: "8f".repeat(16),
        author: COMPUTER.into(),
        signer: COMPUTER.into(),
        key_id: "fixture".into(),
        envelope_version: 1,
        kind: "snapshot".into(),
        entry: vec![],
    };
    store
        .install_hub_snapshot(&snapshot, &[(entry, 0)], COMPUTER)
        .unwrap();
    store.rebuild().unwrap();
    assert!(store.verify().unwrap().ok);
    let rebuilt = inventory(&f).await;
    assert_eq!(&package(&rebuilt, FIRST)["updated_automatically"], badge);
}
