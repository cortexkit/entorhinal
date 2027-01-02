//! Which updates the local app route offers to the daemon as a named
//! operation, so that it can skip the prompt at the lower safety levels, and
//! which ones always prompt.
use super::*;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::CatalogPin;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "desktop_update/signed_default.rs"]
mod signed_default;

const SENTRY: &str = "@cortexkit/plugin-sentry";
const NOTES: &str = "@cortexkit/plugin-notes";
const TOOLS: &str = "@cortexkit/plugin-tools";
const THIRD_PARTY: &str = "@example/plugin-outside";
const FLOW: &str = "@cortexkit/flow-board-tidy";
const PERSONA: &str = "@cortexkit/persona-cto";
const PACK: &str = "@cortexkit/memory-update-check";
const OLD: &str = "1.0.0";
const NEW: &str = "1.0.1";

/// One package with its installed release and the release it is updated to.
struct Package {
    name: &'static str,
    kind: Kind,
    root: bool,
    versions: [(&'static str, Value); 2],
}

impl Package {
    fn installed_pin(&self) -> CatalogPin {
        let record = &self.versions[0].1["record"];
        let text = |field: &str| record[field].as_str().unwrap().to_owned();
        CatalogPin {
            name: self.name.into(),
            version: OLD.into(),
            kind: self.kind,
            role: (self.kind == Kind::MemoryProfile)
                .then_some(entorhinal_catalog::record::MemoryRole::Project),
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: text("manifest_sha256"),
                    archive_sha256: text("archive_sha256"),
                    publisher_fingerprint: entorhinal_catalog::key_fingerprint(&text("public_key"))
                        .unwrap(),
                },
            ),
            root: self.root,
            range: None,
        }
    }
}

fn kind_text(kind: Kind) -> String {
    json!(kind).as_str().unwrap().to_owned()
}

fn release(
    f: &Fixture,
    name: &str,
    kind: Kind,
    version: &str,
    title: Option<&str>,
    requires: &[(&str, &str)],
) -> Value {
    let (body, files): (Value, &[(&str, &[u8])]) = match kind {
        Kind::Plugin => (
            json!({"skills":[],"flows":[]}),
            &[("README.md", b"Fixture\n")],
        ),
        Kind::Skill => (
            json!({"entry":"SKILL.md","audience":"user","scripts":[]}),
            &[("SKILL.md", b"# Fixture\n")],
        ),
        Kind::MemoryProfile => (json!({"role":"project"}), &[]),
        Kind::Ability => (
            json!({
                "ability":{"module":"check.wasm","manifest":"ability.json",
                    "actions":{"reads":1,"acts":0},"platforms":["macos"]},
                "capability":{"tag":"ability:cortexkit.update_check/v1","title":"Update check",
                    "summary":"Update check","guide":"GUIDE.md"},
            }),
            &[
                ("check.wasm", b"\0asm\x01\0\0\0"),
                ("ability.json", br#"{"sites":["https://example.com"]}"#),
                ("GUIDE.md", b"Update check.\n"),
            ],
        ),
        Kind::Role => (
            json!({"prompt":"PROMPT.md","implements":"prefrontal/reader@1",
                "capabilities":["code.read/v1"]}),
            &[("PROMPT.md", b"Read the code.\n")],
        ),
        Kind::Persona => (
            json!({"prompt":"PROMPT.md","capabilities":[],"skills":[],
                "flows":requires.iter().filter(|(name, _)| name.contains("/flow-"))
                    .map(|(name, _)| json!({"flow":name,"need":"mandatory"})).collect::<Vec<_>>()}),
            &[("PROMPT.md", b"Keep the board tidy.\n")],
        ),
        Kind::Flow => {
            return flow_release_needing(
                &f.registry,
                name,
                version,
                "flow.js",
                &board_tidy_script(),
                None,
                FlowOptions {
                    revision: Some(if version == OLD { 1 } else { 2 }),
                    ..Default::default()
                },
            )
        }
        Kind::Theme => panic!("themes do not participate in install-target updates"),
    };
    let packages: serde_json::Map<_, _> = requires
        .iter()
        .map(|(package, range)| ((*package).to_owned(), json!(range)))
        .collect();
    let mut manifest = json!({
        "schema":"ck-package/v1","kind":kind,"name":name,"version":version,
        "summary":"Update fixture","license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":packages},"body":body,
    });
    if let Some(title) = title {
        manifest["title"] = json!(title);
    }
    agent_plugins::serve(&f.registry, manifest, files)
}

/// Serves both releases of a selected package. `needs` are the requirements of
/// its old and new release.
fn root(
    f: &Fixture,
    name: &'static str,
    kind: Kind,
    needs: [&[(&'static str, &'static str)]; 2],
) -> Package {
    let title = (name == SENTRY).then_some("Sentry");
    let versions = [(OLD, needs[0]), (NEW, needs[1])]
        .map(|(version, needs)| (version, release(f, name, kind, version, title, needs)));
    list_section_versions(
        &f.registry,
        name,
        &versions.each_ref().map(|(_, row)| row.clone()),
    );
    Package {
        name,
        kind,
        root: true,
        versions,
    }
}

fn plain(f: &Fixture, name: &'static str, kind: Kind) -> Package {
    root(f, name, kind, [&[], &[]])
}

fn dependency(f: &Fixture, name: &'static str, kind: Kind) -> Package {
    Package {
        root: false,
        ..plain(f, name, kind)
    }
}

async fn fixture() -> V2 {
    let mut v2 = v2_fixture().await;
    configure_first_party(&mut v2.f);
    v2.f.tools.handler.install_platform_override = Some("macos");
    v2.modules.prefrontal_roles.store(true, Ordering::Relaxed);
    v2.modules
        .answer("plexus", |params| plugin_reply(params, &|_| {}));
    v2
}

fn hold(f: &Fixture, packages: &[Package]) {
    crate::catalog_agent::tests::install_target::replace_pins(
        &f.store(),
        packages.iter().map(Package::installed_pin).collect(),
        "installed-before-update",
    );
}

/// Service Connections' answer for plugins that keep what they could reach,
/// with `edit` applied to each fact.
fn plugin_reply(params: &Value, edit: &dyn Fn(&mut Value)) -> Value {
    if params["review"] != "compact/v2" {
        return json!({"ok":true,"card_section":"Plugins"});
    }
    let facts: Vec<_> = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|package| package["status"] != "present")
        .map(|package| {
            let mut fact = json!({
                "package":package["name"],"version":package["version"],"connector":null,
                "update":{"from_version":OLD,"keeps_access":true,"rows":[]},
                "choices":[],"needs":[],"warnings":[],
            });
            edit(&mut fact);
            fact
        })
        .collect();
    json!({"ok":true,"review":"compact/v2","facts":facts})
}

fn offer_picks(reply: &mut Value) {
    reply["card_picks"] = json!({"sections":[{
        "key":"alfonsos","kind":"alfonso","label":"Give more Fonsos access to Sentry?",
        "note":"Fonsos that already use it keep their access.","min":0,"max":1,
        "options":[{"id":"agent_0000000000000001","label":"Ada"}],
    }]});
}

fn update(names: &[&str]) -> Value {
    let rows: Vec<_> = names
        .iter()
        .map(|name| json!({"name":name,"version":NEW}))
        .collect();
    json!({"review":"v2","change":{"update":match rows.as_slice() {
        [only] => only.clone(),
        _ => json!(rows),
    }}})
}

/// Prepares `change`, applies it on the local app route or `route`, and
/// returns the operation and text of its one confirmation.
async fn confirmation(
    v2: &V2,
    change: Value,
    selections: Option<Value>,
    route: Option<RouteKey>,
    method: &str,
) -> (Option<String>, String) {
    let review = result(app(&v2.f, PREPARE, change).await);
    assert_eq!(review["complete"], true, "{review}");
    let mut args = apply(&review, "desktop-update");
    if let Some(selections) = selections {
        args["selections"] = selections;
    }
    let applied = result(match route {
        Some(route) => on_route(&v2.f, route, method, &args).await,
        None => app(&v2.f, method, args).await,
    });
    assert_eq!(applied["state"], "applied", "{applied}");
    let calls = v2.confirm.calls.lock().unwrap();
    let [(operation, summary, _)] = calls.as_slice() else {
        panic!("expected one confirmation, got {calls:?}");
    };
    (operation.clone(), summary.clone())
}

async fn local_operation(v2: &V2, names: &[&str]) -> Option<String> {
    confirmation(v2, update(names), None, None, APPLY).await.0
}

fn skips_prompt() -> Option<String> {
    Some("catalog.install_target_set".into())
}

fn approved_here(f: &Fixture, name: &str, version: &str) -> bool {
    rusqlite::Connection::open(f.store().store_folder().join("store.db"))
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM catalog_install_approval WHERE name=?1 AND version=?2)",
            [name, version],
            |row| row.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_prompts_only_when_the_person_picks_a_fonso() {
    for (picked, expected) in [
        (json!([]), skips_prompt()),
        (json!(["agent_0000000000000001"]), None),
    ] {
        let v2 = fixture().await;
        hold(&v2.f, &[plain(&v2.f, SENTRY, Kind::Plugin)]);
        v2.modules.answer("plexus", |params| {
            let mut reply = plugin_reply(params, &|_| {});
            offer_picks(&mut reply);
            reply
        });
        let (operation, summary) = confirmation(
            &v2,
            update(&[SENTRY]),
            Some(json!({"alfonsos":picked})),
            None,
            APPLY,
        )
        .await;
        assert_eq!(operation, expected, "{picked}");
        assert_eq!(summary, "Update Sentry from 1.0.0 to 1.0.1?");
        assert_eq!(installed(&v2.f), [(SENTRY.to_owned(), NEW.to_owned())]);
    }
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_prompts_without_proof_a_plugin_keeps_access() {
    type Edit = fn(&mut Value);
    let cases: [(&str, Edit, bool); 8] = [
        ("unchanged", |_| {}, true),
        (
            "warnings omitted",
            |fact| {
                fact.as_object_mut().unwrap().remove("warnings");
            },
            true,
        ),
        (
            "wider",
            |fact| fact["update"]["keeps_access"] = json!(false),
            false,
        ),
        (
            "keeps_access omitted",
            |fact| fact["update"] = json!({"from_version":OLD,"rows":[]}),
            false,
        ),
        ("no comparison", |fact| fact["update"] = Value::Null, false),
        (
            "warning",
            |fact| fact["warnings"] = json!(["A script file changed."]),
            false,
        ),
        (
            "new sign-in",
            |fact| {
                fact["update"]["rows"] = json!([{"label":"sign_in"}]);
                fact["needs"] = json!([{"provider":"sentry"}]);
            },
            false,
        ),
        (
            "added scope",
            |fact| {
                fact["update"]["added_scopes"] = json!([{"scope":"write"}]);
                fact["needs"] = json!([{"provider":"sentry"}]);
            },
            false,
        ),
    ];
    for (case, edit, skips) in cases {
        let v2 = fixture().await;
        hold(&v2.f, &[plain(&v2.f, SENTRY, Kind::Plugin)]);
        v2.modules
            .answer("plexus", move |params| plugin_reply(params, &edit));
        assert_eq!(
            local_operation(&v2, &[SENTRY]).await,
            skips.then(skips_prompt).flatten(),
            "{case}"
        );
    }

    // An older consumer describes the plugin in text without comparing access.
    let v2 = fixture().await;
    hold(&v2.f, &[plain(&v2.f, SENTRY, Kind::Plugin)]);
    v2.modules.answer(
        "plexus",
        |_| json!({"ok":true,"card_section":"Sentry connection"}),
    );
    assert_eq!(local_operation(&v2, &[SENTRY]).await, None);
}

/// Approval of a third-party release is recorded only for a presence check on
/// this computer. An update that skipped the check could never activate here.
#[tokio::test]
async fn catalog_review_v2_desktop_update_third_party_prompts_and_records_local_approval() {
    let v2 = fixture().await;
    hold(&v2.f, &[plain(&v2.f, THIRD_PARTY, Kind::Plugin)]);
    assert!(!approved_here(&v2.f, THIRD_PARTY, NEW));
    let (operation, summary) = confirmation(&v2, update(&[THIRD_PARTY]), None, None, APPLY).await;
    assert_eq!(operation, None);
    // Without a title, the prompt names the package.
    assert_eq!(
        summary,
        "Update @example/plugin-outside from 1.0.0 to 1.0.1?"
    );
    assert!(approved_here(&v2.f, THIRD_PARTY, NEW));

    // One third-party package makes the whole batch prompt.
    let v2 = fixture().await;
    let packages = [SENTRY, THIRD_PARTY].map(|name| plain(&v2.f, name, Kind::Plugin));
    hold(&v2.f, &packages);
    assert_eq!(local_operation(&v2, &[SENTRY, THIRD_PARTY]).await, None);
    assert!(approved_here(&v2.f, THIRD_PARTY, NEW));
    assert!(!approved_here(&v2.f, SENTRY, NEW));
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_prompts_for_another_publisher() {
    let v2 = fixture().await;
    let package = plain(&v2.f, NOTES, Kind::Plugin);
    let mut pin = package.installed_pin();
    let entorhinal_core::catalog_pin_source::PinSource::Catalog(digests) = &mut pin.source else {
        panic!("expected a catalog pin");
    };
    digests.publisher_fingerprint = "04".repeat(32);
    crate::catalog_agent::tests::install_target::replace_pins(
        &v2.f.store(),
        vec![pin],
        "installed-from-another-publisher",
    );
    assert_eq!(local_operation(&v2, &[NOTES]).await, None);
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_always_prompts_on_other_routes() {
    for (case, stamp, method) in [
        (
            "phone",
            Some(crate::tests::phone_stamp(None)),
            APPLY_CHECKED,
        ),
        ("paired desktop", Some(crate::tests::app_stamp()), APPLY),
        (
            "paired desktop, checked",
            Some(crate::tests::app_stamp()),
            APPLY_CHECKED,
        ),
        ("local, checked", None, APPLY_CHECKED),
    ] {
        let v2 = fixture().await;
        hold(&v2.f, &[plain(&v2.f, SENTRY, Kind::Plugin)]);
        let route = match stamp {
            Some(stamp) => Some(bind(&v2.f, 60, stamp).await),
            None => None,
        };
        let (operation, summary) = confirmation(&v2, update(&[SENTRY]), None, route, method).await;
        assert_eq!(operation, None, "{case}");
        assert!(
            summary.starts_with("Update Sentry from 1.0.0 to 1.0.1?"),
            "{case}: {summary}"
        );
    }
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_batch_prompts_if_any_package_widens() {
    for (widens, expected) in [(false, skips_prompt()), (true, None)] {
        let v2 = fixture().await;
        hold(
            &v2.f,
            &[
                plain(&v2.f, SENTRY, Kind::Plugin),
                plain(&v2.f, NOTES, Kind::Plugin),
            ],
        );
        v2.modules.answer("plexus", move |params| {
            plugin_reply(params, &|fact| {
                if widens && fact["package"] == NOTES {
                    fact["update"]["keeps_access"] = json!(false);
                }
            })
        });
        let (operation, summary) =
            confirmation(&v2, update(&[SENTRY, NOTES]), None, None, APPLY).await;
        assert_eq!(operation, expected);
        assert_eq!(summary, "Update 2 packages?");
    }
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_prompts_for_added_or_removed_dependencies() {
    let needs: &[(&str, &str)] = &[(TOOLS, "=1.0.0")];
    for names in [&[NOTES][..], &[NOTES, SENTRY]] {
        for (case, held, requirements) in [
            ("unchanged", true, [needs, needs]),
            ("removed", true, [needs, &[]]),
            ("added", false, [&[], needs]),
        ] {
            let v2 = fixture().await;
            let tools = dependency(&v2.f, TOOLS, Kind::Plugin);
            let mut packages = vec![
                root(&v2.f, NOTES, Kind::Plugin, requirements),
                plain(&v2.f, SENTRY, Kind::Plugin),
            ];
            if held {
                packages.push(tools);
                // A removed package is described from its stored files, which
                // preparing an install downloads.
                let _ = result(app(&v2.f, PREPARE, add(NOTES)).await);
            }
            hold(&v2.f, &packages);
            assert_eq!(
                local_operation(&v2, names).await,
                (case == "unchanged").then(skips_prompt).flatten(),
                "{case} {names:?}"
            );
        }
    }
}

/// Automations' answer for the updated flow. `access` is its access
/// comparison, absent when the consumer sent none.
fn flow_reply(params: &Value, access: Option<&Value>) -> Value {
    let scripts = BTreeMap::from([(FLOW.to_owned(), board_tidy_script())]);
    let mut reply = automations(scripts)(params);
    for entry in reply["flows"].as_array_mut().into_iter().flatten() {
        if entry["version"] == NEW {
            entry["flow"]["update"] = json!({"from_version":1,"changes":null,"rows":[]});
        }
    }
    if let Some(access) = access {
        reply["card_facts"] = json!({(FLOW):{
            "basal_id":entorhinal_catalog::names::map_name(FLOW).unwrap().id,
            "version":2,"code_hash":"ab".repeat(32),"update":access,
        }});
    }
    reply
}

fn flow_access_cases() -> [(Option<Value>, bool); 4] {
    let growth = json!([{"kind":"web_host_added","item":"example.com"}]);
    [
        (
            Some(json!({"wider":false,"growth":[],"clears_values":false})),
            true,
        ),
        (
            Some(json!({"wider":true,"growth":growth,"clears_values":false})),
            false,
        ),
        (
            Some(json!({"wider":false,"growth":[],"clears_values":true})),
            false,
        ),
        (None, false),
    ]
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_flow_needs_unchanged_access_and_values() {
    for (access, skips) in flow_access_cases() {
        let v2 = fixture().await;
        hold(&v2.f, &[plain(&v2.f, FLOW, Kind::Flow)]);
        let shown = format!("{access:?}");
        v2.modules
            .answer("basal", move |params| flow_reply(params, access.as_ref()));
        assert_eq!(
            local_operation(&v2, &[FLOW]).await,
            skips.then(skips_prompt).flatten(),
            "{shown}"
        );
    }
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_persona_follows_its_updated_flow() {
    for (access, skips) in flow_access_cases() {
        let v2 = fixture().await;
        hold(
            &v2.f,
            &[
                dependency(&v2.f, FLOW, Kind::Flow),
                root(
                    &v2.f,
                    PERSONA,
                    Kind::Persona,
                    [&[(FLOW, "=1.0.0")], &[(FLOW, "=1.0.1")]],
                ),
            ],
        );
        let shown = format!("{access:?}");
        v2.modules
            .answer("basal", move |params| flow_reply(params, access.as_ref()));
        assert_eq!(
            local_operation(&v2, &[PERSONA]).await,
            skips.then(skips_prompt).flatten(),
            "{shown}"
        );
        assert_eq!(
            installed(&v2.f),
            [FLOW, PERSONA].map(|name| (name.to_owned(), NEW.to_owned()))
        );
    }
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_role_skips_and_skill_prompts() {
    for (name, kind, expected) in [
        ("@cortexkit/role-reader", Kind::Role, skips_prompt()),
        ("@cortexkit/skill-notes", Kind::Skill, None),
    ] {
        let v2 = fixture().await;
        hold(&v2.f, &[plain(&v2.f, name, kind)]);
        assert_eq!(local_operation(&v2, &[name]).await, expected, "{name}");
    }
}

fn text_reply(params: &Value, asks: Option<bool>) -> Value {
    let mut reply = json!({"ok":true,"card_section":"What this package does."});
    if let Some(asks) = asks {
        reply["package_asks"] = json!(params["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|package| json!({
                "package":package["name"],"version":package["version"],"asks":asks,
            }))
            .collect::<Vec<_>>());
    }
    reply
}

#[tokio::test]
async fn catalog_review_v2_desktop_update_text_kinds_need_an_explicit_no_asks() {
    for (name, kind, module) in [
        (
            "@cortexkit/ability-update-check",
            Kind::Ability,
            "cerebellum",
        ),
        (PACK, Kind::MemoryProfile, "magic-context"),
    ] {
        for (asks, skips) in [(Some(false), true), (Some(true), false), (None, false)] {
            let v2 = fixture().await;
            hold(&v2.f, &[plain(&v2.f, name, kind)]);
            v2.modules
                .answer(module, move |params| text_reply(params, asks));
            assert_eq!(
                local_operation(&v2, &[name]).await,
                skips.then(skips_prompt).flatten(),
                "{} {asks:?}",
                kind_text(kind)
            );
        }
    }
}

/// The review digest leaves out `asks`, so a package can start asking for more
/// while the review still matches. The daemon may already have skipped the
/// prompt, so nothing is installed until the person approves again.
#[tokio::test]
async fn catalog_review_v2_desktop_update_refuses_if_asks_appear_after_confirmation() {
    let v2 = fixture().await;
    hold(&v2.f, &[plain(&v2.f, PACK, Kind::MemoryProfile)]);
    let checks = AtomicUsize::new(0);
    // Prepare and the check before the confirmation see no new asks.
    v2.modules.answer("magic-context", move |params| {
        text_reply(params, Some(checks.fetch_add(1, Ordering::Relaxed) >= 2))
    });
    let review = result(app(&v2.f, PREPARE, update(&[PACK])).await);
    let error = refusal(app(&v2.f, APPLY, apply(&review, "asks-appear")).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    assert_eq!(installed(&v2.f), [(PACK.to_owned(), OLD.to_owned())]);

    let applied = result(app(&v2.f, APPLY, apply(&error["detail"], "asks-approved")).await);
    assert_eq!(applied["state"], "applied");
    let operations: Vec<_> = v2
        .confirm
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|(operation, _, _)| operation.clone())
        .collect();
    assert_eq!(operations, [skips_prompt(), None]);
}
