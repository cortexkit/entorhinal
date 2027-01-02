//! Reviews that install or update several plugins at once, replayed from Service
//! Connections' recorded checks. An app that lists `picks.packages` gets one
//! pick section for the plugins that share a question; any other app gets one
//! section per plugin.
use super::*;

const SUMS: &str = include_str!("../fixtures/plugin-picks-several-v1/SHA256SUMS");
const CHECKS: &str = include_str!("../fixtures/plugin-picks-several-v1/check.json");
const ACTIVATIONS: &str = include_str!("../fixtures/plugin-picks-several-v1/activation.json");
const SUMS_SHA256: &str = "fcf313ae0306a7e8e66994f6af92d2222359391c7c6eb002ca237881a2a04dd2";
const ROOT: &str = "@example/skill-plugin-set";
const FEATURE: &str = "picks.packages";

fn exchange(case: &str) -> Value {
    serde_json::from_str::<Vec<Value>>(CHECKS)
        .unwrap()
        .into_iter()
        .find(|exchange| exchange["case"] == case)
        .unwrap()
}

/// A signed plugin with the identity and server address the recording names.
fn plugin(registry: &FakeRegistry, name: &str, version: &str) -> Value {
    let slug = name.strip_prefix("@example/plugin-").unwrap();
    let title = format!("{}{}", slug[..1].to_uppercase(), &slug[1..]);
    let url = if version.starts_with("2.") {
        "https://new.example.test/mcp"
    } else {
        LINEAR_URL
    };
    let config = json!({"name":title,"type":"mcp_remote","url":url}).to_string();
    section_package(
        registry,
        name,
        version,
        "plugin",
        &format!("{title} service connection"),
        json!({"skills":[],"flows":[],"connector":{
            "manifest":"connector.json","tools":"from_server","auth":{"method":"none"},
        },"capability":{
            "tag":format!("plugin:example.{slug}/v1"),"title":title,
            "summary":format!("Use {title}"),"guide":"GUIDE.md",
        }}),
        &[
            ("connector.json", config.as_bytes()),
            ("GUIDE.md", b"Service connection.\n"),
        ],
    )
}

/// A skill that requires each plugin at its given version, so one change of the
/// skill installs and updates all of them.
fn root(registry: &FakeRegistry, version: &str, plugins: &[(&str, &str)]) -> Value {
    let packages: serde_json::Map<_, _> = plugins
        .iter()
        .map(|(name, version)| ((*name).to_owned(), json!(format!("^{version}"))))
        .collect();
    super::super::agent_plugins::serve(
        registry,
        json!({
            "schema":"ck-package/v1","kind":"skill","name":ROOT,"version":version,
            "summary":"Uses several plugins.","license":"MIT","source":"https://example.invalid/",
            "requires":{"capabilities":[],"packages":packages},
            "body":{"entry":"SKILL.md","audience":"user","scripts":[]},
        }),
        &[("SKILL.md", b"# Plugin set\n")],
    )
}

/// Installs the plugin versions that the recorded check request replaces, then
/// serves the requested ones. Returns the review change that makes this computer
/// send that request.
async fn served(packages: &Value) -> (V2, Value) {
    let mut v2 = v2_fixture().await;
    configure_first_party(&mut v2.f);
    v2.modules
        .plugin_check_replaces
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let registry = &v2.f.registry;
    let packages = packages.as_array().unwrap();
    let pin = |row: &Value| {
        (
            row["name"].as_str().unwrap().to_owned(),
            row["version"].as_str().unwrap().to_owned(),
        )
    };
    let next: Vec<_> = packages.iter().map(pin).collect();
    let held: Vec<_> = packages
        .iter()
        .filter_map(|row| row.get("replaces").map(pin))
        .collect();
    let serve_root = |version: &str, pins: &[(String, String)]| {
        let pins: Vec<_> = pins
            .iter()
            .map(|(name, version)| (name.as_str(), version.as_str()))
            .collect();
        root(registry, version, &pins)
    };
    if held.is_empty() {
        for (name, version) in &next {
            list_section_versions(registry, name, &[plugin(registry, name, version)]);
        }
        list_section_versions(registry, ROOT, &[serve_root("1.0.0", &next)]);
        v2.modules
            .answer("plexus", |_| panic!("the test sets the recorded reply"));
        return (v2, add(ROOT));
    }
    for (name, version) in &held {
        list_section_versions(registry, name, &[plugin(registry, name, version)]);
    }
    let first = serve_root("1.0.0", &held);
    list_section_versions(registry, ROOT, std::slice::from_ref(&first));
    v2.modules
        .answer("plexus", |_| json!({"ok":true,"card_section":"Plugins"}));
    let review = result(app(&v2.f, PREPARE, add(ROOT)).await);
    assert_eq!(review["complete"], true, "{review}");
    assert_eq!(
        result(app(&v2.f, APPLY, apply(&review, "hold-plugins")).await)["state"],
        "applied"
    );
    for (name, version) in &next {
        let mut versions = vec![plugin(registry, name, version)];
        if let Some((_, before)) = held.iter().find(|(held, _)| held == name) {
            versions.insert(0, plugin(registry, name, before));
        }
        list_section_versions(registry, name, &versions);
    }
    list_section_versions(registry, ROOT, &[first, serve_root("2.0.0", &next)]);
    (v2, section_change("update", ROOT, "2.0.0"))
}

fn accepting(mut params: Value) -> Value {
    params["accepts"] = json!([FEATURE]);
    params
}

fn answer(modules: &Modules, check: &Value) {
    let check = check.clone();
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        check.clone()
    });
}

/// What Service Connections reads from a check request, without the plan and the
/// test archives' digests. It looks packages and accepted features up by name,
/// so their order doesn't matter.
fn read_by_plexus(params: &Value) -> Value {
    let mut accepts: Vec<_> = params["accepts"].as_array().unwrap().clone();
    accepts.sort_by_key(|feature| feature.as_str().unwrap().to_owned());
    let pin = |row: &Value| json!({"name":row["name"],"version":row["version"],"kind":row["kind"]});
    let mut packages: Vec<_> = params["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let mut read = pin(row);
            if let Some(replaces) = row.get("replaces") {
                read["replaces"] = pin(replaces);
            }
            read
        })
        .collect();
    packages.sort_by_key(|row| row["name"].as_str().unwrap().to_owned());
    json!({"review":params["review"],"accepts":accepts,"packages":packages})
}

/// The served review must show the reply's facts and pick sections unchanged,
/// except that facts are sorted and lose the member that only classifies them.
fn assert_shown(case: &str, review: &Value, check: &Value) {
    let mut facts = check["facts"].as_array().unwrap().clone();
    facts.sort_by_key(|fact| fact["package"].as_str().unwrap().to_owned());
    for fact in &mut facts {
        fact.as_object_mut().unwrap().remove("asks");
    }
    let section = review["sections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|section| section["module_id"] == "plexus")
        .unwrap();
    assert_eq!(section["facts"], json!(facts), "{case}");
    assert_eq!(review["picks"], check["card_picks"], "{case}");
}

/// One Fonso for each pick section.
fn selections(review: &Value) -> Value {
    review["picks"]["sections"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, section)| {
            let options = section["options"].as_array().unwrap();
            (
                section["key"].as_str().unwrap().to_owned(),
                json!([options[index % options.len()]["id"]]),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

async fn approved_card(f: &Fixture) -> Value {
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    result(
        f.op(
            crate::tests::reserved("plexus"),
            crate::catalog_card_status::METHOD,
            json!({"card_id":card}),
        )
        .await,
    )
}

fn assert_newer_app_required(error: &Value) {
    assert_eq!(
        error,
        &json!({"code":"review_requires_newer_app",
            "message":"This review requires a newer version of Alfonso.",
            "detail":{"feature":FEATURE}})
    );
}

#[tokio::test]
async fn catalog_review_v2_several_plugins_replay_recorded_checks() {
    assert_eq!(sha256_hex(SUMS), SUMS_SHA256);
    for (file, bytes) in [("check.json", CHECKS), ("activation.json", ACTIVATIONS)] {
        assert!(SUMS.contains(&format!("{}  {file}\n", sha256_hex(bytes))));
    }
    let exchanges: Vec<Value> = serde_json::from_str(CHECKS).unwrap();
    let mut reviewed = 0;
    let mut refused = 0;
    for (index, exchange) in exchanges.iter().enumerate() {
        let case = exchange["case"].as_str().unwrap();
        let recorded = &exchange["request"]["params"];
        let check = &exchange["reply"]["result"];
        let accepts = recorded["accepts"]
            .as_array()
            .unwrap()
            .contains(&json!(FEATURE));
        assert_ne!(accepts, case.ends_with("_split"), "{case}");
        let (V2 { f, modules, .. }, change) = served(&recorded["packages"]).await;
        answer(&modules, check);
        let before = modules.checks("plexus").len();
        let change = if accepts { accepting(change) } else { change };
        let phone = bind(&f, 77, crate::tests::phone_stamp(None)).await;
        let prepared = on_route(&f, phone, PREPARE, &change).await;
        let sent = modules.checks("plexus").pop().unwrap();
        // The captures predate the optional Automations display text.
        let mut recorded_check = recorded.clone();
        recorded_check["accepts"]
            .as_array_mut()
            .unwrap()
            .push(json!("flow.growth_text"));
        assert_eq!(
            read_by_plexus(&sent),
            read_by_plexus(&recorded_check),
            "{case}"
        );

        if check["ok"] == false {
            let error = refusal(prepared);
            assert_eq!(error["code"], "consumer_refused", "{case}: {error}");
            assert_eq!(error["detail"]["refusals"], check["refusals"], "{case}");
            for row in error["detail"]["refusals"].as_array().unwrap() {
                assert!(
                    row["reason"]
                        .as_str()
                        .unwrap()
                        .starts_with("card_picks_too_many_options: "),
                    "{case}: {row}"
                );
            }
            refused += 1;
            continue;
        }

        let review = result(prepared);
        assert_eq!(review["complete"], true, "{case}: {review}");
        assert_shown(case, &review, check);

        let get = json!({"review_id":review["review_id"]});
        let shared = check["card_picks"]["sections"]
            .as_array()
            .unwrap()
            .iter()
            .any(|section| section.get("packages").is_some());
        assert_eq!(
            result(on_route(&f, phone, GET, &accepting(get.clone())).await),
            review,
            "{case}"
        );
        let without = on_route(&f, phone, GET, &get).await;
        if shared {
            assert_newer_app_required(&refusal(without));
        } else {
            assert_eq!(result(without), review, "{case}");
        }

        // Both apply operations check the review again, before and after the
        // person confirms.
        let selections = selections(&review);
        let mut args = apply(&review, case);
        args["selections"] = selections.clone();
        let applied = if index % 2 == 0 {
            on_route(&f, phone, APPLY_CHECKED, &args).await
        } else {
            app(&f, APPLY, args).await
        };
        assert_eq!(result(applied)["state"], "applied", "{case}");
        let checks = modules.checks("plexus").split_off(before);
        assert!(checks.len() >= 3, "{case}: {}", checks.len());
        for check in &checks {
            assert_eq!(check["accepts"], sent["accepts"], "{case}");
        }

        // Service Connections compares this digest with the one it returned.
        let card = approved_card(&f).await;
        assert_eq!(card["state"], "approved", "{case}: {card}");
        assert_eq!(card["picks_digest"], check["picks_digest"], "{case}");
        assert_eq!(card["selections"], json!({"plexus":selections}), "{case}");
        let installed = installed(&f);
        for row in recorded["packages"].as_array().unwrap() {
            let pin = (
                row["name"].as_str().unwrap().to_owned(),
                row["version"].as_str().unwrap().to_owned(),
            );
            assert!(installed.contains(&pin), "{case}: {installed:?}");
        }
        reviewed += 1;
    }
    assert_eq!((exchanges.len(), reviewed, refused), (9, 7, 2));
}

#[tokio::test]
async fn catalog_review_v2_several_plugins_changed_review_keeps_accepting_packages() {
    let exchange = exchange("three_new");
    let (V2 { f, modules, .. }, change) = served(&exchange["request"]["params"]["packages"]).await;
    let check = &exchange["reply"]["result"];
    answer(&modules, check);
    let review = result(app(&f, PREPARE, accepting(change)).await);

    let mut changed = check.clone();
    changed["card_picks"]["sections"][0]["label"] = json!("Which Fonsos may use all three?");
    answer(&modules, &changed);
    let mut args = apply(&review, "changed");
    args["selections"] = selections(&review);
    let error = refusal(app(&f, APPLY, args).await);
    assert_eq!(error["code"], "review_changed", "{error}");
    let next = &error["detail"];
    assert_shown("changed", next, &changed);
    let get = json!({"review_id":next["review_id"]});
    assert_newer_app_required(&refusal(app(&f, GET, get).await));

    let mut args = apply(next, "changed-again");
    args["selections"] = selections(next);
    assert_eq!(result(app(&f, APPLY, args).await)["state"], "applied");
    for check in modules.checks("plexus") {
        assert_eq!(
            check["accepts"],
            json!([
                "flow.growth_text",
                "picks.note",
                "picks.packages",
                "picks.preselected"
            ])
        );
    }
}

/// Reviews that no app asked for, for an automatic update or a Fonso's install
/// card, never accept a shared pick section.
#[tokio::test]
async fn catalog_review_v2_several_plugins_only_an_app_accepts_packages() {
    let baseline = json!(["flow.growth_text", "picks.note", "picks.preselected"]);

    let updates = exchange("two_updates_end_access_same_fonsos_split");
    let (V2 { f, modules, .. }, change) = served(&updates["request"]["params"]["packages"]).await;
    answer(&modules, &updates["reply"]["result"]);
    let before = modules.checks("plexus").len();
    let change = serde_json::from_value(change["change"].clone()).unwrap();
    f.tools
        .handler
        .install_work()
        .without_trust_writes()
        .build_automatic_review_for_test(&change, "test-connect-ref")
        .await
        .unwrap();
    let checks = modules.checks("plexus").split_off(before);
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0]["accepts"], baseline);

    let installs = exchange("three_new_split");
    let (V2 { f, modules, .. }, _) = served(&installs["request"]["params"]["packages"]).await;
    answer(&modules, &installs["reply"]["result"]);
    f.tools
        .handler
        .prepare_tool_review(
            serde_json::from_value(json!({"name":ROOT,"version":"1.0.0"})).unwrap(),
            "agent_5f00000000000009",
            "test-connect-ref",
            false,
            tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
    let checks = modules.checks("plexus");
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0]["accepts"], baseline);
}

#[tokio::test]
async fn catalog_review_v2_several_plugins_refuse_invalid_package_names() {
    let shared = exchange("three_new");
    let split = exchange("three_new_split")["reply"]["result"].clone();
    let (V2 { f, modules, .. }, change) = served(&shared["request"]["params"]["packages"]).await;
    let shared = shared["reply"]["result"].clone();
    let edited = |check: &Value, edit: &dyn Fn(&mut Value)| {
        let mut check = check.clone();
        edit(&mut check["card_picks"]["sections"]);
        check
    };
    let pin = |name: &str, version: &str| json!({"package":name,"version":version});
    for (case, check) in [
        (
            "both forms",
            edited(&shared, &|sections| {
                sections[0]["package"] = json!("@example/plugin-alpha");
                sections[0]["version"] = json!("1.0.0");
            }),
        ),
        (
            "one package",
            edited(&shared, &|sections| {
                sections[0]["packages"].as_array_mut().unwrap().truncate(1);
            }),
        ),
        (
            "unsorted",
            edited(&shared, &|sections| {
                sections[0]["packages"].as_array_mut().unwrap().reverse();
            }),
        ),
        (
            "duplicate name",
            edited(&shared, &|sections| {
                sections[0]["packages"][1] = pin("@example/plugin-alpha", "1.0.0");
            }),
        ),
        (
            "another version",
            edited(&shared, &|sections| {
                sections[0]["packages"][1] = pin("@example/plugin-beta", "2.0.0");
            }),
        ),
        (
            "a plugin that was not checked",
            edited(&shared, &|sections| {
                sections[0]["packages"][2] = pin("@example/plugin-other", "1.0.0");
            }),
        ),
        (
            "a skill in the same change",
            edited(&shared, &|sections| {
                sections[0]["packages"][2] = pin(ROOT, "1.0.0");
            }),
        ),
        (
            "one plugin in a shared and a single section",
            edited(&shared, &|sections| {
                let mut single = sections[0].clone();
                single["key"] = json!("alfonsos-2");
                single.as_object_mut().unwrap().remove("packages");
                single["package"] = json!("@example/plugin-gamma");
                single["version"] = json!("1.0.0");
                sections.as_array_mut().unwrap().push(single);
            }),
        ),
        (
            "one plugin in two shared sections",
            edited(&shared, &|sections| {
                let mut second = sections[0].clone();
                second["key"] = json!("alfonsos-2");
                sections.as_array_mut().unwrap().push(second);
            }),
        ),
        (
            "one plugin in two single sections",
            edited(&split, &|sections| {
                sections[1]["package"] = json!("@example/plugin-alpha");
            }),
        ),
    ] {
        answer(&modules, &check);
        let error = refusal(app(&f, PREPARE, accepting(change.clone())).await);
        assert_eq!(
            error["code"], "consumer_contract_violation",
            "{case}: {error}"
        );
        assert_eq!(error["detail"]["module_id"], "plexus", "{case}: {error}");
    }

    // The plugins of a shared section can also be asked about in a section of
    // another kind.
    let other_kind = edited(&shared, &|sections| {
        let mut second = sections[0].clone();
        second["key"] = json!("others");
        second["kind"] = json!("other");
        sections.as_array_mut().unwrap().push(second);
    });
    answer(&modules, &other_kind);
    let review = result(app(&f, PREPARE, accepting(change.clone())).await);
    assert_eq!(review["picks"], other_kind["card_picks"]);

    // A valid shared section is still refused when the app didn't ask for it.
    answer(&modules, &shared);
    for params in [change.clone(), {
        let mut params = change.clone();
        params["accepts"] = json!(["picks.other"]);
        params
    }] {
        let error = refusal(app(&f, PREPARE, params).await);
        assert_eq!(error["code"], "consumer_contract_violation", "{error}");
        assert_eq!(
            error["detail"],
            json!({"module_id":"plexus","field":"packages"})
        );
        assert_eq!(
            modules.checks("plexus").pop().unwrap()["accepts"],
            json!(["flow.growth_text", "picks.note", "picks.preselected"])
        );
    }

    // Checks for a consent card never carry package names.
    for check in [&shared, &split] {
        let check = check.clone();
        modules.answer("plexus", move |params| {
            assert!(params.get("review").is_none());
            assert!(params.get("accepts").is_none());
            check.clone()
        });
        let error = refusal(app(&f, SET, target_args(ROOT, "consent-card")).await);
        assert_eq!(error["code"], "consumer_contract_violation", "{error}");
    }
}

#[tokio::test]
async fn catalog_review_v2_several_plugins_accepts_is_validated() {
    let exchange = exchange("three_new_split");
    let (V2 { f, modules, .. }, change) = served(&exchange["request"]["params"]["packages"]).await;
    answer(&modules, &exchange["reply"]["result"]);
    let review = result(app(&f, PREPARE, change.clone()).await);
    let get = json!({"review_id":review["review_id"]});
    let checks = modules.checks("plexus").len();
    let numbered = |count: usize| -> Value { (0..count).map(|n| format!("f.{n}")).collect() };
    for accepts in [
        Value::Null,
        json!("picks.packages"),
        json!({"picks.packages":true}),
        json!([1]),
        json!([null]),
        json!([""]),
        json!(["Picks.Packages"]),
        json!(["picks packages"]),
        json!(["picks.packagés"]),
        json!(["a".repeat(65)]),
        json!([FEATURE, FEATURE]),
        numbered(17),
    ] {
        for (method, params) in [(PREPARE, &change), (GET, &get)] {
            let mut params = params.clone();
            params["accepts"] = accepts.clone();
            let error = refusal(app(&f, method, params).await);
            assert_eq!(error["code"], "invalid_params", "{method} {accepts}");
        }
    }
    assert_eq!(modules.checks("plexus").len(), checks);
    // Features this build doesn't know are ignored.
    for accepts in [json!([]), json!(["picks.later"]), numbered(16)] {
        for (method, params) in [(PREPARE, &change), (GET, &get)] {
            let mut params = params.clone();
            params["accepts"] = accepts.clone();
            let review = result(app(&f, method, params).await);
            assert_eq!(review["state"], "review", "{method} {accepts}");
        }
    }
    assert_eq!(
        modules.checks("plexus").pop().unwrap()["accepts"],
        json!(["flow.growth_text", "picks.note", "picks.preselected"])
    );
}

/// Two new plugins that share a question beside an update that ends another
/// plugin's access. No recorded check has this shape, so it is put together from
/// the shared section of `three_new`, without Gamma, and the Gamma update of
/// `every_section_answered`.
fn shared_beside_single() -> (Value, Value) {
    let new = exchange("three_new");
    let update = serde_json::from_str::<Vec<Value>>(ACTIVATIONS).unwrap()[0]["check"].clone();
    let is_gamma = |row: &&Value| row["name"] == "@example/plugin-gamma";
    let packages = |exchange: &Value| {
        exchange["request"]["params"]["packages"]
            .as_array()
            .unwrap()
            .clone()
    };
    let mut requested = packages(&new);
    requested[2] = packages(&update).iter().find(is_gamma).unwrap().clone();

    let mut check = new["reply"]["result"].clone();
    let gamma = &update["reply"]["result"];
    check["facts"][2] = gamma["facts"][2].clone();
    let paragraphs = |reply: &Value| -> Vec<String> {
        reply["card_section"]
            .as_str()
            .unwrap()
            .split("\n\n")
            .map(str::to_owned)
            .collect()
    };
    let mut text = paragraphs(&check);
    text[2] = paragraphs(gamma)[2].clone();
    check["card_section"] = json!(text.join("\n\n"));
    let sections = check["card_picks"]["sections"].as_array_mut().unwrap();
    sections[0]["label"] = json!("Which Fonsos may use Alpha (@example) and Beta (@example)?");
    sections[0]["packages"].as_array_mut().unwrap().truncate(2);
    let mut single = gamma["card_picks"]["sections"][2].clone();
    assert_eq!(single["package"], "@example/plugin-gamma");
    single["key"] = json!("alfonsos-2");
    sections.push(single);
    let mut covered = check["card_picks"].clone();
    for section in covered["sections"].as_array_mut().unwrap() {
        for member in ["package", "version", "packages"] {
            section.as_object_mut().unwrap().remove(member);
        }
    }
    check["picks_digest"] = json!(sha256_hex(
        entorhinal_catalog::jcs::to_string(&covered).unwrap()
    ));
    (json!(requested), check)
}

#[tokio::test]
async fn catalog_review_v2_plugin_picks_packages_vectors() {
    let recorded = |case: &str| {
        let exchange = exchange(case);
        (
            exchange["request"]["params"]["packages"].clone(),
            exchange["reply"]["result"].clone(),
        )
    };
    let mut records = Vec::new();
    for (prefix, (packages, check), accepts) in [
        ("phone-three-new", recorded("three_new"), true),
        (
            "phone-two-updates",
            recorded("two_updates_end_access_same_fonsos"),
            true,
        ),
        ("phone-shared-and-single", shared_beside_single(), true),
        ("phone-three-new-split", recorded("three_new_split"), false),
    ] {
        let (V2 { f, modules, .. }, change) = served(&packages).await;
        answer(&modules, &check);
        let route = bind(&f, 77, crate::tests::phone_stamp(None)).await;
        let mut recorder = SectionRecorder {
            f: &f,
            route,
            prefix,
            records: &mut records,
        };
        let params = if accepts { accepting(change) } else { change };
        let review = recorder.prepare("prepare", params).await;
        assert_shown(prefix, &review, &check);
        let sections = review["picks"]["sections"].as_array().unwrap();
        let shape: Vec<_> = sections
            .iter()
            .map(|section| {
                (
                    section
                        .get("packages")
                        .map(|packages| packages.as_array().unwrap().len()),
                    section.get("preselected").is_some(),
                )
            })
            .collect();
        let expected = match prefix {
            "phone-three-new" => vec![(Some(3), false)],
            "phone-two-updates" => vec![(Some(2), true)],
            "phone-shared-and-single" => vec![(Some(2), false), (None, true)],
            _ => vec![(None, false); 3],
        };
        assert_eq!(shape, expected, "{prefix}");

        let get = json!({"review_id":review["review_id"]});
        if accepts {
            let read = recorder.call("get", GET, accepting(get.clone())).await;
            assert_eq!(read, review, "{prefix}");
            let refused = routed(
                &f,
                route,
                recorder.records,
                &format!("{prefix}-get-without-accepts"),
                GET,
                get,
            )
            .await;
            assert_newer_app_required(&refused);
        } else {
            let read = recorder.call("get", GET, get).await;
            assert_eq!(read, review, "{prefix}");
        }

        let selections = selections(&review);
        let mut args = apply(&review, prefix);
        args["selections"] = selections.clone();
        let applied = recorder.call("apply", APPLY_CHECKED, args).await;
        assert_eq!(applied["state"], "applied", "{prefix}");
        let card = approved_card(&f).await;
        assert_eq!(card["picks_digest"], check["picks_digest"], "{prefix}");
        assert_eq!(card["selections"], json!({"plexus":selections}), "{prefix}");
    }
    publish("plugin-picks-packages.json", records);
}
