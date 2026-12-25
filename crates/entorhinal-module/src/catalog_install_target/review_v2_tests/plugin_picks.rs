use super::*;

#[path = "plugin_picks/several.rs"]
mod several;

const VERSION: &str = "1.0.0";
const PUBLISHED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/published-linear-with-picks.json");
const REVIEWED_LINEAR: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/linear-with-picks.json");
const CONNECTORLESS: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/connectorless.json");
const CONNECTOR_DROPPED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/scopes-connector-dropped.json");
const SCOPES_FIRST_INSTALL: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/scopes-first-install.json");
const SLACK_FIRST_INSTALL: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/slack-first-install.json");
const UPDATE_KEEPS_ACCESS: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-keeps-access.json");
const UPDATE_URL: &str = include_str!("../../../tests/fixtures/plugin-review-v2/update-url.json");
const UPDATE_ACTION_ROWS: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-action-rows.json");
const UPDATE_ACTION_ROWS_KEEPS_ACCESS: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-action-rows-keeps-access.json");
const UPDATE_SIGN_IN_ADDED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-sign-in-added.json");
const UPDATE_SIGN_IN_CHANGED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-sign-in-changed.json");
const UPDATE_TOOLS_CHANGED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-tools-changed.json");
const UPDATE_CONNECTOR_ADDED: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-connector-added.json");
const UPDATE_REPLACES_MISMATCH: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-replaces-mismatch.json");
const UPDATE_REPLACED_UNREADABLE: &str =
    include_str!("../../../tests/fixtures/plugin-review-v2/update-replaced-unreadable.json");
const SKILLS_ONLY: &str = "@cortexkit/plugin-skills-only";

#[tokio::test]
async fn catalog_review_v2_plugin_first_install_vectors() {
    for (name, url, profile, provider, recording, prefix, filename) in [
        (
            "@cortexkit/plugin-google-mail",
            "https://gmailmcp.googleapis.com/mcp",
            "google",
            "google-workspace",
            SCOPES_FIRST_INSTALL,
            "phone-plugin-install-scopes-google",
            "plugin-install-scopes-google.json",
        ),
        (
            "@cortexkit/plugin-slack",
            "https://mcp.slack.com/mcp",
            "slack",
            "slack",
            SLACK_FIRST_INSTALL,
            "phone-plugin-install-slack",
            "plugin-install-slack.json",
        ),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        let check = recorded_reply(recording);
        let title = check["facts"][0]["connector"]["name"].as_str().unwrap();
        let scopes: Vec<_> = check["facts"][0]["connector"]["scopes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|scope| scope["scope"].clone())
            .collect();
        let config = json!({"name":title,"type":"mcp_remote","url":url}).to_string();
        let release = section_package(
            &f.registry,
            name,
            VERSION,
            "plugin",
            &format!("{title} service connection"),
            json!({"skills":[],"flows":[],"connector":{
                "manifest":"connector.json","tools":"from_server",
                "auth":{"method":"oauth","oauth_profile":profile,"scopes":scopes},
            },"capability":{
                "tag":format!("plugin:cortexkit.{}/v1", name.trim_start_matches("@cortexkit/plugin-").replace('-', "_")),
                "title":title,"summary":format!("Connect to {title}"),"guide":"GUIDE.md",
            }}),
            &[
                ("connector.json", config.as_bytes()),
                ("GUIDE.md", b"Service connection.\n"),
            ],
        );
        list_section_versions(&f.registry, name, &[release]);
        let answer = check.clone();
        modules.answer("plexus", move |params| {
            assert_eq!(params["review"], "compact/v2");
            assert_eq!(params["packages"][0]["name"], name);
            assert_eq!(params["packages"][0]["version"], VERSION);
            answer.clone()
        });

        let mut records = Vec::new();
        let mut recorder = SectionRecorder {
            f: &f,
            route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
            prefix,
            records: &mut records,
        };
        let review = recorder.prepare("prepare", add(name)).await;
        assert_eq!(review["complete"], true, "{review}");
        assert_eq!(
            review["sections"],
            json!([{
                "module_id":"plexus", "label":"Plugins (Service Connections)", "facts":check["facts"],
            }])
        );
        let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
        assert_eq!(
            review["needs"],
            json!([{
                "provider":provider, "consumer":"plexus", "connect_ref":connect_ref,
                "package":name, "version":VERSION,
            }])
        );
        assert!(review.get("picks").is_none());
        let applied = recorder
            .call("apply", APPLY_CHECKED, apply(&review, prefix))
            .await;
        assert_eq!(applied["state"], "applied");
        let status = recorder
            .call("status", STATUS, json!({"request_key":prefix}))
            .await;
        assert_eq!(status["state"], "applied");

        let card = f.store().catalog_pending_install_card().unwrap().unwrap();
        let params = json!({"card_id":card});
        let method = crate::catalog_card_status::METHOD;
        let outcome = f
            .op(crate::tests::reserved("plexus"), method, params.clone())
            .await;
        let status = record(
            &format!("{prefix}-plexus-card-status"),
            method,
            &params,
            outcome,
            recorder.records,
        );
        assert_eq!(status["result"]["state"], "approved");
        assert_eq!(
            status["result"]["subject"],
            json!({"name":name,"version":VERSION})
        );
        assert_eq!(
            status["result"]["facts"]["plexus"],
            json!({(name):check["facts"][0]})
        );
        publish(filename, records);
    }
}

fn assert_review(f: &Fixture, case: &str, review: &Value, check: &Value, oauth: &str) {
    assert_eq!(
        review["sections"],
        json!([{
            "module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"],
        }]),
        "{case}"
    );
    assert_eq!(check["facts"][0]["choices"], json!([]), "{case}");

    let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
    let mut need = json!({
        "provider":oauth,"consumer":"plexus","connect_ref":connect_ref,
        "package":LINEAR,"version":VERSION,
    });
    if oauth == "mcp" {
        need["resource"] = json!(LINEAR_URL);
    }
    assert_eq!(review["needs"], json!([need]), "{case}");

    let mut picks = check["card_picks"].clone();
    let sections = picks["sections"].as_array_mut().expect("pick sections");
    assert_eq!(sections.len(), 1, "{case}");
    assert_eq!(sections[0]["key"], "alfonsos", "{case}");
    sections[0]["package"] = json!(LINEAR);
    sections[0]["version"] = json!(VERSION);
    assert_eq!(review["picks"], picks, "{case}");

    let id = review["review_id"].as_str().unwrap();
    let stored = f.store().catalog_review_v2(id).unwrap().unwrap();
    assert_eq!(&stored.reply(), review, "{case}");
    assert_eq!(stored.internal["card_picks"], picks, "{case}");
}

#[tokio::test]
async fn catalog_review_v2_plugin_picks_vectors() {
    let mut records = Vec::new();
    for (case, recording, oauth, writes) in [
        ("published-linear-with-picks", PUBLISHED, "mcp", None),
        ("linear-with-picks", REVIEWED_LINEAR, "linear", Some(3)),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        let registry = &f.registry;
        let release = plugin_version(registry, LINEAR, VERSION, LINEAR_URL, Some(oauth), writes);
        list_section_versions(registry, LINEAR, &[release]);

        let check = recorded_reply(recording);
        let canonical = entorhinal_catalog::jcs::to_string(&check["card_picks"]).unwrap();
        let digest = entorhinal_catalog::sha256_hex(canonical);
        assert_eq!(check["picks_digest"], digest, "{case}");
        let answer = check.clone();
        modules.answer("plexus", move |params| {
            assert_eq!(params["review"], "compact/v2", "{case}");
            assert_eq!(params["packages"][0]["name"], LINEAR, "{case}");
            assert_eq!(params["packages"][0]["version"], VERSION, "{case}");
            answer.clone()
        });

        let route = bind(&f, 75, crate::tests::app_stamp()).await;
        let mut recorder = SectionRecorder {
            f: &f,
            route,
            prefix: case,
            records: &mut records,
        };
        let review = recorder.prepare("prepare", add(LINEAR)).await;
        assert_review(&f, case, &review, &check, oauth);

        if case == "published-linear-with-picks" {
            let mut invalid = apply(&review, "published-linear-invalid-pick");
            invalid["selections"] = json!({"alfonsos":["agent_000000000000ffff"]});
            let refused = routed(
                &f,
                route,
                recorder.records,
                "published-linear-with-picks-apply-invalid",
                APPLY,
                invalid,
            )
            .await;
            assert_eq!(
                refused,
                json!({"code":"pick_invalid","message":"selection does not match the offered picks",
                    "detail":{"section":"alfonsos"}}),
                "{case}"
            );
        }

        let selections = if oauth == "mcp" {
            json!({"alfonsos":["agent_0000000000000001","agent_0000000000000002"]})
        } else {
            json!({"alfonsos":["agent_0000000000000001"]})
        };
        let mut args = apply(&review, case);
        args["selections"] = selections.clone();
        let applied = recorder.call("apply", APPLY, args).await;
        assert_eq!(applied["state"], "applied", "{case}");

        // The apply saves a separate approval proof for the consumer.
        let card = f.store().catalog_pending_install_card().unwrap().unwrap();
        let params = json!({"card_id":card});
        let method = crate::catalog_card_status::METHOD;
        let outcome = f
            .op(crate::tests::reserved("plexus"), method, params.clone())
            .await;
        let status = record(
            &format!("{case}-plexus-card-status"),
            method,
            &params,
            outcome,
            recorder.records,
        );
        assert_eq!(status["result"]["state"], "approved", "{case}: {status}");
        assert_eq!(
            status["result"]["subject"],
            json!({"name":LINEAR,"version":VERSION}),
            "{case}"
        );
        assert_eq!(
            status["result"]["facts"]["plexus"],
            json!({(LINEAR):check["facts"][0]}),
            "{case}"
        );
        assert_eq!(
            status["result"]["selections"],
            json!({"plexus":selections}),
            "{case}"
        );
        assert_eq!(status["result"]["picks_digest"], digest, "{case}");
    }
    publish("plugin-picks.json", records);
}

#[tokio::test]
async fn catalog_review_v2_plugin_connectorless_vectors() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let release = section_package(
        &f.registry,
        SKILLS_ONLY,
        VERSION,
        "plugin",
        "Plugin without a service connection",
        json!({"skills":[],"flows":[]}),
        &[],
    );
    list_section_versions(&f.registry, SKILLS_ONLY, &[release]);

    let check = recorded_reply(CONNECTORLESS);
    let answer = check.clone();
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        assert_eq!(params["packages"][0]["name"], SKILLS_ONLY);
        assert_eq!(params["packages"][0]["version"], VERSION);
        answer.clone()
    });

    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 76, crate::tests::phone_stamp(None)).await,
        prefix: "phone-connectorless",
        records: &mut records,
    };
    let review = recorder.prepare("prepare", add(SKILLS_ONLY)).await;
    assert_eq!(review["complete"], true);
    assert!(review.get("needs").is_none());
    assert!(review.get("picks").is_none());
    assert_eq!(
        review["sections"],
        json!([{"module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"]}])
    );
    assert_eq!(review["sections"][0]["facts"][0]["connector"], Value::Null);

    let mut invalid = apply(&review, "connectorless-invalid");
    invalid["selections"] = json!({});
    let refused = routed(
        &f,
        recorder.route,
        recorder.records,
        "phone-connectorless-apply-empty-selections",
        APPLY_CHECKED,
        invalid,
    )
    .await;
    assert_eq!(
        refused,
        json!({"code":"pick_invalid","message":"the review did not offer any picks","detail":null})
    );
    let applied = recorder
        .call("apply", APPLY_CHECKED, apply(&review, "connectorless"))
        .await;
    assert_eq!(applied["state"], "applied");

    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let params = json!({"card_id":card});
    let method = crate::catalog_card_status::METHOD;
    let outcome = f
        .op(crate::tests::reserved("plexus"), method, params.clone())
        .await;
    let status = record(
        "phone-connectorless-plexus-card-status",
        method,
        &params,
        outcome,
        recorder.records,
    );
    assert_eq!(status["result"]["state"], "approved");
    assert_eq!(
        status["result"]["subject"],
        json!({"name":SKILLS_ONLY,"version":VERSION})
    );
    assert_eq!(
        status["result"]["facts"]["plexus"],
        json!({(SKILLS_ONLY):check["facts"][0]})
    );
    publish("plugin-connectorless.json", records);
}

#[tokio::test]
async fn catalog_review_v2_plugin_update_connector_dropped_vectors() {
    const PLUGIN: &str = "@cortexkit/plugin-google-mail";
    const UPDATE: &str = "2.0.0";
    const URL: &str = "https://gmailmcp.googleapis.com/mcp";

    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let registry = &f.registry;
    let connector = json!({"name":"Google Mail","type":"mcp_remote","url":URL}).to_string();
    let before = section_package(
        registry,
        PLUGIN,
        VERSION,
        "plugin",
        "Google Mail service connection",
        json!({"skills":[],"flows":[],"connector":{
            "manifest":"connector.json","tools":"from_server",
            "auth":{"method":"oauth","oauth_profile":"google","scopes":[
                "https://www.googleapis.com/auth/gmail.readonly","mail.example/metadata",
            ]},
        },"capability":{
            "tag":"plugin:cortexkit.google_mail/v1","title":"Google Mail",
            "summary":"Read Google Mail","guide":"GUIDE.md",
        }}),
        &[
            ("connector.json", connector.as_bytes()),
            ("GUIDE.md", b"Google Mail.\n"),
        ],
    );
    list_section_versions(registry, PLUGIN, std::slice::from_ref(&before));
    modules.answer(
        "plexus",
        |_| json!({"ok":true,"card_section":"Google Mail"}),
    );
    let installed = result(app(&f, PREPARE, add(PLUGIN)).await);
    assert_eq!(installed["complete"], true, "{installed}");
    assert_eq!(
        result(app(&f, APPLY, apply(&installed, "hold-google-mail-v1")).await)["state"],
        "applied"
    );

    let after = section_package(
        registry,
        PLUGIN,
        UPDATE,
        "plugin",
        "Plugin without a service connection",
        json!({"skills":[],"flows":[]}),
        &[],
    );
    list_section_versions(registry, PLUGIN, &[before, after]);
    let check = recorded_reply(CONNECTOR_DROPPED);
    let answer = check.clone();
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        assert_eq!(params["packages"][0]["name"], PLUGIN);
        assert_eq!(params["packages"][0]["version"], UPDATE);
        answer.clone()
    });

    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
        prefix: "phone-plugin-update-connector-dropped",
        records: &mut records,
    };
    let review = recorder
        .prepare("prepare", section_change("update", PLUGIN, UPDATE))
        .await;
    let row = &review["update"]["rows"][0];
    assert_eq!(row["package"], PLUGIN);
    assert_eq!(row["from"]["version"], VERSION);
    assert_eq!(row["to"]["version"], UPDATE);
    assert!(review.get("needs").is_none());
    assert!(review.get("picks").is_none());
    assert_eq!(
        review["sections"],
        json!([{"module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"]}])
    );

    let applied = recorder
        .call(
            "apply",
            APPLY_CHECKED,
            apply(&review, "google-mail-drop-connector"),
        )
        .await;
    assert_eq!(applied["state"], "applied");
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let params = json!({"card_id":card});
    let method = crate::catalog_card_status::METHOD;
    let outcome = f
        .op(crate::tests::reserved("plexus"), method, params.clone())
        .await;
    let status = record(
        "phone-plugin-update-connector-dropped-plexus-card-status",
        method,
        &params,
        outcome,
        recorder.records,
    );
    assert_eq!(status["result"]["state"], "approved");
    assert_eq!(
        status["result"]["subject"],
        json!({"name":PLUGIN,"version":UPDATE})
    );
    assert_eq!(
        status["result"]["facts"]["plexus"],
        json!({(PLUGIN):check["facts"][0]})
    );
    publish("plugin-update-connector-dropped.json", records);
}

#[tokio::test]
async fn catalog_review_v2_plugin_linear_updates_vectors() {
    for (prefix, filename, recording, version, url, oauth, writes, keeps_access, expected_rows) in [
        (
            "phone-plugin-update-keeps-access",
            "plugin-update-keeps-access.json",
            UPDATE_KEEPS_ACCESS,
            "1.1.0",
            LINEAR_URL,
            (None, None),
            Some(2),
            true,
            json!([{"before":{"ask_first":false,"risk":"write","targets":[]},
                "change":"removed","label":"update_issue_status"}]),
        ),
        (
            "phone-plugin-update-url",
            "plugin-update-url.json",
            UPDATE_URL,
            "2.0.0",
            "https://New.example.com/Team/mcp",
            (None, None),
            Some(3),
            false,
            json!([{"after":"https://New.example.com/Team/mcp","before":LINEAR_URL,
                "change":"changed","label":"url"}]),
        ),
        (
            "phone-plugin-update-action-rows",
            "plugin-update-action-rows.json",
            UPDATE_ACTION_ROWS,
            "2.0.0",
            LINEAR_URL,
            (None, None),
            Some(5),
            false,
            json!([
                {"before":{"ask_first":false,"risk":"read","targets":[],"title":"Read an issue"},"change":"removed","label":"get_issue"},
                {"after":{"ask_first":true,"risk":"write","targets":["web.host"],"title":"Send issue searches"},"before":{"ask_first":false,"risk":"read","targets":[]},"change":"changed","label":"search_issues"},
                {"after":{"ask_first":true,"risk":"destructive","targets":["email"],"title":"Send mail"},"change":"added","label":"send_email"}
            ]),
        ),
        (
            "phone-plugin-update-action-rows-keeps-access",
            "plugin-update-action-rows-keeps-access.json",
            UPDATE_ACTION_ROWS_KEEPS_ACCESS,
            "2.0.0",
            LINEAR_URL,
            (None, None),
            Some(3),
            true,
            json!([{"before":{"ask_first":false,"risk":"read","targets":[],"title":"Read an issue"},"change":"removed","label":"get_issue"}]),
        ),
        (
            "phone-plugin-update-sign-in-added",
            "plugin-update-sign-in-added.json",
            UPDATE_SIGN_IN_ADDED,
            "2.0.0",
            LINEAR_URL,
            (None, Some("linear")),
            Some(3),
            false,
            json!([{"after":{"provider":"linear"},"change":"added","label":"sign_in"}]),
        ),
        (
            "phone-plugin-update-sign-in-changed",
            "plugin-update-sign-in-changed.json",
            UPDATE_SIGN_IN_CHANGED,
            "2.0.0",
            LINEAR_URL,
            (Some("linear"), Some("mcp")),
            Some(3),
            false,
            json!([{"after":{"provider":"mcp","resource":LINEAR_URL},
                "before":{"provider":"linear"},"change":"changed","label":"sign_in"}]),
        ),
        (
            "phone-plugin-update-tools-changed",
            "plugin-update-tools-changed.json",
            UPDATE_TOOLS_CHANGED,
            "2.0.0",
            LINEAR_URL,
            (Some("linear"), Some("linear")),
            None,
            false,
            json!([
                {"after":"from_server","before":"reviewed","change":"changed","label":"tools"},
                {"before":{"ask_first":false,"risk":"write","targets":[]},"change":"removed","label":"comment_issue"},
                {"before":{"ask_first":false,"risk":"write","targets":[]},"change":"removed","label":"create_issue"},
                {"before":{"ask_first":false,"risk":"read","targets":[]},"change":"removed","label":"get_issue"},
                {"before":{"ask_first":false,"risk":"read","targets":[]},"change":"removed","label":"search_issues"},
                {"before":{"ask_first":false,"risk":"write","targets":[]},"change":"removed","label":"update_issue_status"},
            ]),
        ),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        let registry = &f.registry;
        let before = plugin_version(registry, LINEAR, VERSION, LINEAR_URL, oauth.0, Some(3));
        list_section_versions(registry, LINEAR, std::slice::from_ref(&before));
        modules.answer("plexus", |_| json!({"ok":true,"card_section":"Linear"}));
        let installed = result(app(&f, PREPARE, add(LINEAR)).await);
        assert_eq!(installed["complete"], true, "{installed}");
        let installed_pin = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
        assert_eq!(
            result(app(&f, APPLY, apply(&installed, "hold-linear-v1")).await)["state"],
            "applied"
        );
        // Service Connections v2.5 advertises the replaced-version pin, so
        // each update check names the installed 1.0.0 package.
        modules
            .plugin_check_replaces
            .store(true, std::sync::atomic::Ordering::Relaxed);

        let after = plugin_version(registry, LINEAR, version, url, oauth.1, writes);
        list_section_versions(registry, LINEAR, &[before, after]);
        let check = recorded_reply(recording);
        assert_eq!(check["facts"][0]["update"]["keeps_access"], keeps_access);
        assert_eq!(check["facts"][0]["update"]["rows"], expected_rows);
        let answer = check.clone();
        modules.answer("plexus", move |params| {
            assert_eq!(params["review"], "compact/v2");
            assert_eq!(params["packages"][0]["name"], LINEAR);
            assert_eq!(params["packages"][0]["version"], version);
            answer.clone()
        });

        let mut records = Vec::new();
        let mut recorder = SectionRecorder {
            f: &f,
            route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
            prefix,
            records: &mut records,
        };
        let review = recorder
            .prepare("prepare", section_change("update", LINEAR, version))
            .await;
        let checked = modules.checks("plexus").pop().unwrap();
        assert_eq!(
            checked["packages"][0]["replaces"], installed_pin,
            "{prefix}"
        );
        let row = &review["update"]["rows"][0];
        assert_eq!(row["package"], LINEAR);
        assert_eq!(row["from"]["version"], VERSION);
        assert_eq!(row["to"]["version"], version);
        if let Some(provider) = oauth.1 {
            let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
            let mut need = json!({"provider":provider,"consumer":"plexus",
                "connect_ref":connect_ref,"package":LINEAR,"version":version});
            if provider == "mcp" {
                need["resource"] = json!(url);
            }
            assert_eq!(review["needs"], json!([need]), "{prefix}");
        } else {
            assert!(review.get("needs").is_none(), "{prefix}");
        }
        assert!(review.get("picks").is_none());
        assert_eq!(
            review["sections"],
            json!([{"module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"]}])
        );
        let applied = recorder
            .call("apply", APPLY_CHECKED, apply(&review, prefix))
            .await;
        assert_eq!(applied["state"], "applied");
        let card = f.store().catalog_pending_install_card().unwrap().unwrap();
        let params = json!({"card_id":card});
        let method = crate::catalog_card_status::METHOD;
        let outcome = f
            .op(crate::tests::reserved("plexus"), method, params.clone())
            .await;
        let status = record(
            &format!("{prefix}-plexus-card-status"),
            method,
            &params,
            outcome,
            recorder.records,
        );
        assert_eq!(status["result"]["state"], "approved");
        assert_eq!(
            status["result"]["subject"],
            json!({"name":LINEAR,"version":version})
        );
        assert_eq!(
            status["result"]["facts"]["plexus"],
            json!({(LINEAR):check["facts"][0]})
        );
        publish(filename, records);
    }
}

const UPDATE: &str = "2.0.0";

/// Installs Linear 1.0.0 without a connector over the paired desktop, then
/// lists 2.0.0, which adds an MCP OAuth connector whose tools come from the
/// server. From then on Service Connections advertises the replaced-version
/// pin. Returns the installed package entry that the update check must send
/// back as `replaces`.
async fn install_connectorless_linear(f: &Fixture, modules: &Modules) -> Value {
    let registry = &f.registry;
    let before = section_package(
        registry,
        LINEAR,
        VERSION,
        "plugin",
        "Plugin without a service connection",
        json!({"skills":[],"flows":[]}),
        &[],
    );
    list_section_versions(registry, LINEAR, std::slice::from_ref(&before));
    modules.answer("plexus", |_| json!({"ok":true,"card_section":"Linear"}));
    let installed = result(app(f, PREPARE, add(LINEAR)).await);
    assert_eq!(installed["complete"], true, "{installed}");
    let pin = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
    assert!(pin.get("replaces").is_none(), "{pin}");
    assert_eq!(
        result(app(f, APPLY, apply(&installed, "hold-linear-v1")).await)["state"],
        "applied"
    );
    let after = plugin_version(registry, LINEAR, UPDATE, LINEAR_URL, Some("mcp"), None);
    list_section_versions(registry, LINEAR, &[before, after]);
    modules
        .plugin_check_replaces
        .store(true, std::sync::atomic::Ordering::Relaxed);
    pin
}

#[tokio::test]
async fn catalog_review_v2_plugin_update_connector_added_vectors() {
    const PREFIX: &str = "phone-plugin-update-connector-added";
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let installed_pin = install_connectorless_linear(&f, &modules).await;

    let check = recorded_reply(UPDATE_CONNECTOR_ADDED);
    assert_eq!(check["facts"][0]["update"]["from_version"], VERSION);
    assert_eq!(
        check["facts"][0]["update"]["rows"],
        json!([
            {"after":{"name":"Linear","tools":"from_server","url":LINEAR_URL},
                "change":"added","label":"connector"},
            {"after":{"provider":"mcp","resource":LINEAR_URL},"change":"added","label":"sign_in"},
        ])
    );
    let canonical = entorhinal_catalog::jcs::to_string(&check["card_picks"]).unwrap();
    let digest = entorhinal_catalog::sha256_hex(canonical);
    assert_eq!(check["picks_digest"], digest);
    let answer = check.clone();
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        assert_eq!(params["packages"][0]["name"], LINEAR);
        assert_eq!(params["packages"][0]["version"], UPDATE);
        answer.clone()
    });

    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
        prefix: PREFIX,
        records: &mut records,
    };
    let review = recorder
        .prepare("prepare", section_change("update", LINEAR, UPDATE))
        .await;
    let checked = modules.checks("plexus").pop().unwrap();
    assert_eq!(checked["packages"][0]["replaces"], installed_pin);
    let row = &review["update"]["rows"][0];
    assert_eq!(row["package"], LINEAR);
    assert_eq!(row["from"]["version"], VERSION);
    assert_eq!(row["to"]["version"], UPDATE);
    assert_eq!(
        review["sections"],
        json!([{"module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"]}])
    );
    let connect_ref = assert_connect_ref(&review["needs"][0]["connect_ref"]);
    assert_eq!(
        review["needs"],
        json!([{"provider":"mcp","resource":LINEAR_URL,"consumer":"plexus",
            "connect_ref":connect_ref,"package":LINEAR,"version":UPDATE}])
    );
    let mut picks = check["card_picks"].clone();
    picks["sections"][0]["package"] = json!(LINEAR);
    picks["sections"][0]["version"] = json!(UPDATE);
    assert_eq!(review["picks"], picks);

    let selections = json!({"alfonsos":["agent_0000000000000001"]});
    let mut args = apply(&review, PREFIX);
    args["selections"] = selections.clone();
    let applied = recorder.call("apply", APPLY_CHECKED, args).await;
    assert_eq!(applied["state"], "applied");
    assert_eq!(installed(&f), vec![(LINEAR.to_owned(), UPDATE.to_owned())]);
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let params = json!({"card_id":card});
    let method = crate::catalog_card_status::METHOD;
    let outcome = f
        .op(crate::tests::reserved("plexus"), method, params.clone())
        .await;
    let status = record(
        &format!("{PREFIX}-plexus-card-status"),
        method,
        &params,
        outcome,
        recorder.records,
    );
    assert_eq!(status["result"]["state"], "approved", "{status}");
    assert_eq!(
        status["result"]["subject"],
        json!({"name":LINEAR,"version":UPDATE})
    );
    assert_eq!(
        status["result"]["facts"]["plexus"],
        json!({(LINEAR):check["facts"][0]})
    );
    assert_eq!(status["result"]["selections"], json!({"plexus":selections}));
    assert_eq!(status["result"]["picks_digest"], digest);
    publish("plugin-update-connector-added.json", records);
}

/// Synthetic until Service Connections sends a pick-section `note`, which it
/// adds only on an update that keeps existing access. Linear 1.0.0 (reviewed
/// tools, three writes, no sign-in) is installed, then 1.1.0 removes one write:
/// the same preserving update as `plugin-update-keeps-access.json`. The
/// consumer reply is its recorded `update-keeps-access.json` reply plus a pick
/// section. That recording offers no picks, so the section is the one
/// recorded in `update-connector-added.json`, relabelled "Give more Fonsos
/// access to Linear?" with a `note` added, and `picks_digest` is computed over
/// the resulting `card_picks`. The review passes the note through unchanged in
/// `picks.sections[]`.
#[tokio::test]
async fn catalog_review_v2_plugin_update_picks_note_vectors() {
    const PREFIX: &str = "phone-plugin-update-picks-note";
    const NOTE: &str = "Fonsos that already use it keep their access.";
    const KEEPS: &str = "1.1.0";
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let registry = &f.registry;
    let before = plugin_version(registry, LINEAR, VERSION, LINEAR_URL, None, Some(3));
    list_section_versions(registry, LINEAR, std::slice::from_ref(&before));
    modules.answer("plexus", |_| json!({"ok":true,"card_section":"Linear"}));
    let installed_review = result(app(&f, PREPARE, add(LINEAR)).await);
    assert_eq!(installed_review["complete"], true, "{installed_review}");
    let installed_pin = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
    assert_eq!(
        result(app(&f, APPLY, apply(&installed_review, "hold-linear-v1")).await)["state"],
        "applied"
    );
    modules
        .plugin_check_replaces
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let after = plugin_version(registry, LINEAR, KEEPS, LINEAR_URL, None, Some(2));
    list_section_versions(registry, LINEAR, &[before, after]);

    let mut check = recorded_reply(UPDATE_KEEPS_ACCESS);
    assert_eq!(check["facts"][0]["update"]["keeps_access"], true);
    assert!(check.get("card_picks").is_none(), "{check}");
    check["card_picks"] = recorded_reply(UPDATE_CONNECTOR_ADDED)["card_picks"].clone();
    let section = &mut check["card_picks"]["sections"][0];
    section["label"] = json!("Give more Fonsos access to Linear?");
    section["note"] = json!(NOTE);
    let digest_of = |check: &Value| {
        let canonical = entorhinal_catalog::jcs::to_string(&check["card_picks"]).unwrap();
        entorhinal_catalog::sha256_hex(canonical)
    };
    let digest = digest_of(&check);
    check["picks_digest"] = json!(digest);
    // A note with a control character is refused the way a label is, but
    // names the note.
    let mut bad = check.clone();
    bad["card_picks"]["sections"][0]["note"] = json!("Fonsos keep\u{0007} access.");
    bad["picks_digest"] = json!(digest_of(&bad));
    let answer = bad.clone();
    modules.answer("plexus", move |_| answer.clone());
    let refused = refusal(app(&f, PREPARE, section_change("update", LINEAR, KEEPS)).await);
    assert_eq!(
        refused,
        json!({"code":"consumer_contract_violation",
            "message":"consumer returned invalid card_picks","detail":{"field":"note"}})
    );
    let mut bad_label = check.clone();
    bad_label["card_picks"]["sections"][0]["label"] = json!("Give more\u{0007} access?");
    bad_label["picks_digest"] = json!(digest_of(&bad_label));
    modules.answer("plexus", move |_| bad_label.clone());
    let label_refused = refusal(app(&f, PREPARE, section_change("update", LINEAR, KEEPS)).await);
    assert_eq!(label_refused["code"], refused["code"]);
    assert_eq!(label_refused["message"], refused["message"]);
    assert_eq!(label_refused["detail"], json!({"field":"card_picks"}));

    let answer = check.clone();
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        // Service Connections adds `note` only when the request accepts it.
        assert_eq!(
            params["accepts"],
            json!(["flow.growth_text", "picks.note", "picks.preselected"])
        );
        assert_eq!(params["packages"][0]["name"], LINEAR);
        assert_eq!(params["packages"][0]["version"], KEEPS);
        answer.clone()
    });
    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
        prefix: PREFIX,
        records: &mut records,
    };
    let review = recorder
        .prepare("prepare", section_change("update", LINEAR, KEEPS))
        .await;
    // The check request sent to Service Connections for this prepare and its
    // synthetic reply, published on their own for the consumer side.
    let request = modules.checks("plexus").pop().unwrap();
    assert_eq!(request["packages"][0]["replaces"], installed_pin);
    let consumer = json!({
        "case":format!("{PREFIX}-plexus-check"),
        "request_bytes":json!({"method":"catalog_consumer.check","params":request}).to_string(),
        "outcome":"response",
        "reply_bytes":json!({"result":check}).to_string(),
    });
    publish(
        "plugin-update-picks-note-consumer.json",
        vec![format!("  {consumer}")],
    );
    let mut picks = check["card_picks"].clone();
    picks["sections"][0]["package"] = json!(LINEAR);
    picks["sections"][0]["version"] = json!(KEEPS);
    assert_eq!(review["picks"], picks);
    assert_eq!(review["picks"]["sections"][0]["note"], NOTE);
    let row = &review["update"]["rows"][0];
    assert_eq!(row["from"]["version"], VERSION);
    assert_eq!(row["to"]["version"], KEEPS);
    assert!(review.get("needs").is_none(), "{review}");
    assert_eq!(
        review["sections"],
        json!([{"module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"]}])
    );
    let id = review["review_id"].as_str().unwrap();
    let stored = f.store().catalog_review_v2(id).unwrap().unwrap();
    assert_eq!(stored.internal["card_picks"], picks);

    let selections = json!({"alfonsos":["agent_0000000000000001"]});
    let mut args = apply(&review, PREFIX);
    args["selections"] = selections.clone();
    let applied = recorder.call("apply", APPLY_CHECKED, args).await;
    assert_eq!(applied["state"], "applied");
    assert_eq!(installed(&f), vec![(LINEAR.to_owned(), KEEPS.to_owned())]);
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let params = json!({"card_id":card});
    let method = crate::catalog_card_status::METHOD;
    let outcome = f
        .op(crate::tests::reserved("plexus"), method, params.clone())
        .await;
    let status = record(
        &format!("{PREFIX}-plexus-card-status"),
        method,
        &params,
        outcome,
        recorder.records,
    );
    assert_eq!(status["result"]["state"], "approved", "{status}");
    assert_eq!(status["result"]["selections"], json!({"plexus":selections}));
    assert_eq!(status["result"]["picks_digest"], digest);
    publish("plugin-update-picks-note.json", records);
}

/// Service Connections' recorded checks for a Linear update that moves the
/// server to another address and so ends every Fonso's access. `preselected`
/// lists the Fonsos that have access now, for an app to tick when it opens the
/// review; only submitted selections pick anything. Live check requests list
/// `picks.preselected` in `accepts`, so Service Connections sends the list in
/// live reviews. The published samples let the apps check that they can read
/// such a review first.
#[tokio::test]
async fn catalog_review_v2_plugin_update_picks_preselected_vectors() {
    const PREFIX: &str = "phone-plugin-update-picks-preselected";
    const NEW_ADDRESS: &str = "https://new.example.test/mcp";
    let sums = include_str!("../../../tests/fixtures/plugin-picks-preselected-v1/SHA256SUMS");
    let recording = include_str!("../../../tests/fixtures/plugin-picks-preselected-v1/check.json");
    assert_eq!(
        sha256_hex(sums),
        "116ff1a71d237dfa1692a87be55b2d19164d8920fa7744191f8cf057c16b6085"
    );
    assert_eq!(sums, format!("{}  check.json\n", sha256_hex(recording)));
    let exchanges: Vec<Value> = serde_json::from_str(recording).unwrap();

    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let registry = &f.registry;
    let before = plugin_version(registry, LINEAR, VERSION, LINEAR_URL, None, None);
    list_section_versions(registry, LINEAR, std::slice::from_ref(&before));
    modules.answer("plexus", |_| json!({"ok":true,"card_section":"Linear"}));
    let installed_review = result(app(&f, PREPARE, add(LINEAR)).await);
    assert_eq!(installed_review["complete"], true, "{installed_review}");
    assert_eq!(
        result(app(&f, APPLY, apply(&installed_review, "hold-linear-v1")).await)["state"],
        "applied"
    );
    modules
        .plugin_check_replaces
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let after = plugin_version(registry, LINEAR, UPDATE, NEW_ADDRESS, None, None);
    list_section_versions(registry, LINEAR, &[before, after]);

    let route = bind(&f, 77, crate::tests::phone_stamp(None)).await;
    let mut records = Vec::new();
    let mut review_digests = Vec::new();
    for (exchange, (case, accepts, preselected)) in exchanges.iter().zip([
        (
            "one_of_three",
            json!(["picks.note", "picks.preselected"]),
            Some(json!(["agent_0000000000000002"])),
        ),
        (
            "all_three",
            json!(["picks.note", "picks.preselected"]),
            Some(json!([
                "agent_0000000000000002",
                "agent_0000000000000001",
                "agent_0000000000000003"
            ])),
        ),
        ("not_accepted", json!(["picks.note"]), None),
    ]) {
        assert_eq!(exchange["case"], case);
        let check = exchange["reply"]["result"].clone();
        let answer = check.clone();
        modules.answer("plexus", move |params| {
            assert_eq!(
                params["accepts"],
                json!(["flow.growth_text", "picks.note", "picks.preselected"])
            );
            answer.clone()
        });
        let mut recorder = SectionRecorder {
            f: &f,
            route,
            prefix: PREFIX,
            records: &mut records,
        };
        let review = recorder
            .prepare(
                &format!("{case}-prepare"),
                section_change("update", LINEAR, UPDATE),
            )
            .await;
        let read = recorder
            .call(
                &format!("{case}-get"),
                GET,
                json!({"review_id":review["review_id"]}),
            )
            .await;
        assert_eq!(read, review, "{case}");

        // The recording holds only the request members that Service Connections
        // reads. The live request has the same values for them except for the
        // plan, the test archives' digests and the reply members it accepts;
        // `not_accepted` was recorded for a request that listed only `picks.note`.
        let mut sent = modules.checks("plexus").pop().unwrap();
        let recorded = &exchange["request"]["params"];
        assert_eq!(recorded["accepts"], accepts, "{case}");
        assert_eq!(
            sent["accepts"],
            json!(["flow.growth_text", "picks.note", "picks.preselected"]),
            "{case}"
        );
        sent["accepts"] = accepts;
        sent["plan_id"] = recorded["plan_id"].clone();
        for object in ["", "/packages/0", "/packages/0/replaces"] {
            let members = recorded.pointer(object).unwrap();
            let sent = sent.pointer_mut(object).unwrap().as_object_mut().unwrap();
            sent.retain(|member, _| members.get(member).is_some());
            for digest in ["archive_sha256", "manifest_sha256"] {
                if let Some(member) = sent.get_mut(digest) {
                    *member = members[digest].clone();
                }
            }
        }
        assert_eq!(&sent, recorded, "{case}");

        let section = &review["picks"]["sections"][0];
        assert_eq!(section.get("preselected"), preselected.as_ref(), "{case}");
        let mut picks = check["card_picks"].clone();
        picks["sections"][0]["package"] = json!(LINEAR);
        picks["sections"][0]["version"] = json!(UPDATE);
        assert_eq!(review["picks"], picks, "{case}");
        assert_eq!(
            review["sections"],
            json!([{"module_id":"plexus","label":"Plugins (Service Connections)","facts":check["facts"]}]),
            "{case}"
        );
        assert!(review.get("needs").is_none(), "{case}: {review}");
        let row = &review["update"]["rows"][0];
        assert_eq!(row["from"]["version"], VERSION, "{case}");
        assert_eq!(row["to"]["version"], UPDATE, "{case}");
        // Without the package members that the review adds to each section, the
        // served picks have Service Connections' own recorded digest.
        let offered =
            entorhinal_core::catalog_agent::CardPicks::from_review_check(&review["picks"])
                .unwrap()
                .card_picks;
        assert_eq!(
            sha256_hex(entorhinal_catalog::jcs::to_string(&offered).unwrap()),
            check["picks_digest"].as_str().unwrap(),
            "{case}"
        );
        if preselected.is_some() {
            let mut without = offered.clone();
            without["sections"][0]
                .as_object_mut()
                .unwrap()
                .remove("preselected");
            assert_ne!(
                sha256_hex(entorhinal_catalog::jcs::to_string(&without).unwrap()),
                check["picks_digest"].as_str().unwrap(),
                "{case}: picks_digest must cover preselected"
            );
        }
        // Only `preselected` differs between these reviews of one update.
        let digest = review["review_digest"].clone();
        assert!(!review_digests.contains(&digest), "{case}");
        review_digests.push(digest);
    }
    assert_eq!((exchanges.len(), review_digests.len()), (3, 3));
    publish("plugin-update-picks-preselected.json", records);

    // Approving a Fonso other than the preselected one picks only that one.
    let check = exchanges[0]["reply"]["result"].clone();
    let answer = check.clone();
    modules.answer("plexus", move |_| answer.clone());
    let change = section_change("update", LINEAR, UPDATE);
    let review = result(on_route(&f, route, PREPARE, &change).await);
    assert_eq!(review["review_digest"], review_digests[0]);
    let selections = json!({"alfonsos":["agent_0000000000000003"]});
    let mut args = apply(&review, PREFIX);
    args["selections"] = selections.clone();
    let applied = result(on_route(&f, route, APPLY_CHECKED, &args).await);
    assert_eq!(applied["state"], "applied");
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let status = result(
        f.op(
            crate::tests::reserved("plexus"),
            crate::catalog_card_status::METHOD,
            json!({"card_id":card}),
        )
        .await,
    );
    assert_eq!(status["state"], "approved", "{status}");
    assert_eq!(status["selections"], json!({"plexus":selections}));
    assert_eq!(status["picks_digest"], check["picks_digest"]);
}

/// Service Connections refuses an update whose `replaces` pin disagrees with
/// its install record, and asks for a retry when it cannot read the replaced
/// package. The phone's prepare reports both as review refusals and leaves
/// 1.0.0 installed.
#[tokio::test]
async fn catalog_review_v2_plugin_update_replaces_refusal_vectors() {
    for (prefix, filename, recording, code, retryable) in [
        (
            "phone-plugin-update-replaces-mismatch",
            "plugin-update-replaces-mismatch.json",
            UPDATE_REPLACES_MISMATCH,
            "consumer_refused",
            false,
        ),
        (
            "phone-plugin-update-replaced-unreadable",
            "plugin-update-replaced-unreadable.json",
            UPDATE_REPLACED_UNREADABLE,
            "consumer_unavailable",
            true,
        ),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        let installed_pin = install_connectorless_linear(&f, &modules).await;
        let check = recorded_reply(recording);
        assert_eq!(check["ok"], false, "{prefix}");
        let answer = check.clone();
        modules.answer("plexus", move |_| answer.clone());

        let mut records = Vec::new();
        let route = bind(&f, 77, crate::tests::phone_stamp(None)).await;
        let error = routed(
            &f,
            route,
            &mut records,
            &format!("{prefix}-prepare"),
            PREPARE,
            section_change("update", LINEAR, UPDATE),
        )
        .await;
        let checked = modules.checks("plexus").pop().unwrap();
        assert_eq!(
            checked["packages"][0]["replaces"], installed_pin,
            "{prefix}"
        );
        assert_eq!(error["code"], code, "{prefix}: {error}");
        assert_eq!(error["detail"]["retryable"] == true, retryable, "{prefix}");
        assert_eq!(error["detail"]["refusals"], check["refusals"], "{prefix}");
        assert_eq!(
            installed(&f),
            vec![(LINEAR.to_owned(), VERSION.to_owned())],
            "{prefix}"
        );
        publish(filename, records);
    }
}
#[tokio::test]
async fn catalog_review_v2_plugin_picks_empty_vectors() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let release = plugin_version(&f.registry, LINEAR, VERSION, LINEAR_URL, Some("mcp"), None);
    list_section_versions(&f.registry, LINEAR, &[release]);
    let check = recorded_reply(PUBLISHED);
    let answer = check.clone();
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        assert_eq!(params["packages"][0]["name"], LINEAR);
        assert_eq!(params["packages"][0]["version"], VERSION);
        answer.clone()
    });
    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
        prefix: "phone-picks-empty",
        records: &mut records,
    };
    let review = recorder.prepare("prepare", add(LINEAR)).await;
    assert_review(&f, "phone-picks-empty", &review, &check, "mcp");
    assert_eq!(review["picks"]["sections"][0]["min"], 0);

    for (case, selections) in [("empty-object", Some(json!({}))), ("omitted", None)] {
        let mut args = apply(&review, &format!("picks-{case}"));
        if let Some(selections) = selections {
            args["selections"] = selections;
        }
        let refused = routed(
            &f,
            recorder.route,
            recorder.records,
            &format!("phone-picks-empty-apply-{case}"),
            APPLY_CHECKED,
            args,
        )
        .await;
        assert_eq!(
            refused,
            json!({"code":"pick_invalid","message":"selection does not match the offered picks","detail":{"section":"alfonsos"}})
        );
    }
    let mut args = apply(&review, "picks-empty-array");
    args["selections"] = json!({"alfonsos":[]});
    let applied = recorder.call("apply", APPLY_CHECKED, args).await;
    assert_eq!(applied["state"], "applied");
    let card = f.store().catalog_pending_install_card().unwrap().unwrap();
    let params = json!({"card_id":card});
    let method = crate::catalog_card_status::METHOD;
    let outcome = f
        .op(crate::tests::reserved("plexus"), method, params.clone())
        .await;
    let status = record(
        "phone-picks-empty-plexus-card-status",
        method,
        &params,
        outcome,
        recorder.records,
    );
    assert_eq!(status["result"]["state"], "approved");
    assert_eq!(
        status["result"]["subject"],
        json!({"name":LINEAR,"version":VERSION})
    );
    assert_eq!(
        status["result"]["facts"]["plexus"],
        json!({(LINEAR):check["facts"][0]})
    );
    assert_eq!(
        status["result"]["selections"],
        json!({"plexus":{"alfonsos":[]}})
    );
    assert_eq!(status["result"]["picks_digest"], check["picks_digest"]);
    publish("plugin-picks-empty.json", records);
}
