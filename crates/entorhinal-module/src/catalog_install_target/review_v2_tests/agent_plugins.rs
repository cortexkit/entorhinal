use super::*;

const VERSION: &str = "1.0.0";
const SKILLS_ONLY: &str = "@cortexkit/plugin-meeting-notes";
const OUTSIDE: &str = "@example/plugin-linear";
const OUTSIDE_URL: &str = "https://issues.example.invalid/mcp";
const ROOT: &str = "@cortexkit/skill-issue-workflow";

pub(super) fn serve(
    registry: &FakeRegistry,
    mut manifest: Value,
    files: &[(&str, &[u8])],
) -> Value {
    manifest["files"] = json!(files
        .iter()
        .map(|(path, bytes)| json!({
            "path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len(),
        }))
        .collect::<Vec<_>>());
    let text = manifest.to_string();
    let mut members = vec![archive::Member::regular("ck.json", text.as_bytes())];
    members.extend(
        files
            .iter()
            .map(|(path, bytes)| archive::Member::regular(path, bytes)),
    );
    let bytes = archive::write(&members).unwrap();
    let name = manifest["name"].as_str().unwrap();
    let key = if name.starts_with("@cortexkit/") {
        vectors("statements")["keys"]["cortexkit_publish"][0].clone()
    } else {
        vectors("record")["keys"]["trusted"].clone()
    };
    serve_signed_archive(
        registry,
        name,
        manifest["version"].as_str().unwrap(),
        text,
        bytes,
        Value::Null,
        &key,
    )
}

pub(super) fn new_plugin(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    url: Option<&str>,
) -> Value {
    new_plugin_with_extra_skills(registry, name, version, url, &[])
}

fn new_plugin_with_extra_skills(
    registry: &FakeRegistry,
    name: &str,
    version: &str,
    url: Option<&str>,
    extra_skills: &[(&str, &[u8])],
) -> Value {
    let (scope, slug) = name[1..].split_once("/plugin-").unwrap();
    let (title, summary) = if url.is_none() {
        ("Meeting Notes", "Collect and share meeting notes.")
    } else {
        ("Linear", "Read and triage issues.")
    };
    let mut manifest = json!({
        "schema":"ck-package/v1","kind":"plugin","name":name,"version":version,
        "title":title,"summary":summary,"license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":{}},"body":{"skills":[],"flows":[]},
    });
    let plugin = json!({
        "$schema":"https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
        "name":slug,"displayName":title,"description":summary,"version":version,"license":"MIT",
    })
    .to_string();
    let mut files = vec![("plugin.json", plugin.as_bytes())];
    let mcp;
    if let Some(url) = url {
        manifest["body"]["capability"] = json!({
            "tag":format!("plugin:{scope}.{slug}/v1"),"guide":"skills/linear-guide/SKILL.md",
        });
        mcp = json!({
            "$schema":"https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
            "mcpServers": {"linear":{"type":"streamable-http","url":url,"extensions":{
                "io.cortexkit":{"auth":{"method":"oauth","oauth_profile":"mcp"}},
            }}},
        })
        .to_string();
        files.extend([
            ("mcp.json", mcp.as_bytes()),
            (
                "skills/linear-guide/SKILL.md",
                b"---\nname: 'linear-guide'\n---\nRead issues.\n",
            ),
            (
                "skills/issue-triage/SKILL.md",
                b"---\nname: issue-triage\n---\nTriage issues.\n",
            ),
        ]);
    } else {
        files.push((
            "skills/meeting-notes/SKILL.md",
            b"---\nname: meeting-notes\n---\nTake notes.\n",
        ));
    }
    files.extend_from_slice(extra_skills);
    serve(registry, manifest, &files)
}

fn stand_in(name: &str, version: &str, url: Option<&str>, update: Value) -> Value {
    let (connector, needs, text) = match url {
        Some(url) => (
            json!({"name":"Linear","tools":"from_server","url":url}),
            json!([{"provider":"mcp","resource":url}]),
            format!("Linear\nCalls: {url}\nSign-in: oauth (mcp)"),
        ),
        None => (Value::Null, json!([]), "Adds no service connection.".into()),
    };
    json!({"ok":true,"card_section":text,"facts":[{
        "package":name,"version":version,"connector":connector,"needs":needs,
        "update":update,"choices":[],"warnings":[],
    }]})
}

fn answer_first_install(modules: &Modules, name: &'static str, url: Option<&str>) {
    let answer = stand_in(name, VERSION, url, Value::Null);
    modules.answer("plexus", move |params| {
        assert_eq!(params["review"], "compact/v2");
        assert_eq!(params["packages"][0]["name"], name);
        assert_eq!(params["packages"][0]["version"], VERSION);
        answer.clone()
    });
}

fn serve_issue_workflow(registry: &FakeRegistry, dependency: &str) {
    let release = serve(
        registry,
        json!({
            "schema":"ck-package/v1","kind":"skill","name":ROOT,"version":VERSION,
            "summary":"Triage issues from the external mirror.","license":"MIT","source":"https://example.invalid/",
            "requires":{"capabilities":[],"packages":{(dependency):"^1.0.0"}},
            "body":{"entry":"SKILL.md","audience":"user","scripts":[]},
        }),
        &[("SKILL.md", b"# Issue Workflow\n")],
    );
    list_section_versions(registry, ROOT, &[release]);
}

fn expected_skills(url: Option<&str>) -> Value {
    if url.is_some() {
        json!([
            {"name":"issue-triage","path":"skills/issue-triage/SKILL.md"},
            {"name":"linear-guide","path":"skills/linear-guide/SKILL.md"},
        ])
    } else {
        json!([{"name":"meeting-notes","path":"skills/meeting-notes/SKILL.md"}])
    }
}

#[tokio::test]
async fn agent_plugins_review_samples() {
    for (sample, name, url, dependency) in [
        ("agent-plugin-skills-only", SKILLS_ONLY, None, false),
        ("agent-plugin-server", LINEAR, Some(LINEAR_URL), false),
        (
            "agent-plugin-third-party",
            OUTSIDE,
            Some(OUTSIDE_URL),
            false,
        ),
        (
            "agent-plugin-third-party-dependency",
            OUTSIDE,
            Some(OUTSIDE_URL),
            true,
        ),
    ] {
        let V2 { mut f, modules, .. } = v2_fixture().await;
        configure_first_party(&mut f);
        let version = new_plugin(&f.registry, name, VERSION, url);
        list_section_versions(&f.registry, name, &[version]);
        let subject = if dependency {
            serve_issue_workflow(&f.registry, name);
            ROOT
        } else {
            name
        };
        answer_first_install(&modules, name, url);
        let mut records = Vec::new();
        let mut recorder = SectionRecorder {
            f: &f,
            route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
            prefix: sample,
            records: &mut records,
        };
        let review = recorder.prepare("prepare", add(subject)).await;
        let packages = review["packages"].as_array().unwrap();
        let plugin = packages.iter().find(|row| row["name"] == name).unwrap();
        assert_eq!(plugin["bundled_skills"], expected_skills(url));
        assert_eq!(
            plugin["publisher"]["scope"],
            name.split_once('/').unwrap().0
        );
        assert_eq!(
            plugin["publisher"]["first_party"].as_bool(),
            (name != OUTSIDE).then_some(true)
        );
        assert_eq!(
            plugin["parents"],
            if dependency { json!([ROOT]) } else { json!([]) }
        );
        if dependency {
            let root = packages.iter().find(|row| row["name"] == ROOT).unwrap();
            assert_eq!(root["publisher"]["first_party"], true);
            assert!(root.get("bundled_skills").is_none());
        } else if url.is_some() {
            assert_eq!(review["subject"]["title"], "Linear");
        }
        let fact = &review["sections"][0]["facts"][0];
        assert_eq!(fact["package"], name);
        assert_eq!(fact["connector"]["url"].as_str(), url);
        let saved = recorder
            .call("get", GET, json!({"review_id":review["review_id"]}))
            .await;
        assert_eq!(saved, review);
        publish(&format!("{sample}.json"), records);
    }
}

#[tokio::test]
async fn agent_plugins_review_present_dependency_sample() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let release = new_plugin_with_extra_skills(
        &f.registry,
        OUTSIDE,
        VERSION,
        Some(OUTSIDE_URL),
        &[
            ("skills/a/SKILL.md", b"---\nname: a\n---\nRead a.\n"),
            ("skills/a-b/SKILL.md", b"---\nname: a-b\n---\nRead a-b.\n"),
        ],
    );
    list_section_versions(&f.registry, OUTSIDE, &[release]);
    answer_first_install(&modules, OUTSIDE, Some(OUTSIDE_URL));
    let before = result(app(&f, PREPARE, add(OUTSIDE)).await);
    assert_eq!(before["complete"], true, "{before}");
    assert_eq!(before["sections"][0]["facts"][0]["package"], OUTSIDE);
    assert_eq!(
        result(app(&f, APPLY, apply(&before, "hold-dependency")).await)["state"],
        "applied"
    );
    assert_eq!(installed(&f), vec![(OUTSIDE.into(), VERSION.into())]);
    let checks_before = modules.checks("plexus").len();

    serve_issue_workflow(&f.registry, OUTSIDE);
    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
        prefix: "agent-plugin-present-dependency",
        records: &mut records,
    };
    let review = recorder.prepare("prepare", add(ROOT)).await;
    let packages = review["packages"].as_array().unwrap();
    let root = packages.iter().find(|row| row["name"] == ROOT).unwrap();
    assert_eq!(root["status"], "added");
    let plugin = packages.iter().find(|row| row["name"] == OUTSIDE).unwrap();
    assert_eq!(plugin["status"], "present");
    assert_eq!(plugin["parents"], json!([ROOT]));
    assert_eq!(
        plugin["bundled_skills"],
        json!([
            {"name":"a-b","path":"skills/a-b/SKILL.md"},
            {"name":"a","path":"skills/a/SKILL.md"},
            {"name":"issue-triage","path":"skills/issue-triage/SKILL.md"},
            {"name":"linear-guide","path":"skills/linear-guide/SKILL.md"},
        ])
    );
    assert!(review.get("needs").is_none());
    assert!(review["sections"]
        .as_array()
        .unwrap()
        .iter()
        .all(|section| section["module_id"] != "plexus"));
    let saved = recorder
        .call("get", GET, json!({"review_id":review["review_id"]}))
        .await;
    assert_eq!(saved, review);
    assert_eq!(modules.checks("plexus").len(), checks_before);
    mask_review_digests(&mut records);
    publish("agent-plugin-present-dependency.json", records);
}

#[tokio::test]
async fn agent_plugins_review_updates_a_signed_legacy_release() {
    let V2 { mut f, modules, .. } = v2_fixture().await;
    configure_first_party(&mut f);
    let legacy = plugin_version(&f.registry, LINEAR, VERSION, LINEAR_URL, Some("mcp"), None);
    list_section_versions(&f.registry, LINEAR, std::slice::from_ref(&legacy));
    modules.answer("plexus", |_| json!({"ok":true,"card_section":"Linear"}));
    let before = result(app(&f, PREPARE, add(LINEAR)).await);
    assert_eq!(before["complete"], true, "{before}");
    let installed_pin = modules.checks("plexus").pop().unwrap()["packages"][0].clone();
    assert!(before["packages"][0].get("bundled_skills").is_none());
    assert_eq!(
        result(app(&f, APPLY, apply(&before, "hold-legacy")).await)["state"],
        "applied"
    );

    let new = new_plugin(&f.registry, LINEAR, "2.0.0", Some(LINEAR_URL));
    list_section_versions(&f.registry, LINEAR, &[legacy, new]);
    modules
        .plugin_check_replaces
        .store(true, std::sync::atomic::Ordering::Relaxed);
    modules.answer("plexus", move |params| {
        assert_eq!(params["packages"][0]["replaces"], installed_pin);
        stand_in(
            LINEAR,
            "2.0.0",
            Some(LINEAR_URL),
            json!({"from_version":VERSION,"keeps_access":true,"rows":[]}),
        )
    });
    let update = result(app(&f, PREPARE, section_change("update", LINEAR, "2.0.0")).await);
    assert_eq!(update["complete"], true, "{update}");
    assert_eq!(update["packages"][0]["status"], "updated");
    assert_eq!(update["packages"][0]["from_version"], VERSION);
    assert_eq!(
        update["packages"][0]["bundled_skills"],
        expected_skills(Some(LINEAR_URL))
    );
    assert_eq!(
        result(app(&f, APPLY, apply(&update, "upgrade-legacy")).await)["state"],
        "applied"
    );
}
