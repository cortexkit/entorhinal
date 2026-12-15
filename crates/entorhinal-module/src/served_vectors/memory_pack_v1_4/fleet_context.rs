use super::*;
use crate::catalog_agent::tests::install_target::replace;
use entorhinal_core::catalog_install_target::{InstallPin, InstallSelection};

const XURL: &str = "xurl";
const PERSONA: &str = "@cortexkit/persona";
const OTHER_PERSONA: &str = "@cortexkit/other-persona";
const AGENT_PACK: &str = "@cortexkit/agent-pack";
const SIBLING: &str = "@cortexkit/sibling";
const FLOW: &str = "@cortexkit/flow";

fn pin(pack: Value, kind: &str, role: Option<&str>, root: bool) -> CatalogPin {
    let mut pin = pack;
    pin["kind"] = json!(kind);
    if let Some(role) = role {
        pin["role"] = json!(role);
    }
    pin["root"] = json!(root);
    pin["range"] = if root {
        json!(format!("={}", pin["version"].as_str().unwrap()))
    } else {
        Value::Null
    };
    serde_json::from_value(pin).unwrap()
}

fn synthetic(name: &str, kind: &str, role: Option<&str>, root: bool) -> CatalogPin {
    pin(
        json!({"name":name,"version":"1.0.0","manifest_sha256":"01".repeat(32),"archive_sha256":"02".repeat(32),"publisher_fingerprint":"03".repeat(32)}),
        kind,
        role,
        root,
    )
}

fn selection(mut pins: Vec<CatalogPin>) -> InstallSelection {
    pins.sort_by(|a, b| a.name.cmp(&b.name));
    let roots = pins
        .iter()
        .filter(|pin| pin.root)
        .map(|pin| {
            let mut data = json!(pin);
            let map = data.as_object_mut().unwrap();
            map.remove("root");
            map.remove("range");
            map.insert("set_at_ms".into(), json!(700));
            map.insert("installed_by".into(), json!("person"));
            serde_json::from_value::<InstallPin>(data).unwrap()
        })
        .collect();
    InstallSelection {
        pins: roots,
        closure: pins,
        ..Default::default()
    }
}

fn activate(db: &Connection, pins: &[CatalogPin], requires: Value, state: &str) {
    db.execute("DELETE FROM catalog_generation WHERE target='install'", [])
        .unwrap();
    db.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,install_pins) VALUES ('fleet-active','install',?1,?2,'',700,?3)",
        params![state,json!(pins).to_string(),json!({"pins":[],"requires":requires,"dependency_of":{}}).to_string()]).unwrap();
}

async fn capture(
    f: &Fixture,
    records: &mut Vec<String>,
    route: RouteKey,
    case: &str,
    method: &str,
    mut request: Value,
    root: &Path,
) -> Value {
    let outcome = f.outcome(route, method, request.clone()).await;
    if request.get("folder").is_some() {
        request["folder"] = json!("<root>");
    }
    let response = match outcome {
        HandlerOutcome::Response(bytes) => String::from_utf8(bytes).unwrap(),
        error => refusal(error).to_string(),
    };
    let response = response.replace(&json_string_contents(&root.to_string_lossy()), "<root>");
    records.push(format!(
        "  {{\"case\":{},\"method\":{},\"request\":{},\"reply\":{response}}}",
        json!(case),
        json!(method),
        request
    ));
    serde_json::from_str::<Value>(&response).unwrap()
}

async fn capture_pack_context(
    f: &Fixture,
    records: &mut Vec<String>,
    case: &str,
    root: &Path,
) -> Value {
    let project = capture(
        f,
        records,
        READER,
        case,
        "context.project",
        json!({"folder":root}),
        root,
    )
    .await;
    let session = capture(
        f,
        records,
        READER,
        case,
        "context.session",
        json!({"agent_id":HEAD}),
        root,
    )
    .await;
    assert_eq!(
        project["result"]["project_pack"],
        session["result"]["project_pack"]
    );
    project
}

#[tokio::test]
async fn fleet_context_and_name_only_pack_wire() {
    // The published members_digest hashes both historical project IDs.
    let mut f = Fixture::with_historical_project(
        "fleet-context-xurl",
        Arc::new(Approve {
            summaries: Default::default(),
        }),
    )
    .await;
    let source = f.snapshot();
    seed_agent(&source, HEAD, "Mira", None, false, true);
    source
        .execute(
            "UPDATE agent SET project_id='served-project' WHERE agent_id=?1",
            [HEAD],
        )
        .unwrap();
    drop(source);
    assert!(matches!(f.import().await, HandlerOutcome::Response(_)));
    let root = crate::tests::canonical_test_path(&f.dir).join("xurl");
    std::fs::create_dir_all(&root).unwrap();
    f.seed_historical_project(
        json!({"projectId":XURL,"name":"xurl","roots":[root],"workspaceId":"served-workspace"}),
    );
    let fake = FakeRegistry::start().await;
    let store = cortexkit::trust_fixture(&mut f, &fake);
    let mut project_manifest = manifest(SWE, "project");
    project_manifest["requires"]["packages"][BASE] = json!("^1.0.0");
    project_manifest["body"]["extends"] = json!(BASE);
    let pack =
        cortexkit::serve_cortexkit_pack_versions(&fake, SWE, &project_manifest, ["1.2.0", "2.0.0"]);
    let base = cortexkit::serve_cortexkit_pack_versions(
        &fake,
        BASE,
        &manifest(BASE, "base"),
        ["1.2.0", "2.0.0"],
    );
    let pack_id = f
        .handler
        .resolve_project_pack(SWE, Some("1.2.0"))
        .await
        .unwrap();
    let mut packs = Vec::new();
    let mut context = Vec::new();
    let db = Connection::open(f.dir.join("store.db")).unwrap();
    db.execute(
        "UPDATE agent SET project_id=?1 WHERE agent_id=?2",
        [XURL, HEAD],
    )
    .unwrap();
    let req = json!({"project_id":XURL,"name":SWE,"request_key":"xurl-pack"});
    let unavailable = capture(
        &f,
        &mut packs,
        DIRECT,
        "uninstalled",
        "project.set_pack",
        req.clone(),
        &root,
    )
    .await;
    assert_eq!(unavailable["code"], "package_not_installed");

    let mut project_pin = pin(pack.clone(), "memory-profile", Some("project"), true);
    let base_pin = pin(base, "memory-profile", Some("base"), false);
    let wrong = synthetic(FLOW, "flow", None, true);
    replace(
        &store,
        selection(vec![project_pin.clone(), base_pin.clone(), wrong]),
        "installed",
    );
    let version = capture(
        &f,
        &mut packs,
        READER,
        "wrong-version",
        "project.pack_change_preview",
        json!({"project_id":XURL,"name":SWE,"version":"1.3.0"}),
        &root,
    )
    .await;
    assert_eq!(version["code"], "pin_conflict");
    let kind = capture(
        &f,
        &mut packs,
        DIRECT,
        "not-project-pack",
        "project.set_pack",
        json!({"project_id":XURL,"name":FLOW,"request_key":"wrong-kind"}),
        &root,
    )
    .await;
    assert_eq!(kind["code"], "not_project_pack");
    let preview = capture(
        &f,
        &mut packs,
        READER,
        "preview-installed",
        "project.pack_change_preview",
        json!({"project_id":XURL,"name":SWE}),
        &root,
    )
    .await;
    assert_eq!(preview["result"]["target_pack"], pack);
    let set = capture(
        &f,
        &mut packs,
        DIRECT,
        "set-installed",
        "project.set_pack",
        req,
        &root,
    )
    .await;
    assert_eq!(set["result"]["pack"], pack);
    assert_eq!(
        db.query_row(
            "SELECT name,legacy_version FROM project_pack WHERE project_id=?1",
            [XURL],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        )
        .unwrap(),
        (SWE.into(), None)
    );
    assert_eq!(
        db.query_row(
            "SELECT detach FROM catalog_use WHERE owner='entorhinal' AND user_id=?1 AND package=?2",
            [XURL, SWE],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "auto"
    );
    let get = capture(
        &f,
        &mut packs,
        READER,
        "get-locked",
        "project.get_pack",
        json!({"project_id":XURL}),
        &root,
    )
    .await;
    assert_eq!(get["result"]["pack"], pack);
    let fallback = capture_pack_context(&f, &mut context, "lock-only", &root).await;
    let fallback_pack = &fallback["result"]["project_pack"];
    assert_eq!(fallback_pack["local"], true);
    assert_eq!(fallback_pack["dependencies"][0]["name"], BASE);
    assert_eq!(fallback_pack["dependencies"][0]["local"], true);

    // Both readers check each archive independently, even before activation.
    let blob_root = entorhinal_core::catalog_blob::blob_root(store.store_folder());
    let held = f.dir.join("held-archive");
    let base_archive = &base_pin.source.catalog().unwrap().archive_sha256;
    for (digest, pack_local, dependency_local) in [
        (pack["archive_sha256"].as_str().unwrap(), false, true),
        (base_archive.as_str(), true, false),
    ] {
        let archive = blob_root.join(digest);
        std::fs::rename(&archive, &held).unwrap();
        let missing = capture_pack_context(&f, &mut Vec::new(), "missing-archive", &root).await;
        std::fs::rename(&held, &archive).unwrap();
        let mut expected = fallback_pack.clone();
        expected["local"] = json!(pack_local);
        expected["dependencies"][0]["local"] = json!(dependency_local);
        assert_eq!(missing["result"]["project_pack"], expected);
    }
    let edges = json!({(SWE):[BASE]});
    activate(
        &db,
        &[project_pin.clone(), base_pin.clone()],
        edges.clone(),
        "active",
    );
    let active = capture_pack_context(&f, &mut context, "xurl-active", &root).await;
    assert_eq!(&active["result"]["project_pack"], fallback_pack);

    // Hold the journal generation fixed to compare both reader paths byte for byte.
    let params = params![
        pack_id.version,
        pack_id.manifest_sha256,
        pack_id.archive_sha256,
        pack_id.publisher_fingerprint,
        XURL
    ];
    db.execute("UPDATE project_pack SET legacy_version=?1,legacy_manifest_sha256=?2,legacy_archive_sha256=?3,legacy_publisher_fingerprint=?4 WHERE project_id=?5",params).unwrap();
    let legacy = capture_pack_context(&f, &mut context, "xurl-legacy", &root).await;
    for (active, legacy) in [(2, 4), (3, 5)] {
        assert_eq!(
            context[active].split_once("\"reply\":").unwrap().1,
            context[legacy].split_once("\"reply\":").unwrap().1
        );
    }
    assert_eq!(active, legacy);
    db.execute("UPDATE project_pack SET legacy_version=NULL,legacy_manifest_sha256=NULL,legacy_archive_sha256=NULL,legacy_publisher_fingerprint=NULL WHERE project_id=?1",[XURL]).unwrap();

    let mut new = project_pin.clone();
    new.version = "1.3.0".into();
    new.range = Some("=1.3.0".into());
    replace(
        &store,
        selection(vec![new, base_pin.clone()]),
        "advanced-lock",
    );
    let drift = capture_pack_context(&f, &mut context, "locked-ahead-of-active", &root).await;
    assert_eq!(
        drift["result"]["project_pack"],
        active["result"]["project_pack"]
    );
    project_pin.root = false;
    project_pin.range = None;
    let persona = synthetic(PERSONA, "persona", None, true);
    let other = synthetic(OTHER_PERSONA, "persona", None, true);
    let sibling = synthetic(SIBLING, "memory-profile", Some("agent"), false);
    let agent_pack = synthetic(AGENT_PACK, "memory-profile", Some("agent"), false);
    let flow = synthetic(FLOW, "flow", None, true);
    let mut active_pins = vec![
        project_pin,
        base_pin,
        persona,
        sibling,
        agent_pack,
        flow,
        other,
    ];
    let requires = json!({(OTHER_PERSONA):[SWE,SIBLING,PERSONA],(SWE):[BASE],(PERSONA):[AGENT_PACK],(AGENT_PACK):[BASE]});
    activate(&db, &active_pins, requires.clone(), "degraded");
    let nested = capture_pack_context(&f, &mut context, "non-root-project-pack", &root).await;
    assert_eq!(
        nested["result"]["project_pack"]["dependencies"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let session = json!({"agent_id":HEAD});
    db.execute(
        "INSERT INTO catalog_use VALUES (?1,'agent',?2,'prefrontal','auto','legacy')",
        [PERSONA, HEAD],
    )
    .unwrap();
    let rooted = capture(
        &f,
        &mut context,
        READER,
        "root-persona",
        "context.session",
        session.clone(),
        &root,
    )
    .await;
    active_pins
        .iter_mut()
        .find(|p| p.name == PERSONA)
        .unwrap()
        .root = false;
    activate(&db, &active_pins, requires, "active");
    let non_root = capture(
        &f,
        &mut context,
        READER,
        "non-root-persona",
        "context.session",
        session.clone(),
        &root,
    )
    .await;
    for answer in [&rooted, &non_root] {
        let names = answer["result"]["pins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, [AGENT_PACK, BASE, PERSONA]);
    }
    assert_eq!(
        rooted["result"]["catalog_generations"][0]["state"],
        "degraded"
    );
    db.execute("DELETE FROM catalog_use WHERE user_id=?1", [HEAD])
        .unwrap();
    db.execute(
        "INSERT INTO catalog_use VALUES (?1,'agent',?2,'basal','auto','legacy')",
        [FLOW, HEAD],
    )
    .unwrap();
    let flowed = capture(
        &f,
        &mut context,
        READER,
        "flows-without-persona",
        "context.session",
        session,
        &root,
    )
    .await;
    assert_eq!(flowed["result"]["pins"].as_array().unwrap().len(), 1);
    assert_eq!(flowed["result"]["pins"][0]["name"], FLOW);
    let clear = capture(
        &f,
        &mut packs,
        DIRECT,
        "explicit-clear",
        "project.clear_pack",
        json!({"project_id":XURL,"request_key":"explicit-clear"}),
        &root,
    )
    .await;
    assert_eq!(clear["result"]["state"], "unset");
    let unset = db
        .query_row(
            "SELECT name FROM project_pack WHERE project_id=?1",
            [XURL],
            |r| r.get::<_, Option<String>>(0),
        )
        .unwrap();
    assert_eq!(unset, None);
    assert_eq!(
        db.query_row(
            "SELECT COUNT(*) FROM catalog_use WHERE user_id=?1",
            [XURL],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    published_file("context-v1", "served-no-document.json", context);
    published_file("project-pack-v1", "served.json", packs);
}
