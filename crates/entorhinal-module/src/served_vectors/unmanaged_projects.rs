use super::*;
use crate::unmanaged_project::{ENSURE, REMOVE, ROOT};
use sha2::{Digest, Sha256};

const DIR: &str = "unmanaged-projects-v1";
const MAGIC: RouteKey = (970, 1);
const HARNESS: RouteKey = (971, 1);
const FLOW: RouteKey = (972, 1);
const SCOPED: RouteKey = (973, 1);

async fn fixture() -> (Fixture, Arc<Approve>) {
    // The test must exercise the production temp exclusion, not disable it.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
    std::fs::create_dir_all(&root).unwrap();
    let confirmer = Arc::new(Approve {
        summaries: Default::default(),
    });
    let f = Fixture::empty_in(&root, "unmanaged-vectors", confirmer.clone());
    f.settle_startup_jobs().await;
    let flow = crate::tests::flow_stamp(Some("unmanaged-test"));
    let scoped = crate::tests::flow_stamp(None);
    for (route, module, scope) in [
        (MAGIC, "magic-context", None),
        (HARNESS, "thalamus-harness", None),
        (FLOW, "magic-context", Some(&flow)),
        (SCOPED, "magic-context", Some(&scoped)),
    ] {
        f.handler.route_admissions().insert(
            route,
            RouteAdmission::from_bind(Some(reserved(module)), scope),
        );
    }
    (f, confirmer)
}

fn folder(f: &Fixture, name: &str) -> String {
    let path = f.dir.join(name);
    std::fs::create_dir(&path).unwrap();
    RegistryStore::canonical_mutation_root(path.to_str().unwrap()).unwrap()
}

async fn record(f: &Fixture, route: RouteKey, method: &str, params: Value) -> (String, Value) {
    let principal = crate::principal_label(f.handler.admission_for(route).principal.as_ref());
    let reply = match f.outcome(route, method, params.clone()).await {
        HandlerOutcome::Response(body) => String::from_utf8(body).unwrap(),
        outcome => refusal(outcome).to_string(),
    };
    let record = format!(
        "  {{\"principal\":{},\"method\":{},\"params\":{},\"reply\":{reply}}}",
        json!(principal),
        json!(method),
        params
    );
    (record, serde_json::from_str(&reply).unwrap())
}

fn publish(
    files: BTreeMap<&str, Vec<String>>,
    f: &Fixture,
    home: &str,
    replacements: &[(&str, &str)],
) {
    let scratch = RegistryStore::canonical_mutation_root(f.dir.to_str().unwrap()).unwrap();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(DIR);
    let update = std::env::var("ENTO_WRITE_SERVED_VECTORS").as_deref() == Ok("1");
    if update {
        std::fs::create_dir_all(&path).unwrap();
    }
    let mut sums = String::new();
    for (name, records) in files {
        let mut bytes = format!("[\n{}\n]\n", records.join(",\n"));
        bytes = bytes
            .replace(&json_string_contents(&scratch), "/fixture")
            .replace("/fixture\\\\", "/fixture/");
        bytes = bytes.replace(
            &format!("\"{}\"", json_string_contents(home)),
            "\"/home/user\"",
        );
        for (actual, stable) in replacements {
            bytes = bytes.replace(&json_string_contents(actual), stable);
        }
        bytes = normalize_registration_revisions(bytes);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        checked_file(&path.join(name), &bytes, update);
    }
    checked_file(&path.join("SHA256SUMS"), &sums, update);
}

fn checked_file(path: &Path, expected: &str, update: bool) {
    if update {
        if std::fs::read_to_string(path).ok().as_deref() != Some(expected) {
            std::fs::write(path, expected).unwrap();
        }
    } else {
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            expected,
            "{}",
            path.display()
        );
    }
}

#[tokio::test]
async fn unmanaged_projects_match_served_vectors() {
    let (f, confirmer) = fixture().await;
    let mut files = BTreeMap::new();
    let repo = folder(&f, "repo");
    let unopened = folder(&f, "unopened");
    let registered = folder(&f, "managed");
    f.handler
        .with_store(|store| {
            store.register(entorhinal_core::RegisterRequest {
                project_id: Some("pj-managed".into()),
                name: "Managed".into(),
                roots: vec![registered.clone()],
                ..Default::default()
            })
        })
        .unwrap();
    let home = std::env::home_dir().unwrap();
    let home = RegistryStore::canonical_mutation_root(home.to_str().unwrap()).unwrap();

    let (r, created) = record(&f, MAGIC, ENSURE, json!({"path":repo})).await;
    files.insert("ensure-created.json", vec![r]);
    let id = created["result"]["project_id"].as_str().unwrap();
    let hex = id.strip_prefix("pj-").unwrap();
    assert!(
        hex.len() == 16
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert_eq!(
        created["result"],
        json!({"project_id":id,"path":repo,"unmanaged":true,"created":true})
    );

    let (r, opened) = record(&f, HARNESS, ENSURE, json!({"path":repo})).await;
    files.insert("ensure-opened-existing.json", vec![r]);
    assert_eq!(
        opened["result"],
        json!({"project_id":id,"path":repo,"unmanaged":true,"created":false})
    );
    let (r, managed) = record(&f, HARNESS, ENSURE, json!({"path":registered})).await;
    files.insert("ensure-managed.json", vec![r]);
    assert_eq!(
        managed["result"],
        json!({"project_id":"pj-managed","path":registered,"unmanaged":false,"created":false})
    );
    let (r, excluded) = record(&f, MAGIC, ENSURE, json!({"path":home})).await;
    files.insert("ensure-excluded-home.json", vec![r]);
    assert_eq!(excluded["code"], "unmanaged_folder_excluded");
    assert_eq!(excluded["detail"], json!({"reason":"home"}));
    let missing = Path::new(&repo).with_file_name("missing");
    let (r, missing) = record(&f, MAGIC, ENSURE, json!({"path":missing})).await;
    files.insert("ensure-missing.json", vec![r]);
    assert_eq!(missing["code"], "root_not_found");

    let (r, default) = record(&f, READER, "resolve", json!({"canonicalRoot":repo})).await;
    files.insert("resolve-default-omits-unmanaged.json", vec![r]);
    assert_eq!(default["result"]["via"], "implicit");
    assert!(default["result"].get("unmanaged").is_none());
    let include = json!({"canonicalRoot":repo,"include_unmanaged":true});
    let (before, opted_in) = record(&f, READER, "resolve", include.clone()).await;
    files.insert("resolve-include-unmanaged.json", vec![before.clone()]);
    assert_eq!(opted_in["result"]["projectId"], id);
    assert_eq!(opted_in["result"]["unmanaged"], true);
    let (r, context) = record(
        &f,
        READER,
        "context.project",
        json!({"folder":repo,"include_unmanaged":true}),
    )
    .await;
    files.insert("context-project-include-unmanaged.json", vec![r]);
    assert_eq!(context["result"]["project_id"], id);
    assert_eq!(context["result"]["unmanaged"], true);
    assert!(context["result"].get("project_pack").is_none());

    let (r, found) = record(&f, READER, ROOT, json!({"project_id":id})).await;
    files.insert("unmanaged-root-found.json", vec![r]);
    assert_eq!(
        found["result"],
        json!({"project_id":id,"root":repo,"unmanaged":true})
    );
    let (r, absent) = record(&f, READER, ROOT, json!({"project_id":"pj-missing"})).await;
    files.insert("unmanaged-root-absent.json", vec![r]);
    assert_eq!(
        absent["result"],
        json!({"project_id":"pj-missing","unmanaged":false})
    );
    let unopened = f.success(MAGIC, ENSURE, json!({"path":unopened})).await;
    let removed = unopened["project_id"].as_str().unwrap();
    let (r, mixed) = record(
        &f,
        MAGIC,
        REMOVE,
        json!({"project_ids":[removed,id,"pj-managed","pj-missing"]}),
    )
    .await;
    files.insert("remove-unmanaged-mixed.json", vec![r]);
    assert_eq!(
        mixed["result"],
        json!({"removed":[removed],"kept":[{"project_id":id,"reason":"opened"},{"project_id":"pj-managed","reason":"managed"},{"project_id":"pj-missing","reason":"not_found"}]})
    );

    // Read-only opt-in resolve_project_id checks run before promotion without
    // advancing the journal so earlier recordings keep identical generations.
    let (r, current_id) = record(
        &f,
        READER,
        "resolve_project_id",
        json!({"projectId":"pj-managed","include_unmanaged":true}),
    )
    .await;
    files.insert("resolve-project-id-current.json", vec![r]);
    assert_eq!(current_id["result"]["via"], "current");
    assert_eq!(current_id["result"]["gone"], false);
    assert!(current_id["result"].get("unmanaged").is_none());
    assert!(current_id["result"].get("root").is_none());

    let (r, unmanaged_id) = record(
        &f,
        READER,
        "resolve_project_id",
        json!({"projectId":id,"include_unmanaged":true}),
    )
    .await;
    files.insert("resolve-project-id-unmanaged.json", vec![r]);
    assert_eq!(unmanaged_id["result"]["projectId"], id);
    assert_eq!(unmanaged_id["result"]["via"], "unmanaged");
    assert_eq!(unmanaged_id["result"]["gone"], false);
    assert_eq!(unmanaged_id["result"]["unmanaged"], true);
    assert_eq!(unmanaged_id["result"]["root"], repo);

    let (r, unknown_id) = record(
        &f,
        READER,
        "resolve_project_id",
        json!({"projectId":"pj-never-seen","include_unmanaged":true}),
    )
    .await;
    files.insert("resolve-project-id-unknown.json", vec![r]);
    assert_eq!(unknown_id["result"]["projectId"], "pj-never-seen");
    assert_eq!(unknown_id["result"]["via"], "unknown");
    assert_eq!(unknown_id["result"]["gone"], false);
    assert!(unknown_id["result"].get("unmanaged").is_none());

    // After remove_unmanaged, the ID is also unknown (never reported gone).
    let after_remove = f
        .success(
            READER,
            "resolve_project_id",
            json!({"projectId":removed,"include_unmanaged":true}),
        )
        .await;
    assert_eq!(after_remove["via"], "unknown");
    assert_eq!(after_remove["gone"], false);
    // Plain resolve_project_id without opt-in keeps legacy contract.
    let legacy = f
        .success(READER, "resolve_project_id", json!({"projectId":id}))
        .await;
    assert_eq!(legacy["via"], "gone");
    assert_eq!(legacy["gone"], true);
    assert!(legacy.get("unmanaged").is_none());
    assert!(legacy.get("root").is_none());

    let (register, promoted) = record(
        &f,
        DIRECT,
        "register",
        json!({"name":"Promoted","roots":[repo]}),
    )
    .await;
    assert_eq!(promoted["result"]["projectId"], id, "{promoted}");
    assert_eq!(confirmer.summaries.lock().unwrap().len(), 1);
    let (after, result) = record(&f, READER, "resolve", include).await;
    assert_eq!(result["result"]["projectId"], id);
    assert!(result["result"].get("unmanaged").is_none());
    let (lookup, absent) = record(&f, READER, ROOT, json!({"project_id":id})).await;
    assert_eq!(absent["result"], json!({"project_id":id,"unmanaged":false}));
    files.insert(
        "promote-before-and-after.json",
        vec![before, register, after, lookup],
    );

    let alias_folder = folder(&f, "merged-from");
    let removed_folder = folder(&f, "to-remove");
    f.handler
        .with_store(|store| {
            store.register(entorhinal_core::RegisterRequest {
                project_id: Some("pj-merged-from".into()),
                name: "MergedFrom".into(),
                roots: vec![alias_folder.clone()],
                ..Default::default()
            })?;
            store.remove(entorhinal_core::RemoveRequest {
                project_id: Some("pj-merged-from".into()),
                successor_project_id: Some("pj-managed".into()),
                ..Default::default()
            })?;
            store.register(entorhinal_core::RegisterRequest {
                project_id: Some("pj-removed".into()),
                name: "Removed".into(),
                roots: vec![removed_folder.clone()],
                ..Default::default()
            })?;
            store.remove(entorhinal_core::RemoveRequest {
                project_id: Some("pj-removed".into()),
                ..Default::default()
            })?;
            Ok(())
        })
        .unwrap();
    let (r, alias_id) = record(
        &f,
        READER,
        "resolve_project_id",
        json!({"projectId":"pj-merged-from","include_unmanaged":true}),
    )
    .await;
    files.insert("resolve-project-id-alias.json", vec![r]);
    assert_eq!(alias_id["result"]["projectId"], "pj-managed");
    assert_eq!(alias_id["result"]["via"], "alias");
    assert_eq!(alias_id["result"]["gone"], false);

    let (r, removed_id) = record(
        &f,
        READER,
        "resolve_project_id",
        json!({"projectId":"pj-removed","include_unmanaged":true}),
    )
    .await;
    files.insert("resolve-project-id-removed.json", vec![r]);
    assert_eq!(removed_id["result"]["projectId"], "pj-removed");
    assert_eq!(removed_id["result"]["via"], "gone");
    assert_eq!(removed_id["result"]["gone"], true);
    assert!(removed_id["result"].get("unmanaged").is_none());

    let mut replacements = vec![
        (id, "pj-0000000000000001"),
        (removed, "pj-0000000000000002"),
        (
            default["result"]["projectId"].as_str().unwrap(),
            "pj-implicit1-0000000000000001",
        ),
    ];
    let root = &result["result"]["rootRecords"][0];
    if let Some(epoch) = root["registrationEpoch"].as_str() {
        replacements.push((epoch, "00000000000000000000000000000001"));
    }
    if let Some(identity) = root["incarnation"]["value"].as_str() {
        replacements.push((identity, "fixture-folder-identity"));
    }
    publish(files, &f, &home, &replacements);
}

#[tokio::test]
async fn unmanaged_project_admission_and_opening_follow_the_route() {
    let (f, _) = fixture().await;
    let prefrontal = CORE;
    let root = folder(&f, "admission");
    for (route, expected) in [
        (prefrontal, "caller_forbidden"),
        (READER, "caller_forbidden"),
        (FLOW, "flow_scope_not_admitted"),
        (SCOPED, "caller_forbidden"),
    ] {
        assert_eq!(
            refusal(f.outcome(route, ENSURE, json!({"path":root})).await)["code"],
            expected
        );
        assert_eq!(
            refusal(
                f.outcome(route, REMOVE, json!({"project_ids":["pj-any"]}))
                    .await
            )["code"],
            expected
        );
    }
    assert_eq!(
        refusal(
            f.outcome(HARNESS, REMOVE, json!({"project_ids":["pj-any"]}))
                .await
        )["code"],
        "caller_forbidden"
    );
    for invalid in [Value::Null, json!("yes"), json!(1)] {
        let response = f
            .outcome(DIRECT, ENSURE, json!({"path":root,"mark_opened":invalid}))
            .await;
        assert_eq!(refusal(response)["code"], "invalid_params");
        for (method, key) in [
            ("resolve", "canonicalRoot"),
            ("context.project", "folder"),
            ("resolve_project_id", "projectId"),
        ] {
            let response = f
                .outcome(
                    DIRECT,
                    method,
                    json!({(key):root,"include_unmanaged":invalid}),
                )
                .await;
            assert_eq!(refusal(response)["code"], "invalid_params");
        }
    }

    let tagged = f
        .success(MAGIC, ENSURE, json!({"path":root,"mark_opened":true}))
        .await;
    let id = tagged["project_id"].as_str().unwrap();
    let erased = f.success(DIRECT, REMOVE, json!({"project_ids":[id]})).await;
    assert_eq!(erased, json!({"removed":[id],"kept":[]}));
    let tagged = f
        .success(HARNESS, ENSURE, json!({"path":root,"mark_opened":false}))
        .await;
    let id = tagged["project_id"].as_str().unwrap();
    let found = f.success(FLOW, ROOT, json!({"project_id":id})).await;
    assert_eq!(found, json!({"project_id":id,"root":root,"unmanaged":true}));
    let kept = f.success(MAGIC, REMOVE, json!({"project_ids":[id]})).await;
    assert_eq!(
        kept,
        json!({"removed":[],"kept":[{"project_id":id,"reason":"opened"}]})
    );

    let root = folder(&f, "direct-opened");
    let direct = f
        .success(DIRECT, ENSURE, json!({"path":root,"mark_opened":true}))
        .await;
    let id = direct["project_id"].as_str().unwrap();
    assert_eq!(
        f.success(DIRECT, REMOVE, json!({"project_ids":[id]})).await["kept"][0]["reason"],
        "opened"
    );
    // Deleting the folder on disk must not mark an unmanaged project gone.
    std::fs::remove_dir(&root).unwrap();
    let missing_folder = f
        .success(
            READER,
            "resolve_project_id",
            json!({"projectId":id,"include_unmanaged":true}),
        )
        .await;
    assert_eq!(missing_folder["via"], "unmanaged");
    assert_eq!(missing_folder["gone"], false);
    assert_eq!(missing_folder["unmanaged"], true);
    assert_eq!(missing_folder["root"], root);
    assert_ne!(
        f.success(DIRECT, "enumerate", json!({})).await["projects"],
        Value::Null
    );
    assert_eq!(
        f.success(DIRECT, "enumerate", json!({})).await["projects"],
        json!([])
    );
}

#[tokio::test]
async fn unmanaged_project_register_many_promotes_and_confirms_each_folder() {
    let (f, confirmer) = fixture().await;
    let root = folder(&f, "batch-root");
    let local = f.success(DIRECT, ENSURE, json!({"path":root})).await;
    let id = local["project_id"].as_str().unwrap();
    let response = f
        .success(
            DIRECT,
            crate::register_many::METHOD,
            json!({
                "requestKey":"unmanaged-batch",
                "projects":[{"name":"Batch project","roots":[root]}],
            }),
        )
        .await;
    assert_eq!(
        response["projects"][0]["project"]["projectId"], id,
        "{response}"
    );
    assert_eq!(confirmer.summaries.lock().unwrap().len(), 1);
    assert_eq!(
        f.success(DIRECT, ROOT, json!({"project_id":id})).await,
        json!({"project_id":id,"unmanaged":false})
    );
    f.handler
        .with_store(|store| {
            assert!(store.verify()?.ok);
            assert!(store.rebuild()?.replay.ok);
            Ok(())
        })
        .unwrap();
}
