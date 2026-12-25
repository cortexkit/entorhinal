use super::*;
use crate::catalog_install_target::UPDATE_PREVIEW;
use crate::served_vectors::{published_file, refusal};
use entorhinal_catalog::{archive, sha256_hex};
use std::collections::BTreeMap;
use subc_client_rs::ModuleHandler;

const NEW_PLUGIN: &str = "@example/new-plugin";

pub(in crate::catalog_agent::tests) fn serve_versions(
    registry: &FakeRegistry,
    name: &str,
    versions: &[(&str, Option<&str>, usize)],
) {
    let records = vectors("record");
    let skill = &records["packages"]["skill"];
    let mut replies = Vec::new();
    let url = format!("/v1/packages/{}", name.trim_start_matches('@'));
    for (version, dependency, large_files) in versions {
        let mut files = BTreeMap::from([(
            "different.txt".to_owned(),
            format!("version {version}\n").into_bytes(),
        )]);
        for i in 0..*large_files {
            files.insert(format!("large-{i:02}.txt"), vec![b'x'; 65_000]);
        }
        let mut manifest: Value =
            serde_json::from_str(skill["manifest_text"].as_str().unwrap()).unwrap();
        manifest["name"] = json!(name);
        manifest["version"] = json!(version);
        manifest["kind"] = json!("plugin");
        manifest["body"] =
            json!({"skills":dependency.map(|_| NAME).into_iter().collect::<Vec<_>>(),"flows":[]});
        let requires = dependency.map_or_else(|| json!({}), |range| json!({NAME: range}));
        manifest["requires"] = json!({"capabilities":[],"packages":requires});
        manifest["files"] = json!(files
            .iter()
            .map(
                |(path, bytes)| json!({"path":path,"bytes":bytes.len(),"sha256":sha256_hex(bytes)})
            )
            .collect::<Vec<_>>());
        let manifest = manifest.to_string();
        let mut members = vec![archive::Member::regular("ck.json", manifest.as_bytes())];
        members.extend(
            files
                .iter()
                .map(|(path, bytes)| archive::Member::regular(path, bytes)),
        );
        let archive = archive::write(&members).unwrap();
        let mut record = records["valid"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["record"]["name"] == NAME)
            .unwrap()["record"]
            .clone();
        let archive_digest = sha256_hex(&archive);
        record["archive_sha256"] = json!(archive_digest);
        record["archive_bytes"] = json!(archive.len());
        record["manifest_sha256"] = json!(sha256_hex(&manifest));
        record["name"] = json!(name);
        record["version"] = json!(version);
        let signed_record = signed(record.clone(), &records["keys"]["trusted"]);
        let mut status = vectors("status")["records"][0]["record"].clone();
        status["name"] = json!(name);
        status["version"] = json!(version);
        status["archive_sha256"] = json!(archive_digest);
        let status = signed(status, &vectors("statements")["keys"]["registry_status"][0]);
        replies.push(json!({"version":version,"record":record,"signature":signed_record["signature"],"status":status}));
        registry.serve(&format!("{url}/{version}/ck.json"), Reply::bytes(manifest));
        registry.serve(
            &format!("/v1/archives/{archive_digest}"),
            Reply::bytes(archive),
        );
    }
    registry.serve(
        &url,
        Reply::bytes(json!({"name":name,"versions":replies}).to_string()),
    );
}

#[derive(Default)]
struct Confirm(std::sync::Mutex<Vec<String>>);

#[async_trait]
impl OperatorConfirmer for Confirm {
    async fn confirm_operator(
        &self,
        summary: &str,
        _: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        assert!(summary.chars().count() <= 200);
        self.0.lock().unwrap().push(summary.into());
        Ok(())
    }
}

fn add(key: &str, package: &str, version: &str) -> Value {
    json!({"request_key":key,"add":[{"name":package,"version":version}],"remove":[]})
}

fn update(key: &str, version: &str) -> Value {
    json!({"request_key":key,"update":{"name":PLUGIN,"version":version}})
}

fn approve(mut request: Value, review: &Value) -> Value {
    request["approve"] = json!({"review_digest":review["review_digest"]});
    request
}

fn add_uses(store: &RegistryStore, package: &str, count: usize) {
    let lock = store.catalog_install_selection().unwrap();
    store
        .apply_entry("catalog.use", "{}", "fixture", None, |tx| {
            for i in 0..count {
                tx.execute(
                    "INSERT INTO catalog_use VALUES(?1,'project',?2,'plexus','auto',?3)",
                    (
                        package,
                        format!("project_{i:04}"),
                        lock.incarnation(package),
                    ),
                )?;
            }
            Ok(())
        })
        .unwrap();
}

fn replace_hidden_user(store: &RegistryStore) {
    store
        .apply_entry("catalog.use", "{}", "fixture", None, |tx| {
            assert_eq!(
                tx.execute(
                    "UPDATE catalog_use SET user_id='project_0257' WHERE user_id='project_0256'",
                    []
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

struct ReportDuringPrompt(RegistryStore);

#[async_trait]
impl OperatorConfirmer for ReportDuringPrompt {
    async fn confirm_operator(
        &self,
        _: &str,
        _: crate::RouteKey,
    ) -> Result<(), OperatorConfirmError> {
        replace_hidden_user(&self.0);
        Ok(())
    }
}

#[tokio::test]
async fn catalog_update_refuses_use_change_during_operator_prompt() {
    let mut f = Fixture::new().await;
    f.tools.handler.operator_confirmer = Arc::new(Confirm::default());
    plugin_consumers(&f);
    serve_versions(
        &f.registry,
        PLUGIN,
        &[("1.0.0", None, 0), ("2.0.0", None, 0)],
    );
    result(
        f.op(Principal::Direct, SET, add("base", PLUGIN, "1.0.0"))
            .await,
    );
    let store = f.store();
    let initial = store.catalog_install_selection().unwrap();
    add_uses(&store, PLUGIN, 257);
    let request = update("prompt-race", "2.0.0");
    let review = result(f.op(Principal::Direct, SET, request.clone()).await);
    f.tools.handler.operator_confirmer = Arc::new(ReportDuringPrompt(store.clone()));
    let error = refusal(
        f.op(Principal::Direct, SET, approve(request, &review))
            .await,
    );
    assert_eq!(error["code"], "operator_approval_stale");
    assert_eq!(store.catalog_install_selection().unwrap(), initial);
}

#[tokio::test]
async fn catalog_install_target_holds_versions_and_approves_unchanged() {
    let mut f = Fixture::new().await;
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    plugin_consumers(&f);
    serve_versions(
        &f.registry,
        PLUGIN,
        &[("1.0.0", Some("^1.0.0"), 0), ("2.0.0", Some("^1.0.0"), 0)],
    );
    result(
        f.op(Principal::Direct, SET, add("base", PLUGIN, "1.0.0"))
            .await,
    );
    let store = f.store();
    let before = store.catalog_install_selection().unwrap();
    assert_eq!(
        before
            .closure
            .iter()
            .find(|pin| pin.name == NAME)
            .unwrap()
            .version,
        "1.0.0"
    );
    // Keep the installed archive identity for the no-op case. A separate install
    // with an exact dependency range makes the two plugins genuinely incompatible.
    let mut strict = Fixture::new().await;
    strict.tools.handler.operator_confirmer = Arc::new(Confirm::default());
    plugin_consumers(&strict);
    serve_versions(&strict.registry, PLUGIN, &[("1.0.0", Some("=1.0.0"), 0)]);
    serve_versions(
        &strict.registry,
        NEW_PLUGIN,
        &[("1.0.0", Some("=1.1.0"), 0)],
    );
    result(
        strict
            .op(Principal::Direct, SET, add("base", PLUGIN, "1.0.0"))
            .await,
    );
    for registry in [&f.registry, &strict.registry] {
        let held = script_free_version(registry, "1.0.0");
        let newer = script_free_version(registry, "1.1.0");
        registry.serve(
            "/v1/packages/example/hello-skill",
            Reply::bytes(json!({"name":NAME,"versions":[held,newer]}).to_string()),
        );
    }
    let generation = store.generation().unwrap();
    let mut records = Vec::new();
    for (fixture, case, name, version, package, range) in [
        (&f, "root-conflict", PLUGIN, "2.0.0", PLUGIN, "=2.0.0"),
        (
            &strict,
            "dependency-conflict",
            NEW_PLUGIN,
            "1.0.0",
            NAME,
            "=1.1.0",
        ),
    ] {
        let error = refusal(
            call(
                fixture,
                &mut records,
                case,
                Principal::Direct,
                SET,
                add(case, name, version),
            )
            .await,
        );
        assert_eq!(error["code"], "pin_conflict", "{error}");
        assert_eq!(error["detail"]["package"], package);
        assert_eq!(error["detail"]["range"], range);
        assert_eq!(error["detail"]["pinned_version"], "1.0.0");
    }
    let noop = result(
        call(
            &f,
            &mut records,
            "approve-unchanged",
            Principal::Direct,
            SET,
            add("approve-unchanged", PLUGIN, "1.0.0"),
        )
        .await,
    );
    assert_eq!(noop["noop"], true);
    assert_eq!(noop["generation"], generation);
    assert_eq!(store.catalog_install_selection().unwrap(), before);
    assert_eq!(confirm.0.lock().unwrap().len(), 2);
    published_file("catalog-install-target-v1", "version-holds.json", records);
}

#[tokio::test]
async fn catalog_update_served_review_caps_and_refusals() {
    let mut f = Fixture::new().await;
    let confirm = Arc::new(Confirm::default());
    f.tools.handler.operator_confirmer = confirm.clone();
    plugin_consumers(&f);
    *f.consumers.consumer.check_reply.lock().unwrap() =
        json!({"ok":true,"card_section":"Package verified"});
    serve_versions(
        &f.registry,
        PLUGIN,
        &[
            ("1.0.0", Some("=1.0.0"), 0),
            ("2.0.0", Some("=1.0.0"), 0),
            ("3.0.0", None, 0),
            ("4.0.0", Some("=1.0.0"), 18),
        ],
    );
    serve_versions(&f.registry, NEW_PLUGIN, &[("1.0.0", None, 0)]);
    result(
        f.op(Principal::Direct, SET, add("initial", PLUGIN, "1.0.0"))
            .await,
    );
    let store = f.store();
    let initial = store.catalog_install_selection().unwrap();
    add_uses(&store, PLUGIN, 257);
    add_uses(&store, NAME, 1);
    let mut records = Vec::new();
    let request = json!({"package":PLUGIN,"version":"2.0.0"});
    let preview = result(
        call(
            &f,
            &mut records,
            "preview",
            Principal::Direct,
            UPDATE_PREVIEW,
            request.clone(),
        )
        .await,
    );
    assert_eq!(preview["used_by_total"], 257);
    assert_eq!(preview["used_by"].as_array().unwrap().len(), 256);
    assert_eq!(preview["diff"][0]["path"], "ck.json");
    assert_eq!(preview["truncated"], false);

    let handler = &f.tools.handler;
    let handle = subc_client_rs::RouteHandle::detached(47, 6);
    handler
        .on_bind(
            &subc_client_rs::RouteBindRequest::new(
                handle,
                subc_protocol::RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:012345", "peer"),
            )
            .with_principal(crate::tests::reserved("callosum"))
            .with_scope(crate::tests::phone_stamp(None)),
        )
        .await;
    let phone = handler
        .handle_served_request(
            &serde_json::to_vec(&json!({"method":UPDATE_PREVIEW,"params":request})).unwrap(),
            crate::route_key(&handle),
        )
        .await;
    assert_eq!(result(phone), preview);

    let oversized = call(
        &f,
        &mut records,
        "truncated",
        Principal::Direct,
        UPDATE_PREVIEW,
        json!({"package":PLUGIN,"version":"4.0.0"}),
    )
    .await;
    let bytes = crate::tool_provider::tests::response_body(oversized);
    assert!(bytes.len() <= 1_048_576);
    let truncated = &serde_json::from_slice::<Value>(&bytes).unwrap()["result"];
    assert_eq!(truncated["truncated"], true);
    let files = truncated["diff"].as_array().unwrap();
    assert!(files.first().unwrap().get("text_diff").is_some());
    assert!(files.last().unwrap().get("text_diff").is_none());

    f.tools.handler.install_update_reply_limit = Some(128);
    let error = refusal(
        call(
            &f,
            &mut records,
            "diff-too-large",
            Principal::Direct,
            UPDATE_PREVIEW,
            request.clone(),
        )
        .await,
    );
    assert_eq!(error["code"], "diff_too_large");
    f.tools.handler.install_update_reply_limit = None;

    let mut overlap = update("overlap", "2.0.0");
    overlap["remove"] = json!([PLUGIN]);
    assert_eq!(
        refusal(f.op(Principal::Direct, SET, overlap).await)["code"],
        "invalid_request"
    );
    let error = refusal(
        call(
            &f,
            &mut records,
            "leaving-dependency-in-use",
            Principal::Direct,
            SET,
            update("remove-used", "3.0.0"),
        )
        .await,
    );
    assert_eq!(error["code"], "package_in_use");
    assert_eq!(error["detail"]["users"][0]["package"], NAME);
    assert_eq!(store.catalog_install_selection().unwrap(), initial);
    let leaving = result(
        f.op(
            Principal::Direct,
            UPDATE_PREVIEW,
            json!({"package":PLUGIN,"version":"3.0.0"}),
        )
        .await,
    );
    assert_eq!(leaving["used_by_total"], 258);
    assert_eq!(leaving["used_by"][0]["package"], NAME);

    let edit = update("update", "2.0.0");
    let review = result(
        call(
            &f,
            &mut records,
            "review",
            Principal::Direct,
            SET,
            edit.clone(),
        )
        .await,
    );
    assert_eq!(review["update"]["diff_sha256"], preview["diff_sha256"]);
    replace_hidden_user(&store);
    let changed = refusal(
        call(
            &f,
            &mut records,
            "review-changed",
            Principal::Direct,
            SET,
            approve(edit.clone(), &review),
        )
        .await,
    );
    assert_eq!(changed["code"], "review_changed");
    let refreshed = &changed["detail"];
    assert_eq!(refreshed["update"]["used_by"], review["update"]["used_by"]);
    assert_ne!(
        refreshed["update"]["used_by_digest"],
        review["update"]["used_by_digest"]
    );
    assert_eq!(store.catalog_install_selection().unwrap(), initial);
    assert_eq!(
        result(f.op(Principal::Direct, SET, approve(edit, refreshed)).await)["noop"],
        false
    );
    assert_eq!(
        store.catalog_install_selection().unwrap().incarnations,
        initial.incarnations
    );
    assert_eq!(
        confirm.0.lock().unwrap().last().unwrap(),
        &format!("Update {PLUGIN} from 1.0.0 to 2.0.0?")
    );

    let mut combined = update("combined", "1.0.0");
    combined["add"] = json!([{"name":NEW_PLUGIN,"version":"1.0.0"}]);
    let review2 = result(f.op(Principal::Direct, SET, combined.clone()).await);
    result(
        f.op(Principal::Direct, SET, approve(combined, &review2))
            .await,
    );
    assert!(confirm
        .0
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .starts_with(&format!(
        "Computer packages: 1 add, 0 remove, update {PLUGIN}; 3 locked, 3 third-party; SHA-256 "
    )));
    let review_id = review["review_id"].as_str().unwrap();
    let changed_id = refreshed["review_id"].as_str().unwrap();
    for row in &mut records {
        *row = row
            .replace(review_id, "fixture-review")
            .replace(changed_id, "fixture-review-changed");
    }
    published_file("catalog-update-v1", "served.json", records);
}
