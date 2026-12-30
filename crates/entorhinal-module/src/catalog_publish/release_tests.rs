use super::*;

fn release(fixture: &Fixture) -> PathBuf {
    let path = fixture.package.parent().unwrap().join("release");
    std::fs::create_dir(&path).unwrap();
    path
}

fn add_package(path: &Path, subfolder: &str, name: &str) -> PathBuf {
    let path = path.join(subfolder);
    write_skill_package(&path, name);
    path
}

pub(super) async fn served(
    fixture: &Fixture,
    method: &str,
    params: Value,
) -> Result<Value, HandlerError> {
    served_on(fixture, ROUTE, method, params).await
}

pub(super) async fn served_on(
    fixture: &Fixture,
    route: RouteKey,
    method: &str,
    params: Value,
) -> Result<Value, HandlerError> {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    match fixture.handler.handle_served_request(&body, route).await {
        crate::HandlerOutcome::Response(body) => Ok(serde_json::from_slice(&body).unwrap()),
        crate::HandlerOutcome::Error { code, message } => Err(HandlerError {
            code,
            message,
            detail: None,
        }),
        crate::HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => Err(HandlerError {
            code,
            message,
            detail: Some(detail),
        }),
        _ => panic!("expected a release handler reply"),
    }
}

pub(super) async fn bind_device(
    fixture: &Fixture,
    route: RouteKey,
    principal: Principal,
    stamp: crate::ScopeStamp,
) {
    use crate::{ModuleHandler, RouteBindRequest, RouteHandle};
    fixture
        .handler
        .on_bind(
            &RouteBindRequest::new(
                RouteHandle::detached(route.0, route.1),
                subc_protocol::RouteTarget::ToolProvider {
                    module_id: crate::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("paired-device", "test"),
            )
            .with_principal(principal)
            .with_scope(stamp),
        )
        .await;
}

fn preview_params(path: &Path) -> Value {
    json!({"release_dir": path, "scope": "@example"})
}

fn publish_params(path: &Path, preview: &Value) -> Value {
    json!({"release_dir": path, "scope": "@example", "registry": REGISTRY,
        "request_key": "release-1", "release_digest": preview["result"]["release_digest"]})
}

fn statuses(reply: &Value) -> Vec<&str> {
    reply["result"]["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["status"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn catalog_publishable_scopes_empty_grants_are_ok() {
    let mut vault = FakeVault::new();
    vault.credential_ids.clear();
    let f = Fixture::new(vault, Ok(()));
    let reply = served(&f, "catalog.publishable_scopes", json!({}))
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    assert_eq!(
        reply["result"],
        json!({"state":"ok", "scopes":[], "other":[]})
    );
}

#[tokio::test]
async fn publish_release_from_paired_phone() {
    paired_publish("paired-phone", crate::tests::phone_stamp(None)).await;
}

#[tokio::test]
async fn publish_release_from_paired_desktop() {
    paired_publish("paired-desktop", crate::tests::app_stamp()).await;
}

const DEVICE: RouteKey = (1802, 1);
const RELEASE_VECTORS: &str = "catalog-release-v1";
const MACHINE: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f90";

fn release_record(
    caller: &str,
    case: &str,
    method: &str,
    mut request: Value,
    reply: &Value,
) -> String {
    request["release_dir"] = json!("/path/on/receiving-computer/release");
    serde_json::to_string_pretty(&json!({"caller":caller,"case":case,"method":method,
        "request":request,"reply":reply}))
    .unwrap()
}

async fn paired_publish(caller: &str, stamp: crate::ScopeStamp) {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    f.handler.health.origin.set_daemon(Some(MACHINE.into()));
    let registry = f.registry(vec![Response::Success; 2]).await;
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    add_package(&path, "02", "@example/skill-bravo");
    bind_device(&f, DEVICE, crate::tests::reserved("callosum"), stamp).await;

    let params = preview_params(&path);
    let preview = served_on(&f, DEVICE, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap();
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(f.vault.calls.lock().unwrap().is_empty());
    assert_eq!(
        served_on(&f, DEVICE, PUBLISH, f.params())
            .await
            .unwrap_err()
            .code,
        "write_not_permitted",
    );
    let mut records = vec![release_record(
        caller,
        "preview",
        PREVIEW_RELEASE,
        params,
        &preview,
    )];

    let params = publish_params(&path, &preview);
    let first = served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone())
        .await
        .unwrap();
    assert_eq!(statuses(&first), ["published"; 2]);
    assert_eq!(f.prompt.calls.lock().unwrap().as_slice(), [(
        DEVICE,
        format!(
            "Publish 2 packages to @example: skill-alpha 1.0.0 … and 1 more; release SHA256 {}; on ‹computer a1b2c3d4›, asked from ‹Paired device›",
            preview["result"]["release_digest"].as_str().unwrap(),
        ),
    )]);
    records.push(release_record(
        caller,
        "publish",
        PUBLISH_RELEASE,
        params.clone(),
        &first,
    ));

    let repeat = served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone())
        .await
        .unwrap();
    assert_eq!(repeat, first);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(registry.uploads.lock().unwrap().len(), 2);
    records.push(release_record(
        caller,
        "repeat-after-success",
        PUBLISH_RELEASE,
        params,
        &repeat,
    ));
    crate::served_vectors::published_file(RELEASE_VECTORS, &format!("{caller}.json"), records);
}

#[tokio::test]
async fn publish_release_from_paired_refusals() {
    use subc_protocol::scope::RemoteClaim;

    let mut records = Vec::new();
    for (caller, case, stamp, vault, answer, expected) in [
        (
            "paired-phone",
            "missing-publisher-key",
            crate::tests::phone_stamp(None),
            FakeVault {
                credential_ids: vec![],
                ..FakeVault::new()
            },
            Ok(()),
            "publisher_key_missing",
        ),
        (
            "paired-desktop",
            "declined",
            crate::tests::app_stamp(),
            FakeVault::new(),
            Err(OperatorConfirmError::Declined),
            "operator_declined",
        ),
    ] {
        let mut f = Fixture::new(vault, answer);
        let registry = f.registry(vec![]).await;
        let path = release(&f);
        add_package(&path, "01", "@example/skill-alpha");
        bind_device(&f, DEVICE, crate::tests::reserved("callosum"), stamp).await;
        let preview = served_on(&f, DEVICE, PREVIEW_RELEASE, preview_params(&path))
            .await
            .unwrap();
        let params = publish_params(&path, &preview);
        let error = served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone())
            .await
            .unwrap_err();
        assert_eq!(error.code, expected);
        let prompts = f.prompt.calls.lock().unwrap();
        if answer.is_err() {
            assert_eq!(prompts.len(), 1);
            assert_eq!(prompts[0].0, DEVICE);
        } else {
            assert!(prompts.is_empty());
        }
        assert!(registry.uploads.lock().unwrap().is_empty());
        f.no_sign();
        let reply = crate::served_vectors::refusal(error.into_outcome());
        records.push(release_record(
            caller,
            case,
            PUBLISH_RELEASE,
            params,
            &reply,
        ));
    }

    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let mut claimed_app = crate::tests::app_stamp();
    claimed_app
        .attributes
        .federated
        .as_mut()
        .unwrap()
        .remote_claim = Some(RemoteClaim::flow(
        "release-flow",
        1,
        "publish",
        "a".repeat(64),
    ));
    for (caller, principal, stamp, expected) in [
        (
            "unpaired",
            crate::tests::reserved("callosum"),
            None,
            "write_not_permitted",
        ),
        (
            "claimed-desktop",
            crate::tests::reserved("callosum"),
            Some(claimed_app),
            "caller_forbidden",
        ),
        (
            "claimed-phone",
            crate::tests::reserved("callosum"),
            Some(crate::tests::phone_stamp(Some(RemoteClaim::agent(
                "agent_0123456789abcdef",
            )))),
            "caller_forbidden",
        ),
        (
            "local-agent",
            Principal::Direct,
            Some(flow_stamp(None)),
            "caller_forbidden",
        ),
        (
            "other-module",
            crate::tests::reserved("prefrontal"),
            Some(crate::tests::app_stamp()),
            "write_not_permitted",
        ),
    ] {
        f.handler.route_admissions().insert(
            DEVICE,
            RouteAdmission::from_bind(Some(principal), stamp.as_ref()),
        );
        for (method, params) in [
            (PREVIEW_RELEASE, preview_params(&path)),
            (PUBLISH_RELEASE, publish_params(&path, &preview)),
        ] {
            let error = served_on(&f, DEVICE, method, params.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code, expected, "{method} from {caller}");
            if matches!(caller, "unpaired" | "claimed-desktop" | "claimed-phone") {
                let reply = crate::served_vectors::refusal(error.into_outcome());
                records.push(release_record(
                    caller,
                    "route-refused",
                    method,
                    params,
                    &reply,
                ));
            }
        }
    }
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(f.vault.calls.lock().unwrap().is_empty());
    crate::served_vectors::published_file(RELEASE_VECTORS, "paired-refusals.json", records);
}

#[tokio::test]
async fn catalog_publish_release_checks_package_title() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Success]).await;
    let path = release(&f);
    let manifest = add_package(&path, "01", "@example/skill-alpha").join("ck.json");
    let mut fields: Value = serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    let untitled = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    fields["title"] = json!("Alpha skill");
    std::fs::write(&manifest, fields.to_string()).unwrap();
    let titled = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    assert_eq!(
        titled["result"]["packages"][0]["name"],
        "@example/skill-alpha"
    );
    assert_ne!(
        titled["result"]["release_digest"],
        untitled["result"]["release_digest"]
    );

    fields["title"] = json!("Alpha\u{202e}skill");
    std::fs::write(&manifest, fields.to_string()).unwrap();
    for (method, params) in [
        (PREVIEW_RELEASE, preview_params(&path)),
        (PUBLISH_RELEASE, publish_params(&path, &titled)),
    ] {
        let error = served(&f, method, params).await.unwrap_err();
        assert_eq!(error.code, "manifest_invalid");
        // Skill manifest refusals carry the registry's detail members without `code`.
        assert_eq!(error.detail, Some(json!({"field":"title"})));
    }
    assert!(f.vault.calls.lock().unwrap().is_empty());
    assert!(f.prompt.calls.lock().unwrap().is_empty());

    fields["title"] = json!("Alpha skill");
    std::fs::write(&manifest, fields.to_string()).unwrap();
    let published = served(&f, PUBLISH_RELEASE, publish_params(&path, &titled))
        .await
        .unwrap();
    assert_eq!(statuses(&published), ["published"]);
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn catalog_publish_release_refuses_malformed_scope_before_vault() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    for (method, mut params) in [
        (PREVIEW_RELEASE, preview_params(&path)),
        (PUBLISH_RELEASE, publish_params(&path, &preview)),
    ] {
        params["scope"] = json!("@example--team");
        let error = served(&f, method, params).await.unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail, Some(json!({"field": "scope"})));
    }
    assert!(f.vault.calls.lock().unwrap().is_empty());
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_publish_release_app_commands_refuses_malformed_before_signing() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = path.join("drafts");
    std::fs::create_dir(&package).unwrap();
    let valid = include_bytes!(
        "../../../entorhinal-catalog/tests/vectors/app-commands-v1/valid-manifest-create/input.json"
    );
    let malformed = include_bytes!(
        "../../../entorhinal-catalog/tests/vectors/app-commands-v1/invalid-manifest-escaped-outside/input.json"
    );
    let preview_params = json!({"release_dir": path, "scope": "@acme"});
    let detail = json!({
        "document":"ability.json", "field":"/reach/app_commands/0", "reason":"duplicate_member"
    });
    write_command_package(&package, malformed);
    let refusal = served(&f, PREVIEW_RELEASE, preview_params.clone())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "manifest_invalid");
    assert_eq!(refusal.detail.as_ref(), Some(&detail));

    write_command_package(&package, valid);
    let preview = served(&f, PREVIEW_RELEASE, preview_params).await.unwrap();
    assert_eq!(
        preview["result"]["packages"][0]["ability"],
        json!({"app_commands":[{
            "platform":"macos", "app":"com.apple.mail", "command":"create_draft",
            "operation":"create", "outside":true, "label":"Create a draft email in Mail"
        }]})
    );
    let publish = json!({"release_dir": path, "scope": "@acme", "registry": REGISTRY,
        "request_key": "release-1", "release_digest": preview["result"]["release_digest"]});
    std::fs::write(package.join("ability.json"), malformed).unwrap();
    let unpinned = served(&f, PUBLISH_RELEASE, publish.clone())
        .await
        .unwrap_err();
    assert_eq!(unpinned.code, "files_mismatch");

    write_command_package(&package, malformed);
    let changed = served(&f, PUBLISH_RELEASE, publish).await.unwrap_err();
    assert_eq!(changed.code, "manifest_invalid");
    assert_eq!(changed.detail.as_ref(), Some(&detail));
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();

    crate::served_vectors::published_file(
        "catalog-release-v1",
        "app-commands.json",
        vec![
            serde_json::to_string_pretty(&preview).unwrap(),
            serde_json::to_string_pretty(&json!({"error":{
                "code": refusal.code, "message": refusal.message, "detail": refusal.detail
            }}))
            .unwrap(),
        ],
    );
}

fn write_command_package(package: &Path, ability: &[u8]) {
    let mut manifest: Value = serde_json::from_slice(include_bytes!(
        "../../../entorhinal-catalog/tests/vectors/app-commands-v1/valid-manifest-create/ck.json"
    ))
    .unwrap();
    let files = [
        (
            "GUIDE.md",
            b"Run demo_drafts to prepare a draft.\n".as_slice(),
        ),
        ("ability.json", ability),
        ("module.wasm", b"\0asm\x01\0\0\0"),
    ];
    manifest["files"] = json!(files.map(|(path, bytes)| json!({
        "path": path, "sha256": catalog::sha256_hex(bytes), "bytes": bytes.len()
    })));
    for (name, bytes) in files {
        std::fs::write(package.join(name), bytes).unwrap();
    }
    std::fs::write(package.join("ck.json"), manifest.to_string()).unwrap();
}

const VALID_CHANGELOG: &[u8] = b"## 1.0.0\n- Clarify the example instructions.\n";

#[tokio::test]
async fn catalog_publish_changelog_refusals_precede_confirmation_and_vault() {
    use catalog::changelog::CHANGELOG_FILE;

    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = path.join("package");
    std::fs::create_dir(&package).unwrap();
    let persona_body = |prompt| json!({"prompt":prompt,"capabilities":[],"skills":[],"flows":[]});
    for (name, kind, body, packages, files, code, field, reason) in [
        (
            "@example/persona-notes",
            "persona",
            persona_body("PROMPT.md"),
            json!({}),
            vec![
                (CHANGELOG_FILE, b"## 1.0.0\nUnexpected prose.\n".as_slice()),
                ("PROMPT.md", b"Read the example.\n"),
            ],
            "changelog_invalid",
            "2",
            Some("entry"),
        ),
        (
            "@example/persona-legacy",
            "persona",
            persona_body(CHANGELOG_FILE),
            json!({}),
            vec![(CHANGELOG_FILE, VALID_CHANGELOG)],
            "manifest_invalid",
            "body.prompt",
            None,
        ),
        (
            "@example/memory-profile-notes",
            "memory-profile",
            json!({"schema":"mc/memory-profile@1","role":"project","abstract":false,
                "extends":"@example/memory-base","serves":["@example/domain-project"]}),
            json!({"@example/memory-base":"^1"}),
            vec![(CHANGELOG_FILE, VALID_CHANGELOG)],
            "manifest_invalid",
            "requires.capabilities",
            None,
        ),
    ] {
        let manifest = json!({
            "schema":"ck-package/v1","name":name,"kind":kind,"version":"1.0.0",
            "summary":"Example package","license":"MIT","source":"https://example.invalid/",
            "requires":{"capabilities":[],"packages":packages},"body":body,
            "files":files.iter().map(|(path, bytes)| json!({
                "path":path,"sha256":catalog::sha256_hex(bytes),"bytes":bytes.len(),
            })).collect::<Vec<_>>(),
        });
        for (member, bytes) in &files {
            std::fs::write(package.join(member), bytes).unwrap();
        }
        std::fs::write(package.join("ck.json"), manifest.to_string()).unwrap();
        for (method, params) in [
            (
                PUBLISH,
                json!({"package_dir":package,"registry":REGISTRY,"scope":"@example"}),
            ),
            (PREVIEW_RELEASE, preview_params(&path)),
            (
                PUBLISH_RELEASE,
                json!({"release_dir":path,"registry":REGISTRY,"scope":"@example",
                "request_key":"invalid-changelog-release","release_digest":"0".repeat(64)}),
            ),
        ] {
            let error = served(&f, method, params).await.unwrap_err();
            assert_eq!(error.code, code, "{method} {name}: {error:?}");
            let detail = error.detail.expect("validation detail");
            assert_eq!(detail["field"], field, "{method} {name}: {detail}");
            assert_eq!(
                detail["reason"].as_str(),
                reason,
                "{method} {name}: {detail}"
            );
            assert!(f.prompt.calls.lock().unwrap().is_empty());
            assert!(f.vault.calls.lock().unwrap().is_empty());
            f.no_sign();
        }
        for (member, _) in files {
            std::fs::remove_file(package.join(member)).unwrap();
        }
    }
}

#[tokio::test]
async fn catalog_publish_changelog_valid_notes_are_uploaded() {
    use catalog::changelog::CHANGELOG_FILE;

    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let release_package = add_package(&path, "01", "@example/skill-notes");
    for package in [&f.package, &release_package] {
        std::fs::write(package.join(CHANGELOG_FILE), VALID_CHANGELOG).unwrap();
        let ck = package.join("ck.json");
        let mut manifest: Value = serde_json::from_slice(&std::fs::read(&ck).unwrap()).unwrap();
        manifest["files"].as_array_mut().unwrap().push(json!({
            "path":CHANGELOG_FILE,"sha256":catalog::sha256_hex(VALID_CHANGELOG),"bytes":VALID_CHANGELOG.len(),
        }));
        std::fs::write(ck, manifest.to_string()).unwrap();
    }

    let registry = f.registry(vec![Response::Success; 2]).await;
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    assert_eq!(
        preview["result"]["packages"][0]["name"],
        "@example/skill-notes"
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();

    let single = served(&f, PUBLISH, f.params()).await.unwrap();
    assert_eq!(single["result"]["record"]["name"], "@example/hello-skill");
    let published = served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap();
    assert_eq!(statuses(&published), ["published"]);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 2);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 2);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 2);
    for upload in uploads.iter() {
        let members = catalog::archive::read(&upload.body).unwrap();
        assert_eq!(members[CHANGELOG_FILE], VALID_CHANGELOG);
    }
}

#[tokio::test]
async fn catalog_publish_release_checks_ability_guide_and_namespace_before_vault() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = path.join("calendar");
    std::fs::create_dir(&package).unwrap();
    let write_ability = |namespace: Option<&str>, guide: &str| {
        let files = [
            ("calendar.wasm", b"\0asm\x01\0\0\0".as_slice()),
            ("ability.json", b"{}\n"),
            ("GUIDE.md", guide.as_bytes()),
        ];
        let mut manifest = json!({
            "schema":"ck-package/v1","name":"@example/ability-calendar","version":"1.0.0","kind":"ability",
            "summary":"Calendar","license":"MIT","source":"https://example.invalid/calendar",
            "requires":{"capabilities":[],"packages":{}},
            "files":files.map(|(path, bytes)| json!({"path":path,"sha256":catalog::sha256_hex(bytes),"bytes":bytes.len()})),
            "body":{
                "ability":{"module":"calendar.wasm","manifest":"ability.json","actions":{"reads":0,"acts":0},"platforms":["macos"]},
                "capability":{"tag":"ability:example.calendar/v1","title":"Calendar","summary":"Calendar","guide":"GUIDE.md"}
            }
        });
        if let Some(namespace) = namespace {
            manifest["body"]["ability"]["namespace"] = json!(namespace);
        }
        std::fs::write(package.join("ck.json"), manifest.to_string()).unwrap();
        for (file, bytes) in files {
            std::fs::write(package.join(file), bytes).unwrap();
        }
    };

    write_ability(None, "Use calendar.\n");
    let error = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap_err();
    assert_eq!(error.code, "manifest_invalid");
    assert_eq!(
        error.detail,
        Some(json!({"code":"manifest_invalid","field":"body.ability.namespace"}))
    );

    write_ability(Some("calendar"), "Use calendar.\n");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    write_ability(Some("calendar"), "Use Calendar.\n");
    for (method, params) in [
        (PREVIEW_RELEASE, preview_params(&path)),
        (PUBLISH_RELEASE, publish_params(&path, &preview)),
    ] {
        let error = served(&f, method, params).await.unwrap_err();
        assert_eq!(error.code, "manifest_invalid");
        assert_eq!(
            error.detail,
            Some(json!({"code":"manifest_invalid","field":"body.capability.guide"}))
        );
    }
    assert!(f.vault.calls.lock().unwrap().is_empty());
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn agent_plugins_publish_preview_and_release_refuse_before_signing() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = path.join("notes");
    std::fs::create_dir(&package).unwrap();
    let stage = |plugin: &Value, connector: bool| {
        let bytes = serde_json::to_vec(plugin).unwrap();
        let mut manifest = json!({
            "schema":"ck-package/v1","name":"@example/plugin-notes","version":"1.0.0","kind":"plugin",
            "summary":"Take notes.","license":"MIT","source":"https://example.invalid/notes",
            "requires":{"capabilities":[],"packages":{}},"body":{"skills":[],"flows":[]},
            "files":[{"path":"plugin.json","sha256":catalog::sha256_hex(&bytes),"bytes":bytes.len()}],
        });
        if connector {
            manifest["body"]["connector"] = json!({});
        }
        std::fs::write(package.join("plugin.json"), bytes).unwrap();
        std::fs::write(package.join("ck.json"), manifest.to_string()).unwrap();
    };
    let valid = json!({"$schema":"https://agent-plugins.org/schemas/1.1.0/plugin.schema.json","name":"notes"});
    stage(&valid, false);
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let mut invalid = valid.clone();
    invalid["name"] = json!("meeting-notes");
    for (plugin, connector, detail) in [
        (
            &invalid,
            false,
            json!({"document":"plugin.json","field":"/name","reason":"catalog_mismatch"}),
        ),
        (&valid, true, json!({"field":"body.connector"})),
    ] {
        stage(plugin, connector);
        for (method, params) in [
            (PREVIEW_RELEASE, preview_params(&path)),
            (PUBLISH_RELEASE, publish_params(&path, &preview)),
        ] {
            let error = served(&f, method, params).await.unwrap_err();
            assert_eq!(error.code, "manifest_invalid");
            assert_eq!(error.detail, Some(detail.clone()));
        }
    }
    assert!(f.vault.calls.lock().unwrap().is_empty());
    assert!(f.prompt.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn publish_skill_md_refusals_keep_document_field_and_reason() {
    let stage_skill = |dir: &Path, skill: &str| {
        let manifest_path = dir.join("ck.json");
        let mut manifest: Value =
            serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        for file in manifest["files"].as_array_mut().unwrap() {
            if file["path"] == "SKILL.md" {
                file["sha256"] = json!(catalog::sha256_hex(skill.as_bytes()));
                file["bytes"] = json!(skill.len());
            }
        }
        std::fs::write(dir.join("SKILL.md"), skill).unwrap();
        std::fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    };
    type SkillCase = (fn(&str) -> String, &'static str, &'static str);
    let cases: [SkillCase; 3] = [
        (
            |_| "# Missing front matter\n\nRead me.\n".to_string(),
            "",
            "front_matter_invalid",
        ),
        (
            |_| "---\nname: \"wrong-name\"\ndescription: \"Short.\"\n---\n\nRead me.\n".to_string(),
            "/name",
            "catalog_mismatch",
        ),
        (
            |name| {
                format!(
                    "---\nname: \"{name}\"\ndescription: \"{}\"\n---\n\nRead me.\n",
                    "a".repeat(1_025)
                )
            },
            "/description",
            "length_out_of_range",
        ),
    ];
    for (skill_md, field, reason) in cases {
        let expected_detail = json!({"document":"SKILL.md","field":field,"reason":reason});
        let f = Fixture::new(FakeVault::new(), Ok(()));

        // Single `catalog.publish` checks SKILL.md before the prompt or vault.
        stage_skill(&f.package, &skill_md("hello-skill"));
        let error = served(&f, PUBLISH, f.params()).await.unwrap_err();
        assert_eq!(error.code, "manifest_invalid", "catalog.publish {field}");
        assert_eq!(
            error.detail.as_ref(),
            Some(&expected_detail),
            "catalog.publish {field}"
        );

        let path = release(&f);
        let package_dir = add_package(&path, "01", "@example/skill-alpha");
        stage_skill(&package_dir, &skill_md("alpha"));

        let error = served(&f, PREVIEW_RELEASE, preview_params(&path))
            .await
            .unwrap_err();
        assert_eq!(error.code, "manifest_invalid", "preview_release {field}");
        assert_eq!(
            error.detail.as_ref(),
            Some(&expected_detail),
            "preview_release {field}"
        );

        let publish = json!({"release_dir": path, "scope": "@example", "registry": REGISTRY,
            "request_key": "release-skill-md", "release_digest": "0".repeat(64)});
        let error = served(&f, PUBLISH_RELEASE, publish).await.unwrap_err();
        assert_eq!(error.code, "manifest_invalid", "publish_release {field}");
        assert_eq!(
            error.detail.as_ref(),
            Some(&expected_detail),
            "publish_release {field}"
        );

        assert!(f.prompt.calls.lock().unwrap().is_empty());
        assert!(f.vault.calls.lock().unwrap().is_empty());
        f.no_sign();
    }
}

#[tokio::test]
async fn catalog_publish_release_missing_registered_key_refuses_before_prompt_or_upload() {
    let mut f = Fixture::new(
        FakeVault {
            credential_ids: vec![],
            ..FakeVault::new()
        },
        Ok(()),
    );
    let registry = f.registry(vec![]).await;
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    add_package(&path, "02", "@example/skill-bravo");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let error = served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap_err();
    assert_eq!(error.code, "publisher_key_missing");
    assert!(error
        .message
        .contains("ck account publisher-key --scope example"));
    assert_eq!(
        *f.vault.calls.lock().unwrap(),
        [("public_key", EXAMPLE_CREDENTIAL_ID.to_owned())]
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(registry.uploads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_publish_release_missing_key_on_second_sign_prevents_every_upload() {
    let mut f = Fixture::new(
        FakeVault {
            missing_sign_attempt: Some(2),
            ..FakeVault::new()
        },
        Ok(()),
    );
    let registry = f.registry(vec![]).await;
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    add_package(&path, "02", "@example/skill-bravo");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let error = served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap_err();
    assert_eq!(error.code, "publisher_key_missing");
    assert!(error
        .message
        .contains("ck account publisher-key --scope example"));
    assert_eq!(
        *f.vault.calls.lock().unwrap(),
        [
            ("public_key", EXAMPLE_CREDENTIAL_ID.to_owned()),
            ("sign", EXAMPLE_CREDENTIAL_ID.to_owned()),
            ("sign", EXAMPLE_CREDENTIAL_ID.to_owned()),
        ]
    );
    assert_eq!(f.vault.audited.lock().unwrap().len(), 1);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert!(registry.uploads.lock().unwrap().is_empty());
}

fn add_persona_package(path: &Path) -> PathBuf {
    let package = path.join("persona-triage");
    std::fs::create_dir(&package).unwrap();
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/prefrontal-persona-release-folder-v1/1.0.0/persona-triage");
    for name in ["ck.json", "PROMPT.md"] {
        std::fs::copy(source.join(name), package.join(name)).unwrap();
    }
    package
}

#[tokio::test]
async fn publish_release_persona_folder_served_vectors() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = add_persona_package(&path);

    let params = json!({"release_dir": path, "scope": "@fixture"});
    let preview = served(&f, PREVIEW_RELEASE, params).await.unwrap();
    let entries = preview["result"]["packages"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["name"], "@fixture/persona-triage");
    assert_eq!(entries[0]["version"], "1.0.0");
    assert_eq!(entries[0]["kind"], "persona");
    assert_eq!(
        entries[0]["archive_sha256"],
        "899e8612a28c2f3497687884ff129b2cabf5bb0d80e308988732b5f354fd2020"
    );
    assert_eq!(
        preview["result"]["release_digest"],
        "599a1a74a8db7dbbf08844988f680ce737e73b6d1dccf8bef7069ca95eda9970"
    );
    crate::served_vectors::published_file(
        RELEASE_VECTORS,
        "preview-persona.json",
        vec![serde_json::to_string_pretty(&preview).unwrap()],
    );

    let error = served(
        &f,
        PREVIEW_RELEASE,
        json!({"release_dir": package, "scope": "@fixture"}),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.message,
        "release entries must be package folders: \"PROMPT.md\""
    );
    let refusal = crate::served_vectors::refusal(error.into_outcome());
    crate::served_vectors::published_file(
        RELEASE_VECTORS,
        "preview-package-folder-refused.json",
        vec![serde_json::to_string_pretty(&refusal).unwrap()],
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();
}

fn persona_expect_params(path: &Path, package: &Path) -> Value {
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(package.join("ck.json")).unwrap()).unwrap();
    let prompt = std::fs::read(package.join("PROMPT.md")).unwrap();
    json!({"release_dir": path, "scope": "@fixture", "expect": {"files": [
        {"path": "ck.json", "json": manifest},
        {"path": "PROMPT.md", "sha256": catalog::sha256_hex(&prompt)},
    ]}})
}

fn assert_stale_files(error: HandlerError, path: &str, reason: &str) -> Value {
    let refusal = crate::served_vectors::refusal(error.into_outcome());
    assert_eq!(
        refusal,
        json!({"code": "operator_approval_stale",
            "message": "the release files differ from the reviewed files",
            "detail": {"path": path, "reason": reason}})
    );
    refusal
}

#[tokio::test]
async fn catalog_preview_release_expect_served_vectors() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = add_persona_package(&path);
    let params = persona_expect_params(&path, &package);
    let record = |case, request, reply: &Value| {
        crate::served_vectors::published_file(
            RELEASE_VECTORS,
            &format!("preview-expect-{case}.json"),
            vec![release_record(
                "direct",
                case,
                PREVIEW_RELEASE,
                request,
                reply,
            )],
        );
    };

    let reply = served(&f, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
    let mut expected = served(
        &f,
        PREVIEW_RELEASE,
        json!({"release_dir": path, "scope": "@fixture"}),
    )
    .await
    .unwrap();
    assert!(expected["result"].get("expect_matched").is_none());
    expected["result"]["expect_matched"] = json!(true);
    assert_eq!(reply, expected);
    record("match", params.clone(), &reply);

    let prompt = package.join("PROMPT.md");
    let original = std::fs::read(&prompt).unwrap();
    std::fs::write(&prompt, "Changed prompt.\n").unwrap();
    let error = served(&f, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap_err();
    record(
        "changed-prompt",
        params.clone(),
        &assert_stale_files(error, "PROMPT.md", "changed"),
    );
    std::fs::write(&prompt, original).unwrap();

    let mut changed_setting = params.clone();
    changed_setting["expect"]["files"][0]["json"]["title"] = json!("Review");
    let error = served(&f, PREVIEW_RELEASE, changed_setting.clone())
        .await
        .unwrap_err();
    record(
        "changed-setting",
        changed_setting,
        &assert_stale_files(error, "ck.json", "changed"),
    );

    let extra = package.join("EXTRA.md");
    std::fs::write(&extra, "An unreviewed file.\n").unwrap();
    let error = served(&f, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap_err();
    record(
        "extra-file",
        params.clone(),
        &assert_stale_files(error, "EXTRA.md", "extra"),
    );
    std::fs::remove_file(extra).unwrap();

    let manifest = package.join("ck.json");
    let original = std::fs::read_to_string(&manifest).unwrap();
    let duplicate = format!("{{\"title\":\"Triage\",{}", &original[1..]);
    std::fs::write(&manifest, duplicate).unwrap();
    let error = served(&f, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap_err();
    record(
        "duplicate-key",
        params,
        &assert_stale_files(error, "ck.json", "changed"),
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();
}

#[tokio::test]
async fn catalog_preview_release_expect_rejects_bad_params() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = add_persona_package(&path);
    let params = persona_expect_params(&path, &package);
    let hash = "0".repeat(64);
    for expect in [
        Value::Null,
        json!({}),
        json!({"files": [{"path": "ck.json", "json": null}], "unknown": true}),
        json!({"files": []}),
        json!({"files": (0..65).map(|i| json!({"path": format!("file-{i}"), "json": null})).collect::<Vec<_>>()}),
        json!({"files": [{"path": "ck.json"}]}),
        json!({"files": [{"path": "ck.json", "sha256": hash, "json": null}]}),
        json!({"files": [{"path": "ck.json", "sha256": null}]}),
        json!({"files": [{"path": "ck.json", "json": null, "unknown": true}]}),
        json!({"files": [{"path": "ck.json", "sha256": hash, "unknown": true}]}),
        json!({"files": [{"path": "ck.json", "sha256": "0".repeat(63)}]}),
        json!({"files": [{"path": "ck.json", "sha256": "A".repeat(64)}]}),
        json!({"files": [{"path": "../ck.json", "json": null}]}),
        json!({"files": [{"path": "sub\\ck.json", "json": null}]}),
        json!({"files": [{"path": "a".repeat(101), "json": null}]}),
        json!({"files": [{"path": "ck.json", "json": null}, {"path": "ck.json", "sha256": hash}]}),
    ] {
        let mut bad = params.clone();
        bad["expect"] = expect.clone();
        let error = served(&f, PREVIEW_RELEASE, bad).await.unwrap_err();
        assert_eq!(error.code, "invalid_params", "{expect}");
    }

    let other = path.join("other-package");
    std::fs::create_dir(&other).unwrap();
    let multi = served(&f, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap_err();
    let mut wrong_level = params.clone();
    wrong_level["release_dir"] = json!(package);
    let with_files_only = served(&f, PREVIEW_RELEASE, wrong_level).await.unwrap_err();
    std::fs::remove_dir(&other).unwrap();
    std::fs::remove_dir_all(&package).unwrap();
    let empty = served(&f, PREVIEW_RELEASE, params).await.unwrap_err();
    for error in [multi, with_files_only, empty] {
        assert_eq!(error.code, "invalid_params");
        assert_eq!(
            error.message,
            "expect needs a release with exactly one package"
        );
    }
}

#[tokio::test]
async fn catalog_preview_release_expect_checks_paths_and_json_on_paired_routes() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    let package = add_persona_package(&path);
    let params = persona_expect_params(&path, &package);
    bind_device(
        &f,
        DEVICE,
        crate::tests::reserved("callosum"),
        crate::tests::app_stamp(),
    )
    .await;
    let direct = served(&f, PREVIEW_RELEASE, params.clone()).await.unwrap();
    let paired = served_on(&f, DEVICE, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&paired).unwrap(),
        serde_json::to_vec(&direct).unwrap()
    );
    crate::served_vectors::published_file(
        RELEASE_VECTORS,
        "preview-expect-match-paired-desktop.json",
        vec![release_record(
            "paired-desktop",
            "match",
            PREVIEW_RELEASE,
            params.clone(),
            &paired,
        )],
    );
    let manifest = package.join("ck.json");
    let original = std::fs::read_to_string(&manifest).unwrap();
    let reordered = original.replace(",\"title\":\"Triage\"", "");
    std::fs::write(
        &manifest,
        format!("{{\n\"title\":\"Triage\",{}", &reordered[1..]),
    )
    .unwrap();

    let phone = (DEVICE.0 + 1, DEVICE.1);
    let mut reversed = params.clone();
    reversed["expect"]["files"]
        .as_array_mut()
        .unwrap()
        .reverse();
    bind_device(
        &f,
        phone,
        crate::tests::reserved("callosum"),
        crate::tests::phone_stamp(None),
    )
    .await;
    for route in [DEVICE, phone] {
        let result = served_on(&f, route, PREVIEW_RELEASE, reversed.clone())
            .await
            .unwrap();
        assert_eq!(result["result"]["expect_matched"], true);
    }

    let prompt = package.join("PROMPT.md");
    for (text, json) in [
        ("[1,2]", json!([2, 1])),
        ("1.5", json!(1.5)),
        ("broken", Value::Null),
    ] {
        std::fs::write(&prompt, text).unwrap();
        let mut changed = params.clone();
        changed["expect"]["files"][1] = json!({"path": "PROMPT.md", "json": json});
        let error = served(&f, PREVIEW_RELEASE, changed).await.unwrap_err();
        assert_stale_files(error, "PROMPT.md", "changed");
    }

    std::fs::remove_file(manifest).unwrap();
    let error = served(&f, PREVIEW_RELEASE, params.clone())
        .await
        .unwrap_err();
    // The changed prompt sorts before the missing manifest, even though ck.json
    // is first in both the request and a valid archive.
    assert_stale_files(error, "PROMPT.md", "changed");
    std::fs::remove_file(prompt).unwrap();
    std::fs::write(package.join("a-extra.md"), "extra").unwrap();
    let error = served(&f, PREVIEW_RELEASE, params).await.unwrap_err();
    assert_stale_files(error, "PROMPT.md", "missing");
}

#[tokio::test]
async fn publish_release_partial_upload_resumes_and_records_served_vectors() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![
        Response::Success,
        Response::Refused(json!({"error":{"code":"storage_limit","message":"registry storage limit", "detail":{"field":"archive"}}}).to_string()),
        Response::AlreadyPublished,
        Response::Success,
    ]).await;
    let path = release(&f);
    add_package(&path, "01-last", "@example/skill-zulu");
    add_package(&path, "02-first", "@example/skill-alpha");
    add_package(&path, "03-middle", "@example/skill-bravo");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let entries = preview["result"]["packages"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    let names = [
        "@example/skill-alpha",
        "@example/skill-bravo",
        "@example/skill-zulu",
    ];
    let canonical = entries
        .iter()
        .zip(names)
        .map(|(entry, name)| {
            assert_eq!(entry["name"], name);
            assert_eq!(entry["version"], "1.0.0");
            assert_eq!(entry["kind"], "skill");
            format!(
                r#"{{"archive_sha256":{},"kind":"skill","name":"{name}","version":"1.0.0"}}"#,
                entry["archive_sha256"]
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(
        preview["result"]["release_digest"],
        catalog::sha256_hex(format!("[{canonical}]").as_bytes())
    );
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();

    let params = publish_params(&path, &preview);
    let first = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(
        statuses(&first),
        ["published", "refused", "already_published"]
    );
    assert_eq!(
        first["result"]["packages"][1],
        json!({
            "name": "@example/skill-bravo", "version":"1.0.0", "status":"refused",
            "code":"storage_limit", "field":"archive", "message":"registry storage limit; repeat the identical publish to retry"
        })
    );
    assert_eq!(
        f.prompt.calls.lock().unwrap().as_slice(),
        [(
            ROUTE,
            format!(
                "Publish 3 packages to @example: skill-alpha 1.0.0, skill-bravo 1.0.0, skill-zulu 1.0.0; release SHA256 {}",
                preview["result"]["release_digest"].as_str().unwrap(),
            )
        )]
    );
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(registry.uploads.lock().unwrap().len(), 3);
    assert!(registry.lookups.lock().unwrap().is_empty());

    f.handler.catalog_publish = Publisher {
        vault: Some(f.vault.resolver()),
        client: f.handler.catalog_publish.client.clone(),
        ..Default::default()
    };
    let repeat = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(
        statuses(&repeat),
        ["published", "published", "already_published"]
    );
    let final_repeat = served(&f, PUBLISH_RELEASE, params).await.unwrap();
    assert_eq!(repeat, final_repeat);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 4);
    for (upload, entry) in uploads.iter().zip(entries) {
        assert_eq!(entry["archive_sha256"], catalog::sha256_hex(&upload.body));
    }
    assert_eq!(uploads[1], uploads[3]);

    crate::served_vectors::published_file(
        "catalog-release-v1",
        "preview.json",
        vec![serde_json::to_string_pretty(&preview).unwrap()],
    );
    crate::served_vectors::published_file(
        "catalog-release-v1",
        "publish.json",
        vec![
            serde_json::to_string_pretty(&first).unwrap(),
            serde_json::to_string_pretty(&repeat).unwrap(),
        ],
    );
}

#[tokio::test]
async fn publish_release_outcome_samples_refused() {
    let version_message = "This version already exists.";
    let version_detail = json!({"field": "version", "version": "1.0.0"});
    let kind_message = "The skill kind is retired, and a skill is now named by its GitHub repository, commit and content hash.";
    let kind_detail = json!({"field": "kind", "kind": "skill"});
    let mut records = Vec::new();
    for (code, message, detail, response) in [
        (
            "version_exists",
            version_message,
            &version_detail,
            Response::Conflict(
                json!({"error":{"code":"version_exists","message":version_message,"detail":version_detail}})
                    .to_string(),
            ),
        ),
        (
            "kind_retired",
            kind_message,
            &kind_detail,
            Response::Refused(
                json!({"error":{"code":"kind_retired","message":kind_message,"detail":kind_detail}})
                    .to_string(),
            ),
        ),
    ] {
        let mut f = Fixture::new(FakeVault::new(), Ok(()));
        let registry = f.registry(vec![Response::Success, response]).await;
        let params = two_package_desktop_publish_params(&f).await;
        let reply = served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone())
            .await
            .unwrap();
        assert_eq!(registry.uploads.lock().unwrap().len(), 2);
        assert_eq!(
            reply["result"]["packages"],
            json!([
                {"name":"@example/skill-alpha","version":"1.0.0","status":"published"},
                {"name":"@example/skill-bravo","version":"1.0.0","status":"refused",
                    "code":code,"field":detail["field"],"message":message,"detail":detail},
            ])
        );
        records.push(release_record(
            "paired-desktop",
            code,
            PUBLISH_RELEASE,
            params,
            &reply,
        ));
    }
    crate::served_vectors::published_file(RELEASE_VECTORS, "publish-refused.json", records);
}

#[tokio::test]
async fn publish_release_outcome_samples_timeout() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let (hold, mut held) = tokio::sync::mpsc::channel(1);
    let registry = f
        .registry(vec![
            Response::Success,
            Response::Hold(hold),
            Response::AlreadyPublished,
        ])
        .await;
    let params = two_package_desktop_publish_params(&f).await;
    let first = {
        let mut publish = std::pin::pin!(served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone()));
        let socket = tokio::select! {
            socket = held.recv() => socket.unwrap(),
            reply = &mut publish => panic!("expected a held upload before the reply: {reply:?}"),
        };
        // Freeze only after the registry has read the PUT, so the virtual
        // deadline cannot expire while loopback I/O is still in flight.
        tokio::time::pause();
        tokio::time::advance(crate::catalog_network::Limits::MODULE.archive_timeout).await;
        let first = publish.await.unwrap();
        tokio::time::resume();
        drop(socket);
        first
    };
    assert_eq!(registry.uploads.lock().unwrap().len(), 2);
    assert_eq!(
        first["result"]["packages"],
        json!([
            {"name":"@example/skill-alpha","version":"1.0.0","status":"published"},
            {"name":"@example/skill-bravo","version":"1.0.0","status":"refused",
                "code":"registry_timeout",
                "message":"publish outcome unknown: request timed out; repeat the identical publish to retry"},
        ])
    );

    f.handler.catalog_publish = Publisher {
        vault: Some(f.vault.resolver()),
        client: f.handler.catalog_publish.client.clone(),
        ..Default::default()
    };
    let retry = served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone())
        .await
        .unwrap();
    assert_eq!(
        retry["result"]["packages"],
        json!([
            {"name":"@example/skill-alpha","version":"1.0.0","status":"published"},
            {"name":"@example/skill-bravo","version":"1.0.0","status":"already_published"},
        ])
    );
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 2);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 3);
    assert_eq!(
        uploads[0].path,
        "PUT /v1/packages/example/skill-alpha/1.0.0 HTTP/1.1"
    );
    assert_eq!(
        uploads[1].path,
        "PUT /v1/packages/example/skill-bravo/1.0.0 HTTP/1.1"
    );
    assert_eq!(uploads[1], uploads[2]);

    crate::served_vectors::published_file(
        RELEASE_VECTORS,
        "publish-timeout.json",
        vec![
            release_record(
                "paired-desktop",
                "timeout",
                PUBLISH_RELEASE,
                params.clone(),
                &first,
            ),
            release_record(
                "paired-desktop",
                "retry-after-timeout",
                PUBLISH_RELEASE,
                params,
                &retry,
            ),
        ],
    );
}

async fn two_package_desktop_publish_params(f: &Fixture) -> Value {
    f.handler.health.origin.set_daemon(Some(MACHINE.into()));
    let path = release(f);
    add_package(&path, "01", "@example/skill-alpha");
    add_package(&path, "02", "@example/skill-bravo");
    bind_device(
        f,
        DEVICE,
        crate::tests::reserved("callosum"),
        crate::tests::app_stamp(),
    )
    .await;
    let preview = served_on(f, DEVICE, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    publish_params(&path, &preview)
}

#[tokio::test]
async fn publish_release_kind_retired_reports_detail_and_writes_nothing() {
    // Same recorded 422 body as the single-publish test: the registry owns
    // the retired-kind switch, so the release reports the code with its full
    // detail and writes no completion for the refused package.
    let body = r#"{"error":{"code":"kind_retired","message":"The skill kind is retired, and a skill is now named by its GitHub repository, commit and content hash.","detail":{"field":"kind","kind":"skill"}}}"#;
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![Response::Refused(body.to_string()), Response::Success])
        .await;
    let path = release(&f);
    add_package(&path, "01", "@example/skill-hello");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let params = publish_params(&path, &preview);
    let first = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(statuses(&first), ["refused"]);
    assert_eq!(
        first["result"]["packages"][0],
        json!({
            "name": "@example/skill-hello", "version": "1.0.0", "status": "refused",
            "code": "kind_retired", "field": "kind",
            "detail": {"field": "kind", "kind": "skill"},
            "message": "The skill kind is retired, and a skill is now named by its GitHub repository, commit and content hash.",
        })
    );
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
    // Nothing was recorded as completed, so the identical retry re-uploads.
    let second = served(&f, PUBLISH_RELEASE, params).await.unwrap();
    assert_eq!(statuses(&second), ["published"]);
    assert_eq!(registry.uploads.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn publish_release_stops_at_rate_limit_and_resumes_without_prompt() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry(vec![
            Response::Success,
            Response::RateLimited {
                retry_after: Some("45"),
                body: "too many requests",
            },
            Response::Success,
            Response::Success,
        ])
        .await;
    let path = release(&f);
    for name in ["skill-alpha", "skill-bravo", "skill-charlie"] {
        add_package(&path, name, &format!("@example/{name}"));
    }
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let params = publish_params(&path, &preview);

    let first = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(statuses(&first), ["published", "refused"]);
    assert_eq!(
        first["result"]["packages"][0]["name"],
        "@example/skill-alpha"
    );
    let refused = &first["result"]["packages"][1];
    assert_eq!(refused["name"], "@example/skill-bravo");
    assert_eq!(refused["code"], "rate_limited");
    assert_eq!(refused["detail"], json!({"retry_after_seconds": 45}));
    assert_eq!(registry.uploads.lock().unwrap().len(), 2);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 3);
    assert!(f.handler.confirmation_slot.lock().unwrap().is_none());
    assert!(f.handler.catalog_publish.serial.try_lock().is_ok());

    let second = served(&f, PUBLISH_RELEASE, params).await.unwrap();
    assert_eq!(statuses(&second), ["published"; 3]);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 3);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 4);
    for (upload, name) in
        uploads
            .iter()
            .zip(["skill-alpha", "skill-bravo", "skill-bravo", "skill-charlie"])
    {
        assert_eq!(
            upload.path,
            format!("PUT /v1/packages/example/{name}/1.0.0 HTTP/1.1")
        );
    }
    assert_eq!(uploads[1], uploads[2]);
}

#[tokio::test]
async fn publish_release_rate_limit_without_retry_after_omits_detail() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let _registry = f
        .registry(vec![Response::RateLimited {
            retry_after: None,
            body: r#"{"error":{"code":"rate_limited","message":"slow down"}}"#,
        }])
        .await;
    let path = release(&f);
    add_package(&path, "only", "@example/skill-only");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let reply = served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap();
    let refused = &reply["result"]["packages"][0];
    assert_eq!(refused["status"], "refused");
    assert_eq!(refused["code"], "rate_limited");
    assert!(refused.get("detail").is_none());
}

#[tokio::test]
async fn publish_release_shortens_32_package_summary_and_keeps_digest_and_device() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    f.handler.health.origin.set_daemon(Some(MACHINE.into()));
    let registry = f.registry(vec![Response::Success; 32]).await;
    let path = release(&f);
    for index in 0..32 {
        let name = format!("skill-{index:02}");
        add_package(&path, &name, &format!("@example/{name}"));
    }
    bind_device(
        &f,
        DEVICE,
        crate::tests::reserved("callosum"),
        crate::tests::app_stamp(),
    )
    .await;

    let preview = served_on(&f, DEVICE, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let published = served_on(&f, DEVICE, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap();
    assert_eq!(statuses(&published), ["published"; 32]);
    assert_eq!(registry.uploads.lock().unwrap().len(), 32);
    let digest = preview["result"]["release_digest"].as_str().unwrap();
    assert_eq!(f.prompt.calls.lock().unwrap().as_slice(), [(
        DEVICE,
        format!(
            "Publish 32 packages to @example: skill-00 1.0.0 … and 31 more; release SHA256 {digest}; on ‹computer a1b2c3d4›, asked from ‹Paired device›"
        ),
    )]);
}

#[tokio::test]
async fn publish_release_only_refuses_if_heading_digest_and_suffix_do_not_fit() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    f.handler.health.origin.set_daemon(Some(MACHINE.into()));
    let registry = f.registry(vec![Response::Success; 2]).await;
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    add_package(&path, "02", "@example/skill-bravo");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let digest = preview["result"]["release_digest"].as_str().unwrap();
    let heading_with_digest = format!("Publish 2 packages to @example; release SHA256 {digest}");
    let empty_label = format!("{heading_with_digest}; on ‹computer a1b2c3d4›, asked from ‹›");
    let device_name = "x".repeat(200 - empty_label.chars().count());
    let stamp = |peer_name| {
        let mut stamp = crate::tests::app_stamp();
        stamp.attributes.federated.as_mut().unwrap().peer_name = peer_name;
        stamp
    };
    let principal = crate::tests::reserved("callosum");
    bind_device(
        &f,
        DEVICE,
        principal.clone(),
        stamp(format!("{device_name}x")),
    )
    .await;
    let params = publish_params(&path, &preview);
    let error = served_on(&f, DEVICE, PUBLISH_RELEASE, params.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, "operator_summary_too_long");
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(registry.uploads.lock().unwrap().is_empty());
    f.no_sign();

    bind_device(&f, DEVICE, principal, stamp(device_name.clone())).await;
    let published = served_on(&f, DEVICE, PUBLISH_RELEASE, params)
        .await
        .unwrap();
    assert_eq!(statuses(&published), ["published"; 2]);
    assert_eq!(
        f.prompt.calls.lock().unwrap().as_slice(),
        [(
            DEVICE,
            format!("{heading_with_digest}; on ‹computer a1b2c3d4›, asked from ‹{device_name}›"),
        )]
    );
}

#[tokio::test]
async fn publish_release_stale_digest_refuses_before_prompt_or_vault() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![]).await;
    let path = release(&f);
    add_package(&path, "initial", "@example/skill-initial");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    add_package(&path, "new", "@example/skill-new");
    let error = served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap_err();
    assert_eq!(error.code, "operator_approval_stale");
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(registry.uploads.lock().unwrap().is_empty());
    f.no_sign();
}

#[tokio::test]
async fn publish_release_decline_never_signs_uploads_or_authorizes_retry() {
    let mut f = Fixture::new(FakeVault::new(), Err(OperatorConfirmError::Declined));
    let registry = f.registry(vec![]).await;
    let path = release(&f);
    add_package(&path, "one", "@example/skill-one");
    add_package(&path, "two", "@example/skill-two");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
                .await
                .unwrap_err()
                .code,
            "operator_declined"
        );
    }
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 2);
    assert!(registry.uploads.lock().unwrap().is_empty());
    f.no_sign();
}

#[tokio::test]
async fn publish_release_interrupted_signing_requires_new_presence_for_missing_signatures() {
    use crate::{ModuleHandler, RouteHandle};

    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    f.vault.pause_after_first.store(true, Ordering::SeqCst);
    let registry = f.registry(vec![Response::Success; 3]).await;
    let path = release(&f);
    for (subfolder, name) in [
        ("a", "skill-alpha"),
        ("b", "skill-bravo"),
        ("c", "skill-charlie"),
    ] {
        add_package(&path, subfolder, &format!("@example/{name}"));
    }
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let params = publish_params(&path, &preview);
    let first = served(&f, PUBLISH_RELEASE, params.clone());
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("expected signing to pause, got {result:?}"),
        () = f.vault.paused.notified() => {},
    }
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
    assert!(registry.uploads.lock().unwrap().is_empty());
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    f.handler
        .on_route_gone(&RouteHandle::detached(ROUTE.0, ROUTE.1))
        .await;
    assert_eq!(first.await.unwrap_err().code, "operator_declined");
    f.handler.route_admissions().insert(
        ROUTE,
        RouteAdmission::from_bind(Some(Principal::Direct), None),
    );

    let reply = served(&f, PUBLISH_RELEASE, params).await.unwrap();
    assert_eq!(statuses(&reply), ["published"; 3]);
    let calls = f.prompt.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 3);
    let audit = f.vault.audited.lock().unwrap();
    for (input, package) in audit
        .iter()
        .zip(preview["result"]["packages"].as_array().unwrap())
    {
        assert!(std::str::from_utf8(input)
            .unwrap()
            .contains(package["name"].as_str().unwrap()));
    }
}

#[tokio::test]
async fn publish_release_rejects_stray_and_duplicate_entries_and_names_invalid_subfolder() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    add_package(&path, "valid", "@example/skill-same");
    let stray = path.join("stray.txt");
    std::fs::write(&stray, "not a package directory").unwrap();
    let e = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap_err();
    assert_eq!(e.code, "invalid_params");
    assert!(e.message.contains("stray.txt"));
    std::fs::remove_file(stray).unwrap();

    let duplicate = add_package(&path, "second", "@example/skill-same");
    let e = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap_err();
    assert_eq!(e.code, "invalid_params");
    assert!(e
        .message
        .contains("duplicate package name @example/skill-same"));
    std::fs::remove_dir_all(duplicate).unwrap();

    let bad = add_package(&path, "broken-folder", "@example/skill-broken");
    std::fs::write(bad.join("unchecked"), "not listed in the manifest").unwrap();
    let e = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap_err();
    assert_eq!(e.code, "files_mismatch");
    assert!(e.message.contains("broken-folder"));
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();
}

#[tokio::test]
async fn publish_release_rejects_more_than_512_subfolders() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    let path = release(&f);
    for i in 0..512 {
        let name = format!("skill-{i:03}");
        add_package(&path, &name, &format!("@example/{name}"));
    }
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    assert_eq!(preview["result"]["packages"].as_array().unwrap().len(), 512);
    std::fs::create_dir(path.join("one-too-many")).unwrap();
    let e = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap_err();
    assert_eq!(e.code, "invalid_params");
    assert_eq!(e.message, "a release may contain at most 512 packages");
}

#[tokio::test]
async fn publish_release_refuses_request_key_with_different_directory() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry(vec![Response::Success]).await;
    let path = release(&f);
    add_package(&path, "one", "@example/skill-one");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let params = publish_params(&path, &preview);
    served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();

    let moved = path.with_file_name("moved-release");
    std::fs::rename(path, &moved).unwrap();
    let mut wrong_scope = params.clone();
    wrong_scope["scope"] = json!("@wrong-scope");
    assert_eq!(
        served(&f, PUBLISH_RELEASE, wrong_scope)
            .await
            .unwrap_err()
            .code,
        "request_key_conflict"
    );

    let mut changed = params;
    changed["release_dir"] = json!(moved);
    assert_eq!(
        served(&f, PUBLISH_RELEASE, changed).await.unwrap_err().code,
        "request_key_conflict"
    );
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn publish_release_both_methods_refuse_unverified_and_flow_routes() {
    let f = Fixture::new(FakeVault::new(), Ok(()));
    for method in [PREVIEW_RELEASE, PUBLISH_RELEASE] {
        f.handler.route_admissions().insert(
            ROUTE,
            RouteAdmission::from_bind(Some(Principal::Unverified), None),
        );
        assert_eq!(
            served(&f, method, json!({})).await.unwrap_err().code,
            "write_not_permitted"
        );
        f.handler.route_admissions().insert(
            ROUTE,
            RouteAdmission::from_bind(Some(Principal::Direct), Some(&flow_stamp(Some("flow_1")))),
        );
        assert_eq!(
            served(&f, method, json!({})).await.unwrap_err().code,
            "flow_scope_not_admitted"
        );
    }
}

#[tokio::test]
async fn publish_release_checks_kind_prefix_for_new_names_before_prompt_or_vault() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry_with_lookup(vec![], Lookup::Missing).await;
    let path = release(&f);
    add_package(&path, "valid", "@example/skill-one");
    add_package(&path, "wrong-kind", "@example/plugin-one");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let error = served(&f, PUBLISH_RELEASE, publish_params(&path, &preview))
        .await
        .unwrap_err();
    assert_eq!(error.code, "name_kind_mismatch");
    assert_eq!(error.detail.unwrap()["field"], "name");
    assert!(error.message.contains("wrong-kind"));
    assert_eq!(
        *registry.lookups.lock().unwrap(),
        ["/v1/packages/example/plugin-one"]
    );
    assert!(registry.uploads.lock().unwrap().is_empty());
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();
}

#[tokio::test]
async fn publish_single_checks_kind_prefix_for_new_names_only() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f.registry_with_lookup(vec![], Lookup::Missing).await;
    let e = f.call().await.unwrap_err();
    assert_eq!(e.code, "name_kind_mismatch");
    assert_eq!(e.detail.unwrap()["field"], "name");
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    assert!(registry.uploads.lock().unwrap().is_empty());
    f.no_sign();

    let path = release(&f);
    let package_dir = add_package(&path, "legacy", "@cortexkit/mutation-proof");
    let existing = f
        .registry_with_lookup(vec![Response::Success], Lookup::Existing)
        .await;
    let reply = served(
        &f,
        PUBLISH,
        json!({"package_dir": package_dir, "registry": REGISTRY,"scope":"@cortexkit"}),
    )
    .await
    .unwrap();
    assert_eq!(
        reply["result"]["record"]["name"],
        "@cortexkit/mutation-proof"
    );
    assert_eq!(
        *existing.lookups.lock().unwrap(),
        ["/v1/packages/cortexkit/mutation-proof"]
    );
    assert_eq!(existing.uploads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn publish_single_defers_prefix_rule_when_versions_read_is_unavailable() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let registry = f
        .registry_with_lookup(vec![Response::Success], Lookup::Unavailable)
        .await;
    f.call().await.unwrap();
    assert_eq!(
        *registry.lookups.lock().unwrap(),
        ["/v1/packages/example/hello-skill"]
    );
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn publish_release_after_key_replacement_prompts_and_resigns() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let key_not_valid =
        r#"{"error":{"code":"key_not_valid","message":"publisher key is no longer active"}}"#;
    let registry = f
        .registry(vec![
            Response::Success,
            Response::Refused(key_not_valid.to_string()),
            Response::Unavailable,
            Response::Success,
        ])
        .await;
    let path = release(&f);
    add_package(&path, "01", "@example/skill-alpha");
    add_package(&path, "02", "@example/skill-bravo");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let params = publish_params(&path, &preview);

    let first = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(statuses(&first), ["published", "refused"]);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 2);

    // Rotate the publisher key in the vault and retry the identical release.
    let mut replaced = FakeVault::new();
    replaced.key = SigningKey::from_bytes(&[9; 32]);
    let replaced = Arc::new(replaced);
    f.handler.catalog_publish = Publisher {
        vault: Some(replaced.resolver()),
        client: f.handler.catalog_publish.client.clone(),
        ..Default::default()
    };

    // Uncompleted package must prompt fresh and re-sign with the new key,
    // leaving the already-published package untouched.
    let second = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(statuses(&second), ["published", "refused"]);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 2);
    assert_eq!(replaced.attempts.load(Ordering::SeqCst), 1);

    // Repeating again after the new signature was saved reuses it without
    // prompting or signing a second time.
    let third = served(&f, PUBLISH_RELEASE, params).await.unwrap();
    assert_eq!(statuses(&third), ["published", "published"]);
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 2);
    assert_eq!(replaced.attempts.load(Ordering::SeqCst), 1);
    let uploads = registry.uploads.lock().unwrap();
    assert_eq!(uploads.len(), 4);
    assert_eq!(uploads[1].body, uploads[2].body);
    assert_ne!(uploads[1].signature, uploads[2].signature);
    assert_eq!(uploads[2], uploads[3]);
}

#[tokio::test]
async fn publish_release_after_key_replacement_still_refuses_tampered_record() {
    let mut f = Fixture::new(FakeVault::new(), Ok(()));
    let key_not_valid =
        r#"{"error":{"code":"key_not_valid","message":"publisher key is no longer active"}}"#;
    let registry = f
        .registry(vec![
            Response::Refused(key_not_valid.to_string()),
            Response::Success,
        ])
        .await;
    let path = release(&f);
    let pkg = add_package(&path, "01", "@example/skill-hello");
    let preview = served(&f, PREVIEW_RELEASE, preview_params(&path))
        .await
        .unwrap();
    let params = publish_params(&path, &preview);

    let first = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
    assert_eq!(statuses(&first), ["refused"]);
    let sha = catalog::sha256_hex(pack::pack(&pkg).unwrap());
    let releases_dir = f
        .handler
        .with_store(|s| Ok(s.store_folder().join("catalog").join("publish-releases")))
        .unwrap();
    let suffix = format!(".{sha}.json");
    let record_path = std::fs::read_dir(&releases_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(&suffix))
        })
        .expect("saved signed record for refused release package");
    let saved: Signed = storage::load(&record_path).unwrap().unwrap();

    let mut replaced = FakeVault::new();
    replaced.key = SigningKey::from_bytes(&[9; 32]);
    let replaced = Arc::new(replaced);
    f.handler.catalog_publish = Publisher {
        vault: Some(replaced.resolver()),
        client: f.handler.catalog_publish.client.clone(),
        ..Default::default()
    };

    let tampers: [fn(&mut Signed); 3] = [
        |signed| signed.signature = "00".repeat(64),
        |signed| signed.record.archive_sha256 = "00".repeat(32),
        |signed| signed.record.public_key = "00".repeat(32),
    ];
    for tamper in tampers {
        let mut signed = saved.clone();
        tamper(&mut signed);
        storage::save(&record_path, &signed).unwrap();
        let retry = served(&f, PUBLISH_RELEASE, params.clone()).await.unwrap();
        assert_eq!(statuses(&retry), ["refused"]);
        assert_eq!(retry["result"]["packages"][0]["code"], "signature_invalid");
    }
    // Tampered records never re-prompt, never re-sign, and never upload.
    assert_eq!(f.prompt.calls.lock().unwrap().len(), 1);
    assert_eq!(replaced.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(registry.uploads.lock().unwrap().len(), 1);
}
