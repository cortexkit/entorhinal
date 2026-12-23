use super::release_tests::{bind_device, served, served_on};
use super::*;
use crate::fake_registry::{refusal, signed_status, FakeRegistry, Reply, StatusVersion};
use catalog::statements::{Action, Revocation, ScopeKey};

const PACKAGE: &str = "@example/hello-skill";
const REASON: &str = "The script prints the wrong greeting";
const PACKAGE_PATH: &str = "/v1/packages/example/hello-skill";
const WITHDRAW_PATH: &str = "/v1/packages/example/hello-skill/1.0.0/withdraw";
const UNWITHDRAW_PATH: &str = "/v1/packages/example/hello-skill/1.0.0/unwithdraw";

/// The recorded signed requests: a withdraw from sequence 1, then an unwithdraw
/// without a reason from sequence 2.
fn recorded() -> [Value; 2] {
    let statements: Value = serde_json::from_str(include_str!(
        "../../../entorhinal-catalog/tests/vectors/ck-catalog-v1/statements.json"
    ))
    .unwrap();
    let valid = &statements["ck-status-request/v1"]["valid"];
    [valid[0].clone(), valid[1].clone()]
}

fn signer() -> SigningKey {
    SigningKey::from_bytes(&[7; 32])
}

fn status_record(state: &str, sequence: u64) -> Value {
    let recorded = &recorded()[0];
    json!({
        "schema": "ck-status/v1", "registry_key_id": "status-1",
        "name": PACKAGE, "version": "1.0.0",
        "archive_sha256": recorded["statement"]["archive_sha256"],
        "publisher_key":
            catalog::key_fingerprint(recorded["public_key"].as_str().unwrap()).unwrap(),
        "sequence": sequence, "state": state,
        "reason": (state != "available").then_some("An earlier reason"),
        "compromise_from": (state == "revoked").then_some("2026-01-01T00:00:00Z"),
        "published_at": "2026-01-01T00:00:00Z", "changed_at": "2026-01-01T00:00:00Z",
    })
}

fn version(state: &str, sequence: u64) -> StatusVersion {
    StatusVersion {
        record: status_record(state, sequence),
        signer: signer(),
        publisher_keys: vec![ScopeKey {
            public_key: recorded()[0]["public_key"].as_str().unwrap().into(),
            valid_from: "2026-01-01T00:00:00Z".into(),
            valid_until: None,
            revocation: None,
        }],
    }
}

fn point_at(f: &mut Fixture, registry: &FakeRegistry, allowlist: &[String]) {
    f.handler.catalog_publish.client =
        Some(Arc::new(crate::catalog_network::RegistryClient::loopback(
            &registry.url,
            allowlist,
            crate::catalog_network::Limits::MODULE,
        )));
}

async fn setup(
    vault: FakeVault,
    answer: Result<(), OperatorConfirmError>,
    version: StatusVersion,
) -> (Fixture, FakeRegistry) {
    let mut f = Fixture::new(vault, answer);
    let registry = FakeRegistry::start().await;
    registry.serve_status(version);
    let url = registry.url.clone();
    point_at(&mut f, &registry, &[url]);
    (f, registry)
}

fn withdraw() -> Value {
    json!({"package": PACKAGE, "version": "1.0.0", "reason": REASON})
}

fn unwithdraw() -> Value {
    json!({"package": PACKAGE, "version": "1.0.0"})
}

fn prompts(f: &Fixture) -> Vec<String> {
    let calls = f.prompt.calls.lock().unwrap();
    calls.iter().map(|(_, text)| text.clone()).collect()
}

/// A refusal before the operator was asked: nothing was signed or posted.
fn assert_untouched(f: &Fixture, registry: &FakeRegistry, case: &str) {
    assert!(prompts(f).is_empty(), "{case}");
    assert_eq!(f.vault.attempts.load(Ordering::SeqCst), 0, "{case}");
    assert!(registry.status_writes.lock().unwrap().is_empty(), "{case}");
}

/// Compare the one signed payload and the one posted body to a recorded request.
fn assert_recorded(f: &Fixture, registry: &FakeRegistry, recorded: &Value, path: &str) {
    let payloads = f.vault.audited.lock().unwrap();
    assert_eq!(payloads.len(), 1);
    assert_eq!(catalog::hex(&payloads[0]), recorded["signing_input_hex"]);
    let writes = registry.status_writes.lock().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].path, path);
    assert_eq!(writes[0].content_type.as_deref(), Some("application/json"));
    assert_eq!(
        serde_json::from_slice::<Value>(&writes[0].body).unwrap(),
        json!({
            "statement": recorded["statement"],
            "public_key": recorded["public_key"],
            "signature": recorded["signature"],
        })
    );
}

#[tokio::test]
async fn withdraw_posts_the_recorded_request_and_returns_the_signed_status() {
    for registry_param in [None, Some(REGISTRY)] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
        let mut params = withdraw();
        if let Some(url) = registry_param {
            params["registry"] = json!(url);
        }
        let reply = served(&f, WITHDRAW, params).await.unwrap();

        let mut record = status_record("withdrawn", 2);
        record["reason"] = json!(REASON);
        record["changed_at"] = json!("2026-06-01T00:00:00Z");
        assert_eq!(
            reply["result"],
            json!({
                "name": PACKAGE, "version": "1.0.0", "registry": REGISTRY,
                "action": "withdraw", "state": "withdrawn", "sequence": 2,
                "archive_sha256": record["archive_sha256"], "reason": REASON,
                "status": signed_status(&record, &signer()),
            })
        );
        assert_recorded(&f, &registry, &recorded()[0], WITHDRAW_PATH);
        assert_eq!(
            prompts(&f),
            [format!(
                "Withdraw {PACKAGE}@1.0.0 on registry.example: {REASON}"
            )]
        );
        assert_eq!(
            *f.vault.calls.lock().unwrap(),
            [
                ("public_key", EXAMPLE_CREDENTIAL_ID.to_owned()),
                ("sign", EXAMPLE_CREDENTIAL_ID.to_owned())
            ]
        );
    }
}

#[tokio::test]
async fn unwithdraw_restores_with_and_without_a_reason() {
    for (reason, prompt) in [
        (None, ""),
        (Some(Value::Null), ""),
        (Some(json!("Fixed upstream")), ": Fixed upstream"),
    ] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version("withdrawn", 2)).await;
        let mut params = unwithdraw();
        if let Some(reason) = &reason {
            params["reason"] = reason.clone();
        }
        let reply = served(&f, UNWITHDRAW, params).await.unwrap()["result"].clone();
        assert_eq!(reply["action"], "unwithdraw");
        assert_eq!(reply["state"], "available");
        assert_eq!(reply["sequence"], 3);
        assert_eq!(reply["status"]["record"]["sequence"], 3);
        assert_eq!(
            prompts(&f),
            [format!(
                "Restore {PACKAGE}@1.0.0 on registry.example{prompt}"
            )]
        );
        let reason = reason.unwrap_or_default();
        assert_eq!(reply["reason"], reason);
        if reason.is_null() {
            assert_recorded(&f, &registry, &recorded()[1], UNWITHDRAW_PATH);
        } else {
            let writes = registry.status_writes.lock().unwrap();
            let body: Value = serde_json::from_slice(&writes[0].body).unwrap();
            assert_eq!(body["statement"]["reason"], reason);
        }
    }
}

#[tokio::test]
async fn cortexkit_versions_use_the_cortexkit_credential() {
    let mut held = version("available", 1);
    held.record["name"] = json!("@cortexkit/skill-tool");
    let (f, _registry) = setup(FakeVault::new(), Ok(()), held).await;
    let mut params = withdraw();
    params["package"] = json!("@cortexkit/skill-tool");
    let reply = served(&f, WITHDRAW, params).await.unwrap();
    assert_eq!(reply["result"]["state"], "withdrawn");
    assert_eq!(
        *f.vault.calls.lock().unwrap(),
        [
            ("public_key", CREDENTIAL_ID.to_owned()),
            ("sign", CREDENTIAL_ID.to_owned())
        ]
    );
}

#[tokio::test]
async fn status_changes_refuse_a_wrong_current_state_before_prompting() {
    for (method, state, text) in [
        (WITHDRAW, "withdrawn", "already withdrawn"),
        (WITHDRAW, "revoked", "isn't available; it is revoked"),
        (UNWITHDRAW, "available", "already available"),
        (UNWITHDRAW, "revoked", "isn't withdrawn; it is revoked"),
    ] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version(state, 2)).await;
        let error = served(&f, method, withdraw()).await.unwrap_err();
        assert_eq!(error.code, "action_not_allowed", "{method} {state}");
        assert!(error.message.contains(text), "{}", error.message);
        assert_untouched(&f, &registry, state);
    }
}

#[tokio::test]
async fn status_changes_refuse_bad_params_before_the_network() {
    let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
    let long = "é".repeat(501);
    let mut cases = vec![
        (WITHDRAW, "reason", Value::Null),
        (WITHDRAW, "package", json!("@Example/hello-skill")),
        (WITHDRAW, "package", json!("hello-skill")),
        (WITHDRAW, "package", json!("@example/a/../b")),
        (WITHDRAW, "version", json!("^1.0.0")),
        (WITHDRAW, "version", json!("")),
        (
            WITHDRAW,
            "version",
            json!(format!("1.0.0-{}", "a".repeat(59))),
        ),
    ];
    for reason in [
        "",
        "  \u{a0} ",
        "one\ntwo",
        "bell\u{7}",
        "next\u{85}line",
        "line\u{2028}break",
        "paragraph\u{2029}break",
        "bidi \u{202e}override",
        "bidi \u{2066}isolate",
        &long,
    ] {
        cases.push((WITHDRAW, "reason", json!(reason)));
        cases.push((UNWITHDRAW, "reason", json!(reason)));
    }
    for (method, field, value) in cases {
        let mut params = withdraw();
        params[field] = value.clone();
        let error = served(&f, method, params).await.unwrap_err();
        assert_eq!(error.code, "invalid_params", "{method} {field} {value}");
        assert_eq!(error.detail, Some(json!({"field": field})), "{value}");
    }
    let mut unknown = withdraw();
    unknown["force"] = json!(true);
    assert_eq!(
        served(&f, WITHDRAW, unknown).await.unwrap_err().code,
        "invalid_params"
    );
    assert!(registry.calls.lock().unwrap().is_empty());
    assert_untouched(&f, &registry, "bad params");

    let mut params = withdraw();
    params["reason"] = json!("é".repeat(500));
    served(&f, WITHDRAW, params).await.unwrap();
}

#[tokio::test]
async fn status_changes_refuse_a_missing_package_or_version_before_prompting() {
    let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
    for (field, value, text) in [
        (
            "package",
            "@example/other",
            "the registry has no package @example/other",
        ),
        (
            "version",
            "2.0.0",
            "the registry has no version 2.0.0 of @example/hello-skill",
        ),
    ] {
        let mut params = withdraw();
        params[field] = json!(value);
        let error = served(&f, WITHDRAW, params).await.unwrap_err();
        assert_eq!(error.code, "not_found");
        assert_eq!(error.message, text);
    }
    assert_untouched(&f, &registry, "missing version");
}

#[tokio::test]
async fn an_unauthenticated_current_status_is_refused_before_prompting() {
    let record = status_record("available", 1);
    let status = signed_status(&record, &signer());
    let versions = |status: Value| json!({"name": PACKAGE, "versions": [{"version": "1.0.0", "status": status}]});
    let mut bad_signature = status.clone();
    bad_signature["signature"] = json!("00".repeat(64));
    let mut edited_digest = status.clone();
    edited_digest["record"]["archive_sha256"] = json!("ab".repeat(32));
    let mut other_version = record.clone();
    other_version["version"] = json!("0.9.0");
    let mut unknown_signer = record.clone();
    unknown_signer["registry_key_id"] = json!("status-9");
    let mut other_name = versions(status);
    other_name["name"] = json!("@example/other");
    for (case, reply, code) in [
        (
            "bad signature",
            versions(bad_signature),
            "signature_invalid",
        ),
        (
            "edited digest",
            versions(edited_digest),
            "signature_invalid",
        ),
        (
            "another version's status",
            versions(signed_status(&other_version, &signer())),
            "record_mismatch",
        ),
        (
            "unknown signer",
            versions(signed_status(&unknown_signer, &signer())),
            "key_unknown",
        ),
        ("missing status", versions(Value::Null), "invalid_reply"),
        ("another package's reply", other_name, "invalid_reply"),
    ] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
        registry.serve(PACKAGE_PATH, Reply::bytes(reply.to_string()));
        let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
        assert_eq!(error.code, code, "{case}: {}", error.message);
        assert_untouched(&f, &registry, case);
    }
}

#[tokio::test]
async fn the_registry_is_chosen_only_when_exactly_one_is_configured() {
    let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
    let store = f.handler.with_store(|s| Ok(s.clone())).unwrap();
    store
        .catalog_registry_add_test(
            "https://second.example",
            &["@other".into()],
            false,
            "status-2",
            &catalog::hex(SigningKey::from_bytes(&[8; 32]).verifying_key().as_bytes()),
            0,
        )
        .unwrap();
    let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.message,
        "multiple registries are configured; pass --registry <url>"
    );
    let mut params = withdraw();
    params["registry"] = json!("https://elsewhere.example");
    let error = served(&f, WITHDRAW, params.clone()).await.unwrap_err();
    assert_eq!(error.code, "registry_not_allowlisted");
    assert!(registry.calls.lock().unwrap().is_empty());
    assert_untouched(&f, &registry, "registry selection");

    let error = status_change::select_registry(None, &[]).unwrap_err();
    assert_eq!(error.code, "registry_not_allowlisted");
    assert_eq!(error.message, "no catalog registry is configured");

    params["registry"] = json!(REGISTRY);
    let reply = served(&f, WITHDRAW, params).await.unwrap();
    assert_eq!(reply["result"]["registry"], REGISTRY);
}

#[tokio::test]
async fn status_changes_are_direct_only() {
    const DEVICE: RouteKey = (1803, 1);
    for (method, state) in [(WITHDRAW, "available"), (UNWITHDRAW, "withdrawn")] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version(state, 1)).await;
        let callosum = crate::tests::reserved("callosum");
        for (principal, stamp, code) in [
            (
                crate::tests::reserved(crate::WRITER_MODULE),
                None,
                "write_not_permitted",
            ),
            (Principal::Unverified, None, "write_not_permitted"),
            (
                callosum.clone(),
                Some(crate::tests::app_stamp()),
                "write_not_permitted",
            ),
            (
                callosum,
                Some(crate::tests::phone_stamp(None)),
                "write_not_permitted",
            ),
            (
                Principal::Direct,
                Some(flow_stamp(Some("flow_1"))),
                "flow_scope_not_admitted",
            ),
        ] {
            let case = format!("{method} from {principal:?} {stamp:?}");
            if let Some(stamp) = stamp {
                bind_device(&f, DEVICE, principal, stamp).await;
            } else {
                f.handler
                    .route_admissions()
                    .insert(DEVICE, RouteAdmission::from_bind(Some(principal), None));
            }
            let error = served_on(&f, DEVICE, method, withdraw()).await.unwrap_err();
            assert_eq!(error.code, code, "{case}");
        }
        assert!(registry.calls.lock().unwrap().is_empty());
        assert_untouched(&f, &registry, method);
    }
}

#[tokio::test]
async fn a_missing_publisher_key_refuses_before_prompting() {
    let vault = FakeVault {
        credential_ids: vec![],
        ..FakeVault::new()
    };
    let (f, registry) = setup(vault, Ok(()), version("available", 1)).await;
    let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
    assert_eq!(error.code, PUBLISHER_KEY_MISSING);
    assert_untouched(&f, &registry, "missing key");
}

#[tokio::test]
async fn a_declined_status_change_signs_and_posts_nothing() {
    for (method, state) in [(WITHDRAW, "available"), (UNWITHDRAW, "withdrawn")] {
        let declined = Err(OperatorConfirmError::Declined);
        let (f, registry) = setup(FakeVault::new(), declined, version(state, 1)).await;
        let error = served(&f, method, withdraw()).await.unwrap_err();
        assert_eq!(error.code, "operator_declined");
        assert_eq!(prompts(&f).len(), 1);
        f.no_sign();
        assert!(registry.status_writes.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_bad_vault_signature_is_never_posted() {
    for vault in [
        FakeVault {
            bad_signature: true,
            ..FakeVault::new()
        },
        FakeVault {
            bad_id: true,
            ..FakeVault::new()
        },
    ] {
        let (f, registry) = setup(vault, Ok(()), version("available", 1)).await;
        let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
        assert_eq!(error.code, "signature_invalid");
        assert!(registry.status_writes.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn the_registry_refuses_a_revoked_publisher_key() {
    let mut held = version("available", 1);
    held.publisher_keys[0].revocation = Some(Revocation {
        reason: "lost".into(),
        compromise_from: "2026-01-01T00:00:00Z".into(),
    });
    let (f, _registry) = setup(FakeVault::new(), Ok(()), held).await;
    let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
    assert_eq!(error.code, "key_revoked");
}

#[tokio::test]
async fn registry_refusals_keep_their_code_and_message() {
    for (status, code) in [
        (409, "status_sequence_conflict"),
        (409, "action_not_allowed"),
        (422, "record_mismatch"),
        (422, "statement_invalid"),
        (403, "signature_invalid"),
        (403, "key_unknown"),
        (403, "key_revoked"),
        (403, "key_not_valid"),
        (429, "rate_limited"),
        // A code this build doesn't know still reaches the operator.
        (422, "status_change_paused"),
    ] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
        let mut reply = refusal(status, code, "Refused by the registry.");
        if code == "status_change_paused" {
            reply.body = json!({"error": {"code": code, "message": "Refused by the registry."}})
                .to_string()
                .into_bytes();
        }
        registry.serve(WITHDRAW_PATH, reply);
        let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.message, "Refused by the registry.", "{code}");
        assert_eq!(registry.status_writes.lock().unwrap().len(), 1, "{code}");
    }
}

#[tokio::test]
async fn status_unavailable_reports_when_to_retry() {
    let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
    let mut reply = refusal(503, "status_unavailable", "busy");
    reply.headers = vec![("Retry-After".into(), "17".into())];
    registry.serve(WITHDRAW_PATH, reply);
    let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
    assert_eq!(error.code, "status_unavailable");
    assert!(
        error.message.contains("retry after 17 seconds"),
        "{}",
        error.message
    );
    // The client never resends on its own.
    assert_eq!(registry.status_writes.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_signed_status_request_never_leaves_the_registry_origin() {
    let (mut f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
    let second = FakeRegistry::start().await;
    second.serve_status(version("available", 1));
    // Both origins are allowlisted, so only the write's own origin rule refuses.
    let allowlist = [registry.url.clone(), second.url.clone()];
    point_at(&mut f, &registry, &allowlist);
    for (status, location, code) in [
        (
            307,
            format!("{}{WITHDRAW_PATH}", second.url),
            "registry_not_allowlisted",
        ),
        (
            308,
            format!("{}{WITHDRAW_PATH}", second.url),
            "registry_not_allowlisted",
        ),
        (302, "/moved".into(), "registry_redirect_invalid"),
    ] {
        let mut reply = Reply::redirect(&location);
        reply.status = status;
        registry.serve(WITHDRAW_PATH, reply);
        let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
        assert_eq!(error.code, code, "{status}");
    }
    assert!(second.calls.lock().unwrap().is_empty());

    // The same request follows a method-preserving redirect within the origin.
    let mut reply = Reply::redirect(UNWITHDRAW_PATH);
    reply.status = 307;
    registry.serve(WITHDRAW_PATH, reply);
    let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
    assert_eq!(error.code, "record_mismatch");
    let writes = registry.status_writes.lock().unwrap();
    let [.., first, second] = writes.as_slice() else {
        panic!("expected a redirected request");
    };
    assert_eq!(second.path, UNWITHDRAW_PATH);
    assert_eq!(second.body, first.body);
}

#[tokio::test]
async fn an_unproven_status_reply_is_an_unknown_outcome() {
    let status = |state, sequence| signed_status(&status_record(state, sequence), &signer());
    let mut tampered = status("withdrawn", 2);
    tampered["signature"] = json!("00".repeat(64));
    let mut extra = json!({"status": status("withdrawn", 2)});
    extra["note"] = json!("unexpected");
    for (case, body, code) in [
        (
            "bad signature",
            json!({"status": tampered}),
            "signature_invalid",
        ),
        (
            "unchanged status",
            json!({"status": status("available", 1)}),
            "invalid_reply",
        ),
        (
            "wrong state",
            json!({"status": status("available", 2)}),
            "invalid_reply",
        ),
        (
            "skipped sequence",
            json!({"status": status("withdrawn", 3)}),
            "invalid_reply",
        ),
        ("unknown member", extra, "invalid_reply"),
        ("no status", json!({}), "invalid_reply"),
    ] {
        let (f, registry) = setup(FakeVault::new(), Ok(()), version("available", 1)).await;
        registry.serve(WITHDRAW_PATH, Reply::bytes(body.to_string()));
        let error = served(&f, WITHDRAW, withdraw()).await.unwrap_err();
        assert_eq!(error.code, code, "{case}");
        assert!(
            error.message.starts_with("withdraw outcome unknown: "),
            "{case}: {}",
            error.message
        );
    }
}

#[test]
fn status_change_summary_shortens_only_the_reason() {
    let summary = |action, name: &str, host: &str, reason: Option<&str>| {
        status_change::summary(action, name, "1.0.0", host, reason)
    };
    let prefix = "Withdraw @example/hello-skill@1.0.0 on registry.example: ";
    let room = 200 - prefix.len();
    let host = "registry.example";
    let exact = "a".repeat(room);
    assert_eq!(
        summary(Action::Withdraw, PACKAGE, host, Some(&exact)).unwrap(),
        format!("{prefix}{exact}")
    );
    let shortened = summary(Action::Withdraw, PACKAGE, host, Some(&"é".repeat(room + 1))).unwrap();
    assert_eq!(shortened, format!("{prefix}{}...", "é".repeat(room - 3)));
    assert_eq!(shortened.chars().count(), 200);

    let long_host = format!("{}.example", "a".repeat(180));
    for (action, reason) in [
        (Action::Withdraw, Some("reason")),
        (Action::Unwithdraw, None),
    ] {
        let error = summary(action, PACKAGE, &long_host, reason).unwrap_err();
        assert_eq!(error.code, "invalid_params");
    }
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Restore Sample Name@1.0.0 on registry.example",
        |name| summary(Action::Unwithdraw, name, host, None).unwrap(),
    );
}

#[test]
fn status_changes_are_declared_for_direct_callers_only() {
    let manifest = serde_json::to_value(crate::manifest()).unwrap();
    for method in STATUS_WRITES {
        let operations = manifest["provides"][0]["operations"].as_array().unwrap();
        let declared = operations.iter().find(|op| op["name"] == *method).unwrap();
        assert_eq!(declared["kind"], "mutate");
        assert!(declared["description"]
            .as_str()
            .unwrap()
            .contains("(Direct only)"));
        assert!(!crate::PHONE_OPERATIONS
            .iter()
            .any(|(name, _)| name == method));
    }
}
