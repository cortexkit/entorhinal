use super::{
    release_tests::{bind_device, served, served_on},
    *,
};

const DEVICE: RouteKey = (1802, 1);
const EXAMPLE_PATH: &str = "/v1/scopes/example";
const OTHER_PATH: &str = "/v1/scopes/acme";
const OTHER_ID: &str = "signing:catalog-publisher:acme";
const OTHER_REGISTRY: &str = "https://acme.example";

fn vault(ids: Vec<&'static str>) -> FakeVault {
    FakeVault {
        credential_ids: ids,
        ..FakeVault::new()
    }
}

fn key_entry(key: &SigningKey) -> Value {
    let public = catalog::hex(key.verifying_key().as_bytes());
    json!({"public_key": public, "fingerprint": catalog::key_fingerprint(&public).unwrap(),
        "valid_from": "2026-01-01T00:00:00Z", "valid_until": null, "revocation": null,
        "rotation": null, "cert": null})
}

fn certify(key: &mut Value, signer: &SigningKey, until: &str) {
    key["valid_until"] = json!(until);
    let statement = json!({"schema":"ck-key-cert/v1", "scope":"cortexkit", "public_key":key["public_key"],
        "valid_from":key["valid_from"], "valid_until":key["valid_until"]});
    let canonical = catalog::jcs::canonicalize(&statement.to_string()).unwrap();
    let signature = signer.sign(&catalog::signing_input("ck-key-cert/v1", &canonical));
    key["cert"] = json!({"statement": statement, "signature": catalog::hex(&signature.to_bytes())});
}

fn map(f: &Fixture, scope: &str, registry: &str) {
    f.handler
        .store
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .catalog_registry_add_test(
            registry,
            &[scope.into()],
            false,
            "status-1",
            &catalog::hex(SigningKey::from_bytes(&[7; 32]).verifying_key().as_bytes()),
            0,
        )
        .unwrap();
}

async fn registry(
    f: &mut Fixture,
    replies: impl IntoIterator<Item = (&'static str, (u16, Value))>,
) -> Registry {
    f.registry_with_lookup(vec![], Lookup::ScopeReplies(replies.into_iter().collect()))
        .await
}

fn scope_reply(scope: &str, key: &Value) -> Value {
    json!({"scope": scope, "keys": [key]})
}

fn recorded(caller: &str, case: &str, reply: Value) -> String {
    serde_json::to_string_pretty(
        &json!({"caller":caller,"case":case,"method":PUBLISHABLE_SCOPES,
        "request":{},"reply":reply}),
    )
    .unwrap()
}

#[tokio::test]
async fn theme_published_uses_local_names_and_authoritative_looks() {
    let mut f = Fixture::new(vault(vec![EXAMPLE_CREDENTIAL_ID]), Ok(()));
    let mut records = Vec::new();
    let key = key_entry(&f.vault.key);
    let source: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/catalog-themes-v1-pretag/routes.json"
    ))
    .unwrap();
    let looks = source["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "looks")
        .unwrap()["reply"]["body"]
        .clone();
    let registry = registry(
        &mut f,
        [
            (EXAMPLE_PATH, (200, scope_reply("example", &key))),
            ("/v1/themes/example/theme-lantern", (200, looks.clone())),
            (
                "/v1/themes/example/theme-never-uploaded",
                (404, json!({"error":{"code":"not_found"}})),
            ),
        ],
    )
    .await;
    let folder = f
        .handler
        .with_store(|store| Ok(store.store_folder().to_path_buf()))
        .unwrap();
    for (name, path) in [
        (
            "@example/theme-lantern",
            "publish-releases/request.release.archive.json",
        ),
        ("@example/theme-never-uploaded", "publishes/pending.json"),
        ("@acme/theme-another-scope", "publishes/another.json"),
    ] {
        let records = crate::catalog_trust::tests::vectors("record");
        let mut record = records["valid"][0]["record"].clone();
        record["name"] = name.into();
        let key = &records["keys"]["trusted"];
        let signed = crate::catalog_trust::tests::signed(record.clone(), key);
        storage::save(
            &folder.join("catalog").join(path),
            &Signed {
                record: serde_json::from_value(record).unwrap(),
                canonical: String::new(),
                signature: signed["signature"].as_str().unwrap().into(),
                key_id: "test-key".into(),
            },
        )
        .unwrap();
    }
    let reply = served(&f, "theme.published", json!({})).await.unwrap();
    assert_eq!(
        reply["result"],
        json!({"themes":[{"name":"@example/theme-lantern","versions":looks["versions"]}]})
    );
    let mut paths = registry.lookups.lock().unwrap().clone();
    paths.sort_unstable();
    assert_eq!(
        paths,
        [
            EXAMPLE_PATH,
            "/v1/themes/example/theme-lantern",
            "/v1/themes/example/theme-never-uploaded"
        ]
    );
    records.push(json!({"case":"local published theme looks","op":"theme.published","request":{},"principal":{"kind":"direct"},"reply":reply}).to_string());

    bind_device(
        &f,
        DEVICE,
        crate::tests::reserved("callosum"),
        crate::tests::app_stamp(),
    )
    .await;
    let refusal = served_on(&f, DEVICE, "theme.published", json!({}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "caller_forbidden");
    let reply = json!({"code": refusal.code, "message": refusal.message, "detail": refusal.detail});
    records.push(json!({"case":"paired desktop is not admitted","op":"theme.published","request":{},"principal":{"kind":"reserved","moduleId":"callosum"},"reply":reply}).to_string());
    assert!(f.prompt.calls.lock().unwrap().is_empty());
    f.no_sign();
    crate::served_vectors::published_file("themes-v1", "publishing.json", records);
}

#[tokio::test]
async fn catalog_publishable_scopes_served_vectors() {
    let mut records = Vec::new();
    for (caller, case, stamp, ids, expected) in [
        (
            "paired-desktop",
            "one-scope",
            crate::tests::app_stamp(),
            vec![EXAMPLE_CREDENTIAL_ID],
            json!([{"scope":"@example", "registry":REGISTRY}]),
        ),
        (
            "paired-phone",
            "two-scopes",
            crate::tests::phone_stamp(None),
            vec![EXAMPLE_CREDENTIAL_ID, OTHER_ID],
            json!([{"scope":"@acme", "registry":OTHER_REGISTRY}, {"scope":"@example", "registry":REGISTRY}]),
        ),
        (
            "paired-desktop",
            "no-scopes",
            crate::tests::app_stamp(),
            vec![],
            json!([]),
        ),
    ] {
        let mut f = Fixture::new(vault(ids), Ok(()));
        map(&f, "@acme", OTHER_REGISTRY);
        let entry = key_entry(&f.vault.key);
        let registry = registry(
            &mut f,
            [
                (EXAMPLE_PATH, (200, scope_reply("example", &entry))),
                (OTHER_PATH, (200, scope_reply("acme", &entry))),
            ],
        )
        .await;
        bind_device(&f, DEVICE, crate::tests::reserved("callosum"), stamp).await;
        let reply = served_on(&f, DEVICE, PUBLISHABLE_SCOPES, json!({}))
            .await
            .unwrap();
        assert_eq!(
            reply["result"],
            json!({"state":"ok", "scopes":expected, "other":[]})
        );
        let paths = match case {
            "one-scope" => vec![EXAMPLE_PATH],
            "two-scopes" => vec![OTHER_PATH, EXAMPLE_PATH],
            _ => vec![],
        };
        assert_eq!(*registry.lookups.lock().unwrap(), paths);
        assert!(registry.uploads.lock().unwrap().is_empty());
        assert!(f.prompt.calls.lock().unwrap().is_empty());
        f.no_sign();
        records.push(recorded(caller, case, reply));
    }

    served_scope_outcomes(&mut records).await;
    served_scope_cert(&mut records).await;
    served_scope_refusals(&mut records).await;
    crate::served_vectors::published_file("catalog-publish-scopes-v1", "scopes.json", records);
}

async fn served_scope_outcomes(records: &mut Vec<String>) {
    let other_key = key_entry(&SigningKey::from_bytes(&[8; 32]));
    for (case, status, body, scope, reason) in [
        (
            "key-not-listed",
            200,
            scope_reply("example", &other_key),
            "@example",
            "key_not_listed",
        ),
        (
            "scope-unknown",
            404,
            json!({"error":{"code":"scope_unknown"}}),
            "@example",
            "scope_unknown",
        ),
        ("not-mapped", 500, Value::Null, "@acme", "not_mapped"),
    ] {
        let id = if scope == "@example" {
            EXAMPLE_CREDENTIAL_ID
        } else {
            OTHER_ID
        };
        let mut f = Fixture::new(vault(vec![id]), Ok(()));
        let registry = registry(&mut f, [(EXAMPLE_PATH, (status, body))]).await;
        let reply = served(&f, PUBLISHABLE_SCOPES, json!({})).await.unwrap();
        assert_eq!(
            reply["result"],
            json!({"state":"ok", "scopes":[], "other":[{"scope":scope,"reason":reason}]})
        );
        assert_eq!(
            registry.lookups.lock().unwrap().len(),
            if scope == "@example" { 1 } else { 0 }
        );
        records.push(recorded("direct", case, reply));
    }

    for list_down in [true, false] {
        let mut vault = vault(vec![EXAMPLE_CREDENTIAL_ID, OTHER_ID]);
        vault.list_down = list_down;
        let mut f = Fixture::new(vault, Ok(()));
        map(&f, "@acme", OTHER_REGISTRY);
        let acme = scope_reply("acme", &key_entry(&f.vault.key));
        let registry = registry(
            &mut f,
            [(OTHER_PATH, (200, acme)), (EXAMPLE_PATH, (503, json!({})))],
        )
        .await;
        let reply = served(&f, PUBLISHABLE_SCOPES, json!({})).await.unwrap();
        let (case, reason, paths) = if list_down {
            ("vault-down", "vault_unavailable", vec![])
        } else {
            (
                "registry-down",
                "registry_unreachable",
                vec![OTHER_PATH, EXAMPLE_PATH],
            )
        };
        assert_eq!(
            reply["result"],
            json!({"state":"unavailable", "reason":reason})
        );
        assert_eq!(*registry.lookups.lock().unwrap(), paths);
        records.push(recorded("direct", case, reply));
    }
}

async fn served_scope_cert(records: &mut Vec<String>) {
    let mut f = Fixture::new(vault(vec![CREDENTIAL_ID]), Ok(()));
    map(&f, "@cortexkit", OTHER_REGISTRY);
    let pinned = SigningKey::from_bytes(&[26; 32]);
    f.handler.catalog_publish.cortexkit_root =
        Some(catalog::hex(pinned.verifying_key().as_bytes()));
    let mut entry = key_entry(&f.vault.key);
    certify(&mut entry, &pinned, "2027-01-01T00:00:00Z");
    let registry = registry(
        &mut f,
        [(
            "/v1/scopes/cortexkit",
            (200, scope_reply("cortexkit", &entry)),
        )],
    )
    .await;
    let reply = served(&f, PUBLISHABLE_SCOPES, json!({})).await.unwrap();
    assert_eq!(
        reply["result"],
        json!({"state":"ok", "scopes":[{"scope":"@cortexkit","registry":OTHER_REGISTRY}], "other":[]})
    );
    assert_eq!(*registry.lookups.lock().unwrap(), ["/v1/scopes/cortexkit"]);
    records.push(recorded("direct", "cortexkit-certificate", reply));
}

async fn served_scope_refusals(records: &mut Vec<String>) {
    use subc_protocol::scope::RemoteClaim;

    let f = Fixture::new(vault(vec![EXAMPLE_CREDENTIAL_ID]), Ok(()));
    for params in [Value::Null, json!([]), json!({"scope":"@example"})] {
        assert_eq!(
            served(&f, PUBLISHABLE_SCOPES, params)
                .await
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }

    let mut app_flow = crate::tests::app_stamp();
    app_flow.attributes.federated.as_mut().unwrap().remote_claim = Some(RemoteClaim::flow(
        "publisher-flow",
        1,
        "publish",
        "a".repeat(64),
    ));
    for (caller, principal, stamp, expected) in [
        (
            "claimed-phone",
            crate::tests::reserved("callosum"),
            crate::tests::phone_stamp(Some(RemoteClaim::agent("agent_0123456789abcdef"))),
            "caller_forbidden",
        ),
        (
            "claimed-desktop",
            crate::tests::reserved("callosum"),
            app_flow,
            "caller_forbidden",
        ),
        (
            "local-flow",
            Principal::Direct,
            flow_stamp(Some("publisher-flow")),
            "caller_forbidden",
        ),
        (
            "other-module",
            crate::tests::reserved("prefrontal"),
            crate::tests::app_stamp(),
            "write_not_permitted",
        ),
    ] {
        bind_device(&f, DEVICE, principal, stamp).await;
        let error = served_on(&f, DEVICE, PUBLISHABLE_SCOPES, json!({}))
            .await
            .unwrap_err();
        assert_eq!(error.code, expected);
        if caller == "claimed-phone" {
            records.push(recorded(
                caller,
                "agent-route-refused",
                crate::served_vectors::refusal(error.into_outcome()),
            ));
        }
    }
    assert!(f.vault.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_publishable_scopes_relists_once_and_does_not_probe_other_ids() {
    for (failures, expected) in [(1, "ok"), (2, "unavailable")] {
        let mut vault = vault(vec![
            "signing:cortexkit-publish:2",
            "opaque:unrelated",
            EXAMPLE_CREDENTIAL_ID,
        ]);
        vault.list_only_ids.push(OTHER_ID);
        vault.public_key_errors = AtomicUsize::new(failures);
        let mut f = Fixture::new(vault, Ok(()));
        let entry = key_entry(&f.vault.key);
        let registry = registry(
            &mut f,
            [(EXAMPLE_PATH, (200, scope_reply("example", &entry)))],
        )
        .await;
        let reply = served(&f, PUBLISHABLE_SCOPES, json!({})).await.unwrap();
        assert_eq!(reply["result"]["state"], expected);
        let calls = f.vault.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|(op, id)| (*op, id.as_str()))
                .collect::<Vec<_>>(),
            [
                ("list_scoped", ""),
                ("public_key", EXAMPLE_CREDENTIAL_ID),
                ("list_scoped", ""),
                ("public_key", EXAMPLE_CREDENTIAL_ID),
            ]
        );
        if failures == 1 {
            assert_eq!(
                reply["result"]["scopes"],
                json!([{"scope":"@example", "registry":REGISTRY}])
            );
            assert_eq!(*registry.lookups.lock().unwrap(), [EXAMPLE_PATH]);
        } else {
            assert_eq!(
                reply["result"],
                json!({"state":"unavailable", "reason":"vault_unavailable"})
            );
            assert!(registry.lookups.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn catalog_publishable_scopes_rejects_malformed_and_non_200_replies() {
    let mut f = Fixture::new(vault(vec![EXAMPLE_CREDENTIAL_ID]), Ok(()));
    let entry = key_entry(&f.vault.key);
    let mut missing_revocation = entry.clone();
    missing_revocation
        .as_object_mut()
        .unwrap()
        .remove("revocation");
    for (status, body) in [
        (404, json!({"error":{"code":"not_found"}})),
        (201, scope_reply("example", &entry)),
        (
            200,
            json!({"scope":"example","keys":[{"public_key": entry["public_key"]}]}),
        ),
        (200, scope_reply("not-example", &entry)),
        (200, scope_reply("example", &missing_revocation)),
    ] {
        let _registry = registry(&mut f, [(EXAMPLE_PATH, (status, body))]).await;
        let reply = served(&f, PUBLISHABLE_SCOPES, json!({})).await.unwrap();
        assert_eq!(
            reply["result"],
            json!({"state":"unavailable", "reason":"registry_unreachable"})
        );
    }
}

#[test]
fn catalog_publishable_scopes_requires_current_keys_and_checks_cert_binding() {
    use crate::catalog_trust::scope_has_current_publisher;

    let now = "2026-01-02T00:00:00Z";
    let signing = FakeVault::new().key;
    let entry = key_entry(&signing);
    let public = entry["public_key"].as_str().unwrap();
    for (field, value) in [
        ("valid_from", json!("2026-01-03T00:00:00Z")),
        ("valid_until", json!("2027-01-01T00:00:00Z")),
        (
            "revocation",
            json!({"compromise_from":"2026-01-03T00:00:00Z","reason":"test"}),
        ),
    ] {
        let mut key = entry.clone();
        key[field] = value;
        assert!(
            !scope_has_current_publisher(
                &scope_reply("example", &key),
                "example",
                public,
                now,
                None
            )
            .unwrap(),
            "accepted wrong {field}"
        );
    }

    let root = SigningKey::from_bytes(&[26; 32]);
    let root_hex = catalog::hex(root.verifying_key().as_bytes());
    let check_cert = |key: &Value| {
        scope_has_current_publisher(
            &scope_reply("cortexkit", key),
            "cortexkit",
            public,
            now,
            Some(&root_hex),
        )
    };
    let mut key = entry.clone();
    certify(&mut key, &root, now);
    assert!(
        !check_cert(&key).unwrap(),
        "accepted a key at its expiration instant"
    );
    key["valid_until"] = json!("2027-01-01T00:00:00Z");
    assert!(
        check_cert(&key).is_err(),
        "accepted a certificate for another window"
    );
    certify(
        &mut key,
        &SigningKey::from_bytes(&[25; 32]),
        "2027-01-01T00:00:00Z",
    );
    assert!(
        check_cert(&key).is_err(),
        "accepted a certificate not signed by the pinned root"
    );
}
