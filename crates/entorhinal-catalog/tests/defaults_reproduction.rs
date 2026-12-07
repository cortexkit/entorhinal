use entorhinal_catalog::defaults::{self, PackCandidate};
use entorhinal_catalog::record::Manifest;
use entorhinal_catalog::statements::{apply_registry_key, RegistryChain, RegistryKey};
use entorhinal_catalog::{jcs, signing_input, status::StatusKey, verify_signature, RefusalCode};
use serde_json::{json, Value};

const REGISTRY: &str = "https://catalog.cortexkit.io";
const GENESIS: &str = "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c";

fn vectors() -> Value {
    serde_json::from_str(include_str!("vectors/ck-catalog-v1/defaults/defaults.json")).unwrap()
}

fn key_chain(vectors: &Value) -> Vec<StatusKey> {
    let chain = &vectors["key_chain"];
    assert_eq!(chain["schema"], "ck-registry-keys/v1");
    assert_eq!(chain["registry"], REGISTRY);
    let links = chain["keys"].as_array().unwrap();
    let genesis = jcs::to_string(&links[0]["statement"]).unwrap();
    assert_eq!(links[0]["statement"]["public_key"], GENESIS);
    assert_eq!(links[0]["statement"]["key_id"], "test-status");
    assert!(verify_signature(
        GENESIS,
        "ck-registry-key/v1",
        &genesis,
        links[0]["signature"].as_str().unwrap()
    ));
    let mut anchored = RegistryChain {
        registry: REGISTRY.into(),
        keys: vec![RegistryKey {
            key_id: "test-status".into(),
            public_key: GENESIS.into(),
            statement: Some(genesis),
        }],
    };
    for link in &links[1..] {
        apply_registry_key(
            &mut anchored,
            &jcs::to_string(&link["statement"]).unwrap(),
            link["signature"].as_str().unwrap(),
        )
        .unwrap();
    }
    anchored
        .keys
        .into_iter()
        .map(|key| {
            let statement = jcs::parse(key.statement.as_deref().unwrap()).unwrap();
            StatusKey {
                key_id: key.key_id,
                public_key: key.public_key,
                valid_from: statement["valid_from"].as_str().map(str::to_owned),
            }
        })
        .collect()
}

fn body(vectors: &Value, case: &str) -> String {
    vectors["cases"][case]["http"]["body"]
        .as_str()
        .unwrap()
        .into()
}

fn candidate<'a>(pack: &Value, manifest: &'a Manifest) -> PackCandidate<'a> {
    PackCandidate {
        manifest,
        root_certified: pack["root_certified"].as_bool().unwrap(),
        newest_non_blocked: pack["newest_non_blocked"].as_bool().unwrap(),
    }
}

#[test]
fn catalog_defaults_reproduce_signed_vectors_and_refusals() {
    let v = vectors();
    let keys = key_chain(&v);
    let mut held = None::<defaults::VerifiedDefaults>;
    for case in v["sequence"].as_array().unwrap() {
        let name = case.as_str().unwrap();
        let example = &v["cases"][name];
        let verified = defaults::verify(&body(&v, name), REGISTRY, &keys).unwrap();
        assert_eq!(verified.canonical(), example["canonical"].as_str().unwrap());
        assert_eq!(verified.signature(), example["signature"].as_str().unwrap());
        let hex = signing_input(defaults::DOMAIN, verified.canonical())
            .into_iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(hex, example["signing_input_hex"].as_str().unwrap());
        assert!(!verify_signature(
            example["public_key_hex"].as_str().unwrap(),
            "ck-status/v1",
            verified.canonical(),
            verified.signature()
        ));
        if let Some(previous) = held {
            assert!(verified
                .advances(previous.seq(), previous.canonical())
                .unwrap());
        } else {
            assert_eq!(verified.defaults().len(), 2);
        }
        assert!(!verified
            .advances(verified.seq(), verified.canonical())
            .unwrap());
        held = Some(verified);
    }
    assert!(held.unwrap().defaults().is_empty());
    assert_eq!(v["cases"]["unset"]["http"]["status"], 404);
    assert!(defaults::is_unset_reply(&body(&v, "unset")));
    let example = &v["cases"]["not_in_pack_default_for"];
    let verified = defaults::verify(&body(&v, "not_in_pack_default_for"), REGISTRY, &keys).unwrap();
    let domain = example["expect"]["domain"].as_str().unwrap();
    let mapped = &verified.defaults()[domain];
    let manifest = serde_json::from_value(example["pack"]["ck_json"].clone()).unwrap();
    assert!(example["expect"]["default"].is_null());
    assert!(!defaults::accepts(
        domain,
        mapped,
        candidate(&example["pack"], &manifest)
    ));

    for refusal in v["client_refusals"].as_array().unwrap() {
        let reply = refusal["candidate"].as_str().map_or_else(
            || {
                json!({
                    "schema": defaults::DOMAIN,
                    "statement": refusal["statement"],
                    "signature": refusal["signature"],
                })
                .to_string()
            },
            |name| body(&v, name),
        );
        let result = defaults::verify(&reply, REGISTRY, &keys).and_then(|verified| {
            if let Some(name) = refusal["held"].as_str() {
                let previous = defaults::verify(&body(&v, name), REGISTRY, &keys).unwrap();
                verified.advances(previous.seq(), previous.canonical())?;
            }
            Ok(verified)
        });
        let expected = match refusal["name"].as_str().unwrap() {
            "lower_seq" | "same_seq_different_bytes" => RefusalCode::FeedRollback,
            "unknown_field" => RefusalCode::StatementInvalid,
            "bad_signature" => RefusalCode::SignatureInvalid,
            "wrong_registry" => RefusalCode::RecordMismatch,
            "key_not_valid_at_issued_at" => RefusalCode::KeyNotValid,
            name => panic!("missing expectations for {name}"),
        };
        assert_eq!(result.unwrap_err().code, expected, "{}", refusal["name"]);
    }
}

#[test]
fn catalog_defaults_reproduce_display_text_vectors() {
    const REGISTRY: &str = "https://catalog.example.invalid";
    const PUBLIC_KEY: &str = "96951ad4c9ce89883b6fa257901d21afed42fa84083ab91cf4b089c9c9717446";
    let vectors: Value = serde_json::from_str(include_str!(
        "vectors/ck-catalog-v1/defaults/display-text.json"
    ))
    .unwrap();
    let mut keys = [StatusKey {
        key_id: "test-registry-1".into(),
        public_key: PUBLIC_KEY.into(),
        valid_from: None,
    }];
    defaults::bind_genesis(REGISTRY, &mut keys, &vectors["key_chain"]["keys"][0]).unwrap();

    let accepted = &vectors["cases"]["with_titles"];
    let reply = body(&vectors, "with_titles");
    let verified = defaults::verify(&reply, REGISTRY, &keys).unwrap();
    assert_eq!(
        verified.canonical(),
        accepted["canonical"].as_str().unwrap()
    );
    assert_eq!(
        verified.signature(),
        accepted["signature"].as_str().unwrap()
    );
    let signing_hex = signing_input(defaults::DOMAIN, verified.canonical())
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(signing_hex, accepted["signing_input_hex"].as_str().unwrap());
    let tampered = reply.replace("Software engineering", "Software development");
    assert_ne!(tampered, reply);
    assert_eq!(
        defaults::verify(&tampered, REGISTRY, &keys)
            .unwrap_err()
            .code,
        RefusalCode::SignatureInvalid
    );

    let refusals = vectors["client_refusals"].as_array().unwrap();
    assert_eq!(refusals.len(), 10);
    for refusal in refusals {
        let name = refusal["name"].as_str().unwrap();
        let expected = match name {
            "title_too_long"
            | "title_with_newline"
            | "title_not_string"
            | "title_with_c1_control"
            | "title_with_bidi_override" => "titles.@cortexkit/domain-software",
            "summary_too_long" | "summary_with_trailing_space" | "summary_with_line_separator" => {
                "summaries.@cortexkit/domain-software"
            }
            "title_orphan_domain" => "titles.@cortexkit/domain-other",
            "empty_titles" => "titles",
            _ => panic!("missing expectations for {name}"),
        };
        let reply = json!({
            "schema": defaults::DOMAIN,
            "statement": refusal["statement"],
            "signature": refusal["signature"],
        })
        .to_string();
        let err = defaults::verify(&reply, REGISTRY, &keys).unwrap_err();
        assert_eq!(err.code, RefusalCode::StatementInvalid, "{name}");
        assert_eq!(err.field.as_deref(), Some(expected), "{name}");
    }
}

#[test]
fn catalog_defaults_existing_project_vector_has_an_eligible_replacement() {
    // The served project writer test uses the same case to check the stored record.
    let v = vectors();
    let example: Value = serde_json::from_str(include_str!(
        "vectors/ck-catalog-v1/defaults/existing-project-keeps-record.json"
    ))
    .unwrap();
    let held = defaults::verify(
        &body(&v, example["defaults_case"].as_str().unwrap()),
        REGISTRY,
        &key_chain(&v),
    )
    .unwrap();
    let domain = example["project"]["domain"].as_str().unwrap();
    let pack = &v["cases"][example["pack_case"].as_str().unwrap()]["pack"];
    let manifest = serde_json::from_value(pack["ck_json"].clone()).unwrap();
    let mapped = &held.defaults()[domain];
    assert_eq!(mapped, example["expect"]["default"].as_str().unwrap());
    assert!(defaults::accepts(
        domain,
        mapped,
        candidate(pack, &manifest)
    ));
    assert!(!defaults::accepts(
        domain,
        mapped,
        PackCandidate {
            root_certified: false,
            ..candidate(pack, &manifest)
        }
    ));
    assert!(!defaults::accepts(
        domain,
        mapped,
        PackCandidate {
            newest_non_blocked: false,
            ..candidate(pack, &manifest)
        }
    ));
}
