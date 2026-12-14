use entorhinal_catalog::defaults::{self, PackCandidate};
use entorhinal_catalog::record::Manifest;
use entorhinal_catalog::registry::RegistryRoot;
use entorhinal_catalog::{signing_input, verify_signature, RefusalCode};
use serde_json::{json, Value};

const REGISTRY: &str = "https://catalog.cortexkit.io";

fn vectors() -> Value {
    serde_json::from_str(include_str!(
        "vectors/ck-catalog-v1/defaults/defaults-v2.json"
    ))
    .unwrap()
}

fn pinned_roots(vectors: &Value) -> Vec<RegistryRoot> {
    serde_json::from_value(vectors["pinned_roots"].clone()).unwrap()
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
    let keys = pinned_roots(&v);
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
            "unknown_field"
            | "install_missing_version"
            | "install_name_outside_cortexkit"
            | "install_duplicate_name"
            | "install_17_entries"
            | "install_version_above_safe_integer" => RefusalCode::StatementInvalid,
            "bad_signature" => RefusalCode::SignatureInvalid,
            "wrong_registry" => RefusalCode::RecordMismatch,
            "online_key" => RefusalCode::KeyUnknown,
            name => panic!("missing expectations for {name}"),
        };
        assert_eq!(result.unwrap_err().code, expected, "{}", refusal["name"]);
    }
}

#[test]
fn catalog_defaults_reproduce_signed_install_vector() {
    let vectors = vectors();
    let keys = pinned_roots(&vectors);
    let reply = body(&vectors, "with_install");
    let verified = defaults::verify(&reply, REGISTRY, &keys).unwrap();
    let example = &vectors["cases"]["with_install"];
    assert_eq!(verified.seq(), 2);
    assert_eq!(verified.canonical(), example["canonical"].as_str().unwrap());
    assert_eq!(verified.signature(), example["signature"].as_str().unwrap());
    let expected: Vec<defaults::InstallEntry> =
        serde_json::from_value(example["statement"]["install"].clone()).unwrap();
    assert_eq!(verified.install(), Some(expected.as_slice()));
    assert_eq!(
        defaults::held_defaults(verified.canonical())
            .unwrap()
            .install,
        Some(expected)
    );
    assert_eq!(
        defaults::verify(&reply.replace("1.0.1", "1.0.2"), REGISTRY, &keys)
            .unwrap_err()
            .code,
        RefusalCode::SignatureInvalid
    );
}

#[test]
fn catalog_defaults_reproduce_max_safe_install_version() {
    let vectors = vectors();
    let case = "with_install_max_safe_integer";
    let verified =
        defaults::verify(&body(&vectors, case), REGISTRY, &pinned_roots(&vectors)).unwrap();
    assert_eq!(
        verified.canonical(),
        vectors["cases"][case]["canonical"].as_str().unwrap()
    );
    assert_eq!(
        verified.install().unwrap()[0].version,
        "9007199254740991.0.0"
    );
}

#[test]
fn catalog_defaults_reproduce_display_text_vectors() {
    let vectors: Value = serde_json::from_str(include_str!(
        "vectors/ck-catalog-v1/defaults/display-text.json"
    ))
    .unwrap();
    let keys = pinned_roots(&vectors);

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
        &pinned_roots(&v),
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
