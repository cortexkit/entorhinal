use super::*;
use crate::{record, sha256_hex};
use serde_json::json;
use std::{fs, path::PathBuf};

const FIXTURES: &str = "tests/vectors/app-commands-v1";
const CREATE: &[u8] =
    include_bytes!("../../../tests/vectors/app-commands-v1/valid-manifest-create/input.json");
const CREATE_CATALOG: &[u8] =
    include_bytes!("../../../tests/vectors/app-commands-v1/valid-manifest-create/ck.json");

#[test]
fn app_commands_publisher_reproduces_manifest_and_join_vectors() {
    let vectors = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(FIXTURES);
    assert_eq!(
        sha256_hex(fs::read(vectors.join("registry.json")).unwrap()),
        "c57526bff469a93607119ee0a329dccec53b65234d63a560cb5e01f630a30aea"
    );
    let mut exercised = 0;
    for dir in fs::read_dir(&vectors)
        .unwrap()
        .map(Result::unwrap)
        .filter(|dir| dir.path().is_dir())
    {
        let name = dir.file_name();
        let name = name.to_str().unwrap();
        let path = dir.path();
        let expected: Value =
            serde_json::from_slice(&fs::read(path.join("expected.json")).unwrap()).unwrap();
        // The installer owns number and schema validation. Draft requests are
        // not part of publisher review.
        if expected["kind"] == "draft"
            || matches!(
                name,
                "invalid-manifest-known-number-range"
                    | "invalid-manifest-known-number-spelling"
                    | "invalid-manifest-private-number-range"
                    | "invalid-manifest-private-number-spelling"
                    | "invalid-manifest-schema-misplaced-keyword"
                    | "invalid-manifest-schema-private-keyword"
                    | "invalid-manifest-schema-private-type"
            )
        {
            continue;
        }
        exercised += 1;

        let join = expected["kind"] == "join";
        let (raw, catalog) = if join {
            let manifest = expected["manifest"].as_str().unwrap();
            (
                vectors.join(manifest).join("input.json"),
                path.join("input.json"),
            )
        } else {
            assert_eq!(expected["kind"], "manifest", "{name}");
            (path.join("input.json"), path.join("ck.json"))
        };
        let raw = fs::read(raw).unwrap();
        // These vectors isolate the join. In the name-mismatch example the
        // changed catalog name also leaves the capability tag out of sync.
        let catalog: Manifest = serde_json::from_slice(&fs::read(catalog).unwrap()).unwrap();
        let pinned = catalog
            .files
            .iter()
            .find(|f| f.path == "ability.json")
            .unwrap();
        assert_eq!(pinned.sha256, sha256_hex(&raw), "{name}");
        assert_eq!(pinned.bytes, raw.len() as u64, "{name}");

        let review = review(&raw, &catalog);
        if let Some(field) = expected["field"].as_str() {
            let (document, reason) = if join {
                (
                    if field.starts_with("/body/") {
                        "ck.json"
                    } else {
                        "ability.json"
                    },
                    "catalog_mismatch",
                )
            } else {
                ("ability.json", expected["reason"].as_str().unwrap())
            };
            assert_eq!(
                serde_json::to_value(review.unwrap_err()).unwrap(),
                json!({"document": document, "field": field, "reason": reason}),
                "{name}"
            );
        } else {
            let review = review.unwrap_or_else(|e| panic!("{name}: {e:?}"));
            let commands = if join {
                json!([{"command":"create_draft","operation":"create"}])
            } else {
                expected["commands"].clone()
            };
            if commands == json!([]) {
                assert!(review.is_none(), "{name}");
            } else {
                assert_eq!(
                    serde_json::to_value(review.unwrap()).unwrap(),
                    json!({"app_commands":[{
                        "platform":"macos", "app":"com.apple.mail", "outside":true,
                        "command":commands[0]["command"], "operation":commands[0]["operation"],
                        "label":"Create a draft email in Mail"
                    }]}),
                    "{name}"
                );
            }
        }
    }
    assert_eq!(exercised, 22);
}

#[test]
fn app_commands_publisher_refuses_unreadable_and_malformed_declarations() {
    let catalog = record::parse_manifest(CREATE_CATALOG).unwrap();
    for (bytes, field, reason) in [
        (b"{".as_slice(), "", "manifest_not_json"),
        (b"{} {}", "", "manifest_not_json"),
        (b"null", "", "wrong_type"),
        (br#"{"reach":null}"#, "/reach", "wrong_type"),
        (br#"{"private":{"\u0030":1,"0":2}}"#, "", "duplicate_member"),
    ] {
        let failure = review(bytes, &catalog).unwrap_err();
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            json!({
                "document":"ability.json", "field":field, "reason":reason
            })
        );
    }
    assert!(review(b"{}", &catalog).unwrap().is_none());

    for (path, value, reason) in [
        ("/reach/app_commands", Value::Null, "wrong_type"),
        ("/reach/app_commands", json!([]), "count_out_of_range"),
        ("/reach/app_commands/0", Value::Null, "wrong_type"),
        ("/reach/app_commands/0", json!({}), "member_missing"),
        (
            "/reach/app_commands/0/platform",
            json!("windows"),
            "value_unknown",
        ),
        (
            "/reach/app_commands/0/app",
            json!("com.apple.Notes"),
            "value_unknown",
        ),
        (
            "/reach/app_commands/0/command",
            json!("send"),
            "value_unknown",
        ),
        (
            "/reach/app_commands/0/operation",
            json!("different"),
            "value_unknown",
        ),
    ] {
        let mut ability: Value = serde_json::from_slice(CREATE).unwrap();
        *ability.pointer_mut(path).unwrap() = value;
        let failure = review(&serde_json::to_vec(&ability).unwrap(), &catalog).unwrap_err();
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            json!({
                "document":"ability.json", "field":path, "reason":reason
            })
        );
    }
}

#[test]
fn app_commands_publisher_checks_identity_after_catalog_joins() {
    let mut catalog = record::parse_manifest(CREATE_CATALOG).unwrap();
    catalog.name = "@acme/ability-other".into();
    catalog.version = "2.0.0".into();
    catalog.body["ability"]["platforms"] = json!(["windows"]);
    catalog.body["ability"]["actions"] = json!({"acts":0,"reads":1});

    let check = |catalog: &Manifest, document, field| {
        assert_eq!(
            serde_json::to_value(review(CREATE, catalog).unwrap_err()).unwrap(),
            json!({"document":document,"field":field,"reason":"catalog_mismatch"})
        );
    };
    check(&catalog, "ability.json", "/platforms");
    catalog.body["ability"]["platforms"] = json!(["macos"]);
    check(&catalog, "ck.json", "/body/ability/actions/acts");
    catalog.body["ability"]["actions"]["acts"] = json!(1);
    check(&catalog, "ck.json", "/body/ability/actions/reads");
    catalog.body["ability"]["actions"]["reads"] = json!(0);
    check(&catalog, "ability.json", "/name");
    catalog.name = "@acme/ability-demo-drafts".into();
    check(&catalog, "ability.json", "/version");
    catalog.version = "1.0.0".into();
    assert!(review(CREATE, &catalog).unwrap().is_some());
}
