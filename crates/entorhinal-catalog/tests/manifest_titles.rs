use entorhinal_catalog::{record::parse_manifest, RefusalCode};
use serde_json::{json, Value};

fn vectors() -> Value {
    serde_json::from_str(include_str!("vectors/ck-catalog-v1/manifest.json")).unwrap()
}

#[test]
fn catalog_package_title_matches_contract_vectors() {
    let vectors = vectors();
    let cases = vectors["cases"].as_array().unwrap();
    let title_cases: Vec<&Value> = cases
        .iter()
        .filter(|case| {
            case["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("manifest_title_"))
        })
        .collect();
    assert_eq!(title_cases.len(), 10);
    for case in title_cases {
        let name = &case["name"];
        let result = parse_manifest(case["manifest_text"].as_str().unwrap().as_bytes());
        if case["expect"]["ok"] == true {
            let manifest = result.unwrap_or_else(|err| panic!("{name}: {err:?}"));
            assert_eq!(
                json!(manifest)["title"],
                case["browse_entry"]["title"],
                "{name}"
            );
        } else {
            let err = result.unwrap_err();
            assert_eq!(json!(err.code), case["expect"]["code"], "{name}");
            assert_eq!(json!(err.field), case["expect"]["field"], "{name}");
        }
    }
}

#[test]
fn catalog_package_title_rejects_non_strings_and_refused_display_characters() {
    let vectors = vectors();
    let mut manifest: Value =
        serde_json::from_str(vectors["cases"][0]["manifest_text"].as_str().unwrap()).unwrap();
    let refused = [
        0x0000..=0x001f,
        0x007f..=0x009f,
        0x061c..=0x061c,
        0x200e..=0x200f,
        0x2028..=0x202e,
        0x2066..=0x2069,
    ];
    for title in [Value::Null, json!(42), json!([]), json!({}), json!(false)]
        .into_iter()
        .chain(
            refused
                .into_iter()
                .flatten()
                .map(|codepoint| json!(format!("a{}b", char::from_u32(codepoint).unwrap()))),
        )
        .chain([json!("\u{00a0}Title"), json!("Title\u{3000}")])
    {
        manifest["title"] = title.clone();
        let err = parse_manifest(manifest.to_string().as_bytes()).unwrap_err();
        assert_eq!(err.code, RefusalCode::ManifestInvalid, "{title:?}");
        assert_eq!(err.field.as_deref(), Some("title"), "{title:?}");
    }
    manifest.as_object_mut().unwrap().remove("title");
    let parsed = parse_manifest(manifest.to_string().as_bytes()).unwrap();
    assert!(json!(parsed).get("title").is_none());
}

#[test]
fn catalog_package_forked_from_matches_contract_vectors() {
    // Amendment 14: optional top-level fork origin on every package kind.
    // Accepted origins land on the parsed manifest with no browse change;
    // each refusal names its dotted field.
    let vectors = vectors();
    let cases = vectors["cases"].as_array().unwrap();
    let forked_cases: Vec<&Value> = cases
        .iter()
        .filter(|case| {
            case["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("manifest_forked_from_"))
        })
        .collect();
    assert_eq!(forked_cases.len(), 14);
    for case in forked_cases {
        let name = &case["name"];
        let result = parse_manifest(case["manifest_text"].as_str().unwrap().as_bytes());
        if case["expect"]["ok"] == true {
            let manifest = result.unwrap_or_else(|err| panic!("{name}: {err:?}"));
            let manifest_text: Value =
                serde_json::from_str(case["manifest_text"].as_str().unwrap()).unwrap();
            assert_eq!(
                json!(manifest)["forked_from"],
                manifest_text["forked_from"],
                "{name}"
            );
            assert!(case.get("browse_entry").is_none(), "{name}");
        } else {
            let err = result.unwrap_err();
            assert_eq!(json!(err.code), case["expect"]["code"], "{name}");
            assert_eq!(json!(err.field), case["expect"]["field"], "{name}");
        }
    }
}
