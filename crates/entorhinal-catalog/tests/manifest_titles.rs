use entorhinal_catalog::{record::parse_manifest, RefusalCode};
use serde_json::{json, Value};

fn vectors() -> Value {
    serde_json::from_str(include_str!("vectors/ck-catalog-v1/manifest.json")).unwrap()
}

#[test]
fn catalog_package_title_matches_contract_vectors() {
    let vectors = vectors();
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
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
