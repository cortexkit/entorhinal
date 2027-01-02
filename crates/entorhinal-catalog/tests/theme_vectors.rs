use entorhinal_catalog::{record, resolver, sha256_hex, theme, Kind};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::PathBuf};

type Members = BTreeMap<String, Vec<u8>>;

fn vectors() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/catalog-theme-v1")
}

fn read(dir: &str) -> Members {
    fs::read_dir(vectors().join(dir))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

fn expected() -> Value {
    serde_json::from_slice(&fs::read(vectors().join("expected.json")).unwrap()).unwrap()
}

fn check(members: &Members) -> Result<theme::Theme, Vec<theme::Problem>> {
    theme::check(
        &members
            .iter()
            .map(|(p, b)| (p.clone(), b.as_slice()))
            .collect(),
    )
}

fn replace_manifest(members: &mut Members, change: impl FnOnce(&mut Value)) {
    let mut ck: Value = serde_json::from_slice(&members["ck.json"]).unwrap();
    change(&mut ck);
    members.insert("ck.json".into(), serde_json::to_vec(&ck).unwrap());
}

fn refresh_members(members: &mut Members) {
    let files: Vec<_> = members
        .iter()
        .filter(|(p, _)| p.as_str() != "ck.json")
        .map(|(p, b)| json!({"path":p, "bytes":b.len(), "sha256":sha256_hex(b)}))
        .collect();
    replace_manifest(members, |ck| ck["files"] = json!(files));
}

fn leb_u32(mut n: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    while n >= 128 {
        bytes.push(n as u8 | 0x80);
        n >>= 7;
    }
    bytes.push(n as u8);
    bytes
}

fn build_size(members: &mut Members, path: &str, build: &str, len: usize) {
    let bytes = members.entry(path.into()).or_default();
    match build {
        "spaces" => bytes.resize(len, b' '),
        "zero_padding" => bytes.resize(len, 0),
        "wasm_custom_section" => {
            *bytes = b"\0asm\x01\0\0\0\0".to_vec();
            let remaining = len - bytes.len();
            let length = (1..=5)
                .map(|size| leb_u32(remaining - size))
                .find(|leb| leb.len() + bytes.len() + read_leb(leb) == len)
                .unwrap();
            bytes.extend(length);
            bytes.resize(len, 0);
        }
        _ => panic!("unknown case builder {build}"),
    }
}

fn read_leb(bytes: &[u8]) -> usize {
    bytes.iter().enumerate().fold(0, |n, (shift, b)| {
        n | (usize::from(b & 0x7f) << (7 * shift))
    })
}

#[test]
fn theme_vectors_good_facts_and_checksums() {
    for vector in expected()["good"].as_array().unwrap() {
        let members = read(vector["directory"].as_str().unwrap());
        let manifest = record::parse_manifest(&members["ck.json"]).unwrap();
        assert_eq!(manifest.kind, Kind::Theme);
        assert_eq!(
            serde_json::to_value(check(&members).unwrap()).unwrap(),
            vector["facts"]
        );
    }
    for line in fs::read_to_string(vectors().join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (hash, path) = line.split_once("  ").unwrap();
        assert_eq!(
            hash,
            sha256_hex(fs::read(vectors().join(path)).unwrap()),
            "{path}"
        );
    }
}

#[test]
fn theme_vectors_each_refusal_is_isolated_and_byte_limits_are_inclusive() {
    for case in expected()["bad"].as_array().unwrap() {
        let mut members = read(case["base"].as_str().unwrap());
        let path = case["path"].as_str().unwrap();
        if let Some(remove) = case["remove"].as_str() {
            assert!(members.remove(remove).is_some());
        }
        if let Some(replacement) = case["replacement"].as_str() {
            let member = case["member"].as_str().unwrap_or(path);
            members.insert(
                member.into(),
                fs::read(vectors().join(replacement)).unwrap(),
            );
        }
        if let Some(len) = case["size"]["bytes"].as_u64() {
            let len = len as usize;
            let build = case["size"]["build"].as_str().unwrap();
            build_size(&mut members, path, build, len - 1);
            refresh_members(&mut members);
            assert!(
                check(&members).is_ok(),
                "equality must pass: {}",
                case["name"]
            );
            build_size(&mut members, path, build, len);
        }
        refresh_members(&mut members);
        let problems = check(&members).unwrap_err();
        assert_eq!(
            serde_json::to_value(problems).unwrap(),
            json!([{
                "file": path, "rule": case["rule"], "limit": case["limit"],
            }]),
            "{}",
            case["name"]
        );
    }
}

#[test]
fn theme_hostile_headers_and_truncations() {
    let full = read("good/full");
    let mut members = read("good/minimum");
    let mut set = |path: &str, bytes: &[u8], allowed: bool| {
        let old = members.insert(path.into(), bytes.to_vec());
        assert_eq!(
            check(&members).is_ok(),
            allowed,
            "{path}: {} bytes",
            bytes.len()
        );
        if let Some(old) = old {
            members.insert(path.into(), old);
        } else {
            members.remove(path);
        }
    };
    for bytes in 0..=33 {
        set(
            "preview-light.png",
            &full["preview-light.png"][..bytes],
            bytes == 33,
        );
    }
    let mut background = full["preview-light.png"][..33].to_vec();
    for (width, height) in [(8192_u32, 1_u32), (6250, 8000)] {
        background[16..20].copy_from_slice(&width.to_be_bytes());
        background[20..24].copy_from_slice(&height.to_be_bytes());
        set("background-light.png", &background, true);
    }
    let jpeg = &full["background-light.jpg"];
    let end_of_frame = 2 + 69 + 13;
    for bytes in 0..=jpeg.len() {
        set(
            "background-light.jpg",
            &jpeg[..bytes],
            bytes >= end_of_frame,
        );
    }
    set("background-light.jpg", b"\xff\xd8\xff\xe0\xff\xff", false);

    let wasm = &full["pattern.wasm"];
    for bytes in 0..=wasm.len() {
        set("pattern.wasm", &wasm[..bytes], matches!(bytes, 8 | 15 | 18));
    }
    set(
        "pattern.wasm",
        b"\0asm\x01\0\0\0\x02\x01\0\0\x01\0\0\x01\0",
        true,
    );
    set("pattern.wasm", b"\0asm\x01\0\0\0\x02\x02\0\0", false);
    set(
        "pattern.wasm",
        b"\0asm\x01\0\0\0\0\xff\xff\xff\xff\x1f",
        false,
    );
    set(
        "pattern.wasm",
        b"\0asm\x01\0\0\0\0\x80\x80\x80\x80\x80\0",
        false,
    );
}

#[test]
fn theme_hostile_xml_checks_tokens_and_does_not_recurse() {
    let mut members = read("good/minimum");
    let mut svg = |bytes: &[u8]| {
        let mut bytes = bytes.to_vec();
        if !bytes.windows(6).any(|w| w == b"xmlns=") {
            if let Some(start) = bytes.windows(4).position(|w| w == b"<svg") {
                bytes.splice(
                    start + 4..start + 4,
                    *b" xmlns='http://www.w3.org/2000/svg'",
                );
            }
        }
        members.insert("background-dark.svg".into(), bytes);
        check(&members).map_err(|ps| ps.into_iter().map(|p| p.rule).collect::<Vec<_>>())
    };
    let small = b"<svg><g/></svg>";
    for len in 0..small.len() {
        assert_eq!(svg(&small[..len]).unwrap_err(), ["theme_svg_xml"]);
    }
    assert!(svg(small).is_ok());
    let deep = format!(
        "<svg>{}{}</svg>",
        "<g>".repeat(32_768),
        "</g>".repeat(32_768)
    );
    assert!(svg(deep.as_bytes()).is_ok());
    for bad in [
        b"<svg>\xff</svg>".as_slice(),
        b"<svg/><svg/>",
        b"<svg>&unknown;</svg>",
        b"<svg><x:y:z/></svg>",
        b"<svg>&#0;</svg>",
        b"<svg a='1' a='2'/>",
        b"<?xml version='1.0' encoding='utf-16'?><svg/>",
    ] {
        assert_eq!(svg(bad).unwrap_err(), ["theme_svg_xml"], "{bad:?}");
    }
    for element in [
        "ScRiPt",
        "foreignObject",
        "IFRAME",
        "object",
        "embed",
        "audio",
        "video",
        "animate",
        "set",
        "metadata",
        "feNotAFilter",
    ] {
        let value = format!("<svg xmlns:s='http://www.w3.org/2000/svg'><s:{element}/></svg>");
        assert_eq!(svg(value.as_bytes()).unwrap_err(), ["theme_svg_element"]);
    }
    for wrong in ["urn:fixture", ""] {
        let value = format!("<svg xmlns='{wrong}'/>");
        assert_eq!(svg(value.as_bytes()).unwrap_err(), ["theme_svg_element"]);
    }
    assert!(svg(b"<s:svg xmlns:s='http://www.w3.org/2000/svg'><s:feOffset/></s:svg>").is_ok());
    assert!(svg(br#"<?xml version="1.0" encoding="UTF-8"?>
        <svg xmlns:xlink="http://www.w3.org/1999/xlink">
            <image xlink:href="data:image/png;base64,AA==" />
            <use xlink:href="&#35;local" style="fill:URL('#local')" />
            <style><![CDATA[.a {fill: url(data:image/jpeg;base64,AA==)}]]></style>
            <!-- <script/> -->
        </svg>"#)
    .is_ok());
    for (xml, rule) in [
        (
            r#"<svg><use href="data:image/png;base64,AA=="/></svg>"#,
            "theme_svg_address",
        ),
        (
            r#"<svg><image src="data:image/svg+xml;base64,AA=="/></svg>"#,
            "theme_svg_address",
        ),
        (
            r#"<svg style="fill:u\72 l(sample)"/>"#,
            "theme_svg_css_escape",
        ),
        (r#"<svg fill="url(&#47;sample)"/>"#, "theme_svg_style_url"),
        (
            r#"<svg style="&#64;import 'sample'"/>"#,
            "theme_svg_css_at_rule",
        ),
        (
            r#"<svg><style>U&#82;<![CDATA[L(sample)]]></style></svg>"#,
            "theme_svg_style_url",
        ),
        (
            r#"<svg><?sample note?></svg>"#,
            "theme_svg_processing_instruction",
        ),
        (
            r#"<svg><style>@font-face {}</style></svg>"#,
            "theme_svg_css_at_rule",
        ),
        (r#"<svg fill="src(sample)"/>"#, "theme_svg_css_function"),
        (r#"<svg fill="image(sample)"/>"#, "theme_svg_css_function"),
    ] {
        assert_eq!(svg(xml.as_bytes()).unwrap_err(), [rule], "{xml}");
    }
    for attr in [
        "BASE",
        "SrCsEt",
        "ping",
        "action",
        "formAction",
        "poster",
        "data",
    ] {
        let value = format!("<svg xmlns:s='urn:fixture' s:{attr}='sample'/>");
        assert_eq!(svg(value.as_bytes()).unwrap_err(), ["theme_svg_attribute"]);
    }
}

#[test]
fn theme_collects_and_sorts_independent_faults() {
    let mut members = read("good/minimum");
    replace_manifest(&mut members, |ck| {
        ck["body"] = json!({});
        ck["requires"] = Value::Null;
        ck["title"] = json!("Some://place");
        ck.as_object_mut().unwrap().remove("license");
    });
    members.insert(
        "background-dark.svg".into(),
        b"<svg xmlns='http://www.w3.org/2000/svg' OnLoAd=''><script/><use href='sample'/></svg>"
            .to_vec(),
    );
    members.remove("preview-light.png");
    let problems = check(&members).unwrap_err();
    assert_eq!(
        problems
            .iter()
            .map(|p| (p.file.as_str(), p.rule))
            .collect::<Vec<_>>(),
        [
            ("background-dark.svg", "theme_svg_address"),
            ("background-dark.svg", "theme_svg_element"),
            ("background-dark.svg", "theme_svg_event_handler"),
            ("ck.json", "theme_body"),
            ("ck.json", "theme_license"),
            ("ck.json", "theme_requires"),
            ("ck.json", "theme_title_address"),
            ("preview-light.png", "theme_preview_required"),
        ]
    );
}

#[test]
fn theme_dependencies_use_kind_mismatch_with_or_without_a_body_reference() {
    let subject = "@fixture/persona-root";
    let dependency = "@fixture/theme-grid";
    let root = resolver::Root {
        package: subject.into(),
        range: "^1".into(),
    };
    let mut registry: BTreeMap<String, Vec<resolver::RegistryVersion>> = serde_json::from_value(json!({
        (subject): [{"version": "1.0.0", "kind": "persona", "status": "available", "requires": {"capabilities": [], "packages": {(dependency): "^1"}}}],
        (dependency): [{"version": "1.0.0", "kind": "theme", "status": "available", "requires": {"capabilities": [], "packages": {}}}],
    })).unwrap();
    let failure = |registry: &BTreeMap<_, _>| {
        serde_json::to_value(resolver::resolve(registry, &root, &[], None).unwrap_err()).unwrap()
    };
    assert_eq!(
        failure(&registry),
        json!({
            "code": "kind_mismatch", "package": subject, "field": "requires.packages", "ref": dependency, "found": "theme",
        })
    );
    registry.get_mut(subject).unwrap()[0]
        .refs
        .push(resolver::BodyRef {
            field: resolver::RefField::Skills,
            package: dependency.into(),
        });
    assert_eq!(
        failure(&registry),
        json!({
            "code": "kind_mismatch", "package": subject, "field": "body.skills", "ref": dependency, "expected": "skill", "found": "theme",
        })
    );
}
