use std::{collections::BTreeMap, fs, path::Path};

use entorhinal_catalog::{
    changelog::{self, Changelog, ReviewChangelog, Section},
    DocumentReason, Refusal, RefusalReason,
};
use serde::Serialize;
use serde_json::{json, Value};

#[path = "changelog_vectors/archives.rs"]
mod archives;

const VECTOR_JSON: &[u8] = include_bytes!("vectors/ck-catalog-changelog-v1/changelog.json");

fn vectors() -> Value {
    let data: Value = serde_json::from_slice(VECTOR_JSON).unwrap();
    assert_eq!(data["schema"], "ck-catalog-changelog-v1");
    data
}

fn cases<'a>(data: &'a Value, group: &str) -> &'a [Value] {
    let cases = data[group].as_array().unwrap().as_slice();
    assert!(!cases.is_empty(), "empty vector group {group}");
    cases
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn count(value: &Value) -> usize {
    usize::try_from(value.as_u64().unwrap()).unwrap()
}

fn expand(value: &Value) -> Value {
    if let Some(repeated) = value.get("repeat") {
        return json!(text(repeated).repeat(count(&value["count"])));
    }
    if let Some(repeated) = value.get("repeat_items") {
        return json!(vec![expand(repeated); count(&value["count"])]);
    }
    match value {
        Value::Array(values) => Value::Array(values.iter().map(expand).collect()),
        Value::Object(object) => {
            Value::Object(object.iter().map(|(k, v)| (k.clone(), expand(v))).collect())
        }
        _ => value.clone(),
    }
}

fn input(value: &Value) -> Vec<u8> {
    if let Some(hex) = value.get("hex") {
        let (pairs, remainder) = text(hex).as_bytes().as_chunks::<2>();
        assert!(remainder.is_empty());
        return pairs
            .iter()
            .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
            .collect();
    }
    if let Some(parts) = value.as_array() {
        return parts.iter().flat_map(input).collect();
    }
    text(&expand(value)).as_bytes().to_vec()
}

fn assert_wire(actual: impl Serialize, expected: &Value, name: &str) {
    let actual = serde_json::to_value(actual).unwrap();
    // Both sides use the same compact JSON encoding and key order, so this
    // compares the wire bytes, including text, enum spellings and omissions.
    let bytes = |v: &Value| serde_json::to_vec(v).unwrap();
    assert!(
        bytes(&actual) == bytes(expected),
        "{name}: expected {expected}, got {actual}"
    );
}

fn sections(value: &Value) -> Vec<Section> {
    let changes = |v: &Value| {
        expand(v)
            .as_array()
            .unwrap()
            .iter()
            .map(|change| text(change).to_owned())
            .collect()
    };
    if let Some(items) = value.as_array() {
        return items
            .iter()
            .map(|item| Section {
                version: text(&item["version"]).into(),
                changes: changes(&item["changes"]),
            })
            .collect();
    }
    (count(&value["oldest"])..=count(&value["newest"]))
        .rev()
        .map(|patch| Section {
            version: format!("1.0.{patch}"),
            changes: changes(&value["changes"]),
        })
        .collect()
}

fn case_bytes(case: &Value) -> Vec<u8> {
    if let Some(series) = case.get("series") {
        let mut result = String::new();
        for section in sections(series) {
            result.push_str(&format!("## {}\n", section.version));
            for entry in section.changes {
                result.push_str(&format!("- {entry}\n"));
            }
        }
        result.into_bytes()
    } else {
        input(&case["input"])
    }
}

fn expected_version(case: &Value) -> &str {
    case["version"].as_str().unwrap_or("1.0.3")
}

fn parsed_log(data: &Value, case: &Value) -> Changelog {
    let log = match case.get("log") {
        None => case,
        Some(name) => cases(data, "parse")
            .iter()
            .find(|parse| parse["name"] == *name)
            .unwrap(),
    };
    changelog::parse(&case_bytes(log), expected_version(log)).unwrap()
}

#[test]
fn changelog_parser_conformance_vectors() {
    for case in cases(&vectors(), "parse") {
        let name = text(&case["name"]);
        let input = case_bytes(case);
        if let Some(expected_len) = case.get("input_bytes") {
            assert_eq!(input.len(), count(expected_len), "{name}");
        }
        match changelog::parse(&input, expected_version(case)) {
            Ok(parsed) => assert_wire(parsed.sections(), &expand(&case["sections"]), name),
            Err(error) => {
                assert_wire(&error, &case["refusal"], name);
                assert!(
                    matches!(error.reason, Some(RefusalReason::Changelog(_))),
                    "{name}"
                );
                assert_eq!(
                    error,
                    serde_json::from_value::<Refusal>(case["refusal"].clone()).unwrap()
                );
            }
        }
    }
}

#[test]
fn changelog_refusal_preserves_document_too_large() {
    let error =
        json!({"code":"manifest_invalid","document":"SKILL.md","field":"","reason":"too_large"});
    let decoded: Refusal = serde_json::from_value(error.clone()).unwrap();
    assert_eq!(
        decoded.reason,
        Some(RefusalReason::Document(DocumentReason::TooLarge))
    );
    assert_wire(decoded, &error, "legacy document reason");
}

#[test]
fn changelog_completeness_and_requirement_vectors() {
    let data = vectors();
    for case in cases(&data, "completeness") {
        let version_list = |key| {
            case[key]
                .as_array()
                .unwrap()
                .iter()
                .map(text)
                .collect::<Vec<_>>()
        };
        let log = parsed_log(&data, case);
        assert_wire(
            changelog::check_completeness(
                &log,
                &version_list("published"),
                &version_list("withdrawn"),
            )
            .err(),
            &case["refusal"],
            text(&case["name"]),
        );
    }
    let mut combinations = std::collections::BTreeSet::new();
    for case in cases(&data, "requirement") {
        let present = case["has_changelog"].as_bool().unwrap();
        let prior = case["has_prior_release"].as_bool().unwrap();
        assert!(combinations.insert((present, prior)));
        assert_wire(
            changelog::check_required(present, prior).err(),
            &case["refusal"],
            "publish requirement",
        );
    }
    assert_eq!(combinations.len(), 4);
}

#[test]
fn changelog_review_selection_vectors() {
    let data = vectors();
    for case in cases(&data, "selection") {
        let log = parsed_log(&data, case);
        let to = text(&case["to"]);
        let selected = match case["from"].as_str() {
            Some(from) => changelog::select_for_update(&log, from, to),
            None => changelog::select_for_install(&log, to),
        };
        let mut expected = case["expected"].clone();
        if expected["entries"].is_object() {
            expected["entries"] = json!(sections(&expected["entries"]));
        }
        assert_wire(selected, &expected, text(&case["name"]));
    }
}

#[test]
fn changelog_review_budget_vectors() {
    assert_eq!(changelog::MAX_REVIEW_CHANGELOG_BYTES, 32768);
    for case in cases(&vectors(), "budget") {
        let name = text(&case["name"]);
        let candidates: BTreeMap<_, _> = case["candidates"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, recipe)| {
                (
                    name.clone(),
                    ReviewChangelog {
                        source: "publisher",
                        entries: sections(
                            recipe.get("entries").unwrap_or(&case["default_entries"]),
                        ),
                        earlier_missing: recipe["earlier_missing"].as_bool().unwrap_or(false),
                    },
                )
            })
            .collect();
        let expected: Value = case["expected"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, result)| {
                let prefix = &candidates[name].entries[..count(&result[0])];
                (
                    name.clone(),
                    json!({"source":"publisher","entries":prefix,"earlier_missing":result[1]}),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into();
        let budget = count(&case["max_bytes"]);
        let kept = changelog::budget_review_changelogs(text(&case["subject"]), candidates, budget);
        let used: usize = kept
            .values()
            .map(|v| serde_json::to_vec(v).unwrap().len())
            .sum();
        assert!(used <= budget, "{name}: {used} bytes exceeds {budget}");
        assert_eq!(used, count(&case["expected_bytes"]), "{name}");
        assert_wire(kept, &expected, name);
    }
}

#[test]
fn changelog_vector_checksums() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/ck-catalog-changelog-v1");
    let checksums = fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut files = Vec::new();
    for line in checksums.lines() {
        let (hash, file) = line.split_once("  ").unwrap();
        assert!(matches!(file, "changelog.json" | "README.md"));
        assert_eq!(
            entorhinal_catalog::sha256_hex(fs::read(dir.join(file)).unwrap()),
            hash,
            "{file}"
        );
        files.push(file);
    }
    assert_eq!(files, ["changelog.json", "README.md"]);
}
