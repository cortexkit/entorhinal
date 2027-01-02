//! Theme member rules shared by publishers and readers of verified packages.

mod headers;
mod svg;

use crate::{changelog::CHANGELOG_FILE, names, sha256_hex, Kind};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const JSON_BYTES: usize = 64 * 1024;
const PREVIEW_BYTES: usize = 600 * 1024;
const BACKGROUND_BYTES: usize = 4 * 1024 * 1024;
const WASM_BYTES: usize = 1024 * 1024;
const JS_BYTES: usize = 256 * 1024;
const BACKGROUND_SIDE: u32 = 8192;
const BACKGROUND_PIXELS: u64 = 50_000_000;
pub(crate) const LICENSE: &str = "CC-BY-4.0";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Light,
    Dark,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Preview {
    pub sha256: String,
    pub bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct File {
    pub path: String,
    pub sha256: String,
    pub bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Theme {
    pub title: String,
    pub modes: Vec<Mode>,
    pub previews: BTreeMap<Mode, Preview>,
    pub files: Vec<File>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Problem {
    pub file: String,
    pub rule: &'static str,
    pub limit: Value,
}

/// Check the exact archive members, including `ck.json`, after the catalog has
/// verified the package. This doesn't authenticate an archive or its manifest.
pub fn check(members: &BTreeMap<String, &[u8]>) -> Result<Theme, Vec<Problem>> {
    let manifest = members
        .get("ck.json")
        .and_then(|bytes| crate::record::manifest_value(bytes).ok());
    let Some(manifest) = manifest
        .filter(|manifest| manifest["kind"] == "theme" && manifest["schema"] == "ck-package/v1")
    else {
        return Err(vec![Problem {
            file: "ck.json".into(),
            rule: "theme_manifest",
            limit: json!("ck-package/v1 theme"),
        }]);
    };
    check_members(&manifest, members)
}

pub(crate) fn check_members(
    manifest: &Value,
    members: &BTreeMap<String, &[u8]>,
) -> Result<Theme, Vec<Problem>> {
    let mut problems = Vec::new();
    let mut push = |file: &str, rule, limit| {
        problems.push(Problem {
            file: file.into(),
            rule,
            limit,
        });
    };

    if manifest.get("body").is_some() {
        push("ck.json", "theme_body", json!(0));
    }
    let title = manifest["title"].as_str().unwrap_or_default();
    if !crate::defaults::is_display_text(title, 64) {
        push("ck.json", "theme_title", json!(64));
    }
    for (field, rule) in [
        ("title", "theme_title_address"),
        ("summary", "theme_summary_address"),
    ] {
        if manifest[field].as_str().is_some_and(has_address) {
            push("ck.json", rule, json!("no @, :// or www."));
        }
    }
    if manifest["license"] != LICENSE {
        push("ck.json", "theme_license", json!(LICENSE));
    }
    if manifest.get("requires").is_some() {
        push("ck.json", "theme_requires", json!(0));
    }
    if let Some(name) = manifest["name"]
        .as_str()
        .and_then(|name| names::map_name(name).ok())
    {
        if names::check_publish_kind_prefix(&name, Kind::Theme, true).is_err() {
            push("ck.json", "theme_name_prefix", json!("theme-"));
        }
    }
    if !members.contains_key("theme.json") {
        push("theme.json", "theme_json_required", json!(1));
    }
    if !members.contains_key("preview-light.png") && !members.contains_key("preview-dark.png") {
        push("preview-light.png", "theme_preview_required", json!(1));
    }

    let mut backgrounds = BTreeSet::new();
    for (path, &bytes) in members {
        let (limit, checks) = match path.as_str() {
            "ck.json" | CHANGELOG_FILE => continue,
            "theme.json" => (JSON_BYTES, json_rules(bytes, members)),
            "preview-light.png" | "preview-dark.png" => (PREVIEW_BYTES, preview_rules(bytes)),
            "background-light.png"
            | "background-light.jpg"
            | "background-light.svg"
            | "background-dark.png"
            | "background-dark.jpg"
            | "background-dark.svg" => {
                if let Some((stem, ext)) = path.rsplit_once('.') {
                    if !backgrounds.insert(stem) {
                        push(path, "theme_background_count", json!(1));
                    }
                    (BACKGROUND_BYTES, background_rules(ext, bytes))
                } else {
                    continue;
                }
            }
            "pattern.wasm" => {
                if members.contains_key("pattern.js") {
                    push(path, "theme_pattern_count", json!(1));
                }
                (WASM_BYTES, headers::wasm_rules(bytes))
            }
            "pattern.js" => (JS_BYTES, Vec::new()),
            _ => {
                push(path, "theme_unexpected_file", json!(0));
                continue;
            }
        };
        if bytes.len() > limit {
            push(path, "theme_bytes", json!(limit));
        }
        for (rule, limit) in checks {
            push(path, rule, limit);
        }
    }
    if !problems.is_empty() {
        problems.sort_by(|a, b| (&a.file, a.rule).cmp(&(&b.file, b.rule)));
        return Err(problems);
    }

    let mut previews = BTreeMap::new();
    let mut files = Vec::new();
    for (path, &bytes) in members {
        let sha256 = sha256_hex(bytes);
        let bytes = bytes.len();
        match path.as_str() {
            "preview-light.png" => previews.insert(Mode::Light, Preview { sha256, bytes }),
            "preview-dark.png" => previews.insert(Mode::Dark, Preview { sha256, bytes }),
            _ => {
                files.push(File {
                    path: path.clone(),
                    sha256,
                    bytes,
                });
                None
            }
        };
    }
    Ok(Theme {
        title: title.into(),
        modes: previews.keys().copied().collect(),
        previews,
        files,
    })
}

type Rules = Vec<(&'static str, Value)>;

pub(crate) fn has_address(text: &str) -> bool {
    text.contains('@')
        || text.contains("://")
        || text
            .as_bytes()
            .windows(4)
            .any(|s| s.eq_ignore_ascii_case(b"www."))
}

fn json_rules(bytes: &[u8], members: &BTreeMap<String, &[u8]>) -> Rules {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return vec![("theme_json_schema", json!("alfonso.theme/v1"))];
    };
    let definition =
        match crate::jcs::parse(text).or_else(|_| crate::jcs::parse_with_overflow_markers(text)) {
            Ok(definition) => definition,
            Err(_) if serde_json::from_str::<Value>(text).is_ok() => {
                return vec![("theme_json_duplicate_key", json!(1))];
            }
            Err(_) => return vec![("theme_json_schema", json!("alfonso.theme/v1"))],
        };
    let mut rules = Vec::new();
    if definition["schema"] != "alfonso.theme/v1" {
        rules.push(("theme_json_schema", json!("alfonso.theme/v1")));
    }
    for mode in ["light", "dark"] {
        let ground = &definition[mode]["ground"];
        if let Some(file) = ground["file"].as_str() {
            if !matches!(
                file,
                "background-light.png"
                    | "background-light.jpg"
                    | "background-light.svg"
                    | "background-dark.png"
                    | "background-dark.jpg"
                    | "background-dark.svg"
            ) || !members.contains_key(file)
            {
                rules.push(("theme_ground_file", json!(file)));
            }
        }
        if let Some(file) = ground["program"].as_str() {
            if !matches!(file, "pattern.js" | "pattern.wasm") || !members.contains_key(file) {
                rules.push(("theme_ground_program", json!(file)));
            }
        }
    }
    rules
}

fn preview_rules(bytes: &[u8]) -> Rules {
    match headers::png(bytes) {
        None => vec![("theme_png_header", json!("PNG IHDR"))],
        Some((1280, 800)) => Vec::new(),
        Some(_) => vec![(
            "theme_preview_dimensions",
            json!({"width": 1280, "height": 800}),
        )],
    }
}

fn background_rules(ext: &str, bytes: &[u8]) -> Rules {
    let size = match ext {
        "png" => headers::png(bytes).ok_or(("theme_png_header", json!("PNG IHDR"))),
        "jpg" => headers::jpeg(bytes).ok_or(("theme_jpeg_header", json!("JPEG SOF"))),
        _ => return svg::rules(bytes),
    };
    let (width, height) = match size {
        Ok(size) => size,
        Err(rule) => return vec![rule],
    };
    let mut rules = Vec::new();
    if width.max(height) > BACKGROUND_SIDE {
        rules.push(("theme_background_side", json!(BACKGROUND_SIDE)));
    }
    if u64::from(width) * u64::from(height) > BACKGROUND_PIXELS {
        rules.push(("theme_background_pixels", json!(BACKGROUND_PIXELS)));
    }
    rules
}
