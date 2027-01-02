//! Theme member rules shared by publishers and readers of verified packages.

mod headers;
mod svg;

use crate::{changelog::CHANGELOG_FILE, names, sha256_hex, Kind};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const JSON_BYTES: usize = 64 * 1024;
pub const PREVIEW_BYTES: usize = 600 * 1024;
const BACKGROUND_BYTES: usize = 4 * 1024 * 1024;
const WASM_BYTES: usize = 1024 * 1024;
const JS_BYTES: usize = 256 * 1024;
const BACKGROUND_SIDE: u32 = 8192;
const BACKGROUND_PIXELS: u64 = 50_000_000;
pub(crate) const LICENSE: &str = "CC-BY-4.0";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Light,
    Dark,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Preview {
    pub sha256: String,
    pub bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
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

impl Problem {
    /// The fault as a clause, for clients that can only show a single message.
    pub fn description(&self) -> &'static str {
        match self.rule {
            "theme_body" => "the manifest has a body member",
            "theme_requires" => "the manifest has a requires member",
            "theme_name_prefix" => "the package name does not start with theme- after the scope",
            "theme_title" => "the manifest is missing a valid display title",
            "theme_title_address" => "the title contains an address",
            "theme_summary_address" => "the summary contains an address",
            "theme_license" => "the license must be CC-BY-4.0",
            "theme_json_required" => "the theme definition is missing",
            "theme_json_schema" => {
                "the theme definition is not a JSON object with the expected schema"
            }
            "theme_json_duplicate_key" => "the theme definition has a duplicate member name",
            "theme_ground_file" => "a ground file does not name a background in this package",
            "theme_ground_program" => "a ground program does not name a pattern in this package",
            "theme_preview_required" => "at least one preview is required",
            "theme_unexpected_file" => "this member does not belong in a theme",
            "theme_background_count" => "this mode already has a background",
            "theme_pattern_count" => "the package already has a pattern",
            "theme_bytes" => "the file exceeds its byte limit",
            "theme_png_header" => "the PNG header is invalid",
            "theme_jpeg_header" => "the JPEG frame header is missing or invalid",
            "theme_preview_dimensions" => "the preview must measure 1280 by 800 pixels",
            "theme_background_side" => "the background exceeds the side length limit",
            "theme_background_pixels" => "the background exceeds the pixel count limit",
            "theme_wasm_header" => "the file does not have a WebAssembly version 1 header",
            "theme_wasm_section" => "the file has a malformed WebAssembly section",
            "theme_wasm_duplicate_section" => "a non-custom WebAssembly section appears twice",
            "theme_wasm_imports" => "the WebAssembly module imports something",
            "theme_svg_xml" => "the SVG is not well-formed UTF-8 XML",
            "theme_svg_doctype" => "the SVG contains a document type",
            "theme_svg_processing_instruction" => "the SVG contains a processing instruction",
            "theme_svg_element" => "the SVG contains an element that is not allowed",
            "theme_svg_event_handler" => "the SVG contains an event handler attribute",
            "theme_svg_attribute" => "the SVG contains an attribute that is not allowed",
            "theme_svg_address" => "an SVG address is not a fragment or permitted raster picture",
            "theme_svg_style_url" => "an SVG CSS URL is not a fragment or permitted raster picture",
            "theme_svg_css_at_rule" => "the SVG contains a CSS at-rule",
            "theme_svg_css_function" => "the SVG uses a CSS function that is not allowed",
            "theme_svg_css_escape" => "the SVG contains a backslash in a style or attribute value",
            _ => "the theme manifest is invalid",
        }
    }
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

/// A separate preview download follows the same header and size rules as the archive member.
pub fn valid_preview(bytes: &[u8]) -> bool {
    bytes.len() <= PREVIEW_BYTES && preview_rules(bytes).is_empty()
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

pub fn has_address(text: &str) -> bool {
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
